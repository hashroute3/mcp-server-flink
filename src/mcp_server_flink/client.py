"""Async HTTP clients for the Flink REST API and the SQL Gateway REST API."""

from __future__ import annotations

import asyncio
import re
from typing import Any
from urllib.parse import quote

import httpx

from . import __version__
from .config import Settings

JOB_ID_RE = re.compile(r"^[0-9a-fA-F]{32}$")


class FlinkError(Exception):
    """A request to Flink failed. The message is safe to show to the caller.

    ``detail`` is the error Flink reported, without the request description.
    """

    def __init__(self, message: str, detail: str | None = None) -> None:
        super().__init__(message)
        self.detail = detail or message


class FlinkNotFound(FlinkError):
    pass


class FlinkTimeout(FlinkError):
    pass


class FlinkUnavailable(FlinkError):
    pass


class FlinkApiError(FlinkError):
    def __init__(self, message: str, status: int, detail: str | None = None) -> None:
        super().__init__(message, detail)
        self.status = status


def summarize_java_error(text: str, max_causes: int = 3, max_len: int = 400) -> str:
    """Reduce a Java stack trace from Flink to its most useful lines.

    Flink returns whole stack traces in ``errors``. The innermost ``Caused by``
    lines usually name the problem, so keep the first line and the last few
    distinct causes, and drop the frames.
    """
    lines = [ln.strip() for ln in text.splitlines()]
    messages = []
    for ln in lines:
        if not ln or ln.startswith(("at ", "...", "<", "End of exception")):
            continue
        if ln.startswith("Caused by: "):
            ln = ln[len("Caused by: ") :]
        messages.append(strip_class_prefix(ln))
    seen: list[str] = []
    for m in messages:
        if m and m not in seen:
            seen.append(m)
    if not seen:
        return text.strip()[:max_len]
    out = " <- ".join(reversed(seen[-max_causes:]))
    return out[:max_len] + ("..." if len(out) > max_len else "")


_CLASS_PREFIX = re.compile(r"^((?:[a-z_][\w$]*\.)+)([A-Z][\w$]*)(:\s*|$)")


def strip_class_prefix(line: str) -> str:
    """``org.apache.flink.FooException: msg`` -> ``FooException: msg``."""
    m = _CLASS_PREFIX.match(line)
    if not m:
        return line
    rest = line[m.end() :]
    return f"{m.group(2)}: {rest}" if rest else m.group(2)


def error_text(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text.strip()[:400] or response.reason_phrase
    if isinstance(body, dict) and isinstance(body.get("errors"), list) and body["errors"]:
        joined = "\n".join(str(e) for e in body["errors"])
        return summarize_java_error(joined)
    return str(body)[:400]


class _BaseClient:
    service = "Flink"

    def __init__(
        self,
        base_url: str,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        headers = {"Accept": "application/json", "User-Agent": f"mcp-server-flink/{__version__}"}
        headers.update(settings.auth_headers())
        self.base_url = base_url
        self.timeout = settings.timeout
        self._http = httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            auth=settings.basic_auth(),
            verify=settings.verify_tls,
            timeout=settings.timeout,
            transport=transport,
            follow_redirects=False,
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
        timeout: float | None = None,
    ) -> Any:
        try:
            response = await self._http.request(
                method,
                path,
                params=params,
                json=json,
                timeout=timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT,
            )
        except httpx.TimeoutException:
            raise FlinkTimeout(
                f"{self.service} did not answer {method} {path} within "
                f"{timeout or self.timeout:g}s ({self.base_url})"
            ) from None
        except httpx.TransportError as exc:
            raise FlinkUnavailable(
                f"cannot reach {self.service} at {self.base_url}: {type(exc).__name__}"
            ) from None
        if response.status_code == 404:
            detail = error_text(response)
            raise FlinkNotFound(f"{self.service}: not found: {method} {path}: {detail}", detail)
        if response.status_code >= 400:
            detail = error_text(response)
            raise FlinkApiError(
                f"{self.service} returned HTTP {response.status_code} for {method} {path}: "
                f"{detail}",
                response.status_code,
                detail,
            )
        if not response.content:
            return None
        try:
            return response.json()
        except ValueError:
            raise FlinkApiError(
                f"{self.service} returned a non-JSON response for {method} {path}",
                response.status_code,
            ) from None

    async def get(self, path: str, **params: Any) -> Any:
        clean = {k: v for k, v in params.items() if v is not None}
        return await self.request("GET", path, params=clean or None)


def _seg(value: str) -> str:
    return quote(value, safe="")


class FlinkRestClient(_BaseClient):
    """The read and job-control endpoints of the JobManager REST API."""

    service = "Flink REST API"

    async def overview(self) -> dict[str, Any]:
        return await self.get("/overview")

    async def dashboard_config(self) -> dict[str, Any]:
        return await self.get("/config")

    async def jobmanager_config(self) -> list[dict[str, Any]]:
        return await self.get("/jobmanager/config")

    async def jobs_overview(self) -> dict[str, Any]:
        return await self.get("/jobs/overview")

    async def job(self, job_id: str) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}")

    async def job_config(self, job_id: str) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}/config")

    async def job_exceptions(self, job_id: str, max_exceptions: int = 20) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}/exceptions", maxExceptions=max_exceptions)

    async def checkpoints(self, job_id: str) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}/checkpoints")

    async def checkpoint_config(self, job_id: str) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}/checkpoints/config")

    async def backpressure(
        self, job_id: str, vertex_id: str, attempts: int = 6, delay: float = 0.5
    ) -> dict[str, Any]:
        """Backpressure statistics of one vertex.

        The first request for a vertex only starts collecting statistics and
        answers ``{"status": "deprecated"}``; ask again until they arrive.
        """
        data: dict[str, Any] = {}
        for attempt in range(attempts):
            data = await self.get(f"/jobs/{job_id}/vertices/{vertex_id}/backpressure")
            if data.get("status") != "deprecated" or attempt == attempts - 1:
                break
            await asyncio.sleep(delay)
        return data

    async def watermarks(self, job_id: str, vertex_id: str) -> list[dict[str, Any]]:
        return await self.get(f"/jobs/{job_id}/vertices/{vertex_id}/watermarks")

    async def job_metrics(self, job_id: str, names: list[str] | None = None) -> list[dict]:
        return await self.get(f"/jobs/{job_id}/metrics", get=_names(names))

    async def vertex_metrics(
        self, job_id: str, vertex_id: str, names: list[str] | None, agg: list[str] | None
    ) -> list[dict]:
        return await self.get(
            f"/jobs/{job_id}/vertices/{vertex_id}/subtasks/metrics",
            get=_names(names),
            agg=_names(agg) if names else None,
        )

    async def taskmanagers(self) -> dict[str, Any]:
        return await self.get("/taskmanagers")

    async def taskmanager(self, tm_id: str) -> dict[str, Any]:
        return await self.get(f"/taskmanagers/{_seg(tm_id)}")

    async def taskmanager_metrics(self, tm_id: str, names: list[str] | None = None) -> list[dict]:
        return await self.get(f"/taskmanagers/{_seg(tm_id)}/metrics", get=_names(names))

    async def jobmanager_metrics(self, names: list[str] | None = None) -> list[dict]:
        return await self.get("/jobmanager/metrics", get=_names(names))

    # Job control. Only used by the tools registered with --allow-write.

    async def cancel_job(self, job_id: str) -> None:
        await self.request("PATCH", f"/jobs/{job_id}", params={"mode": "cancel"})

    async def trigger_savepoint(self, job_id: str, target_directory: str | None) -> str:
        body: dict[str, Any] = {"cancel-job": False}
        if target_directory:
            body["target-directory"] = target_directory
        result = await self.request("POST", f"/jobs/{job_id}/savepoints", json=body)
        return result["request-id"]

    async def stop_with_savepoint(
        self, job_id: str, target_directory: str | None, drain: bool
    ) -> str:
        body: dict[str, Any] = {"drain": drain}
        if target_directory:
            body["targetDirectory"] = target_directory
        result = await self.request("POST", f"/jobs/{job_id}/stop", json=body)
        return result["request-id"]

    async def savepoint_status(self, job_id: str, trigger_id: str) -> dict[str, Any]:
        return await self.get(f"/jobs/{job_id}/savepoints/{_seg(trigger_id)}")


def _names(names: list[str] | None) -> str | None:
    return ",".join(names) if names else None


class SqlGatewayClient(_BaseClient):
    """The v1 SQL Gateway REST API, which every gateway version serves."""

    service = "Flink SQL Gateway"

    async def info(self) -> dict[str, Any]:
        return await self.get("/v1/info")

    async def open_session(self, name: str, properties: dict[str, str] | None = None) -> str:
        body: dict[str, Any] = {"sessionName": name, "properties": properties or {}}
        result = await self.request("POST", "/v1/sessions", json=body)
        return result["sessionHandle"]

    async def close_session(self, session: str) -> None:
        await self.request("DELETE", f"/v1/sessions/{_seg(session)}")

    async def heartbeat(self, session: str) -> None:
        await self.request("POST", f"/v1/sessions/{_seg(session)}/heartbeat")

    async def execute(self, session: str, statement: str) -> str:
        result = await self.request(
            "POST", f"/v1/sessions/{_seg(session)}/statements", json={"statement": statement}
        )
        return result["operationHandle"]

    async def operation_status(self, session: str, operation: str) -> str:
        result = await self.get(f"/v1/sessions/{_seg(session)}/operations/{_seg(operation)}/status")
        return result["status"]

    async def fetch(self, session: str, operation: str, token: int) -> dict[str, Any]:
        return await self.get(
            f"/v1/sessions/{_seg(session)}/operations/{_seg(operation)}/result/{token}",
            rowFormat="JSON",
        )

    async def close_operation(self, session: str, operation: str) -> None:
        await self.request(
            "DELETE", f"/v1/sessions/{_seg(session)}/operations/{_seg(operation)}/close"
        )
