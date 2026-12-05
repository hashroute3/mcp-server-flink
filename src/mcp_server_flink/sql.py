"""Running statements through the SQL Gateway with bounded results."""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

from .client import FlinkApiError, FlinkError, FlinkNotFound, SqlGatewayClient
from .config import Settings
from .sql_guard import CheckedStatement, check_statement, quote_identifier

MAX_CELL_CHARS = 2000
ROW_KINDS = {"INSERT": "+I", "UPDATE_BEFORE": "-U", "UPDATE_AFTER": "+U", "DELETE": "-D"}
SESSION_NAME = "mcp-server-flink"


class SqlError(FlinkError):
    """The statement failed in Flink."""


def _cell(value: Any) -> Any:
    if isinstance(value, str) and len(value) > MAX_CELL_CHARS:
        return value[:MAX_CELL_CHARS] + f"... [{len(value) - MAX_CELL_CHARS} more chars]"
    return value


def _type_name(logical: dict[str, Any] | None) -> str | None:
    if not logical:
        return None
    name = str(logical.get("type", ""))
    if logical.get("length") not in (None, 2147483647):
        name += f"({logical['length']})"
    elif logical.get("precision") is not None and name in ("DECIMAL", "TIMESTAMP"):
        name += f"({logical['precision']})"
    if logical.get("nullable") is False:
        name += " NOT NULL"
    return name


def _next_token(uri: str | None) -> int | None:
    if not uri:
        return None
    tail = uri.split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1]
    return int(tail) if tail.isdigit() else None


def _session_gone(exc: FlinkError) -> bool:
    text = str(exc).lower()
    return isinstance(exc, FlinkNotFound) or (
        isinstance(exc, FlinkApiError) and "session" in text and "not" in text
    )


class SqlRunner:
    """Owns one gateway session and runs statements in it.

    The session is opened on first use and opened again if the gateway has
    expired it. Each statement's operation is closed after its rows are read,
    which also cancels the Flink job behind a streaming query.
    """

    def __init__(self, gateway: SqlGatewayClient, settings: Settings) -> None:
        self.gateway = gateway
        self.settings = settings
        self._session: str | None = None
        self._lock = asyncio.Lock()

    async def _ensure_session(self) -> str:
        async with self._lock:
            if self._session is None:
                self._session = await self.gateway.open_session(SESSION_NAME)
            return self._session

    async def _submit(self, statement: str) -> tuple[str, str]:
        session = await self._ensure_session()
        try:
            return session, await self.gateway.execute(session, statement)
        except FlinkError as exc:
            if not _session_gone(exc):
                raise
        # The gateway expired the session (idle timeout or restart): retry once.
        async with self._lock:
            if self._session == session:
                self._session = None
        session = await self._ensure_session()
        return session, await self.gateway.execute(session, statement)

    async def close(self) -> None:
        if self._session is not None:
            with contextlib.suppress(FlinkError):
                await self.gateway.close_session(self._session)
            self._session = None

    def check(self, statement: str) -> CheckedStatement:
        return check_statement(statement, allow_write=self.settings.allow_write)

    async def run(
        self, statement: str, max_rows: int | None = None, timeout: float | None = None
    ) -> dict[str, Any]:
        """Check ``statement`` with the guard, run it, and return its rows."""
        checked = self.check(statement)
        result = await self.execute(checked.sql, max_rows=max_rows, timeout=timeout)
        return {"statement_type": checked.kind} | result

    async def execute(
        self, sql: str, max_rows: int | None = None, timeout: float | None = None
    ) -> dict[str, Any]:
        """Run ``sql`` without the guard. Only for statements built by this package."""
        limit = max(1, min(max_rows or self.settings.sql_default_rows, self.settings.sql_max_rows))
        budget = max(0.5, min(timeout or self.settings.sql_timeout, 600.0))
        deadline = time.monotonic() + budget

        session, operation = await self._submit(sql)
        columns: list[dict[str, Any]] = []
        rows: list[list[Any]] = []
        kinds: list[str] = []
        job_id: str | None = None
        result_kind: str | None = None
        is_query: bool | None = None
        truncated = timed_out = False
        token: int | None = 0
        delay = 0.05
        try:
            while token is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    break
                try:
                    page = await self.gateway.fetch(session, operation, token)
                except FlinkError as exc:
                    raise SqlError(f"statement failed: {_short(exc)}") from None
                rtype = page.get("resultType")
                job_id = page.get("jobID") or job_id
                result_kind = page.get("resultKind") or result_kind
                if page.get("isQueryResult") is not None:
                    is_query = page.get("isQueryResult")
                results = page.get("results") or {}
                if results.get("columns") and not columns:
                    columns = [
                        {"name": c.get("name"), "type": _type_name(c.get("logicalType"))}
                        for c in results["columns"]
                    ]
                data = results.get("data") or []
                for item in data:
                    if len(rows) >= limit:
                        truncated = True
                        break
                    rows.append([_cell(v) for v in item.get("fields") or []])
                    kinds.append(item.get("kind", "INSERT"))
                if truncated or rtype == "EOS":
                    break
                next_token = _next_token(page.get("nextResultUri"))
                if rtype == "NOT_READY" or not data:
                    # Wait before asking again; a streaming query can go a
                    # long time between rows.
                    await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic())))
                    delay = min(delay * 2, 0.5)
                else:
                    delay = 0.05
                if rtype != "NOT_READY":
                    token = next_token
        finally:
            with contextlib.suppress(FlinkError):
                await self.gateway.close_operation(session, operation)

        out: dict[str, Any] = {"columns": columns, "rows": rows, "row_count": len(rows)}
        if any(k != "INSERT" for k in kinds):
            out["row_kinds"] = [ROW_KINDS.get(k, k) for k in kinds]
        if truncated:
            out["truncated"] = True
            out["note"] = f"stopped after max_rows={limit} rows"
        if timed_out:
            out["timed_out"] = True
            out["note"] = (
                f"stopped after {budget:g}s with {len(rows)} rows; an unbounded (streaming) "
                "query only returns what arrived in that time"
            )
        if job_id:
            out["job_id"] = job_id
        if result_kind:
            out["result_kind"] = result_kind
        if is_query is not None:
            out["is_query"] = is_query
        return out

    async def first_column(self, sql: str) -> list[Any]:
        result = await self.execute(sql, max_rows=self.settings.sql_max_rows)
        return [r[0] for r in result["rows"] if r]


def _short(exc: FlinkError) -> str:
    return exc.detail


def qualified(*parts: str | None) -> str:
    return ".".join(quote_identifier(p) for p in parts if p)
