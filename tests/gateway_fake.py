"""A scripted SQL Gateway for unit tests, built on respx routes."""

from __future__ import annotations

import itertools
import json
import re
from typing import Any

import httpx
import respx

COLUMNS = [
    {"name": "id", "logicalType": {"type": "BIGINT", "nullable": True}, "comment": None},
    {
        "name": "s",
        "logicalType": {"type": "VARCHAR", "nullable": True, "length": 2147483647},
        "comment": None,
    },
]


def payload(
    rows: list[list[Any]],
    *,
    next_token: int | None,
    kind: str = "INSERT",
    columns: list[dict[str, Any]] | None = None,
    job_id: str | None = None,
    query: bool = True,
) -> dict[str, Any]:
    page: dict[str, Any] = {
        "resultType": "PAYLOAD",
        "isQueryResult": query,
        "resultKind": "SUCCESS_WITH_CONTENT",
        "results": {
            "columns": COLUMNS if columns is None else columns,
            "rowFormat": "JSON",
            "data": [{"kind": kind, "fields": r} for r in rows],
        },
    }
    if job_id:
        page["jobID"] = job_id
    if next_token is not None:
        page["nextResultUri"] = f"/v1/sessions/S/operations/O/result/{next_token}?rowFormat=JSON"
    return page


NOT_READY = {"resultType": "NOT_READY", "nextResultUri": "/v1/sessions/S/operations/O/result/0"}


def eos(columns: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {
        "resultType": "EOS",
        "isQueryResult": True,
        "resultKind": "SUCCESS_WITH_CONTENT",
        "results": {"columns": COLUMNS if columns is None else columns, "data": []},
    }


class FakeGateway:
    """Answers statements with scripted result pages.

    ``results`` maps a statement (exact text) to a list of pages; page ``n`` is
    returned for token ``n``. A page may be an httpx.Response for errors. A
    page list may also be a callable taking the token.
    """

    def __init__(self, router: respx.MockRouter) -> None:
        self.router = router
        self.results: dict[str, Any] = {}
        self.statements: list[str] = []
        self.closed_operations: list[str] = []
        self.sessions_opened = 0
        self.expire_next_execute = False
        self._ops: dict[str, str] = {}
        self._counter = itertools.count(1)
        router.post("/v1/sessions").mock(side_effect=self._open)
        router.post(url__regex=r"/v1/sessions/[^/]+/statements$").mock(side_effect=self._execute)
        router.get(url__regex=r"/v1/sessions/[^/]+/operations/[^/]+/result/\d+").mock(
            side_effect=self._fetch
        )
        router.delete(url__regex=r"/v1/sessions/[^/]+/operations/[^/]+/close$").mock(
            side_effect=self._close
        )
        router.delete(url__regex=r"/v1/sessions/[^/]+$").respond(200, json={"status": "CLOSED"})

    def _open(self, request: httpx.Request) -> httpx.Response:
        self.sessions_opened += 1
        return httpx.Response(200, json={"sessionHandle": f"session-{self.sessions_opened}"})

    def _execute(self, request: httpx.Request) -> httpx.Response:
        if self.expire_next_execute:
            self.expire_next_execute = False
            return httpx.Response(
                404,
                json={"errors": ["SqlGatewayException: Session 'x' does not exist."]},
            )
        statement = json.loads(request.content)["statement"]
        self.statements.append(statement)
        op = f"op-{next(self._counter)}"
        self._ops[op] = statement
        return httpx.Response(200, json={"operationHandle": op})

    def _fetch(self, request: httpx.Request) -> httpx.Response:
        m = re.search(r"/operations/([^/]+)/result/(\d+)", request.url.path)
        assert m
        op, token = m.group(1), int(m.group(2))
        script = self.results.get(self._ops[op])
        if script is None:
            return httpx.Response(200, json=eos())
        page = script(token) if callable(script) else script[min(token, len(script) - 1)]
        if isinstance(page, httpx.Response):
            return page
        return httpx.Response(200, json=page)

    def _close(self, request: httpx.Request) -> httpx.Response:
        m = re.search(r"/operations/([^/]+)/close", request.url.path)
        assert m
        self.closed_operations.append(m.group(1))
        return httpx.Response(200, json={"status": "CLOSED"})


def single_column(name: str, values: list[Any]) -> list[dict[str, Any]]:
    cols = [{"name": name, "logicalType": {"type": "VARCHAR", "nullable": True}}]
    return [payload([[v] for v in values], next_token=1, columns=cols, query=False), eos(cols)]
