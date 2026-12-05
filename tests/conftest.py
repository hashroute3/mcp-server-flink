from __future__ import annotations

import copy
import json
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest
import respx
from mcp import Client

from mcp_server_flink.config import Settings
from mcp_server_flink.server import build_server

FIXTURES = Path(__file__).parent / "fixtures"


# Async tests use the anyio plugin (``pytestmark = pytest.mark.anyio``), which
# keeps an async fixture's setup and teardown in one task, as the MCP client's
# cancel scopes require.
@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


REST = "http://flink.test:8081"
GATEWAY = "http://gateway.test:8083"

RUNNING_JOB = "45a6ae070b1afa4a854900a90f2e2f39"
FAILED_JOB = "f3294d73321fb06d4de2fcc1182582d4"
SOURCE_VERTEX = "cbc357ccb763df2852fee8c4fc7d55f2"
SINK_VERTEX = "8d96fc510e75de3baf03ef7367db7d42"
MISSING_JOB = "0" * 32


def load(name: str) -> Any:
    """A response captured from a Flink 1.20 cluster (see tests/fixtures)."""
    return copy.deepcopy(json.loads((FIXTURES / f"{name}.json").read_text()))


def not_found(message: str = "Job not found") -> dict[str, Any]:
    return {
        "errors": [
            f"org.apache.flink.runtime.rest.NotFoundException: {message}\n\tat a.b.C.d(C.java:1)\n"
            "Caused by: org.apache.flink.runtime.messages.FlinkJobNotFoundException: "
            "Could not find Flink job\n\tat x.y.Z.w(Z.java:2)\n"
        ]
    }


@pytest.fixture
def settings() -> Settings:
    return Settings(rest_url=REST, sql_gateway_url=GATEWAY, timeout=5)


@pytest.fixture
def rest() -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=REST, assert_all_called=False) as router:
        yield router


@pytest.fixture
def gateway() -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=GATEWAY, assert_all_called=False) as router:
        yield router


class Session:
    """A connected in-memory MCP client."""

    def __init__(self, client: Client) -> None:
        self.client = client

    async def call(self, name: str, args: dict[str, Any] | None = None) -> Any:
        result = await self.client.call_tool(name, args or {})
        if result.is_error:
            raise ToolFailed(result.content[0].text)  # type: ignore[union-attr]
        if result.structured_content is not None:
            return result.structured_content
        return json.loads(result.content[0].text)  # type: ignore[union-attr]

    async def tools(self) -> dict[str, Any]:
        return {t.name: t for t in (await self.client.list_tools()).tools}


class ToolFailed(Exception):
    pass


@pytest.fixture
async def mcp(settings: Settings) -> AsyncIterator[Session]:
    async with Client(build_server(settings)) as client:
        yield Session(client)


def connect(settings: Settings) -> Client:
    return Client(build_server(settings))
