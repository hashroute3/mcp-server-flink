"""Run the server as a real stdio subprocess and talk to it with the MCP client SDK.

The first tests need no cluster: they point the server at an unused port and
only call tools that fail before (or because of) the network. The live test
runs when FLINK_REST_URL and FLINK_SQL_GATEWAY_URL are set.
"""

from __future__ import annotations

import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from mcp import Client, StdioServerParameters

from mcp_server_flink.server import READ_TOOLS, SQL_TOOLS, WRITE_TOOLS

pytestmark = pytest.mark.anyio

UNUSED = "http://127.0.0.1:9"  # the discard port; nothing listens there


@asynccontextmanager
async def stdio_server(*args: str, **env: str) -> AsyncIterator[Client]:
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_server_flink", *args],
        env={"PATH": os.environ.get("PATH", ""), **env},
    )
    async with Client(params) as client:
        yield client


async def test_stdio_lists_tools() -> None:
    async with stdio_server(FLINK_REST_URL=UNUSED, FLINK_SQL_GATEWAY_URL=UNUSED) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}
    assert set(tools) == set(READ_TOOLS) | set(SQL_TOOLS)
    assert all(t.annotations and t.annotations.read_only_hint for t in tools.values())


async def test_stdio_allow_write_flag() -> None:
    async with stdio_server("--allow-write", FLINK_REST_URL=UNUSED) as client:
        names = {t.name for t in (await client.list_tools()).tools}
    assert set(WRITE_TOOLS) <= names
    assert not set(SQL_TOOLS) & names  # no gateway configured


async def test_stdio_errors_are_tool_errors() -> None:
    async with stdio_server(FLINK_REST_URL=UNUSED, FLINK_SQL_GATEWAY_URL=UNUSED) as client:
        rejected = await client.call_tool("run_sql", {"statement": "DROP TABLE t"})
        assert rejected.is_error
        assert "rejected by the SQL guard" in rejected.content[0].text  # type: ignore[union-attr]
        down = await client.call_tool("list_jobs", {})
        assert down.is_error
        assert "cannot reach Flink REST API" in down.content[0].text  # type: ignore[union-attr]


@pytest.mark.live
@pytest.mark.skipif(
    not (os.environ.get("FLINK_REST_URL") and os.environ.get("FLINK_SQL_GATEWAY_URL")),
    reason="set FLINK_REST_URL and FLINK_SQL_GATEWAY_URL to run the live tests",
)
async def test_stdio_live() -> None:
    env = {
        "FLINK_REST_URL": os.environ["FLINK_REST_URL"],
        "FLINK_SQL_GATEWAY_URL": os.environ["FLINK_SQL_GATEWAY_URL"],
    }
    async with stdio_server(**env) as client:
        overview = await client.call_tool("cluster_overview", {})
        assert not overview.is_error
        assert overview.structured_content
        assert overview.structured_content["taskmanagers"] >= 1
        jobs = await client.call_tool("list_jobs", {"limit": 5})
        assert not jobs.is_error
        sql = await client.call_tool("run_sql", {"statement": "SELECT 1 + 1"})
        assert not sql.is_error
        assert sql.structured_content and sql.structured_content["rows"] == [[2]]
        catalogs = await client.call_tool("list_catalogs", {})
        assert catalogs.structured_content
        assert "default_catalog" in catalogs.structured_content["catalogs"]
