from __future__ import annotations

import dataclasses

import httpx
import pytest
import respx

from mcp_server_flink.client import FlinkTimeout, SqlGatewayClient
from mcp_server_flink.config import Settings
from mcp_server_flink.sql import SqlError, SqlRunner, qualified
from mcp_server_flink.sql_guard import SqlGuardError

from .gateway_fake import NOT_READY, FakeGateway, eos, payload
from .test_client import GATEWAY_PARSE_ERROR

pytestmark = pytest.mark.anyio


@pytest.fixture
def fake(gateway: respx.MockRouter) -> FakeGateway:
    return FakeGateway(gateway)


def runner(settings: Settings, **changes: object) -> SqlRunner:
    s = dataclasses.replace(settings, **changes)  # type: ignore[arg-type]
    assert s.sql_gateway_url
    return SqlRunner(SqlGatewayClient(s.sql_gateway_url, s), s)


async def test_bounded_query(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT 1"] = lambda t: [
        payload([[1, "a"], [2, "b"]], next_token=1, job_id="j" * 32),
        eos(),
    ][t]
    out = await runner(settings).run("SELECT 1;")
    assert out["statement_type"] == "SELECT"
    assert out["columns"] == [{"name": "id", "type": "BIGINT"}, {"name": "s", "type": "VARCHAR"}]
    assert out["rows"] == [[1, "a"], [2, "b"]]
    assert out["row_count"] == 2
    assert out["job_id"] == "j" * 32
    assert "truncated" not in out
    assert fake.statements == ["SELECT 1"]
    assert fake.closed_operations == ["op-1"]


async def test_not_ready_is_polled(fake: FakeGateway, settings: Settings) -> None:
    calls: list[int] = []

    def script(token: int) -> dict:
        calls.append(token)
        if len(calls) < 3:
            return NOT_READY
        return payload([[1, "a"]], next_token=None)

    fake.results["SELECT 1"] = script
    out = await runner(settings).run("SELECT 1")
    assert out["rows"] == [[1, "a"]]
    assert calls == [0, 0, 0]


async def test_max_rows_truncates(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT * FROM big"] = lambda t: payload(
        [[t * 10 + i, "x"] for i in range(10)], next_token=t + 1
    )
    out = await runner(settings).run("SELECT * FROM big", max_rows=25)
    assert out["row_count"] == 25
    assert out["truncated"] is True
    assert "max_rows=25" in out["note"]
    assert fake.closed_operations == ["op-1"]


async def test_max_rows_is_capped_by_settings(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT * FROM big"] = lambda t: payload(
        [[i, "x"] for i in range(50)], next_token=t + 1
    )
    out = await runner(settings, sql_max_rows=7).run("SELECT * FROM big", max_rows=500)
    assert out["row_count"] == 7


async def test_streaming_query_times_out(fake: FakeGateway, settings: Settings) -> None:
    def script(token: int) -> dict:
        rows = [[token, "x"]] if token < 3 else []
        return payload(rows, next_token=token + 1)

    fake.results["SELECT * FROM stream"] = script
    out = await runner(settings).run("SELECT * FROM stream", max_rows=100, timeout=0.6)
    assert out["timed_out"] is True
    assert out["row_count"] == 3
    assert "streaming" in out["note"]
    assert fake.closed_operations == ["op-1"]


async def test_changelog_row_kinds(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT k, COUNT(*) FROM t GROUP BY k"] = [
        {
            "resultType": "PAYLOAD",
            "results": {
                "columns": [],
                "data": [
                    {"kind": "INSERT", "fields": ["a", 1]},
                    {"kind": "UPDATE_BEFORE", "fields": ["a", 1]},
                    {"kind": "UPDATE_AFTER", "fields": ["a", 2]},
                    {"kind": "DELETE", "fields": ["a", 2]},
                ],
            },
            "nextResultUri": "/v1/sessions/S/operations/O/result/1",
        },
        eos(),
    ]
    out = await runner(settings).run("SELECT k, COUNT(*) FROM t GROUP BY k")
    assert out["row_kinds"] == ["+I", "-U", "+U", "-D"]


async def test_long_values_are_cut(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT s FROM t"] = [payload([[1, "x" * 5000]], next_token=None)]
    out = await runner(settings).run("SELECT s FROM t")
    cell = out["rows"][0][1]
    assert len(cell) < 2100
    assert cell.endswith("[3000 more chars]")


async def test_statement_error(fake: FakeGateway, settings: Settings) -> None:
    fake.results["SELECT nope"] = [httpx.Response(500, json={"errors": [GATEWAY_PARSE_ERROR]})]
    with pytest.raises(SqlError) as err:
        await runner(settings).run("SELECT nope")
    message = str(err.value)
    assert message.startswith("statement failed: SqlParserException: SQL parse failed.")
    assert "/v1/sessions" not in message
    assert fake.closed_operations == ["op-1"]


async def test_guard_runs_before_the_gateway(fake: FakeGateway, settings: Settings) -> None:
    with pytest.raises(SqlGuardError):
        await runner(settings).run("DROP TABLE t")
    assert fake.statements == []
    assert fake.sessions_opened == 0


async def test_allow_write_passes_writes(fake: FakeGateway, settings: Settings) -> None:
    fake.results["INSERT INTO t SELECT 1"] = [
        payload([["abc"]], next_token=None, job_id="a" * 32, query=False)
    ]
    out = await runner(settings, allow_write=True).run("INSERT INTO t SELECT 1")
    assert out["statement_type"] == "INSERT"
    assert out["job_id"] == "a" * 32
    assert out["is_query"] is False


async def test_session_is_reused(fake: FakeGateway, settings: Settings) -> None:
    r = runner(settings)
    await r.run("SELECT 1")
    await r.run("SELECT 2")
    assert fake.sessions_opened == 1


async def test_expired_session_is_reopened(fake: FakeGateway, settings: Settings) -> None:
    r = runner(settings)
    await r.run("SELECT 1")
    fake.expire_next_execute = True
    await r.run("SELECT 2")
    assert fake.sessions_opened == 2
    assert fake.statements == ["SELECT 1", "SELECT 2"]


async def test_close_closes_the_session(
    fake: FakeGateway, gateway: respx.MockRouter, settings: Settings
) -> None:
    r = runner(settings)
    await r.run("SELECT 1")
    await r.close()
    assert gateway.calls.last.request.method == "DELETE"
    assert gateway.calls.last.request.url.path == "/v1/sessions/session-1"
    await r.close()  # idempotent


async def test_gateway_timeout(gateway: respx.MockRouter, settings: Settings) -> None:
    gateway.post("/v1/sessions").mock(side_effect=httpx.ConnectTimeout("slow"))
    with pytest.raises(FlinkTimeout):
        await runner(settings).run("SELECT 1")


async def test_close_errors_are_ignored(fake: FakeGateway, settings: Settings) -> None:
    fake.router.delete(url__regex=r"/close$").respond(500, json={"errors": ["gone"]})
    fake.results["SELECT 1"] = [payload([[1, "a"]], next_token=None)]
    out = await runner(settings).run("SELECT 1")
    assert out["row_count"] == 1


def test_qualified() -> None:
    assert qualified("c", None, "t") == "`c`.`t`"
    assert qualified("my`cat", "db", "t") == "`my``cat`.`db`.`t`"
