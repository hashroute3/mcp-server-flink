"""Every tool, called through an in-memory MCP client against mocked Flink APIs."""

from __future__ import annotations

import dataclasses

import httpx
import pytest
import respx

from mcp_server_flink.config import Settings
from mcp_server_flink.server import READ_TOOLS, SQL_TOOLS, WRITE_TOOLS

from .conftest import (
    FAILED_JOB,
    MISSING_JOB,
    RUNNING_JOB,
    SINK_VERTEX,
    SOURCE_VERTEX,
    Session,
    ToolFailed,
    connect,
    load,
    not_found,
)
from .gateway_fake import FakeGateway, eos, payload, single_column

pytestmark = pytest.mark.anyio

TM_ID = "172.26.0.4:46069-21a328"


# -- registration and annotations ---------------------------------------------


async def test_read_only_registration(mcp: Session) -> None:
    tools = await mcp.tools()
    assert set(tools) == set(READ_TOOLS) | set(SQL_TOOLS)
    for tool in tools.values():
        ann = tool.annotations
        assert ann is not None
        assert ann.read_only_hint is True, tool.name
        assert ann.destructive_hint is False, tool.name
        assert tool.description


async def test_no_gateway_means_no_sql_tools(settings: Settings) -> None:
    async with connect(dataclasses.replace(settings, sql_gateway_url=None)) as client:
        names = {t.name for t in (await client.list_tools()).tools}
    assert names == set(READ_TOOLS)


async def test_write_registration(settings: Settings) -> None:
    async with connect(dataclasses.replace(settings, allow_write=True)) as client:
        tools = {t.name: t for t in (await client.list_tools()).tools}
    assert set(tools) == set(READ_TOOLS) | set(SQL_TOOLS) | set(WRITE_TOOLS)
    run_sql = tools["run_sql"].annotations
    assert run_sql is not None
    assert run_sql.read_only_hint is False
    assert run_sql.destructive_hint is True
    cancel = tools["cancel_job"].annotations
    assert cancel is not None
    assert (cancel.read_only_hint, cancel.destructive_hint, cancel.idempotent_hint) == (
        False,
        True,
        True,
    )
    stop = tools["stop_job_with_savepoint"].annotations
    assert stop is not None and stop.destructive_hint is True and stop.idempotent_hint is False
    savepoint = tools["trigger_savepoint"].annotations
    assert savepoint is not None
    assert savepoint.read_only_hint is False and savepoint.destructive_hint is False
    assert "--allow-write" in (tools["run_sql"].description or "")


async def test_read_only_run_sql_describes_the_guard(mcp: Session) -> None:
    desc = (await mcp.tools())["run_sql"].description or ""
    assert "Read-only" in desc


# -- cluster --------------------------------------------------------------------


async def test_cluster_overview(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/overview").respond(json=load("overview"))
    rest.get("/config").respond(json=load("config"))
    out = await mcp.call("cluster_overview")
    assert out["flink_version"] == "1.20.5"
    assert out["taskmanagers"] == 1
    assert out["slots_total"] == 4
    assert set(out["jobs"]) == {"running", "finished", "cancelled", "failed"}


async def test_get_jobmanager_config(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/jobmanager/config").respond(json=load("jobmanager_config"))
    out = await mcp.call("get_jobmanager_config", {"filter": "restart"})
    assert out["config"]["restart-strategy.type"] == "fixed-delay"
    assert all("restart" in k for k in out["config"])
    paged = await mcp.call("get_jobmanager_config", {"limit": 5})
    assert paged["returned"] == 5
    assert paged["next_offset"] == 5
    assert list(paged["config"]) == sorted(paged["config"])


# -- jobs -----------------------------------------------------------------------


async def test_list_jobs(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/jobs/overview").respond(json=load("jobs_overview"))
    out = await mcp.call("list_jobs")
    starts = [j["start_time"] for j in out["jobs"]]
    assert starts == sorted(starts, reverse=True)
    assert out["total"] == len(out["jobs"])
    failed = await mcp.call("list_jobs", {"state": "failed"})
    assert [j["job_id"] for j in failed["jobs"]] == [FAILED_JOB]
    named = await mcp.call("list_jobs", {"name_contains": "BAD_SNK"})
    assert [j["job_id"] for j in named["jobs"]] == [FAILED_JOB]
    page = await mcp.call("list_jobs", {"limit": 1, "offset": 1})
    assert page["returned"] == 1 and page["offset"] == 1


async def test_list_jobs_limit_is_validated(rest: respx.MockRouter, mcp: Session) -> None:
    with pytest.raises(ToolFailed):
        await mcp.call("list_jobs", {"limit": 0})


async def test_get_job(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}").respond(json=load("job_running"))
    rest.get(f"/jobs/{RUNNING_JOB}/config").respond(json=load("job_config"))
    out = await mcp.call("get_job", {"job_id": RUNNING_JOB.upper()})
    assert out["job_id"] == RUNNING_JOB
    assert out["state"] == "RUNNING"
    assert [v["vertex_id"] for v in out["vertices"]] == [SOURCE_VERTEX, SINK_VERTEX]
    assert "execution_config" not in out
    with_config = await mcp.call("get_job", {"job_id": RUNNING_JOB, "include_config": True})
    assert "restart_strategy" in with_config["execution_config"]


async def test_get_job_not_found(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{MISSING_JOB}").respond(404, json=not_found())
    with pytest.raises(ToolFailed, match=r"not found.*Could not find Flink job"):
        await mcp.call("get_job", {"job_id": MISSING_JOB})


@pytest.mark.parametrize("bad", ["abc", "../../jobmanager/config", "g" * 32, ""])
async def test_invalid_job_id_never_reaches_flink(
    rest: respx.MockRouter, mcp: Session, bad: str
) -> None:
    route = rest.route().respond(200, json={})
    with pytest.raises(ToolFailed, match="invalid job ID"):
        await mcp.call("get_job", {"job_id": bad})
    assert not route.called


async def test_get_job_exceptions(rest: respx.MockRouter, mcp: Session) -> None:
    route = rest.get(f"/jobs/{FAILED_JOB}/exceptions").respond(json=load("exceptions_failed"))
    out = await mcp.call("get_job_exceptions", {"job_id": FAILED_JOB, "limit": 1})
    assert out["latest"]["root_cause"].startswith("NumberFormatException")
    assert len(out["history"]) == 1
    assert out["history_total"] == 3
    assert route.calls.last.request.url.params["maxExceptions"] == "10"


async def test_get_checkpoints(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints/config").respond(json=load("checkpoint_config"))
    out = await mcp.call("get_checkpoints", {"job_id": RUNNING_JOB, "history_limit": 3})
    assert out["latest_completed"]["status"] == "COMPLETED"
    assert len(out["recent"]) == 3
    assert out["config"]["interval_ms"] == 2000


async def test_get_checkpoints_when_disabled(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints/config").respond(404, json=not_found("none"))
    out = await mcp.call("get_checkpoints", {"job_id": RUNNING_JOB})
    assert out["config"] == {"enabled": False}


async def test_get_backpressure(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}").respond(json=load("job_running"))
    rest.route(path__regex=r"/backpressure$").respond(json=load("backpressure"))
    out = await mcp.call("get_backpressure", {"job_id": RUNNING_JOB})
    assert [v["level"] for v in out["vertices"]] == ["ok", "ok"]
    one = await mcp.call("get_backpressure", {"job_id": RUNNING_JOB, "vertex_id": SINK_VERTEX})
    assert [v["vertex_id"] for v in one["vertices"]] == [SINK_VERTEX]
    with pytest.raises(ToolFailed, match="has no vertex"):
        await mcp.call("get_backpressure", {"job_id": RUNNING_JOB, "vertex_id": "a" * 32})
    with pytest.raises(ToolFailed, match="invalid vertex ID"):
        await mcp.call("get_backpressure", {"job_id": RUNNING_JOB, "vertex_id": "x"})


async def test_get_job_metrics_listing_and_values(rest: respx.MockRouter, mcp: Session) -> None:
    def job_metrics(request: httpx.Request) -> httpx.Response:
        if "get" in request.url.params:
            return httpx.Response(
                200,
                json=[{"id": "numRestarts", "value": "0"}, {"id": "uptime", "value": "1234"}],
            )
        return httpx.Response(200, json=[{"id": "numRestarts"}, {"id": "uptime"}, {"id": "x"}])

    rest.get(f"/jobs/{RUNNING_JOB}/metrics").mock(side_effect=job_metrics)
    listing = await mcp.call("get_job_metrics", {"job_id": RUNNING_JOB, "filter": "UP"})
    assert listing["available_metrics"] == ["uptime"]
    values = await mcp.call(
        "get_job_metrics", {"job_id": RUNNING_JOB, "metrics": ["numRestarts", "uptime"]}
    )
    assert values["metrics"] == {"numRestarts": 0, "uptime": 1234}


async def test_get_vertex_metrics_aggregated(rest: respx.MockRouter, mcp: Session) -> None:
    route = rest.get(f"/jobs/{RUNNING_JOB}/vertices/{SINK_VERTEX}/subtasks/metrics").respond(
        json=[{"id": "numRecordsInPerSecond", "max": 100.0, "avg": "NaN"}]
    )
    out = await mcp.call(
        "get_job_metrics",
        {
            "job_id": RUNNING_JOB,
            "vertex_id": SINK_VERTEX,
            "metrics": ["numRecordsInPerSecond", "missing"],
            "aggregation": ["max", "avg"],
        },
    )
    assert out["metrics"] == {"numRecordsInPerSecond": {"max": 100.0, "avg": None}}
    assert out["not_found"] == ["missing"]
    params = route.calls.last.request.url.params
    assert params["agg"] == "max,avg"
    assert params["get"] == "numRecordsInPerSecond,missing"


async def test_metric_names_are_validated(rest: respx.MockRouter, mcp: Session) -> None:
    with pytest.raises(ToolFailed, match="invalid metric name"):
        await mcp.call("get_job_metrics", {"job_id": RUNNING_JOB, "metrics": ["a,b"]})
    with pytest.raises(ToolFailed):
        await mcp.call("get_job_metrics", {"job_id": RUNNING_JOB, "metrics": ["m"] * 51})


async def test_get_watermarks(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}").respond(json=load("job_running"))
    rest.get(f"/jobs/{RUNNING_JOB}/vertices/{SOURCE_VERTEX}/watermarks").respond(json=[])
    rest.get(f"/jobs/{RUNNING_JOB}/vertices/{SINK_VERTEX}/watermarks").respond(
        json=load("watermarks")
    )
    out = await mcp.call("get_watermarks", {"job_id": RUNNING_JOB})
    source, sink = out["vertices"]
    assert source["subtasks_reporting"] == 0
    assert sink["subtasks_reporting"] == 1
    assert sink["min_watermark"]


async def test_diagnose_job_failed(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{FAILED_JOB}").respond(json=load("job_failed"))
    rest.get(f"/jobs/{FAILED_JOB}/exceptions").respond(json=load("exceptions_failed"))
    rest.get(f"/jobs/{FAILED_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{FAILED_JOB}/checkpoints/config").respond(json=load("checkpoint_config"))
    rest.get(f"/jobs/{FAILED_JOB}/metrics").respond(json=[])
    out = await mcp.call("diagnose_job", {"job_id": FAILED_JOB})
    assert out["status"] == "critical"
    assert "NumberFormatException" in out["summary"]


async def test_diagnose_job_not_found(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get(f"/jobs/{MISSING_JOB}").respond(404, json=not_found())
    with pytest.raises(ToolFailed, match="not found"):
        await mcp.call("diagnose_job", {"job_id": MISSING_JOB})


async def test_unreachable_cluster(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/jobs/overview").mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(ToolFailed, match="cannot reach Flink REST API"):
        await mcp.call("list_jobs")


async def test_rest_timeout(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/jobs/overview").mock(side_effect=httpx.ReadTimeout("slow"))
    with pytest.raises(ToolFailed, match="did not answer"):
        await mcp.call("list_jobs")


# -- task managers ----------------------------------------------------------------


async def test_list_taskmanagers(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/taskmanagers").respond(json=load("taskmanagers"))
    out = await mcp.call("list_taskmanagers")
    assert out["total"] == 1
    tm = out["taskmanagers"][0]
    assert tm["taskmanager_id"] == TM_ID
    assert tm["slots"] == 4


async def test_get_taskmanager(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/taskmanagers/172.26.0.4%3A46069-21a328").respond(json=load("taskmanager"))
    out = await mcp.call("get_taskmanager", {"taskmanager_id": TM_ID})
    assert out["taskmanager_id"] == TM_ID
    assert "memory_configuration" in out
    assert "heapUsed" in out["metrics"]


async def test_get_taskmanager_not_found(rest: respx.MockRouter, mcp: Session) -> None:
    rest.get("/taskmanagers/nope").respond(404, json={"errors": ["TaskManager not found"]})
    with pytest.raises(ToolFailed, match="TaskManager not found"):
        await mcp.call("get_taskmanager", {"taskmanager_id": "nope"})
    with pytest.raises(ToolFailed, match="empty"):
        await mcp.call("get_taskmanager", {"taskmanager_id": " "})


async def test_get_taskmanager_metrics(rest: respx.MockRouter, mcp: Session) -> None:
    def metrics(request: httpx.Request) -> httpx.Response:
        if "get" in request.url.params:
            return httpx.Response(200, json=[{"id": "Status.JVM.CPU.Load", "value": "0.25"}])
        return httpx.Response(200, json=[{"id": "Status.JVM.CPU.Load"}, {"id": "Other"}])

    rest.get("/taskmanagers/172.26.0.4%3A46069-21a328/metrics").mock(side_effect=metrics)
    listing = await mcp.call("get_taskmanager_metrics", {"taskmanager_id": TM_ID})
    assert listing["available_metrics"] == ["Other", "Status.JVM.CPU.Load"]
    out = await mcp.call(
        "get_taskmanager_metrics", {"taskmanager_id": TM_ID, "metrics": ["Status.JVM.CPU.Load"]}
    )
    assert out["metrics"] == {"Status.JVM.CPU.Load": 0.25}


# -- SQL --------------------------------------------------------------------------


@pytest.fixture
def fake(gateway: respx.MockRouter) -> FakeGateway:
    return FakeGateway(gateway)


async def test_run_sql(fake: FakeGateway, mcp: Session) -> None:
    fake.results["SELECT id, s FROM t"] = [payload([[1, "a"]], next_token=1), eos()]
    out = await mcp.call("run_sql", {"statement": "SELECT id, s FROM t;"})
    assert out["rows"] == [[1, "a"]]
    assert out["statement_type"] == "SELECT"


async def test_run_sql_guard_rejection(fake: FakeGateway, mcp: Session) -> None:
    with pytest.raises(ToolFailed, match="rejected by the SQL guard: INSERT"):
        await mcp.call("run_sql", {"statement": "INSERT INTO t SELECT 1"})
    with pytest.raises(ToolFailed, match="2 statements"):
        await mcp.call("run_sql", {"statement": "SELECT 1; DROP TABLE t"})
    assert fake.statements == []


async def test_run_sql_bounds_are_validated(fake: FakeGateway, mcp: Session) -> None:
    with pytest.raises(ToolFailed):
        await mcp.call("run_sql", {"statement": "SELECT 1", "max_rows": 100_000})
    with pytest.raises(ToolFailed):
        await mcp.call("run_sql", {"statement": "SELECT 1", "timeout_seconds": 0})


async def test_run_sql_gateway_error(fake: FakeGateway, mcp: Session) -> None:
    fake.results["SELECT x FROM missing"] = [
        httpx.Response(
            500,
            json={
                "errors": [
                    "Internal server error.",
                    "org.apache.flink.table.api.ValidationException: "
                    "Object 'missing' not found within 'default_catalog.default_database'",
                ]
            },
        )
    ]
    with pytest.raises(ToolFailed, match="ValidationException: Object 'missing' not found"):
        await mcp.call("run_sql", {"statement": "SELECT x FROM missing"})


async def test_run_sql_write_mode(fake: FakeGateway, settings: Settings) -> None:
    fake.results["CREATE TABLE t (x INT)"] = [
        {"resultType": "EOS", "resultKind": "SUCCESS", "results": {"columns": [], "data": []}}
    ]
    async with connect(dataclasses.replace(settings, allow_write=True)) as client:
        result = await client.call_tool("run_sql", {"statement": "CREATE TABLE t (x INT)"})
    assert not result.is_error
    assert result.structured_content is not None
    assert result.structured_content["result_kind"] == "SUCCESS"


async def test_list_catalogs(fake: FakeGateway, mcp: Session) -> None:
    fake.results["SHOW CATALOGS"] = single_column("catalog name", ["default_catalog", "hive"])
    fake.results["SHOW CURRENT CATALOG"] = single_column("current", ["default_catalog"])
    out = await mcp.call("list_catalogs")
    assert out == {"catalogs": ["default_catalog", "hive"], "current_catalog": "default_catalog"}


async def test_list_databases(fake: FakeGateway, mcp: Session) -> None:
    fake.results["SHOW DATABASES"] = single_column("database name", ["default_database"])
    fake.results["SHOW DATABASES FROM `hi``ve`"] = single_column("database name", ["a"])
    assert (await mcp.call("list_databases"))["databases"] == ["default_database"]
    assert (await mcp.call("list_databases", {"catalog": "hi`ve"}))["databases"] == ["a"]


async def test_list_tables(fake: FakeGateway, mcp: Session) -> None:
    fake.results["SHOW TABLES FROM `c`.`d`"] = single_column("table name", ["orders"])
    fake.results["SHOW VIEWS FROM `c`.`d`"] = single_column("view name", ["v"])
    fake.results["SHOW TABLES"] = single_column("table name", ["t1"])
    out = await mcp.call("list_tables", {"catalog": "c", "database": "d"})
    assert out["tables"] == ["orders"] and out["views"] == ["v"]
    plain = await mcp.call("list_tables", {"include_views": False})
    assert plain["tables"] == ["t1"] and "views" not in plain
    fake.results["SHOW VIEWS FROM `x`.`y`"] = [httpx.Response(500, json={"errors": ["no"]})]
    fake.results["SHOW TABLES FROM `x`.`y`"] = single_column("table name", ["a"])
    old = await mcp.call("list_tables", {"catalog": "x", "database": "y"})
    assert "views" not in old and "views_note" in old
    with pytest.raises(ToolFailed, match="database together with catalog"):
        await mcp.call("list_tables", {"catalog": "c"})


async def test_describe_table(fake: FakeGateway, mcp: Session) -> None:
    cols = [
        {"name": n, "logicalType": {"type": "VARCHAR"}}
        for n in ("name", "type", "null", "key", "extras", "watermark")
    ]
    fake.results["DESCRIBE `default_catalog`.`default_database`.`src`"] = [
        payload(
            [
                ["id", "BIGINT", True, None, None, None],
                [
                    "ts",
                    "TIMESTAMP(3) *ROWTIME*",
                    False,
                    None,
                    "AS NOW()",
                    "`ts` - INTERVAL '1' SECOND",
                ],
            ],
            next_token=1,
            columns=cols,
        ),
        eos(cols),
    ]
    out = await mcp.call(
        "describe_table",
        {"table": "src", "catalog": "default_catalog", "database": "default_database"},
    )
    assert out["columns"][0] == {
        "name": "id",
        "type": "BIGINT",
        "null": True,
        "key": None,
        "extras": None,
        "watermark": None,
    }
    assert out["columns"][1]["watermark"].startswith("`ts`")


async def test_describe_table_name_is_quoted(fake: FakeGateway, mcp: Session) -> None:
    await mcp.call("describe_table", {"table": "x`; DROP TABLE t; --"})
    assert fake.statements == ["DESCRIBE `x``; DROP TABLE t; --`"]


# -- job control --------------------------------------------------------------------


@pytest.fixture
async def writer(settings: Settings):  # type: ignore[no-untyped-def]
    async with connect(dataclasses.replace(settings, allow_write=True)) as client:
        yield Session(client)


async def test_cancel_job(rest: respx.MockRouter, writer: Session) -> None:
    route = rest.patch(f"/jobs/{RUNNING_JOB}").respond(202, json={})
    out = await writer.call("cancel_job", {"job_id": RUNNING_JOB})
    assert out == {"job_id": RUNNING_JOB, "requested": "cancel"}
    assert route.calls.last.request.url.params["mode"] == "cancel"


async def test_cancel_unknown_job(rest: respx.MockRouter, writer: Session) -> None:
    rest.patch(f"/jobs/{MISSING_JOB}").respond(404, json=not_found())
    with pytest.raises(ToolFailed, match="not found"):
        await writer.call("cancel_job", {"job_id": MISSING_JOB})


async def test_trigger_savepoint(rest: respx.MockRouter, writer: Session) -> None:
    trigger = rest.post(f"/jobs/{RUNNING_JOB}/savepoints").respond(202, json={"request-id": "t1"})
    statuses = iter(
        [
            {"status": {"id": "IN_PROGRESS"}},
            {"status": {"id": "COMPLETED"}, "operation": {"location": "file:/savepoints/sp-1"}},
        ]
    )
    rest.get(f"/jobs/{RUNNING_JOB}/savepoints/t1").mock(
        side_effect=lambda _: httpx.Response(200, json=next(statuses))
    )
    out = await writer.call(
        "trigger_savepoint", {"job_id": RUNNING_JOB, "target_directory": "file:///sp"}
    )
    assert out == {
        "job_id": RUNNING_JOB,
        "status": "COMPLETED",
        "location": "file:/savepoints/sp-1",
    }
    body = trigger.calls.last.request.content
    assert b'"cancel-job":false' in body.replace(b" ", b"")
    assert b"file:///sp" in body


async def test_savepoint_failure(rest: respx.MockRouter, writer: Session) -> None:
    rest.post(f"/jobs/{RUNNING_JOB}/savepoints").respond(202, json={"request-id": "t1"})
    rest.get(f"/jobs/{RUNNING_JOB}/savepoints/t1").respond(
        json={
            "status": {"id": "COMPLETED"},
            "operation": {
                "failure-cause": {
                    "class": "java.util.concurrent.CompletionException",
                    "stack-trace": "CheckpointException: No savepoint directory\n\tat x",
                }
            },
        }
    )
    with pytest.raises(ToolFailed, match="savepoint failed: CheckpointException"):
        await writer.call("trigger_savepoint", {"job_id": RUNNING_JOB})


async def test_savepoint_still_running_returns_trigger(
    rest: respx.MockRouter, writer: Session
) -> None:
    rest.post(f"/jobs/{RUNNING_JOB}/savepoints").respond(202, json={"request-id": "t1"})
    rest.get(f"/jobs/{RUNNING_JOB}/savepoints/t1").respond(json={"status": {"id": "IN_PROGRESS"}})
    out = await writer.call("trigger_savepoint", {"job_id": RUNNING_JOB, "wait_seconds": 0})
    assert out == {"job_id": RUNNING_JOB, "status": "IN_PROGRESS", "trigger_id": "t1"}


async def test_stop_job_with_savepoint(rest: respx.MockRouter, writer: Session) -> None:
    stop = rest.post(f"/jobs/{RUNNING_JOB}/stop").respond(202, json={"request-id": "t2"})
    rest.get(f"/jobs/{RUNNING_JOB}/savepoints/t2").respond(
        json={"status": {"id": "COMPLETED"}, "operation": {"location": "file:/sp/2"}}
    )
    out = await writer.call("stop_job_with_savepoint", {"job_id": RUNNING_JOB, "drain": True})
    assert out["location"] == "file:/sp/2"
    assert b'"drain":true' in stop.calls.last.request.content.replace(b" ", b"")


async def test_write_tools_absent_without_flag(rest: respx.MockRouter, mcp: Session) -> None:
    route = rest.route().respond(200, json={})
    result = await mcp.client.call_tool("cancel_job", {"job_id": RUNNING_JOB})
    assert result.is_error
    assert not route.called
