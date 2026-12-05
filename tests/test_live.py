"""End-to-end tests against a real Flink session cluster with a SQL Gateway.

Skipped unless FLINK_REST_URL and FLINK_SQL_GATEWAY_URL are set. Run them with
``scripts/live-test.sh``, which starts the cluster in docker/compose.yaml.

Setup submits, through the gateway, a healthy streaming job (datagen with
event-time watermarks into blackhole) and a job that fails at runtime (a CAST
of random strings to INT), then every read tool is called on them. The job
control tests at the end start their own jobs.
"""

from __future__ import annotations

import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import anyio
import pytest
from mcp import Client

from mcp_server_flink.client import FlinkError, FlinkRestClient, SqlGatewayClient
from mcp_server_flink.config import Settings
from mcp_server_flink.server import READ_TOOLS, SQL_TOOLS, WRITE_TOOLS, build_server

from .conftest import Session, ToolFailed

REST_URL = os.environ.get("FLINK_REST_URL")
GATEWAY_URL = os.environ.get("FLINK_SQL_GATEWAY_URL")

pytestmark = [
    pytest.mark.live,
    pytest.mark.anyio,
    pytest.mark.skipif(
        not (REST_URL and GATEWAY_URL),
        reason="set FLINK_REST_URL and FLINK_SQL_GATEWAY_URL to run the live tests",
    ),
]

SOURCE_DDL = """
CREATE TEMPORARY TABLE {name} (
  id BIGINT,
  s STRING,
  ts AS LOCALTIMESTAMP,
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) WITH ('connector' = 'datagen', 'rows-per-second' = '{rate}', 'fields.s.length' = '4')
"""


async def eventually(
    check: Callable[[], Awaitable[Any]], timeout: float = 90, what: str = "condition"
) -> Any:
    """Poll ``check`` until it returns a truthy value."""
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        try:
            last = await check()
        except (FlinkError, ToolFailed) as exc:
            last = exc
        if last and not isinstance(last, Exception):
            return last
        await anyio.sleep(1)
    raise AssertionError(f"timed out waiting for {what}; last result: {last!r}")


class Cluster:
    """Submits test jobs through the gateway, bypassing the server's guard."""

    def __init__(self) -> None:
        assert REST_URL and GATEWAY_URL
        settings = Settings(rest_url=REST_URL, sql_gateway_url=GATEWAY_URL, timeout=30)
        self.rest = FlinkRestClient(REST_URL, settings)
        self.gateway = SqlGatewayClient(GATEWAY_URL, settings)
        self.session = ""
        self.jobs: list[str] = []
        self.version = ""

    async def start(self) -> None:
        self.version = (await self.rest.overview())["flink-version"]
        self.session = await self.gateway.open_session("live-tests")

    async def sql(self, statement: str) -> dict[str, Any]:
        op = await self.gateway.execute(self.session, statement)

        async def done() -> dict[str, Any] | None:
            page = await self.gateway.fetch(self.session, op, 0)
            return page if page.get("resultType") != "NOT_READY" else None

        page = await eventually(done, 60, f"statement {statement[:40]!r}")
        return page

    async def submit(self, insert: str) -> str:
        page = await self.sql(insert)
        job_id = page["jobID"]
        self.jobs.append(job_id)
        return job_id

    async def state(self, job_id: str) -> str:
        return (await self.rest.job(job_id))["state"]

    async def wait_state(self, job_id: str, *states: str) -> None:
        async def check() -> bool:
            return await self.state(job_id) in states

        await eventually(check, 120, f"job {job_id} to reach {states}")

    async def streaming_job(self, tag: str) -> str:
        await self.sql(SOURCE_DDL.format(name=f"src_{tag}", rate=50))
        await self.sql(
            f"CREATE TEMPORARY TABLE snk_{tag} (id BIGINT, s STRING) WITH ('connector' = 'blackhole')"
        )
        job = await self.submit(f"INSERT INTO snk_{tag} SELECT id, s FROM src_{tag}")
        await self.wait_state(job, "RUNNING")
        return job

    async def stop(self) -> None:
        for job in self.jobs:
            try:
                if await self.state(job) not in ("FAILED", "CANCELED", "FINISHED"):
                    await self.rest.cancel_job(job)
            except FlinkError:
                pass
        try:
            await self.gateway.close_session(self.session)
        except FlinkError:
            pass


@pytest.fixture(scope="module")
async def cluster() -> AsyncIterator[Cluster]:
    c = Cluster()
    await c.start()
    try:
        yield c
    finally:
        await c.stop()


@pytest.fixture(scope="module")
async def good_job(cluster: Cluster) -> str:
    job = await cluster.streaming_job("good")

    async def checkpointed() -> bool:
        counts = (await cluster.rest.checkpoints(job))["counts"]
        return counts["completed"] >= 1

    await eventually(checkpointed, 90, "a completed checkpoint")
    return job


@pytest.fixture(scope="module")
async def bad_job(cluster: Cluster) -> str:
    await cluster.sql(
        "CREATE TEMPORARY TABLE bad_src (s STRING) WITH "
        "('connector' = 'datagen', 'rows-per-second' = '5', 'fields.s.length' = '4')"
    )
    await cluster.sql("CREATE TEMPORARY TABLE bad_snk (n INT) WITH ('connector' = 'blackhole')")
    job = await cluster.submit("INSERT INTO bad_snk SELECT CAST(s AS INT) FROM bad_src")
    await cluster.wait_state(job, "FAILED")
    return job


def server_settings(**changes: Any) -> Settings:
    assert REST_URL and GATEWAY_URL
    return Settings(rest_url=REST_URL, sql_gateway_url=GATEWAY_URL, timeout=30, **changes)


@pytest.fixture(scope="module")
async def mcp() -> AsyncIterator[Session]:
    async with Client(build_server(server_settings())) as client:
        yield Session(client)


@pytest.fixture(scope="module")
async def writer() -> AsyncIterator[Session]:
    async with Client(build_server(server_settings(allow_write=True))) as client:
        yield Session(client)


# -- REST tools -------------------------------------------------------------------


async def test_tool_list(mcp: Session) -> None:
    assert set(await mcp.tools()) == set(READ_TOOLS) | set(SQL_TOOLS)


async def test_cluster_overview(mcp: Session, cluster: Cluster) -> None:
    out = await mcp.call("cluster_overview")
    assert out["flink_version"] == cluster.version
    assert out["taskmanagers"] >= 1
    assert out["slots_total"] >= 1


async def test_get_jobmanager_config(mcp: Session) -> None:
    out = await mcp.call("get_jobmanager_config", {"filter": "rpc.address"})
    assert out["config"]["jobmanager.rpc.address"] == "jobmanager"


async def test_list_jobs(mcp: Session, good_job: str, bad_job: str) -> None:
    running = await mcp.call("list_jobs", {"state": "RUNNING", "limit": 200})
    assert good_job in [j["job_id"] for j in running["jobs"]]
    failed = await mcp.call("list_jobs", {"state": "FAILED", "limit": 200})
    assert bad_job in [j["job_id"] for j in failed["jobs"]]


async def test_get_job(mcp: Session, good_job: str) -> None:
    out = await mcp.call("get_job", {"job_id": good_job, "include_config": True})
    assert out["state"] == "RUNNING"
    assert out["job_type"] == "STREAMING"
    assert out["vertex_count"] >= 2
    assert any(v["inputs"] for v in out["vertices"])
    assert all(v["parallelism"] >= 1 for v in out["vertices"])
    assert "execution_config" in out


async def test_get_job_not_found(mcp: Session) -> None:
    with pytest.raises(ToolFailed, match="not found"):
        await mcp.call("get_job", {"job_id": "0" * 32})


async def test_get_job_exceptions(mcp: Session, bad_job: str, good_job: str) -> None:
    out = await mcp.call("get_job_exceptions", {"job_id": bad_job, "limit": 2})
    assert "NumberFormatException" in out["latest"]["root_cause"]
    assert out["history_total"] >= 1
    assert len(out["history"]) <= 2
    clean = await mcp.call("get_job_exceptions", {"job_id": good_job})
    assert clean["history_total"] == 0


async def test_get_checkpoints(mcp: Session, good_job: str) -> None:
    out = await mcp.call("get_checkpoints", {"job_id": good_job, "history_limit": 2})
    assert out["counts"]["completed"] >= 1
    assert out["latest_completed"]["status"] == "COMPLETED"
    assert out["config"]["interval_ms"] == 2000
    assert len(out["recent"]) <= 2


async def test_get_backpressure(mcp: Session, good_job: str) -> None:
    out = await mcp.call("get_backpressure", {"job_id": good_job})
    assert len(out["vertices"]) >= 2
    for v in out["vertices"]:
        assert v["level"] in ("ok", "low", "high"), v


async def test_get_job_metrics(mcp: Session, good_job: str) -> None:
    listing = await mcp.call("get_job_metrics", {"job_id": good_job})
    assert "numRestarts" in listing["available_metrics"]
    values = await mcp.call("get_job_metrics", {"job_id": good_job, "metrics": ["numRestarts"]})
    assert values["metrics"]["numRestarts"] == 0

    job = await mcp.call("get_job", {"job_id": good_job})
    sink = job["vertices"][-1]["vertex_id"]

    async def rate() -> Any:
        out = await mcp.call(
            "get_job_metrics",
            {"job_id": good_job, "vertex_id": sink, "metrics": ["numRecordsInPerSecond"]},
        )
        return (out["metrics"].get("numRecordsInPerSecond") or {}).get("max")

    assert await eventually(rate, 60, "a record rate") > 0
    vertex_listing = await mcp.call(
        "get_job_metrics", {"job_id": good_job, "vertex_id": sink, "filter": "numRecordsIn"}
    )
    assert "numRecordsIn" in vertex_listing["available_metrics"]


async def test_get_watermarks(mcp: Session, good_job: str) -> None:
    async def watermark() -> Any:
        out = await mcp.call("get_watermarks", {"job_id": good_job})
        return [v for v in out["vertices"] if v.get("min_watermark")]

    with_wm = await eventually(watermark, 60, "a watermark")
    assert with_wm[0]["lag_ms"] < 600_000


async def test_taskmanagers(mcp: Session) -> None:
    listing = await mcp.call("list_taskmanagers")
    assert listing["total"] >= 1
    tm_id = listing["taskmanagers"][0]["taskmanager_id"]
    details = await mcp.call("get_taskmanager", {"taskmanager_id": tm_id})
    assert details["slots"] >= 1
    assert "memory_configuration" in details
    names = await mcp.call("get_taskmanager_metrics", {"taskmanager_id": tm_id, "filter": "CPU"})
    assert "Status.JVM.CPU.Load" in names["available_metrics"]
    values = await mcp.call(
        "get_taskmanager_metrics",
        {"taskmanager_id": tm_id, "metrics": ["Status.JVM.Memory.Heap.Used"]},
    )
    assert values["metrics"]["Status.JVM.Memory.Heap.Used"] > 0
    with pytest.raises(ToolFailed):
        await mcp.call("get_taskmanager", {"taskmanager_id": "no-such-taskmanager"})


async def test_diagnose_healthy_job(mcp: Session, good_job: str) -> None:
    out = await mcp.call("diagnose_job", {"job_id": good_job})
    assert out["state"] == "RUNNING"
    assert out["status"] == "healthy", out
    assert "checkpoints" in out["checked"]
    assert not [f for f in out["findings"] if f["severity"] != "info"]


async def test_diagnose_failed_job(mcp: Session, bad_job: str) -> None:
    out = await mcp.call("diagnose_job", {"job_id": bad_job})
    assert out["status"] == "critical"
    assert out["findings"][0]["check"] == "state"
    assert "NumberFormatException" in out["summary"]


# -- SQL tools ---------------------------------------------------------------------


async def test_run_sql_bounded(mcp: Session) -> None:
    out = await mcp.call(
        "run_sql", {"statement": "SELECT x, y FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y);"}
    )
    assert out["rows"] == [[1, "a"], [2, "b"]]
    assert [c["name"] for c in out["columns"]] == ["x", "y"]


async def test_run_sql_row_limit(mcp: Session) -> None:
    values = ", ".join(f"({i})" for i in range(30))
    out = await mcp.call(
        "run_sql", {"statement": f"SELECT * FROM (VALUES {values}) AS t(x)", "max_rows": 5}
    )
    assert out["row_count"] == 5
    assert out["truncated"] is True


async def test_run_sql_show_and_explain(mcp: Session) -> None:
    out = await mcp.call("run_sql", {"statement": "SHOW CATALOGS"})
    assert ["default_catalog"] in out["rows"]
    plan = await mcp.call("run_sql", {"statement": "EXPLAIN SELECT 1"})
    assert "Abstract Syntax Tree" in plan["rows"][0][0]


async def test_run_sql_guard_rejects_writes(mcp: Session) -> None:
    for statement in (
        "CREATE TABLE t (x INT) WITH ('connector' = 'blackhole')",
        "INSERT INTO t SELECT 1",
        "SELECT 1; DROP TABLE t",
        "SET 'parallelism.default' = '8'",
        "ADD JAR '/tmp/x.jar'",
    ):
        with pytest.raises(ToolFailed, match="rejected by the SQL guard"):
            await mcp.call("run_sql", {"statement": statement})


async def test_run_sql_error_from_flink(mcp: Session) -> None:
    with pytest.raises(ToolFailed, match="not found"):
        await mcp.call("run_sql", {"statement": "SELECT * FROM no_such_table"})


async def test_catalog_tools(mcp: Session) -> None:
    catalogs = await mcp.call("list_catalogs")
    assert catalogs["current_catalog"] == "default_catalog"
    dbs = await mcp.call("list_databases", {"catalog": "default_catalog"})
    assert "default_database" in dbs["databases"]
    tables = await mcp.call(
        "list_tables", {"catalog": "default_catalog", "database": "default_database"}
    )
    assert isinstance(tables["tables"], list)
    assert isinstance(tables.get("views", []), list)
    current = await mcp.call("list_tables")
    assert isinstance(current["views"], list)


async def test_write_mode_sql_and_describe(writer: Session, cluster: Cluster) -> None:
    await writer.call("run_sql", {"statement": SOURCE_DDL.format(name="w_src", rate=20)})
    tables = await writer.call("list_tables")
    assert "w_src" in tables["tables"]
    desc = await writer.call("describe_table", {"table": "w_src"})
    names = [c["name"] for c in desc["columns"]]
    assert names == ["id", "s", "ts"]
    assert desc["columns"][2]["watermark"]

    # An unbounded query returns what arrives in time, then its job is cancelled.
    out = await writer.call(
        "run_sql", {"statement": "SELECT id, s FROM w_src", "max_rows": 5, "timeout_seconds": 30}
    )
    assert out["row_count"] == 5
    assert out["truncated"] is True
    job_id = out["job_id"]
    cluster.jobs.append(job_id)
    await cluster.wait_state(job_id, "CANCELED", "FINISHED")


# -- job control ------------------------------------------------------------------


async def test_write_tools_registered(writer: Session) -> None:
    tools = await writer.tools()
    assert set(WRITE_TOOLS) <= set(tools)


async def test_trigger_savepoint(writer: Session, good_job: str, cluster: Cluster) -> None:
    out = await writer.call("trigger_savepoint", {"job_id": good_job, "wait_seconds": 60})
    assert out["status"] == "COMPLETED"
    assert out["location"].startswith("file:")
    assert await cluster.state(good_job) == "RUNNING"


async def test_stop_job_with_savepoint(writer: Session, cluster: Cluster) -> None:
    job = await cluster.streaming_job("stop")
    out = await writer.call("stop_job_with_savepoint", {"job_id": job, "wait_seconds": 60})
    assert out["status"] == "COMPLETED"
    assert out["location"].startswith("file:")
    await cluster.wait_state(job, "FINISHED", "CANCELED")


async def test_cancel_job(writer: Session, cluster: Cluster) -> None:
    job = await cluster.streaming_job("cancel")
    await writer.call("cancel_job", {"job_id": job})
    await cluster.wait_state(job, "CANCELED")
    diagnosis = await writer.call("diagnose_job", {"job_id": job})
    assert diagnosis["status"] == "stopped"
