"""The MCP server: tool definitions on top of the REST and SQL Gateway clients."""

import asyncio
import functools
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Annotated, Any, Literal, ParamSpec, TypeVar

import httpx
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

from . import __version__
from .client import JOB_ID_RE, FlinkError, FlinkNotFound, FlinkRestClient, SqlGatewayClient
from .config import Settings
from .diagnose import diagnose
from .shaping import (
    iso,
    number,
    page,
    summarize_backpressure,
    summarize_checkpoints,
    summarize_exceptions,
    summarize_job,
    summarize_job_overview,
    summarize_taskmanager,
    summarize_taskmanager_details,
    summarize_watermarks,
    truncate,
)
from .sql import SqlError, SqlRunner, qualified
from .sql_guard import SqlGuardError

P = ParamSpec("P")
R = TypeVar("R")

READ = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
WRITE_DESTRUCTIVE = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=False, open_world_hint=False
)
CANCEL = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=True, open_world_hint=False
)
SAVEPOINT = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=False
)

READ_TOOLS = (
    "cluster_overview",
    "get_jobmanager_config",
    "list_jobs",
    "get_job",
    "get_job_exceptions",
    "get_checkpoints",
    "get_backpressure",
    "get_job_metrics",
    "get_watermarks",
    "list_taskmanagers",
    "get_taskmanager",
    "get_taskmanager_metrics",
    "diagnose_job",
)
SQL_TOOLS = ("run_sql", "list_catalogs", "list_databases", "list_tables", "describe_table")
WRITE_TOOLS = ("cancel_job", "stop_job_with_savepoint", "trigger_savepoint")

JobId = Annotated[str, Field(description="The 32-character hex job ID, as listed by list_jobs.")]
VertexId = Annotated[str, Field(description="A 32-character hex vertex ID, as listed by get_job.")]
MetricNames = Annotated[
    list[str] | None,
    Field(
        description="Metric names to read. Leave empty to list the available names.",
        max_length=50,
    ),
]

INSTRUCTIONS = """\
Tools for a self-managed Apache Flink cluster.

Start with list_jobs, then diagnose_job for a job that misbehaves: it checks
state, restarts, exceptions, checkpoints, backpressure and watermarks in one
call. The other get_* tools return the details behind a finding.

run_sql runs one statement through the Flink SQL Gateway. Unless the server
was started with --allow-write, only SELECT, WITH, VALUES, SHOW, DESCRIBE and
EXPLAIN of a query are accepted. A query on an unbounded (streaming) source
returns the rows that arrive before max_rows or timeout_seconds is reached,
after which its Flink job is cancelled.
"""


def tool_errors(fn: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
    """Report expected failures to the client as tool errors with a clear message."""

    @functools.wraps(fn)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return await fn(*args, **kwargs)
        except (FlinkError, SqlGuardError) as exc:
            prefix = "rejected by the SQL guard: " if isinstance(exc, SqlGuardError) else ""
            raise ToolError(prefix + str(exc)) from exc

    return wrapper


def check_job_id(job_id: str) -> str:
    job_id = job_id.strip()
    if not JOB_ID_RE.match(job_id):
        raise ToolError(f"invalid job ID {job_id!r}: expected 32 hexadecimal characters")
    return job_id.lower()


def check_vertex_id(vertex_id: str) -> str:
    vertex_id = vertex_id.strip()
    if not JOB_ID_RE.match(vertex_id):
        raise ToolError(f"invalid vertex ID {vertex_id!r}: expected 32 hexadecimal characters")
    return vertex_id.lower()


def check_metric_names(names: list[str] | None) -> list[str] | None:
    if not names:
        return None
    for n in names:
        if not n or "," in n or len(n) > 300:
            raise ToolError(f"invalid metric name {n!r}")
    return names


def _metric_values(items: list[dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item in items or []:
        value = item.get("value")
        parsed = number(value)
        out[item.get("id", "")] = parsed if parsed is not None else value
    return out


def _metric_listing(items: list[dict[str, Any]], filter: str | None, limit: int) -> dict[str, Any]:
    names = sorted({str(i.get("id")) for i in items or [] if i.get("id")})
    if filter:
        names = [n for n in names if filter.lower() in n.lower()]
    result = page(names, limit)
    return {"available_metrics": result.pop("items")} | result


def build_server(
    settings: Settings,
    *,
    rest_transport: httpx.AsyncBaseTransport | None = None,
    gateway_transport: httpx.AsyncBaseTransport | None = None,
) -> MCPServer:
    """Create the server. The transports are for tests."""
    rest = FlinkRestClient(settings.rest_url, settings, transport=rest_transport)
    gateway = (
        SqlGatewayClient(settings.sql_gateway_url, settings, transport=gateway_transport)
        if settings.sql_gateway_url
        else None
    )
    runner = SqlRunner(gateway, settings) if gateway else None

    @asynccontextmanager
    async def lifespan(_: MCPServer) -> AsyncIterator[None]:
        # Close the SQL Gateway session when the client disconnects. The runner
        # opens a new one if another client connects to the same server.
        try:
            yield
        finally:
            if runner:
                await runner.close()

    mcp = MCPServer(
        "flink",
        title="Flink",
        description="Inspect Apache Flink jobs and run read-only Flink SQL.",
        instructions=INSTRUCTIONS,
        version=__version__,
        lifespan=lifespan,
        log_level=settings.log_level,  # type: ignore[arg-type]
    )
    # httpx logs each request URL at INFO. Keep it out of the server's log.
    logging.getLogger("httpx").setLevel(logging.WARNING)

    # -- cluster -------------------------------------------------------------

    @mcp.tool(annotations=READ)
    @tool_errors
    async def cluster_overview() -> dict[str, Any]:
        """Flink version, task managers, task slots and job counts by state."""
        overview, config = await asyncio.gather(rest.overview(), rest.dashboard_config())
        return {
            "flink_version": overview.get("flink-version") or config.get("flink-version"),
            "flink_revision": config.get("flink-revision") or overview.get("flink-commit"),
            "taskmanagers": overview.get("taskmanagers"),
            "slots_total": overview.get("slots-total"),
            "slots_available": overview.get("slots-available"),
            "jobs": {
                "running": overview.get("jobs-running"),
                "finished": overview.get("jobs-finished"),
                "cancelled": overview.get("jobs-cancelled"),
                "failed": overview.get("jobs-failed"),
            },
            "timezone": config.get("timezone-name"),
            "features": config.get("features"),
        }

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_jobmanager_config(
        filter: Annotated[
            str | None, Field(description="Only keys containing this text (case-insensitive).")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=500)] = 200,
    ) -> dict[str, Any]:
        """The JobManager's effective Flink configuration, as key/value pairs.

        Flink itself replaces values of keys that look secret (password, token...)
        with "******".
        """
        items = await rest.jobmanager_config()
        pairs = sorted(
            ((str(i.get("key")), truncate(i.get("value"), 500)) for i in items or []),
            key=lambda kv: kv[0],
        )
        if filter:
            pairs = [kv for kv in pairs if filter.lower() in kv[0].lower()]
        result = page(pairs, limit)
        return {"config": dict(result.pop("items"))} | result

    # -- jobs ----------------------------------------------------------------

    @mcp.tool(annotations=READ)
    @tool_errors
    async def list_jobs(
        state: Annotated[
            str | None,
            Field(description="Only jobs in this state, e.g. RUNNING, FAILED, CANCELED."),
        ] = None,
        name_contains: Annotated[
            str | None, Field(description="Only jobs whose name contains this.")
        ] = None,
        limit: Annotated[int, Field(ge=1, le=200)] = 50,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Jobs on the cluster, newest first, with state, start time and task counts."""
        data = await rest.jobs_overview()
        jobs = sorted(data.get("jobs") or [], key=lambda j: j.get("start-time") or 0, reverse=True)
        if state:
            jobs = [j for j in jobs if str(j.get("state", "")).upper() == state.strip().upper()]
        if name_contains:
            jobs = [j for j in jobs if name_contains.lower() in str(j.get("name", "")).lower()]
        result = page([summarize_job_overview(j) for j in jobs], limit, offset)
        return {"jobs": result.pop("items")} | result

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_job(
        job_id: JobId,
        include_config: Annotated[
            bool, Field(description="Also return the job's execution configuration.")
        ] = False,
    ) -> dict[str, Any]:
        """A job's state, timings and vertices (operators), with parallelism, task
        states, record counts and upstream vertex IDs."""
        job_id = check_job_id(job_id)
        job = await rest.job(job_id)
        out = summarize_job(job)
        if include_config:
            cfg = await rest.job_config(job_id)
            exec_cfg = (cfg or {}).get("execution-config") or {}
            out["execution_config"] = {
                "restart_strategy": exec_cfg.get("restart-strategy"),
                "parallelism": exec_cfg.get("job-parallelism"),
                "object_reuse": exec_cfg.get("object-reuse-mode"),
                "user_config": {
                    k: truncate(v, 300)
                    for k, v in list((exec_cfg.get("user-config") or {}).items())[:100]
                },
            }
        return out

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_job_exceptions(
        job_id: JobId,
        limit: Annotated[
            int, Field(ge=1, le=50, description="How many history entries to return.")
        ] = 5,
    ) -> dict[str, Any]:
        """A job's latest failure and exception history. Each entry has the
        innermost cause (``root_cause``), the cause chain and a few stack frames;
        full stack traces are cut."""
        job_id = check_job_id(job_id)
        data = await rest.job_exceptions(job_id, max_exceptions=max(limit, 10))
        return {"job_id": job_id} | summarize_exceptions(data, limit)

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_checkpoints(
        job_id: JobId,
        history_limit: Annotated[int, Field(ge=0, le=50)] = 5,
    ) -> dict[str, Any]:
        """Checkpoint counts, the latest completed, failed, savepoint and restored
        checkpoints, duration and size statistics, recent history and the
        checkpointing configuration."""
        job_id = check_job_id(job_id)
        stats = await rest.checkpoints(job_id)
        try:
            config = await rest.checkpoint_config(job_id)
        except FlinkNotFound:
            config = {"interval": None}  # Flink answers 404 when checkpointing is off
        out = summarize_checkpoints(stats, config, history_limit)
        if config.get("interval") is None:
            out["config"] = {"enabled": False}
        return {"job_id": job_id} | out

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_backpressure(
        job_id: JobId,
        vertex_id: Annotated[
            str | None, Field(description="One vertex; all vertices when omitted.")
        ] = None,
    ) -> dict[str, Any]:
        """Backpressure per vertex: level (ok/low/high), and the highest
        backpressure and busy ratios over its subtasks."""
        job_id = check_job_id(job_id)
        job = await rest.job(job_id)
        vertices = job.get("vertices") or []
        if vertex_id:
            vid = check_vertex_id(vertex_id)
            vertices = [v for v in vertices if v.get("id") == vid]
            if not vertices:
                raise ToolError(f"job {job_id} has no vertex {vid}")
        data = await asyncio.gather(*(rest.backpressure(job_id, v["id"]) for v in vertices))
        return {
            "job_id": job_id,
            "state": job.get("state"),
            "vertices": [summarize_backpressure(v, d) for v, d in zip(vertices, data, strict=True)],
        }

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_job_metrics(
        job_id: JobId,
        metrics: MetricNames = None,
        vertex_id: Annotated[
            str | None,
            Field(description="Read vertex metrics, aggregated over its subtasks."),
        ] = None,
        aggregation: Annotated[
            list[Literal["min", "max", "avg", "sum", "skew"]] | None,
            Field(description="Aggregations for vertex metrics; default min, max, avg, sum."),
        ] = None,
        filter: Annotated[
            str | None, Field(description="When listing, only names containing this.")
        ] = None,
    ) -> dict[str, Any]:
        """Read job metrics (numRestarts, uptime, lastCheckpointDuration...) or,
        with vertex_id, vertex metrics aggregated over subtasks
        (numRecordsInPerSecond, busyTimeMsPerSecond, backPressuredTimeMsPerSecond,
        currentInputWatermark...). Without metric names, lists what is available."""
        job_id = check_job_id(job_id)
        names = check_metric_names(metrics)
        if vertex_id is None:
            items = await rest.job_metrics(job_id, names)
            if not names:
                return {"job_id": job_id} | _metric_listing(items, filter, 300)
            return {"job_id": job_id, "metrics": _metric_values(items)}
        vid = check_vertex_id(vertex_id)
        agg = list(aggregation or ["min", "max", "avg", "sum"])
        items = await rest.vertex_metrics(job_id, vid, names, agg)
        if not names:
            return {"job_id": job_id, "vertex_id": vid} | _metric_listing(items, filter, 300)
        values = {
            str(i.get("id")): {a: number(i.get(a)) for a in agg if a in i} for i in items or []
        }
        missing = [n for n in names if n not in values]
        out: dict[str, Any] = {"job_id": job_id, "vertex_id": vid, "metrics": values}
        if missing:
            out["not_found"] = missing
        return out

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_watermarks(job_id: JobId) -> dict[str, Any]:
        """The current input watermark of every vertex: lowest and highest over its
        subtasks, subtasks with no watermark yet, and lag behind wall-clock time."""
        job_id = check_job_id(job_id)
        job = await rest.job(job_id)
        vertices = job.get("vertices") or []
        data = await asyncio.gather(*(rest.watermarks(job_id, v["id"]) for v in vertices))
        now = job.get("now") if isinstance(job.get("now"), int) else int(time.time() * 1000)
        return {
            "job_id": job_id,
            "state": job.get("state"),
            "now": iso(now),
            "vertices": [
                summarize_watermarks(v, d, now) for v, d in zip(vertices, data, strict=True)
            ],
        }

    @mcp.tool(annotations=READ)
    @tool_errors
    async def diagnose_job(job_id: JobId) -> dict[str, Any]:
        """Check a job's health in one call and return a short list of findings,
        worst first: failures and their root cause, restarts, recent exceptions,
        failed or stale checkpoints, backpressure with the likely bottleneck
        vertex, and missing or lagging watermarks. ``status`` is healthy,
        degraded, critical or stopped."""
        return await diagnose(rest, check_job_id(job_id))

    # -- task managers -------------------------------------------------------

    @mcp.tool(annotations=READ)
    @tool_errors
    async def list_taskmanagers(
        limit: Annotated[int, Field(ge=1, le=500)] = 100,
        offset: Annotated[int, Field(ge=0)] = 0,
    ) -> dict[str, Any]:
        """Task managers with their slots, free slots, CPU and memory."""
        data = await rest.taskmanagers()
        tms = [summarize_taskmanager(tm) for tm in data.get("taskmanagers") or []]
        tms.sort(key=lambda t: str(t.get("taskmanager_id")))
        result = page(tms, limit, offset)
        return {"taskmanagers": result.pop("items")} | result

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_taskmanager(
        taskmanager_id: Annotated[str, Field(description="An ID from list_taskmanagers.")],
    ) -> dict[str, Any]:
        """One task manager: resources, memory configuration, JVM memory and
        garbage collection metrics, and the slots allocated to jobs."""
        if not taskmanager_id.strip():
            raise ToolError("taskmanager_id is empty")
        return summarize_taskmanager_details(await rest.taskmanager(taskmanager_id.strip()))

    @mcp.tool(annotations=READ)
    @tool_errors
    async def get_taskmanager_metrics(
        taskmanager_id: Annotated[str, Field(description="An ID from list_taskmanagers.")],
        metrics: MetricNames = None,
        filter: Annotated[
            str | None, Field(description="When listing, only names containing this.")
        ] = None,
    ) -> dict[str, Any]:
        """Read task manager metrics (Status.JVM.CPU.Load, Status.JVM.Memory.Heap.Used,
        Status.Shuffle.Netty.UsedMemory...). Without names, lists what is available."""
        tm_id = taskmanager_id.strip()
        if not tm_id:
            raise ToolError("taskmanager_id is empty")
        names = check_metric_names(metrics)
        items = await rest.taskmanager_metrics(tm_id, names)
        if not names:
            return {"taskmanager_id": tm_id} | _metric_listing(items, filter, 300)
        return {"taskmanager_id": tm_id, "metrics": _metric_values(items)}

    # -- SQL Gateway ---------------------------------------------------------

    if runner is not None:
        _register_sql_tools(mcp, runner, settings)

    # -- job control (opt-in) -------------------------------------------------

    if settings.allow_write:
        _register_write_tools(mcp, rest)

    return mcp


def _register_sql_tools(mcp: MCPServer, runner: SqlRunner, settings: Settings) -> None:
    run_sql_annotations = WRITE_DESTRUCTIVE if settings.allow_write else READ
    mode = (
        "Any single statement is accepted (the server runs with --allow-write); statements "
        "that load code (ADD JAR, LOAD MODULE...) are still refused."
        if settings.allow_write
        else "Read-only: only SELECT, WITH, VALUES, SHOW, DESCRIBE and EXPLAIN of a query are "
        "accepted; anything else is refused before it reaches Flink."
    )

    async def run_sql(
        statement: Annotated[str, Field(description="One Flink SQL statement.")],
        max_rows: Annotated[
            int,
            Field(ge=1, le=settings.sql_max_rows, description="Stop after this many rows."),
        ] = settings.sql_default_rows,
        timeout_seconds: Annotated[
            float,
            Field(gt=0, le=600, description="Stop waiting for rows after this many seconds."),
        ] = settings.sql_timeout,
    ) -> dict[str, Any]:
        return await runner.run(statement, max_rows=max_rows, timeout=timeout_seconds)

    run_sql.__doc__ = (
        "Run one Flink SQL statement through the SQL Gateway and return its columns and "
        "rows. " + mode + " A query on an unbounded source returns the rows that arrive "
        "before max_rows or timeout_seconds, then its job is cancelled. Values longer "
        "than 2000 characters are cut."
    )
    mcp.tool(annotations=run_sql_annotations)(tool_errors(run_sql))

    @mcp.tool(annotations=READ)
    @tool_errors
    async def list_catalogs() -> dict[str, Any]:
        """Catalogs registered in the SQL Gateway session, and the current one."""
        catalogs = await runner.first_column("SHOW CATALOGS")
        current = await runner.first_column("SHOW CURRENT CATALOG")
        return {"catalogs": catalogs, "current_catalog": current[0] if current else None}

    @mcp.tool(annotations=READ)
    @tool_errors
    async def list_databases(
        catalog: Annotated[
            str | None, Field(description="Defaults to the current catalog.")
        ] = None,
    ) -> dict[str, Any]:
        """Databases in a catalog."""
        sql = f"SHOW DATABASES FROM {qualified(catalog)}" if catalog else "SHOW DATABASES"
        return {"catalog": catalog, "databases": await runner.first_column(sql)}

    @mcp.tool(annotations=READ)
    @tool_errors
    async def list_tables(
        catalog: Annotated[
            str | None, Field(description="Defaults to the current catalog.")
        ] = None,
        database: Annotated[
            str | None, Field(description="Defaults to the current database.")
        ] = None,
        include_views: Annotated[
            bool, Field(description="Also list which of them are views.")
        ] = True,
    ) -> dict[str, Any]:
        """Tables and views in a database (Flink's SHOW TABLES lists both), and
        which of them are views."""
        if catalog and not database:
            raise ToolError("give database together with catalog")
        target = f" FROM {qualified(catalog, database)}" if database else ""
        tables = await runner.first_column("SHOW TABLES" + target)
        out: dict[str, Any] = {"catalog": catalog, "database": database, "tables": tables}
        if include_views:
            try:
                out["views"] = await runner.first_column("SHOW VIEWS" + target)
            except SqlError:
                # Flink 1.x cannot list the views of another database.
                out["views_note"] = "this Flink version only lists views of the current database"
        return out

    @mcp.tool(annotations=READ)
    @tool_errors
    async def describe_table(
        table: Annotated[str, Field(description="Table or view name (not qualified).")],
        catalog: Annotated[
            str | None, Field(description="Defaults to the current catalog.")
        ] = None,
        database: Annotated[
            str | None, Field(description="Defaults to the current database.")
        ] = None,
    ) -> dict[str, Any]:
        """A table's columns: name, type, nullability, primary key, computed
        column expression and watermark."""
        if catalog and not database:
            raise ToolError("give database together with catalog")
        result = await runner.execute(f"DESCRIBE {qualified(catalog, database, table)}", 1000)
        names = [c["name"] for c in result["columns"]]
        columns = [dict(zip(names, row, strict=False)) for row in result["rows"]]
        return {"table": table, "catalog": catalog, "database": database, "columns": columns}


def _register_write_tools(mcp: MCPServer, rest: FlinkRestClient) -> None:
    async def wait_for_savepoint(job_id: str, trigger: str, wait: float) -> dict[str, Any]:
        deadline = time.monotonic() + wait
        while True:
            status = await rest.savepoint_status(job_id, trigger)
            state = (status.get("status") or {}).get("id")
            op = status.get("operation") or {}
            if state == "COMPLETED":
                failure = op.get("failure-cause")
                if failure:
                    detail = failure.get("stack-trace") or failure.get("class") or str(failure)
                    first = str(detail).splitlines()[0] if detail else "unknown error"
                    raise ToolError(f"savepoint failed: {truncate(first, 500)}")
                return {"status": "COMPLETED", "location": op.get("location")}
            if time.monotonic() >= deadline:
                return {"status": state or "IN_PROGRESS", "trigger_id": trigger}
            await asyncio.sleep(0.5)

    @mcp.tool(annotations=CANCEL)
    @tool_errors
    async def cancel_job(job_id: JobId) -> dict[str, Any]:
        """Cancel a running job without a savepoint. Its state is lost unless a
        retained checkpoint exists."""
        job_id = check_job_id(job_id)
        await rest.cancel_job(job_id)
        return {"job_id": job_id, "requested": "cancel"}

    @mcp.tool(annotations=WRITE_DESTRUCTIVE)
    @tool_errors
    async def stop_job_with_savepoint(
        job_id: JobId,
        target_directory: Annotated[
            str | None,
            Field(description="Savepoint directory; defaults to the cluster's savepoint dir."),
        ] = None,
        drain: Annotated[
            bool,
            Field(description="Emit MAX_WATERMARK first, firing all event-time timers."),
        ] = False,
        wait_seconds: Annotated[float, Field(ge=0, le=600)] = 60,
    ) -> dict[str, Any]:
        """Take a savepoint and stop the job. Waits up to wait_seconds for the
        savepoint path."""
        job_id = check_job_id(job_id)
        trigger = await rest.stop_with_savepoint(job_id, target_directory, drain)
        return {"job_id": job_id} | await wait_for_savepoint(job_id, trigger, wait_seconds)

    @mcp.tool(annotations=SAVEPOINT)
    @tool_errors
    async def trigger_savepoint(
        job_id: JobId,
        target_directory: Annotated[
            str | None,
            Field(description="Savepoint directory; defaults to the cluster's savepoint dir."),
        ] = None,
        wait_seconds: Annotated[float, Field(ge=0, le=600)] = 60,
    ) -> dict[str, Any]:
        """Take a savepoint of a running job; the job keeps running. Waits up to
        wait_seconds for the savepoint path."""
        job_id = check_job_id(job_id)
        trigger = await rest.trigger_savepoint(job_id, target_directory)
        return {"job_id": job_id} | await wait_for_savepoint(job_id, trigger, wait_seconds)


__all__ = ["READ_TOOLS", "SQL_TOOLS", "WRITE_TOOLS", "build_server"]
