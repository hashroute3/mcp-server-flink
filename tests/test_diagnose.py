from __future__ import annotations

from typing import Any

import pytest
import respx

from mcp_server_flink.client import FlinkRestClient
from mcp_server_flink.config import Settings
from mcp_server_flink.diagnose import JobData, analyze, diagnose
from mcp_server_flink.shaping import NO_WATERMARK

from .conftest import FAILED_JOB, REST, RUNNING_JOB, SINK_VERTEX, SOURCE_VERTEX, load

pytestmark = pytest.mark.anyio

HEALTHY_BP = {"status": "ok", "backpressureLevel": "ok", "subtasks": [{"subtask": 0, "ratio": 0}]}


def running(**overrides: Any) -> JobData:
    job = load("job_running")
    now = job["now"]
    checkpoints = load("checkpoints")
    checkpoints["latest"]["completed"]["latest_ack_timestamp"] = now - 1000
    data = JobData(
        job=job,
        exceptions=load("exceptions_none"),
        checkpoints=checkpoints,
        checkpoint_config=load("checkpoint_config"),
        metrics={"numRestarts": 0},
        backpressure={SOURCE_VERTEX: HEALTHY_BP, SINK_VERTEX: HEALTHY_BP},
        watermarks={SOURCE_VERTEX: [], SINK_VERTEX: _wm(now - 1000)},
    )
    for k, v in overrides.items():
        setattr(data, k, v)
    return data


def _wm(*values: int) -> list[dict[str, Any]]:
    return [{"id": f"{i}.currentInputWatermark", "value": str(v)} for i, v in enumerate(values)]


def checks(result: dict[str, Any], severity: str | None = None) -> list[str]:
    return [f["check"] for f in result["findings"] if severity in (None, f["severity"])]


def test_healthy_job() -> None:
    out = analyze(running())
    assert out["status"] == "healthy"
    assert out["findings"] == []
    assert out["summary"] == "No problems found."
    assert set(out["checked"]) >= {"checkpoints", "backpressure", "watermarks"}


def test_failed_job_reports_root_cause() -> None:
    data = JobData(job=load("job_failed"), exceptions=load("exceptions_failed"))
    out = analyze(data)
    assert out["status"] == "critical"
    assert out["findings"][0]["check"] == "state"
    assert "NumberFormatException" in out["summary"]
    assert "checkpoints" not in out["checked"]


def test_restarting_job() -> None:
    job = load("job_running") | {"state": "RESTARTING"}
    data = JobData(job=job, exceptions=load("exceptions_failed"), metrics={"numRestarts": 4})
    out = analyze(data)
    assert out["status"] == "critical"
    assert "restarting" in out["findings"][0]["message"]
    restart = next(f for f in out["findings"] if f["check"] == "restarts")
    assert restart["severity"] == "critical"
    assert "4 time(s)" in restart["message"]


def test_restarts_on_running_job_are_a_warning() -> None:
    out = analyze(running(metrics={"numRestarts": 2}))
    assert out["status"] == "degraded"
    assert checks(out, "warning") == ["restarts"]


def test_recent_exception_on_running_job() -> None:
    data = running()
    exc = load("exceptions_failed")
    entry = exc["exceptionHistory"]["entries"][0]
    entry["timestamp"] = data.job["now"] - 30_000
    data.exceptions = {"root-exception": None, "exceptionHistory": {"entries": [entry]}}
    out = analyze(data)
    finding = next(f for f in out["findings"] if f["check"] == "exceptions")
    assert finding["severity"] == "warning"
    assert "30s ago" in finding["message"]
    assert "NumberFormatException" in finding["message"]


def test_old_exception_is_info() -> None:
    data = running()
    exc = load("exceptions_failed")
    entry = exc["exceptionHistory"]["entries"][0]
    entry["timestamp"] = data.job["now"] - 3_600_000
    data.exceptions = {"exceptionHistory": {"entries": [entry]}}
    out = analyze(data)
    assert checks(out, "info") == ["exceptions"]
    assert out["status"] == "healthy"


def test_checkpointing_disabled() -> None:
    out = analyze(running(checkpoint_config={"interval": 9223372036854775807}))
    assert checks(out, "warning") == ["checkpoints"]
    assert "not enabled" in out["findings"][0]["message"]


def test_failed_checkpoints() -> None:
    data = running()
    now = data.job["now"]
    assert data.checkpoints is not None
    data.checkpoints["counts"]["failed"] = 3
    data.checkpoints["latest"]["failed"] = {
        "id": 99,
        "status": "FAILED",
        "trigger_timestamp": now - 500,
        "failure_timestamp": now - 400,
        "failure_message": "Checkpoint expired before completing.",
    }
    out = analyze(data)
    finding = next(f for f in out["findings"] if f["check"] == "checkpoints")
    assert finding["severity"] == "warning"
    assert "most recent attempt failed" in finding["message"]
    assert finding["details"]["latest_failure"] == "Checkpoint expired before completing."


def test_stale_checkpoint() -> None:
    data = running()
    assert data.checkpoints is not None
    data.checkpoints["latest"]["completed"]["latest_ack_timestamp"] = data.job["now"] - 300_000
    out = analyze(data)
    finding = next(f for f in out["findings"] if f["check"] == "checkpoints")
    assert "300s old" in finding["message"]


def test_no_checkpoint_completed() -> None:
    data = running()
    assert data.checkpoints is not None
    data.checkpoints["latest"]["completed"] = None
    data.job["start-time"] = data.job["now"] - 600_000
    out = analyze(data)
    assert any("No checkpoint has completed" in f["message"] for f in out["findings"])


def test_backpressure_names_the_bottleneck() -> None:
    high = {
        "status": "ok",
        "backpressureLevel": "high",
        "subtasks": [{"subtask": 0, "backpressureLevel": "high", "ratio": 0.95}],
    }
    busy = {"status": "ok", "backpressureLevel": "ok", "subtasks": [{"ratio": 0, "busyRatio": 1}]}
    out = analyze(running(backpressure={SOURCE_VERTEX: high, SINK_VERTEX: busy}))
    bp = [f for f in out["findings"] if f["check"] == "backpressure"]
    assert len(bp) == 2
    assert "is backpressured" in bp[0]["message"]
    bottleneck = bp[1]
    assert "Likely bottleneck" in bottleneck["message"]
    assert bottleneck["details"]["bottlenecks"][0]["vertex_id"] == SINK_VERTEX
    assert bottleneck["details"]["bottlenecks"][0]["max_busy_ratio"] == 1


def test_idle_subtask_watermark() -> None:
    data = running()
    now = data.job["now"]
    data.watermarks = {SOURCE_VERTEX: [], SINK_VERTEX: _wm(now - 1000, NO_WATERMARK)}
    out = analyze(data)
    finding = next(f for f in out["findings"] if f["check"] == "watermarks")
    assert finding["severity"] == "warning"
    assert "1 of 2 subtasks" in finding["message"]
    assert finding["details"]["subtasks"] == [1]


def test_no_watermarks_at_all_is_info() -> None:
    data = running()
    data.watermarks = {SOURCE_VERTEX: [], SINK_VERTEX: _wm(NO_WATERMARK)}
    out = analyze(data)
    assert checks(out, "info") == ["watermarks"]
    assert out["status"] == "healthy"


def test_vertex_without_watermark_downstream_of_one_with() -> None:
    data = running()
    now = data.job["now"]
    data.watermarks = {SOURCE_VERTEX: _wm(now), SINK_VERTEX: _wm(NO_WATERMARK)}
    out = analyze(data)
    assert any("has no watermark while upstream" in f["message"] for f in out["findings"])


def test_lagging_watermark() -> None:
    data = running()
    now = data.job["now"]
    data.watermarks = {SINK_VERTEX: _wm(now - 3_600_000)}
    out = analyze(data)
    finding = next(f for f in out["findings"] if f["check"] == "watermarks")
    assert "60 min behind" in finding["message"]


def test_vertices_not_running_and_no_slots() -> None:
    data = running(overview={"slots-available": 0, "slots-total": 4, "taskmanagers": 1})
    data.job["status-counts"] = {"RUNNING": 1, "SCHEDULED": 1}
    out = analyze(data)
    assert out["status"] == "critical"
    assert checks(out, "critical") == ["resources"]
    assert any("Only 1 of 2 vertices" in f["message"] for f in out["findings"])


def test_initializing_job() -> None:
    job = load("job_running") | {"state": "INITIALIZING"}
    out = analyze(JobData(job=job, overview={"slots-available": 2}))
    assert out["status"] == "degraded"


def test_canceled_job_is_stopped() -> None:
    job = load("job_running") | {"state": "CANCELED"}
    out = analyze(JobData(job=job))
    assert out["status"] == "stopped"


def test_unavailable_data_is_reported() -> None:
    data = running(checkpoint_config=None)
    data.unavailable = {"checkpoint_config": "Flink REST API returned HTTP 500"}
    out = analyze(data)
    assert out["unavailable"] == {"checkpoint_config": "Flink REST API returned HTTP 500"}
    assert "checkpoints" not in checks(out)


async def test_collect_fetches_everything(rest: respx.MockRouter) -> None:
    job = load("job_running")
    rest.get(f"/jobs/{RUNNING_JOB}").respond(json=job)
    rest.get(f"/jobs/{RUNNING_JOB}/exceptions").respond(json=load("exceptions_none"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints/config").respond(500, json={"errors": ["boom"]})
    rest.get(f"/jobs/{RUNNING_JOB}/metrics").respond(json=[{"id": "numRestarts", "value": "1"}])
    for v in (SOURCE_VERTEX, SINK_VERTEX):
        rest.get(f"/jobs/{RUNNING_JOB}/vertices/{v}/backpressure").respond(json=HEALTHY_BP)
        rest.get(f"/jobs/{RUNNING_JOB}/vertices/{v}/watermarks").respond(json=[])
    client = FlinkRestClient(REST, Settings(rest_url=REST))
    out = await diagnose(client, RUNNING_JOB)
    assert "checkpoint_config" in out["unavailable"]
    assert {f["check"] for f in out["findings"]} == {"restarts"}


async def test_checkpoint_config_404_means_disabled(rest: respx.MockRouter) -> None:
    rest.get(f"/jobs/{RUNNING_JOB}").respond(json=load("job_running"))
    rest.get(f"/jobs/{RUNNING_JOB}/exceptions").respond(json=load("exceptions_none"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{RUNNING_JOB}/checkpoints/config").respond(404, json={"errors": ["none"]})
    rest.get(f"/jobs/{RUNNING_JOB}/metrics").respond(json=[])
    rest.route(path__regex=r"/backpressure$").respond(json=HEALTHY_BP)
    rest.route(path__regex=r"/watermarks$").respond(json=[])
    out = await diagnose(FlinkRestClient(REST, Settings(rest_url=REST)), RUNNING_JOB)
    assert "unavailable" not in out
    assert any("not enabled" in f["message"] for f in out["findings"])


async def test_collect_failed_job_skips_vertex_calls(rest: respx.MockRouter) -> None:
    rest.get(f"/jobs/{FAILED_JOB}").respond(json=load("job_failed"))
    rest.get(f"/jobs/{FAILED_JOB}/exceptions").respond(json=load("exceptions_failed"))
    rest.get(f"/jobs/{FAILED_JOB}/checkpoints").respond(json=load("checkpoints"))
    rest.get(f"/jobs/{FAILED_JOB}/checkpoints/config").respond(json=load("checkpoint_config"))
    rest.get(f"/jobs/{FAILED_JOB}/metrics").respond(json=[])
    vertex = rest.route(path__regex=r"/vertices/").respond(json=[])
    client = FlinkRestClient(REST, Settings(rest_url=REST))
    out = await diagnose(client, FAILED_JOB)
    assert out["status"] == "critical"
    assert not vertex.called
