"""``diagnose_job``: one call that says what is wrong with a job.

The data is fetched concurrently: job details, exception history, checkpoint
statistics and configuration, job metrics, and backpressure and watermarks for
every vertex. A check whose data could not be fetched is reported under
``unavailable`` instead of failing the whole diagnosis.

The rules are deliberately simple and explainable; every finding names the
check that produced it and the numbers behind it.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from .client import FlinkError, FlinkNotFound, FlinkRestClient
from .shaping import (
    MAX_NAME,
    checkpointing_enabled,
    number,
    parse_stacktrace,
    summarize_backpressure,
    summarize_watermarks,
    truncate,
    vertex_topology,
)

SEVERITY_ORDER = {"critical": 0, "warning": 1, "info": 2}
TERMINAL = {"FINISHED", "CANCELED", "FAILED", "SUSPENDED"}
BACKPRESSURE_HIGH = 0.5
WATERMARK_LAG_WARN_MS = 10 * 60 * 1000
RECENT_EXCEPTION_MS = 15 * 60 * 1000


@dataclass
class JobData:
    job: dict[str, Any]
    exceptions: dict[str, Any] | None = None
    checkpoints: dict[str, Any] | None = None
    checkpoint_config: dict[str, Any] | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    backpressure: dict[str, dict[str, Any]] = field(default_factory=dict)
    watermarks: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    overview: dict[str, Any] | None = None
    unavailable: dict[str, str] = field(default_factory=dict)


async def collect(rest: FlinkRestClient, job_id: str) -> JobData:
    job = await rest.job(job_id)  # a missing job fails the whole call
    data = JobData(job=job)
    state = job.get("state")
    running = state == "RUNNING"
    vertices = [v["id"] for v in job.get("vertices") or [] if v.get("id")]

    async def grab(key: str, coro: Any) -> Any:
        try:
            return await coro
        except FlinkNotFound as exc:
            # Flink answers 404 for the checkpoint config of a job without
            # checkpointing; that is an answer, not missing data.
            if key != "checkpoint_config":
                data.unavailable[key] = str(exc)
            return None
        except FlinkError as exc:
            data.unavailable[key] = str(exc)
            return None

    tasks: dict[str, Any] = {
        "exceptions": grab("exceptions", rest.job_exceptions(job_id, 10)),
        "checkpoints": grab("checkpoints", rest.checkpoints(job_id)),
        "checkpoint_config": grab("checkpoint_config", rest.checkpoint_config(job_id)),
        "metrics": grab(
            "metrics", rest.job_metrics(job_id, ["numRestarts", "fullRestarts", "uptime"])
        ),
    }
    if state not in TERMINAL and not running:
        tasks["overview"] = grab("overview", rest.overview())
    if running:
        for vid in vertices:
            tasks[f"bp:{vid}"] = grab(f"backpressure:{vid}", rest.backpressure(job_id, vid))
            tasks[f"wm:{vid}"] = grab(f"watermarks:{vid}", rest.watermarks(job_id, vid))
    results = dict(zip(tasks, await asyncio.gather(*tasks.values()), strict=True))

    data.exceptions = results.get("exceptions")
    data.checkpoints = results.get("checkpoints")
    data.checkpoint_config = results.get("checkpoint_config")
    data.overview = results.get("overview")
    for item in results.get("metrics") or []:
        data.metrics[item.get("id")] = number(item.get("value"))
    for key, value in results.items():
        if key.startswith("bp:") and value is not None:
            data.backpressure[key[3:]] = value
        elif key.startswith("wm:") and value is not None:
            data.watermarks[key[3:]] = value
    return data


class Findings:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def add(self, severity: str, check: str, message: str, **details: Any) -> None:
        item: dict[str, Any] = {"severity": severity, "check": check, "message": message}
        details = {k: v for k, v in details.items() if v is not None}
        if details:
            item["details"] = details
        self.items.append(item)

    def sorted(self) -> list[dict[str, Any]]:
        return sorted(self.items, key=lambda f: SEVERITY_ORDER[f["severity"]])


def analyze(data: JobData) -> dict[str, Any]:
    job = data.job
    f = Findings()
    state = job.get("state")
    now = job.get("now") if isinstance(job.get("now"), int) else None
    names = {v.get("id"): truncate(v.get("name"), MAX_NAME) for v in job.get("vertices") or []}

    checked = ["state", "restarts", "exceptions"]
    _check_state(f, data, state)
    _check_restarts(f, data, state)
    _check_exceptions(f, data, state, now)
    if state == "RUNNING":
        checked += ["checkpoints", "backpressure", "watermarks"]
        _check_checkpoints(f, data, now)
        _check_backpressure(f, data, names)
        _check_watermarks(f, data, names, now)

    findings = f.sorted()
    worst = findings[0]["severity"] if findings else "info"
    status = {"critical": "critical", "warning": "degraded"}.get(worst, "healthy")
    if state in ("FINISHED", "CANCELED") and status == "healthy":
        status = "stopped"
    out: dict[str, Any] = {
        "job_id": job.get("jid"),
        "name": truncate(job.get("name"), MAX_NAME),
        "state": state,
        "status": status,
        "summary": findings[0]["message"] if findings else "No problems found.",
        "findings": findings,
        "checked": checked,
    }
    if data.unavailable:
        out["unavailable"] = {k: truncate(v, 300) for k, v in data.unavailable.items()}
    return out


def _check_state(f: Findings, data: JobData, state: Any) -> None:
    job = data.job
    if state == "FAILED":
        cause = _latest_root_cause(data)
        f.add(
            "critical", "state", "The job has failed." + (f" Root cause: {cause}" if cause else "")
        )
    elif state in ("FAILING", "RESTARTING"):
        cause = _latest_root_cause(data)
        f.add(
            "critical",
            "state",
            f"The job is {state.lower()}." + (f" Latest root cause: {cause}" if cause else ""),
        )
    elif state in ("CANCELED", "CANCELLING", "FINISHED", "SUSPENDED"):
        f.add("info", "state", f"The job is {state.lower()}; it is not processing data.")
    elif state in ("CREATED", "INITIALIZING", "RECONCILING"):
        f.add("warning", "state", f"The job is {state.lower()} and has not started all tasks.")
        _check_slots(f, data)
    elif state == "RUNNING":
        counts = job.get("status-counts") or {}
        total = sum(n for n in counts.values() if isinstance(n, int))
        running = counts.get("RUNNING", 0)
        finished = counts.get("FINISHED", 0)
        if total and running + finished < total:
            pending = {
                k.lower(): n for k, n in counts.items() if n and k not in ("RUNNING", "FINISHED")
            }
            f.add(
                "warning",
                "state",
                f"Only {running + finished} of {total} vertices are running or finished.",
                other_vertex_states=pending,
            )
            _check_slots(f, data)


def _check_slots(f: Findings, data: JobData) -> None:
    ov = data.overview
    if not ov:
        return
    free = ov.get("slots-available")
    if free == 0:
        f.add(
            "critical",
            "resources",
            "The cluster has no free task slots, so waiting tasks cannot be scheduled.",
            slots_total=ov.get("slots-total"),
            taskmanagers=ov.get("taskmanagers"),
        )


def _check_restarts(f: Findings, data: JobData, state: Any) -> None:
    restarts = data.metrics.get("numRestarts")
    if isinstance(restarts, (int, float)) and restarts > 0:
        severity = "warning" if state == "RUNNING" else "info"
        if state in ("RESTARTING", "FAILING"):
            severity = "critical"
        f.add(severity, "restarts", f"The job has restarted {int(restarts)} time(s).")


def _latest_root_cause(data: JobData) -> str | None:
    exc = data.exceptions or {}
    root = exc.get("root-exception")
    if not root:
        entries = (exc.get("exceptionHistory") or {}).get("entries") or []
        root = entries[0].get("stacktrace") if entries else None
    if not root:
        return None
    return parse_stacktrace(root).get("root_cause")


def _check_exceptions(f: Findings, data: JobData, state: Any, now: int | None) -> None:
    exc = data.exceptions or {}
    entries = (exc.get("exceptionHistory") or {}).get("entries") or []
    if not entries or state in ("FAILED", "FAILING", "RESTARTING"):
        return  # nothing to say, or already reported with the state
    latest = entries[0]
    ts = latest.get("timestamp")
    cause = parse_stacktrace(latest.get("stacktrace")).get("root_cause")
    recent = isinstance(ts, int) and now is not None and now - ts < RECENT_EXCEPTION_MS
    severity = "warning" if recent and state == "RUNNING" else "info"
    when = f"{(now - ts) // 1000}s ago" if isinstance(ts, int) and now else "at an unknown time"
    f.add(
        severity,
        "exceptions",
        f"{len(entries)} exception(s) in the history; the latest was {when}: {cause}",
        task=truncate(latest.get("taskName"), MAX_NAME),
    )


def _check_checkpoints(f: Findings, data: JobData, now: int | None) -> None:
    config = data.checkpoint_config
    if "checkpoint_config" in data.unavailable:
        return
    if not checkpointing_enabled(config):
        if data.job.get("job-type", "STREAMING") == "STREAMING":
            f.add(
                "warning",
                "checkpoints",
                "Periodic checkpointing is not enabled, so the job cannot recover its state "
                "after a failure.",
            )
        return
    assert config is not None
    stats = data.checkpoints or {}
    counts = stats.get("counts") or {}
    latest = stats.get("latest") or {}
    failed = counts.get("failed") or 0
    completed = counts.get("completed") or 0
    last_failed = latest.get("failed") or {}
    last_ok = latest.get("completed") or {}
    if failed:
        fail_ts = last_failed.get("failure_timestamp") or last_failed.get("trigger_timestamp")
        ok_ts = last_ok.get("latest_ack_timestamp") or last_ok.get("trigger_timestamp") or 0
        still_failing = isinstance(fail_ts, int) and fail_ts > ok_ts
        f.add(
            "warning" if still_failing or not completed else "info",
            "checkpoints",
            f"{failed} of {counts.get('total', failed)} checkpoints failed"
            + (" and the most recent attempt failed" if still_failing else "")
            + ".",
            latest_failure=truncate(last_failed.get("failure_message"), 300),
        )
    interval = config.get("interval")
    ok_ts = last_ok.get("latest_ack_timestamp") or last_ok.get("trigger_timestamp")
    started = data.job.get("start-time")
    if now and isinstance(interval, int):
        threshold = max(3 * interval, 60_000)
        if isinstance(ok_ts, int):
            age = now - ok_ts
            if age > threshold:
                f.add(
                    "warning",
                    "checkpoints",
                    f"The last completed checkpoint is {age // 1000}s old "
                    f"(interval {interval // 1000}s).",
                )
        elif isinstance(started, int) and now - started > threshold:
            f.add(
                "warning",
                "checkpoints",
                "No checkpoint has completed since the job started "
                f"{(now - started) // 1000}s ago.",
            )
    in_progress = counts.get("in_progress") or 0
    if in_progress and not failed and not completed:
        f.add(
            "info", "checkpoints", f"{in_progress} checkpoint(s) in progress, none completed yet."
        )


def _check_backpressure(f: Findings, data: JobData, names: dict[Any, Any]) -> None:
    upstream = vertex_topology(data.job)
    pressured: dict[str, dict[str, Any]] = {}
    summaries: dict[str, dict[str, Any]] = {}
    for vid, bp in data.backpressure.items():
        s = summarize_backpressure({"id": vid, "name": names.get(vid)}, bp)
        summaries[vid] = s
        ratio = s.get("max_backpressure_ratio") or 0
        if s.get("level") == "high" or ratio >= BACKPRESSURE_HIGH:
            pressured[vid] = s
    if not pressured:
        return
    # The bottleneck is usually the first vertex downstream of a backpressured
    # one that is not itself backpressured.
    bottlenecks = []
    for vid, inputs in upstream.items():
        if vid in pressured:
            continue
        if any(i in pressured for i in inputs):
            busy = (summaries.get(vid) or {}).get("max_busy_ratio")
            bottlenecks.append({"vertex_id": vid, "name": names.get(vid), "max_busy_ratio": busy})
    for vid, s in pressured.items():
        f.add(
            "warning",
            "backpressure",
            f"Vertex '{s['name']}' is backpressured (max ratio {s['max_backpressure_ratio']}).",
            vertex_id=vid,
        )
    if bottlenecks:
        f.add(
            "warning",
            "backpressure",
            "Likely bottleneck: "
            + ", ".join(f"'{b['name']}'" for b in bottlenecks)
            + " (downstream of the backpressured vertices and not backpressured itself).",
            bottlenecks=bottlenecks,
        )


def _check_watermarks(f: Findings, data: JobData, names: dict[Any, Any], now: int | None) -> None:
    summaries = [
        summarize_watermarks({"id": vid, "name": names.get(vid)}, wm, now)
        for vid, wm in data.watermarks.items()
    ]
    reporting = [s for s in summaries if s["subtasks_reporting"]]
    if not reporting:
        return
    with_wm = [s for s in reporting if s.get("min_watermark")]
    if not with_wm:
        f.add(
            "info",
            "watermarks",
            "No vertex has received a watermark. That is expected for processing-time jobs; "
            "for event-time jobs it means a source emits no watermarks or is idle.",
        )
        return
    for s in reporting:
        missing = s["subtasks_without_watermark"]
        if missing and len(missing) < s["subtasks_reporting"]:
            f.add(
                "warning",
                "watermarks",
                f"{len(missing)} of {s['subtasks_reporting']} subtasks of '{s['name']}' have no "
                "watermark, which holds back event time for the whole vertex (an idle source "
                "partition? consider 'table.exec.source.idle-timeout').",
                vertex_id=s["vertex_id"],
                subtasks=missing[:20],
            )
        elif missing and with_wm:
            f.add(
                "warning",
                "watermarks",
                f"Vertex '{s['name']}' has no watermark while upstream vertices do; event-time "
                "windows and timers there will not fire.",
                vertex_id=s["vertex_id"],
            )
        lag = s.get("lag_ms")
        if isinstance(lag, int) and lag > WATERMARK_LAG_WARN_MS:
            f.add(
                "info",
                "watermarks",
                f"The watermark of '{s['name']}' is {lag // 60000} min behind wall-clock time "
                "(expected when replaying old data).",
                vertex_id=s["vertex_id"],
            )


async def diagnose(rest: FlinkRestClient, job_id: str) -> dict[str, Any]:
    return analyze(await collect(rest, job_id))
