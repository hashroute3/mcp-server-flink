"""Turn Flink REST responses into small, structured results.

Flink's responses are large: a job carries its whole plan, an exception its
whole stack trace. The functions here keep the fields that answer the usual
questions, convert epoch milliseconds to ISO 8601 and bound every list and
string.
"""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from typing import Any

from .client import strip_class_prefix

MAX_NAME = 200
MAX_MESSAGE = 500
NO_WATERMARK = -9223372036854775808  # Long.MIN_VALUE: no watermark received yet


def iso(ms: Any) -> str | None:
    """Epoch milliseconds to an ISO 8601 UTC string; None for unset values."""
    if not isinstance(ms, (int, float)) or ms <= 0:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="seconds")


def truncate(text: Any, limit: int) -> Any:
    if not isinstance(text, str) or len(text) <= limit:
        return text
    return text[:limit] + f"... [{len(text) - limit} more chars]"


def number(value: Any) -> float | int | None:
    """Parse a metric value. NaN and infinities become None."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        out = value
    elif isinstance(value, str):
        try:
            out = float(value)
        except ValueError:
            return None
        if out.is_integer() and "." not in value and "e" not in value.lower():
            out = int(value)
    else:
        return None
    if isinstance(out, float) and (math.isnan(out) or math.isinf(out)):
        return None
    return out


def page(items: list[Any], limit: int, offset: int = 0) -> dict[str, Any]:
    """A slice of ``items`` with the bookkeeping a caller needs to page."""
    limit = max(1, limit)
    offset = max(0, offset)
    chunk = items[offset : offset + limit]
    out: dict[str, Any] = {"total": len(items), "offset": offset, "returned": len(chunk)}
    if offset + len(chunk) < len(items):
        out["next_offset"] = offset + len(chunk)
    return out | {"items": chunk}


# -- exceptions ---------------------------------------------------------------


def parse_stacktrace(trace: str | None, max_frames: int = 5) -> dict[str, Any]:
    """Split a Java stack trace into its exception, causes and a few frames.

    ``root_cause`` is the innermost ``Caused by``, which is what usually needs
    fixing; Flink wraps it in messages such as "Recovery is suppressed by ...".
    """
    if not trace:
        return {}
    lines = trace.splitlines()
    header = strip_class_prefix(lines[0].strip())
    causes: list[tuple[str, int]] = []
    for idx, ln in enumerate(lines):
        s = ln.strip()
        if s.startswith("Caused by: "):
            causes.append((strip_class_prefix(s[len("Caused by: ") :]), idx))
    root, root_idx = causes[-1] if causes else (header, 0)
    frames = []
    for ln in lines[root_idx + 1 :]:
        s = ln.strip()
        if s.startswith("at "):
            frames.append(s[3:])
            if len(frames) >= max_frames:
                break
        elif frames:
            break
    out: dict[str, Any] = {
        "exception": truncate(header, MAX_MESSAGE),
        "root_cause": truncate(root, MAX_MESSAGE),
    }
    if len(causes) > 1:
        out["cause_chain"] = [truncate(c, MAX_MESSAGE) for c, _ in causes[-5:]]
    if frames:
        out["root_cause_frames"] = frames
    return out


def summarize_exceptions(data: dict[str, Any], limit: int) -> dict[str, Any]:
    history = (data.get("exceptionHistory") or {}).get("entries") or []
    entries = []
    for entry in history[:limit]:
        item: dict[str, Any] = {
            "time": iso(entry.get("timestamp")),
            "task": truncate(entry.get("taskName"), MAX_NAME),
            "location": entry.get("endpoint")
            or entry.get("location")
            or entry.get("taskManagerId"),
        }
        item |= parse_stacktrace(entry.get("stacktrace"))
        labels = entry.get("failureLabels")
        if labels:
            item["failure_labels"] = labels
        concurrent = entry.get("concurrentExceptions") or []
        if concurrent:
            item["concurrent_exceptions"] = len(concurrent)
        entries.append({k: v for k, v in item.items() if v is not None})
    out: dict[str, Any] = {}
    root = data.get("root-exception")
    if root:
        out["latest"] = {"time": iso(data.get("timestamp"))} | parse_stacktrace(root)
    elif entries:
        out["latest"] = entries[0]
    out["history_total"] = len(history)
    out["history"] = entries
    if len(history) > limit or (data.get("exceptionHistory") or {}).get("truncated"):
        out["history_truncated"] = True
    return out


# -- jobs ---------------------------------------------------------------------


def summarize_job_overview(job: dict[str, Any]) -> dict[str, Any]:
    tasks = job.get("tasks") or {}
    return {
        "job_id": job.get("jid"),
        "name": truncate(job.get("name"), MAX_NAME),
        "state": job.get("state"),
        "start_time": iso(job.get("start-time")),
        "end_time": iso(job.get("end-time")),
        "duration_s": _seconds(job.get("duration")),
        "tasks_total": tasks.get("total"),
        "tasks_running": tasks.get("running"),
        "tasks_failed": tasks.get("failed"),
    }


def _seconds(ms: Any) -> float | None:
    if not isinstance(ms, (int, float)) or ms < 0:
        return None
    return round(ms / 1000, 1)


def vertex_topology(job: dict[str, Any]) -> dict[str, list[str]]:
    """Vertex id -> ids of its upstream vertices, from the job plan."""
    nodes = (job.get("plan") or {}).get("nodes") or []
    return {n["id"]: [i["id"] for i in n.get("inputs") or [] if "id" in i] for n in nodes}


def summarize_job(job: dict[str, Any]) -> dict[str, Any]:
    upstream = vertex_topology(job)
    vertices = []
    for v in job.get("vertices") or []:
        metrics = v.get("metrics") or {}
        tasks = {k.lower(): n for k, n in (v.get("tasks") or {}).items() if n}
        vertices.append(
            {
                "vertex_id": v.get("id"),
                "name": truncate(v.get("name"), MAX_NAME),
                "status": v.get("status"),
                "parallelism": v.get("parallelism"),
                "max_parallelism": v.get("maxParallelism"),
                "tasks": tasks,
                "inputs": upstream.get(v.get("id"), []),
                "records_in": metrics.get("read-records"),
                "records_out": metrics.get("write-records"),
                "bytes_in": metrics.get("read-bytes"),
                "bytes_out": metrics.get("write-bytes"),
                "busy_ms": metrics.get("accumulated-busy-time"),
                "backpressured_ms": metrics.get("accumulated-backpressured-time"),
                "idle_ms": metrics.get("accumulated-idle-time"),
            }
        )
    return {
        "job_id": job.get("jid"),
        "name": truncate(job.get("name"), MAX_NAME),
        "state": job.get("state"),
        "job_type": job.get("job-type"),
        "stoppable": job.get("isStoppable"),
        "start_time": iso(job.get("start-time")),
        "end_time": iso(job.get("end-time")),
        "duration_s": _seconds(job.get("duration")),
        "max_parallelism": job.get("maxParallelism"),
        "vertex_count": len(vertices),
        "vertices": vertices,
    }


# -- checkpoints --------------------------------------------------------------


def _checkpoint(cp: dict[str, Any] | None) -> dict[str, Any] | None:
    if not cp:
        return None
    out = {
        "id": cp.get("id"),
        "status": cp.get("status"),
        "type": cp.get("checkpoint_type"),
        "savepoint": cp.get("is_savepoint"),
        "trigger_time": iso(cp.get("trigger_timestamp")),
        "duration_ms": cp.get("end_to_end_duration"),
        "checkpointed_size": cp.get("checkpointed_size"),
        "state_size": cp.get("state_size"),
        "acknowledged": f"{cp.get('num_acknowledged_subtasks')}/{cp.get('num_subtasks')}"
        if cp.get("num_subtasks") is not None
        else None,
        "external_path": cp.get("external_path"),
        "failure_time": iso(cp.get("failure_timestamp")),
        "failure_message": truncate(cp.get("failure_message"), MAX_MESSAGE),
        "restore_time": iso(cp.get("restore_timestamp")),
    }
    return {k: v for k, v in out.items() if v is not None}


def summarize_checkpoints(
    stats: dict[str, Any], config: dict[str, Any] | None, history_limit: int
) -> dict[str, Any]:
    latest = stats.get("latest") or {}
    summary = stats.get("summary") or {}
    durations = summary.get("end_to_end_duration") or {}
    sizes = summary.get("checkpointed_size") or {}
    history = stats.get("history") or []
    out: dict[str, Any] = {
        "counts": stats.get("counts"),
        "latest_completed": _checkpoint(latest.get("completed")),
        "latest_failed": _checkpoint(latest.get("failed")),
        "latest_savepoint": _checkpoint(latest.get("savepoint")),
        "latest_restored": _checkpoint(latest.get("restored")),
        "duration_ms": {k: number(durations.get(k)) for k in ("min", "avg", "p99", "max")},
        "checkpointed_size": {k: number(sizes.get(k)) for k in ("min", "avg", "max")},
        "recent": [_checkpoint(cp) for cp in history[:history_limit]],
    }
    if config is not None:
        out["config"] = summarize_checkpoint_config(config)
    return out


def summarize_checkpoint_config(config: dict[str, Any]) -> dict[str, Any]:
    ext = config.get("externalization") or {}
    return {
        "mode": config.get("mode"),
        "interval_ms": config.get("interval"),
        "timeout_ms": config.get("timeout"),
        "min_pause_ms": config.get("min_pause"),
        "max_concurrent": config.get("max_concurrent"),
        "externalized": ext.get("enabled"),
        "state_backend": config.get("state_backend"),
        "checkpoint_storage": config.get("checkpoint_storage"),
        "unaligned": config.get("unaligned_checkpoints"),
        "tolerable_failed_checkpoints": config.get("tolerable_failed_checkpoints"),
        "changelog_enabled": config.get("state_changelog_enabled"),
    }


def checkpointing_enabled(config: dict[str, Any] | None) -> bool:
    if not config:
        return False
    interval = config.get("interval")
    # Flink reports Long.MAX_VALUE (or -1) when periodic checkpoints are off.
    return isinstance(interval, int) and 0 < interval < 9_000_000_000_000_000_000


# -- backpressure and watermarks ----------------------------------------------


def summarize_backpressure(vertex: dict[str, Any], data: dict[str, Any]) -> dict[str, Any]:
    subtasks = data.get("subtasks") or []
    ratios = [number(s.get("ratio")) for s in subtasks]
    busy = [number(s.get("busyRatio")) for s in subtasks]
    idle = [number(s.get("idleRatio")) for s in subtasks]
    level = data.get("backpressureLevel") or data.get("backpressure-level")
    if data.get("status") == "deprecated":
        level = None  # statistics are still being collected
    out = {
        "vertex_id": vertex.get("id"),
        "name": truncate(vertex.get("name"), MAX_NAME),
        "status": data.get("status"),
        "level": level,
        "max_backpressure_ratio": _max(ratios),
        "max_busy_ratio": _max(busy),
        "min_idle_ratio": _min(idle),
        "subtasks": len(subtasks),
    }
    high = [s.get("subtask") for s in subtasks if (s.get("backpressureLevel") or "") == "high"]
    if high:
        out["high_subtasks"] = high[:20]
    return out


def _max(values: list[Any]) -> float | None:
    vals = [v for v in values if v is not None]
    return max(vals) if vals else None


def _min(values: list[Any]) -> float | None:
    vals = [v for v in values if v is not None]
    return min(vals) if vals else None


_SUBTASK_WM = re.compile(r"^(\d+)\.currentInputWatermark$")


def summarize_watermarks(
    vertex: dict[str, Any], data: list[dict[str, Any]], now_ms: int | None
) -> dict[str, Any]:
    per_subtask: dict[int, int | None] = {}
    for item in data or []:
        m = _SUBTASK_WM.match(str(item.get("id", "")))
        if not m:
            continue
        value = number(item.get("value"))
        per_subtask[int(m.group(1))] = (
            None if value is None or value <= NO_WATERMARK else int(value)
        )
    present = [v for v in per_subtask.values() if v is not None]
    missing = sorted(k for k, v in per_subtask.items() if v is None)
    out: dict[str, Any] = {
        "vertex_id": vertex.get("id"),
        "name": truncate(vertex.get("name"), MAX_NAME),
        "subtasks_reporting": len(per_subtask),
        "subtasks_without_watermark": missing[:50],
    }
    if not per_subtask:
        out["note"] = "no input watermark metric (a source vertex, or tasks not running)"
    if present:
        low = min(present)
        out["min_watermark"] = iso(low)
        out["max_watermark"] = iso(max(present))
        out["skew_ms"] = max(present) - low
        if now_ms:
            out["lag_ms"] = max(0, now_ms - low)
    return out


# -- task managers ------------------------------------------------------------


def summarize_taskmanager(tm: dict[str, Any]) -> dict[str, Any]:
    hw = tm.get("hardware") or {}
    total = tm.get("totalResource") or {}
    return {
        "taskmanager_id": tm.get("id"),
        "slots": tm.get("slotsNumber"),
        "free_slots": tm.get("freeSlots"),
        "cpu_cores": hw.get("cpuCores"),
        "physical_memory": hw.get("physicalMemory"),
        "task_heap_mb": total.get("taskHeapMemory"),
        "managed_memory_mb": total.get("managedMemory"),
        "network_memory_mb": total.get("networkMemory"),
        "data_port": tm.get("dataPort"),
        "last_heartbeat": iso(tm.get("timeSinceLastHeartbeat")),
        "blocked": tm.get("blocked"),
    }


def summarize_taskmanager_details(tm: dict[str, Any]) -> dict[str, Any]:
    out = summarize_taskmanager(tm)
    out["memory_configuration"] = tm.get("memoryConfiguration")
    out["free_resource"] = tm.get("freeResource")
    metrics = tm.get("metrics") or {}
    if metrics:
        keep = (
            "heapUsed",
            "heapCommitted",
            "heapMax",
            "nonHeapUsed",
            "directCount",
            "directUsed",
            "mappedUsed",
            "nettyShuffleMemoryAvailable",
            "nettyShuffleMemoryUsed",
            "nettyShuffleMemoryTotal",
        )
        out["metrics"] = {k: metrics.get(k) for k in keep if k in metrics}
        gcs = metrics.get("garbageCollectors") or []
        if gcs:
            out["metrics"]["garbage_collectors"] = gcs
    allocated = tm.get("allocatedSlots") or []
    if allocated:
        out["allocated_slots"] = [
            {"job_id": s.get("jobId"), "resource": s.get("resource")} for s in allocated[:50]
        ]
    return {k: v for k, v in out.items() if v is not None}
