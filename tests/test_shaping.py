from __future__ import annotations

from mcp_server_flink.shaping import (
    NO_WATERMARK,
    checkpointing_enabled,
    iso,
    number,
    page,
    parse_stacktrace,
    summarize_backpressure,
    summarize_checkpoints,
    summarize_exceptions,
    summarize_job,
    summarize_watermarks,
    truncate,
    vertex_topology,
)

from .conftest import SINK_VERTEX, SOURCE_VERTEX, load


def test_iso() -> None:
    assert iso(0) is None
    assert iso(-1) is None
    assert iso(None) is None
    assert iso(1_700_000_000_000) == "2023-11-14T22:13:20+00:00"


def test_truncate() -> None:
    assert truncate("abc", 5) == "abc"
    assert truncate("abcdef", 3) == "abc... [3 more chars]"
    assert truncate(None, 3) is None


def test_number() -> None:
    assert number("12") == 12
    assert number("1.5") == 1.5
    assert number("NaN") is None
    assert number(float("inf")) is None
    assert number("x") is None
    assert number(True) is None
    assert number(3) == 3


def test_page() -> None:
    p = page(list(range(10)), 3, 3)
    assert p == {"total": 10, "offset": 3, "returned": 3, "next_offset": 6, "items": [3, 4, 5]}
    last = page(list(range(10)), 5, 8)
    assert "next_offset" not in last
    assert last["items"] == [8, 9]


def test_parse_stacktrace_finds_innermost_cause() -> None:
    trace = (
        "org.apache.flink.runtime.JobException: Recovery is suppressed\n"
        "\tat a.B.c(B.java:1)\n"
        "Caused by: java.lang.RuntimeException: wrapper\n"
        "\tat d.E.f(E.java:2)\n"
        "Caused by: java.lang.NumberFormatException: For input string: 'x'\n"
        "\tat g.H.i(H.java:3)\n"
        "\tat j.K.l(K.java:4)\n"
        "\t... 5 more\n"
    )
    out = parse_stacktrace(trace)
    assert out["exception"] == "JobException: Recovery is suppressed"
    assert out["root_cause"] == "NumberFormatException: For input string: 'x'"
    assert out["cause_chain"] == ["RuntimeException: wrapper", out["root_cause"]]
    assert out["root_cause_frames"] == ["g.H.i(H.java:3)", "j.K.l(K.java:4)"]


def test_parse_stacktrace_without_causes() -> None:
    out = parse_stacktrace("java.lang.IllegalStateException: boom\n\tat a.B.c(B.java:1)")
    assert out["root_cause"] == "IllegalStateException: boom"
    assert "cause_chain" not in out
    assert parse_stacktrace(None) == {}


def test_summarize_exceptions_real_failure() -> None:
    out = summarize_exceptions(load("exceptions_failed"), limit=2)
    assert out["latest"]["root_cause"].startswith("NumberFormatException")
    assert out["history_total"] == 3
    assert len(out["history"]) == 2
    assert out["history_truncated"] is True
    for entry in out["history"]:
        assert "stacktrace" not in entry
        assert len(entry["root_cause_frames"]) <= 5


def test_summarize_exceptions_none() -> None:
    out = summarize_exceptions(load("exceptions_none"), limit=5)
    assert out == {"history_total": 0, "history": []}


def test_summarize_job() -> None:
    out = summarize_job(load("job_running"))
    assert out["state"] == "RUNNING"
    assert out["vertex_count"] == 2
    sink = next(v for v in out["vertices"] if v["vertex_id"] == SINK_VERTEX)
    assert sink["inputs"] == [SOURCE_VERTEX]
    assert sink["tasks"] == {"running": 1}
    assert "plan" not in out


def test_vertex_topology() -> None:
    topo = vertex_topology(load("job_running"))
    assert topo == {SINK_VERTEX: [SOURCE_VERTEX], SOURCE_VERTEX: []}


def test_summarize_checkpoints() -> None:
    out = summarize_checkpoints(load("checkpoints"), load("checkpoint_config"), 2)
    assert out["counts"]["completed"] > 0
    assert out["latest_completed"]["status"] == "COMPLETED"
    assert out["latest_failed"] is None
    assert len(out["recent"]) == 2
    assert out["config"]["interval_ms"] == 2000
    assert out["config"]["mode"] == "exactly_once"


def test_checkpointing_enabled() -> None:
    assert checkpointing_enabled({"interval": 2000})
    assert not checkpointing_enabled({"interval": 9223372036854775807})
    assert not checkpointing_enabled({"interval": -1})
    assert not checkpointing_enabled(None)


def test_summarize_backpressure() -> None:
    out = summarize_backpressure({"id": SOURCE_VERTEX, "name": "src"}, load("backpressure"))
    assert out["level"] == "ok"
    assert out["max_backpressure_ratio"] == 0.0
    assert out["max_busy_ratio"] is None  # "NaN" in the response
    high = {
        "status": "ok",
        "backpressureLevel": "high",
        "subtasks": [
            {"subtask": 0, "backpressureLevel": "high", "ratio": 0.9, "busyRatio": 0.1},
            {"subtask": 1, "backpressureLevel": "ok", "ratio": 0.0, "busyRatio": 0.2},
        ],
    }
    out = summarize_backpressure({"id": "v", "name": "x"}, high)
    assert out["max_backpressure_ratio"] == 0.9
    assert out["high_subtasks"] == [0]


def test_summarize_watermarks() -> None:
    data = load("watermarks")
    wm = int(data[0]["value"])
    out = summarize_watermarks({"id": SINK_VERTEX, "name": "sink"}, data, wm + 5000)
    assert out["subtasks_reporting"] == 1
    assert out["lag_ms"] == 5000
    assert out["skew_ms"] == 0
    assert out["subtasks_without_watermark"] == []


def test_summarize_watermarks_idle_subtask() -> None:
    data = [
        {"id": "0.currentInputWatermark", "value": "1700000000000"},
        {"id": "1.currentInputWatermark", "value": str(NO_WATERMARK)},
        {"id": "0.somethingElse", "value": "1"},
    ]
    out = summarize_watermarks({"id": "v", "name": "x"}, data, None)
    assert out["subtasks_reporting"] == 2
    assert out["subtasks_without_watermark"] == [1]
    assert "lag_ms" not in out


def test_summarize_watermarks_source_vertex() -> None:
    out = summarize_watermarks({"id": "v", "name": "x"}, [], 1)
    assert out["subtasks_reporting"] == 0
    assert "note" in out
