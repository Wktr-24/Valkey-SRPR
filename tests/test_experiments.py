"""Correctness metrics of the experiment analysis (no Docker, no Valkey)."""

import json
from pathlib import Path

from srpr.experiments.analysis import (
    analyze,
    max_in_fixed_window,
    max_in_sliding_window,
    owner_of,
    percentile,
)


def test_sliding_window_counts_half_open_interval() -> None:
    # An admission at t - W has left the window (t - W, t].
    assert max_in_sliding_window([0, 5, 10], 10) == 2
    assert max_in_sliding_window([0, 5, 9], 10) == 3
    assert max_in_sliding_window([], 10) == 0


def test_fixed_window_opens_at_first_admission() -> None:
    # [0, 10) holds 0 and 9; 10 opens a new window. Full windows back to back put more than
    # L admissions into one sliding window, but never more than L into one fixed window.
    times = [0, 9, 10, 11]
    assert max_in_fixed_window(times, 10) == 2
    assert max_in_sliding_window(times, 10) == 3


def test_percentile_and_owner() -> None:
    assert percentile([1, 2, 3, 4], 0.5) == 3
    assert percentile([], 0.5) is None
    owners = {"valkey-1": [[0, 5460]], "valkey-2": [[5461, 10922]]}
    assert owner_of(5461, owners) == "valkey-2"
    assert owner_of(16000, owners) == "?"


def _record(**fields: object) -> str:
    base = {
        "run_id": "r",
        "instance": "app-1",
        "request_id": "x",
        "client_request_id": None,
        "client_id": "r-hot",
        "strategy": "sliding",
        "decision": "allow",
        "count": 1,
        "limit": 2,
        "window_ms": 1000,
        "server_time_ms": 0,
        "app_time_ms": 0,
        "decision_latency_us": 100,
        "slot": 1,
        "error_type": None,
        "error": None,
    }
    return json.dumps(base | fields) + "\n"


def test_analyze_reports_excess_and_outage(tmp_path: Path) -> None:
    run = {
        "run_id": "r",
        "experiment": "E3",
        "variant": "test",
        "params": {"limit": 2, "window_ms": 1000},
        "marks": {"load_start": 0, "kill": 100},
        "slot_owners": {"valkey-1": [[0, 16383]]},
    }
    (tmp_path / "run.json").write_text(json.dumps(run))
    (tmp_path / "decisions").mkdir()
    lines = [
        _record(server_time_ms=10, app_time_ms=10),
        _record(server_time_ms=20, app_time_ms=20),
        _record(decision="fail_open", server_time_ms=None, app_time_ms=200, error_type="timeout"),
        _record(decision="fail_open", server_time_ms=None, app_time_ms=1200, error_type="timeout"),
        # A third admission within 1 s of the first two: one over the limit of 2.
        _record(server_time_ms=900, app_time_ms=1500),
        _record(decision="deny", server_time_ms=950, app_time_ms=1600),
    ]
    (tmp_path / "decisions" / "app-1.jsonl").write_text("".join(lines))
    result = analyze(tmp_path)
    assert result["excess"]["sliding"]["max_in_window"] == 3
    assert result["excess"]["sliding"]["clients_over"] == 1
    hot = result["hot"]["sliding"]
    assert hot["fails"] == 2
    assert hot["fail_from_s"] == 0.1 and hot["unavailable_s"] == 1.0
    assert result["errors"] == {"timeout": 2}
    assert result["by_shard"]["valkey-1"]["fail_open"] == 2
