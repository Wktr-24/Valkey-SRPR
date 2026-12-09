"""Metrics of one run, computed from its decision logs, k6 output and fault events.

The key correctness metric is the excess: the largest number of requests of one client admitted
within one window, minus the limit L. It is checked with the semantics of each strategy
(fixed: windows that open at the first admission and last W ms; sliding: any interval
(t - W, t]) on the Valkey server time of the admissions. Decisions taken without Valkey
(fail_open / fail_closed) are counted separately.
"""

import csv
import json
from collections import Counter, defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

HOT_SUFFIX = "-hot"


def percentile(values: Sequence[float], q: float) -> float | None:
    """Nearest-rank percentile of sorted values (None for no values)."""
    if not values:
        return None
    return values[min(len(values) - 1, int(q * len(values)))]


def max_in_sliding_window(times: Sequence[int], window_ms: int) -> int:
    """Largest number of sorted admission times within any interval (t - W, t]."""
    best = low = 0
    for high, t in enumerate(times):
        while times[low] <= t - window_ms:
            low += 1
        best = max(best, high - low + 1)
    return best


def max_in_fixed_window(times: Sequence[int], window_ms: int) -> int:
    """Largest number of sorted admission times within one fixed window [start, start + W),
    where a window opens at the first admission after the previous one has ended."""
    best = count = 0
    start: int | None = None
    for t in times:
        if start is None or t >= start + window_ms:
            start, count = t, 0
        count += 1
        best = max(best, count)
    return best


def owner_of(slot: int, slot_owners: dict[str, list[list[int]]]) -> str:
    """Primary that owned the slot when the run started."""
    for node, ranges in slot_owners.items():
        if any(first <= slot <= last for first, last in ranges):
            return node
    return "?"


def _latency(values: list[int]) -> dict[str, float | None]:
    values.sort()
    return {"p50_us": percentile(values, 0.5), "p99_us": percentile(values, 0.99), "n": len(values)}


def analyze(run_dir: Path) -> dict[str, Any]:
    """Compute the metrics of a run and write them to analysis.json; returns them."""
    run = json.loads((run_dir / "run.json").read_text())
    params = run["params"]
    limit, window = params["limit"], params["window_ms"]
    summary_path = run_dir / "client" / "summary.json"
    k6 = json.loads(summary_path.read_text()) if summary_path.exists() else None
    t0 = k6["setup_data"]["t0"] if k6 else run["marks"].get("load_start", 0)
    main_from = t0 + params.get("warm", 0) * 1000
    faults = [v for k, v in run["marks"].items() if k not in ("load_start", "load_end")]
    fault_at = min(faults) if faults else None

    kinds: dict[str, Counter[str]] = defaultdict(Counter)
    errors: Counter[str] = Counter()
    latency: dict[str, list[int]] = defaultdict(list)
    by_shard: dict[str, Counter[str]] = defaultdict(Counter)
    shard_latency: dict[str, list[int]] = defaultdict(list)
    allows: dict[tuple[str, str], list[int]] = defaultdict(list)
    hot: dict[str, Counter[str]] = defaultdict(Counter)
    hot_fails: dict[str, list[int]] = defaultdict(list)
    hot_ok: dict[str, list[int]] = defaultdict(list)
    timeline: dict[str, dict[int, Counter[str]]] = defaultdict(lambda: defaultdict(Counter))
    main_count = 0
    last_ms = 0
    owners = run.get("slot_owners", {})
    owner_cache: dict[int, str] = {}
    for path in sorted((run_dir / "decisions").glob("*.jsonl")):
        with path.open() as file:
            for line in file:
                r = json.loads(line)
                s, kind, t = r["strategy"], r["decision"], r["app_time_ms"]
                last_ms = max(last_ms, t)
                if r["error_type"]:
                    errors[r["error_type"]] += 1
                if kind == "allow":
                    # naive has no server time; its admissions are placed on the app clock.
                    allows[(r["client_id"], s)].append(r["server_time_ms"] or t)
                if r["client_id"].endswith(HOT_SUFFIX):
                    hot[s][kind] += 1
                    (hot_fails if kind.startswith("fail") else hot_ok)[s].append(t)
                    timeline["hot-" + s][(t - t0) // 1000][kind] += 1
                timeline["all"][(t - t0) // 1000][kind] += 1
                if t < main_from:
                    continue
                main_count += 1
                kinds[s][kind] += 1
                latency[s].append(r["decision_latency_us"])
                slot = r["slot"]
                if slot not in owner_cache:
                    owner_cache[slot] = owner_of(slot, owners)
                shard = owner_cache[slot]
                by_shard[shard][kind] += 1
                if len(faults) >= 2 and faults[0] <= t < faults[1]:
                    shard_latency[shard].append(r["decision_latency_us"])

    excess: dict[str, dict[str, int]] = {}
    for (_client, s), times in allows.items():
        times.sort()
        check = max_in_fixed_window if s == "fixed" else max_in_sliding_window
        worst = check(times, window)
        e = excess.setdefault(s, {"clients_over": 0, "max_in_window": 0, "excess_total": 0})
        e["max_in_window"] = max(e["max_in_window"], worst)
        e["clients_over"] += worst > limit
        e["excess_total"] += max(0, worst - limit)
        if s == "fixed":
            # Same admissions against the ideal sliding window: the error of the algorithm.
            e["max_in_sliding_window"] = max(
                e.get("max_in_sliding_window", 0), max_in_sliding_window(times, window)
            )

    hot_result: dict[str, Any] = {}
    for s, counts in hot.items():
        fails = sorted(hot_fails[s])
        item: dict[str, Any] = {"decisions": dict(counts), "fails": len(fails)}
        if fails:
            item["fail_from_s"] = round((fails[0] - (fault_at or t0)) / 1000, 2)
            item["fail_to_s"] = round((fails[-1] - (fault_at or t0)) / 1000, 2)
            item["unavailable_s"] = round((fails[-1] - fails[0]) / 1000, 2)
        hot_result[s] = item

    duration_s = max(1, (last_ms - main_from)) / 1000
    result: dict[str, Any] = {
        "run_id": run["run_id"],
        "t0_ms": t0,  # start of the load: second 0 of the timeline
        "experiment": run["experiment"],
        "variant": run["variant"],
        "params": {k: v for k, v in params.items() if k != "scenarios"},
        "decisions": {s: dict(c) for s, c in kinds.items()},
        "errors": dict(errors),
        "decided_per_s": round(main_count / duration_s, 1),
        "latency": {s: _latency(v) for s, v in latency.items()},
        "excess": excess,
        "hot": hot_result,
        "by_shard": {n: dict(c) for n, c in by_shard.items()},
        "shard_latency_during_fault": {n: _latency(v) for n, v in shard_latency.items()},
        "timeline": {
            name: {str(sec): dict(c) for sec, c in sorted(per_s.items())}
            for name, per_s in timeline.items()
        },
    }
    if k6:
        m = k6["metrics"]
        d = m.get("http_req_duration{phase:main}", {}).get("values", {})
        requests = m.get("http_reqs{phase:main}", {}).get("values", {}).get("count", 0)
        dropped = m.get("dropped_iterations", {}).get("values", {}).get("count", 0)
        result["client"] = {
            "requests": requests,
            "dropped_iterations": dropped,
            "p50_ms": d.get("med"),
            "p99_ms": d.get("p(99)"),
        }
    requests_csv = run_dir / "client" / "requests.csv"
    if requests_csv.exists():
        statuses: Counter[str] = Counter()
        with requests_csv.open() as file:
            for row in csv.reader(file):
                if len(row) == 8:
                    statuses[row[1]] += 1
        result.setdefault("client", {})["statuses"] = dict(statuses)
    result["summary"] = _summary(result, limit)
    (run_dir / "analysis.json").write_text(json.dumps(result, indent=1))
    return result


def _summary(result: dict[str, Any], limit: int) -> dict[str, Any]:
    """The few numbers printed after a run."""
    return {
        "per_s": result["decided_per_s"],
        "excess": {s: e["max_in_window"] - limit for s, e in result["excess"].items()},
        "fails": {s: h["fails"] for s, h in result["hot"].items()},
        "errors": result["errors"],
        "p99_us": {s: v["p99_us"] for s, v in result["latency"].items()},
    }
