"""Timeline of the fault injector: one JSON object per line in the events file of a run.

Record fields:
- t_start_host_ms, t_end_host_ms: host wall clock (ms since the epoch) before and after the
  operation, the clock used by the application's decision log on the same host;
- t_start_mono_ns, t_end_mono_ns: host monotonic clock (ns), for precise durations;
- duration_ms: t_end_mono_ns - t_start_mono_ns in milliseconds;
- action, target (node name, "all" or null), params (arguments of the operation);
- result: what the operation found or did (e.g. the node owning a slot), null if nothing; a
  failed operation keeps what it found before the failure (e.g. start: the moment of docker start);
- ok, error (null or "ExceptionType: message", with the stderr of a failed command).
The real moment of a fault lies between t_start and t_end. Records are appended when an operation
ends, so with operations running in parallel the file order is not the start order: sort by
t_start_mono_ns.
"""

import json
import time
from pathlib import Path


def now() -> tuple[int, int]:
    """(host wall clock in ms, monotonic clock in ns)."""
    return time.time_ns() // 1_000_000, time.monotonic_ns()


class EventLog:
    """Appends records to the events file; with path None records are discarded."""

    def __init__(self, path: str | Path | None) -> None:
        self.path = Path(path) if path is not None else None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, record: dict[str, object]) -> None:
        if self.path is None:
            return
        # Opened per record: events are rare, and every line is on disk once the operation
        # returns, even if the experiment is interrupted.
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def make_record(
    action: str,
    target: str | None,
    params: dict[str, object],
    start: tuple[int, int],
    end: tuple[int, int],
    error: BaseException | None,
    result: object = None,
) -> dict[str, object]:
    """Builds one record (see the module docstring)."""
    return {
        "t_start_host_ms": start[0],
        "t_end_host_ms": end[0],
        "t_start_mono_ns": start[1],
        "t_end_mono_ns": end[1],
        "duration_ms": round((end[1] - start[1]) / 1e6, 3),
        "action": action,
        "target": target,
        "params": params,
        "result": result,
        "ok": error is None,
        "error": None if error is None else f"{type(error).__name__}: {error}",
    }
