"""Buffered JSONL decision log."""

import asyncio
import contextlib
import json
import logging
import os
from dataclasses import asdict, fields
from pathlib import Path

import pytest

from srpr.decision_log import DecisionLog, DecisionRecord, to_line

FIELDS = [
    "run_id",
    "instance",
    "request_id",
    "client_request_id",
    "client_id",
    "strategy",
    "decision",
    "count",
    "limit",
    "window_ms",
    "server_time_ms",
    "app_time_ms",
    "decision_latency_us",
    "slot",
    "error_type",
    "error",
]


def record(n: int) -> DecisionRecord:
    return DecisionRecord(
        run_id="r1",
        instance="app-1",
        request_id=f"req-{n}",
        client_request_id=None,
        client_id="alice",
        strategy="test",
        decision="allow",
        count=n,
        limit=100,
        window_ms=60000,
        server_time_ms=1_700_000_000_000 + n,
        app_time_ms=1_700_000_000_000,
        decision_latency_us=42,
        slot=749,
        error_type=None,
        error=None,
    )


def read_lines(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_record_fields_match_the_log_format() -> None:
    assert [f.name for f in fields(DecisionRecord)] == FIELDS


async def test_close_writes_everything_in_order(tmp_path: Path) -> None:
    path = tmp_path / "decisions" / "app-1.jsonl"  # parent directory does not exist yet
    log = DecisionLog(path, flush_interval_s=60)
    await log.open()
    for n in range(5):
        log.write(record(n))
    await log.close()
    lines = read_lines(path)
    assert [line["request_id"] for line in lines] == [f"req-{n}" for n in range(5)]
    assert list(lines[0]) == FIELDS
    assert lines[0]["client_request_id"] is None


async def test_periodic_flush_without_close(tmp_path: Path) -> None:
    path = tmp_path / "app-1.jsonl"
    log = DecisionLog(path, flush_interval_s=0.01)
    await log.open()
    log.write(record(1))
    for _ in range(100):
        await asyncio.sleep(0.01)
        if path.read_text():
            break
    assert len(read_lines(path)) == 1
    await log.close()


async def test_full_batch_is_flushed_early(tmp_path: Path) -> None:
    path = tmp_path / "app-1.jsonl"
    log = DecisionLog(path, flush_interval_s=60, batch_size=3)
    await log.open()
    for n in range(3):
        log.write(record(n))
    for _ in range(100):
        await asyncio.sleep(0.01)
        if path.read_text():
            break
    assert len(read_lines(path)) == 3
    await log.close()


async def test_reopening_appends(tmp_path: Path) -> None:
    path = tmp_path / "app-1.jsonl"
    for n in range(2):
        log = DecisionLog(path)
        await log.open()
        log.write(record(n))
        await log.close()
    assert [line["request_id"] for line in read_lines(path)] == ["req-0", "req-1"]


def test_line_is_compact_json_of_all_fields() -> None:
    r = DecisionRecord(**{**asdict(record(7)), "error_type": "server", "error": 'zażółć "x"'})
    line = to_line(r)
    assert line.endswith("\n") and "\n" not in line[:-1]
    assert line == json.dumps(asdict(r), separators=(",", ":")) + "\n"


class Exited(Exception):
    """Raised by the os._exit replacement, so the writer task stops instead of the test run."""


@pytest.mark.skipif(not Path("/dev/full").exists(), reason="needs /dev/full (Linux)")
async def test_write_error_is_critical_and_exits(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    exit_codes: list[int] = []

    def fake_exit(code: int) -> None:
        exit_codes.append(code)
        raise Exited

    monkeypatch.setattr(os, "_exit", fake_exit)
    # Every write to /dev/full fails with ENOSPC, like a full disk.
    log = DecisionLog(Path("/dev/full"), flush_interval_s=60, batch_size=2)
    await log.open()
    log.write(record(1))
    log.write(record(2))
    with pytest.raises(Exited):
        await log.close()
    assert exit_codes == [1]
    [critical] = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    assert "batch of 2 records" in critical.getMessage()
    assert critical.exc_info is not None
    assert isinstance(critical.exc_info[1], OSError)
    # The process would be gone by now; close the file here so the failed batch still in its
    # buffer is not written again (and reported as an unraisable error) at garbage collection.
    with contextlib.suppress(OSError):
        assert log._file is not None
        log._file.close()
