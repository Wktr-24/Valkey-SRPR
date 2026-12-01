"""Atomic strategies and library loading on an autospec GLIDE client (no Valkey needed).

The rate limiting logic itself runs in the Functions library and is covered by the integration
tests; here: FCALL arguments and keys, mapping of the reply to a decision, error propagation and
the loader's behaviour.
"""

import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import create_autospec

import pytest
from fake_valkey import FakeCluster
from glide import ConnectionError as GlideConnectionError
from glide import GlideClient, GlideClusterClient
from glide import TimeoutError as GlideTimeoutError

from srpr.limiter import Decision, LimiterUnavailable, functions
from srpr.limiter.functions import (
    LIBRARY_NAME,
    FixedWindowStrategy,
    LibraryLoader,
    SlidingWindowStrategy,
    is_missing_library,
    library_code,
    to_decision,
)
from srpr.store import ValkeyStore

SOURCE = Path(__file__).resolve().parents[1] / "src" / "srpr" / "limiter" / "ratelimit.lua"


def cluster_client() -> Any:
    return create_autospec(GlideClusterClient, instance=True)


def test_library_code_is_the_packaged_lua_file() -> None:
    code = library_code()
    assert code == SOURCE.read_text(encoding="utf-8")
    assert code.startswith(f"#!lua name={LIBRARY_NAME}\n")


@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        ([1, 1, 60000, 17], Decision(True, 1, 100, 99, 60000, 17)),
        ([1, 100, 5, 18], Decision(True, 100, 100, 0, 5, 18)),
        ([0, 100, 1500, 19], Decision(False, 100, 100, 0, 1500, 19)),
        # After the limit was lowered during a window count may exceed it.
        ([0, 120, 1500, 20], Decision(False, 120, 100, 0, 1500, 20)),
    ],
)
def test_to_decision(reply: list[int], expected: Decision) -> None:
    assert to_decision(reply, 100) == expected


@pytest.mark.parametrize("reply", [None, b"OK", [1, 2, 3], [1, 2, 3, 4, 5], [1, 2, 3, b"4"]])
def test_to_decision_rejects_unexpected_replies(reply: Any) -> None:
    with pytest.raises(ValueError, match="unexpected reply"):
        to_decision(reply, 100)


async def test_fixed_calls_rl_fixed_on_the_fixed_window_key() -> None:
    client = cluster_client()
    client.fcall.return_value = [0, 100, 1500, 17]
    strategy = FixedWindowStrategy(ValkeyStore(client), 100, 60000)
    assert strategy.name == "fixed"
    decision = await strategy.decide("alice", "req-1")
    assert decision == Decision(False, 100, 100, 0, 1500, 17)
    client.fcall.assert_awaited_once_with(
        "rl_fixed", keys=["rl:{alice}:fw"], arguments=["100", "60000"]
    )


async def test_sliding_calls_rl_sliding_with_the_request_id() -> None:
    client = cluster_client()
    client.fcall.return_value = [1, 3, 59000, 17]
    strategy = SlidingWindowStrategy(ValkeyStore(client), 100, 60000)
    assert strategy.name == "sliding"
    decision = await strategy.decide("alice", "req-1")
    assert decision == Decision(True, 3, 100, 97, 59000, 17)
    client.fcall.assert_awaited_once_with(
        "rl_sliding", keys=["rl:{alice}:sw"], arguments=["100", "60000", "req-1"]
    )


@pytest.mark.parametrize("strategy_class", [FixedWindowStrategy, SlidingWindowStrategy])
async def test_strategy_errors_are_limiter_unavailable(strategy_class: Any) -> None:
    client = cluster_client()
    client.fcall.side_effect = GlideTimeoutError("timed out")
    strategy = strategy_class(ValkeyStore(client), 100, 60000)
    with pytest.raises(LimiterUnavailable) as info:
        await strategy.decide("alice", "req-1")
    assert info.value.error_type == "timeout"


NODES = ("172.25.0.11:6379", "172.25.0.12:6379")


async def test_load_replaces_the_library_on_all_primaries() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    assert loader.loaded is False
    await loader.load()
    assert loader.loaded is True
    assert sorted(cluster.loads) == [(node, "code", True) for node in NODES]


async def test_failed_load_leaves_loaded_false() -> None:
    cluster = FakeCluster(*NODES)
    cluster.errors["172.25.0.12:6379"] = GlideConnectionError("broken pipe")
    loader = LibraryLoader(cluster.store(), "code")
    with pytest.raises(LimiterUnavailable):
        await loader.load()
    assert loader.loaded is False


async def test_ensure_loads_when_not_loaded_yet() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    await loader.ensure()
    assert loader.loaded is True
    cluster.client.function_list.assert_not_awaited()
    assert len(cluster.loads) == 2


async def test_ensure_only_checks_when_the_library_is_present() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    await loader.load()
    await loader.ensure()
    assert len(cluster.loads) == 2
    assert cluster.client.function_list.await_count == 2


async def test_ensure_reloads_a_missing_library(caplog: pytest.LogCaptureFixture) -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    await loader.load()
    # e.g. a primary that came back empty before a failover
    cluster.library["172.25.0.12:6379"] = False
    await loader.ensure()
    assert len(cluster.loads) == 4
    assert cluster.library["172.25.0.12:6379"] is True
    assert any("missing" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING)


async def test_retry_until_loaded_with_growing_delay(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = create_autospec(GlideClient, instance=True)
    client.function_load.side_effect = [
        GlideConnectionError("refused"),
        GlideTimeoutError("timed out"),
        GlideTimeoutError("timed out"),
        GlideTimeoutError("timed out"),
        LIBRARY_NAME.encode(),
    ]
    delays: list[float] = []
    sleep = asyncio.sleep

    async def record_sleep(delay: float) -> None:
        delays.append(delay)
        await sleep(0)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    loader = LibraryLoader(ValkeyStore(client), "code", retry_initial_s=0.5, retry_max_s=2.0)
    with caplog.at_level(logging.INFO):
        with pytest.raises(LimiterUnavailable):
            await loader.load()
        await loader.retry_until_loaded()
    assert loader.loaded is True
    assert client.function_load.await_count == 5
    assert delays == [0.5, 1.0, 2.0, 2.0]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert [w.split(",")[0] for w in warnings] == [
        "cannot load the Functions library (attempt 2",
        "cannot load the Functions library (attempt 3",
        "cannot load the Functions library (attempt 4",
    ]
    assert warnings[0].endswith("next in 1.0 s): timeout: timed out")
    assert any("loaded on every primary" in r.getMessage() for r in caplog.records)


async def test_retry_until_loaded_ends_when_loaded_meanwhile() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code", retry_initial_s=0.01)
    await loader.load()
    await loader.retry_until_loaded()
    assert len(cluster.loads) == 2


NOT_FOUND = "An error was signalled by the server: - ResponseError: Function not found"


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (LimiterUnavailable("server", NOT_FOUND), True),
        (
            LimiterUnavailable(
                "server", "An error was signalled by the server: - ResponseError: ERR rl_fixed: x"
            ),
            False,
        ),
        (LimiterUnavailable("timeout", "timed out"), False),
    ],
)
def test_is_missing_library(exc: LimiterUnavailable, expected: bool) -> None:
    assert is_missing_library(exc) is expected


def standalone_loader(**kwargs: Any) -> tuple[Any, LibraryLoader]:
    client = create_autospec(GlideClient, instance=True)
    client.function_load.return_value = LIBRARY_NAME.encode()
    return client, LibraryLoader(ValkeyStore(client), "code", **kwargs)


async def settle() -> None:
    """Let background tasks of the loader run (the fake client answers at once)."""
    for _ in range(20):
        await asyncio.sleep(0)


class SlowLoad:
    """FUNCTION LOAD of a client mock that answers only after ``release`` is set."""

    def __init__(self, client: Any) -> None:
        self.release = asyncio.Event()
        self.error: Exception | None = None
        client.function_load.side_effect = self._answer

    async def _answer(self, *_: Any, **__: Any) -> bytes:
        await self.release.wait()
        if self.error is not None:
            raise self.error
        return LIBRARY_NAME.encode()


async def test_all_recovery_paths_share_one_load() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code", retry_initial_s=0)
    await loader.load()
    cluster.library["172.25.0.12:6379"] = False
    cluster.client.function_load.reset_mock()
    slow = SlowLoad(cluster.client)
    loader.reload_soon()  # a failing decision
    await settle()
    probes = [asyncio.create_task(loader.ensure()) for _ in range(2)]  # two readiness checks
    loader.loaded = False
    loader.start_retrying()  # the retry after a failed startup
    await settle()
    assert cluster.client.function_load.await_count == len(NODES)  # one load: once per primary
    assert not any(probe.done() for probe in probes)  # the probes wait for its result
    slow.release.set()
    await asyncio.gather(*probes)
    await settle()
    assert loader.loaded is True
    assert cluster.client.function_load.await_count == len(NODES)
    await loader.stop()


async def test_waiting_callers_share_the_error_and_the_next_load_starts_anew() -> None:
    client, loader = standalone_loader()
    slow = SlowLoad(client)
    slow.error = GlideTimeoutError("timed out")
    waiting = [asyncio.create_task(loader.load()) for _ in range(3)]
    await settle()
    slow.release.set()
    results = await asyncio.gather(*waiting, return_exceptions=True)
    assert [type(result) for result in results] == [LimiterUnavailable] * 3
    assert client.function_load.await_count == 1
    slow.error = None
    await loader.load()
    assert client.function_load.await_count == 2
    assert loader.loaded is True


async def start_held_load(cluster: FakeCluster, loader: LibraryLoader) -> asyncio.Event:
    """Start a background load of the current topology that hangs until the event is set."""
    release = asyncio.Event()
    answer = cluster.client.function_load.side_effect

    async def held(*args: Any, **kwargs: Any) -> bytes:
        await release.wait()
        return answer(*args, **kwargs)

    cluster.client.function_load.side_effect = held
    loader.reload_soon()
    await settle()
    cluster.client.function_load.side_effect = answer  # later loads answer at once
    return release


@pytest.mark.parametrize("old_load_fails", [False, True])
async def test_joined_load_of_another_topology_is_followed_by_an_own_one(
    old_load_fails: bool,
) -> None:
    cluster = FakeCluster(*NODES)
    cluster.library[NODES[1]] = False
    owner_is_old = "a 172.25.0.11:6379@16379 master - 0 0 1 connected 0-16383\n"
    cluster.views = dict.fromkeys(NODES, owner_is_old)
    loader = LibraryLoader(cluster.store(), "code")
    release = await start_held_load(cluster, loader)  # goes to .11 only
    if old_load_fails:
        cluster.errors[NODES[0]] = GlideTimeoutError("timed out")
    loader.loaded = True
    # Meanwhile .12 has taken over all slots.
    probe = asyncio.create_task(loader.ensure([("172.25.0.12", 6379)]))
    await settle()
    assert not probe.done()
    assert cluster.loads == []  # one at a time: the probe's own load waits for the old one
    release.set()
    await probe
    assert cluster.loads[-1] == (NODES[1], "code", True)
    assert cluster.library[NODES[1]] is True
    assert len(cluster.loads) == (1 if old_load_fails else 2)
    await loader.stop()


async def test_own_load_after_a_joined_one_reports_its_error() -> None:
    cluster = FakeCluster(*NODES)
    cluster.library[NODES[1]] = False
    cluster.views = dict.fromkeys(NODES, "a 172.25.0.11:6379@1 master - 0 0 1 connected 0-16383\n")
    loader = LibraryLoader(cluster.store(), "code")
    release = await start_held_load(cluster, loader)
    probe = asyncio.create_task(loader.load([("172.25.0.12", 6379)]))
    await settle()
    cluster.errors[NODES[1]] = GlideTimeoutError("timed out")
    release.set()
    with pytest.raises(LimiterUnavailable, match="172.25.0.12:6379"):
        await probe
    await loader.stop()


async def test_joined_load_that_covers_the_topology_is_enough() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    release = await start_held_load(cluster, loader)  # goes to both nodes
    probes = [
        asyncio.create_task(loader.load(primaries))
        for primaries in ([("172.25.0.12", 6379)], [("172.25.0.12", 6379), ("172.25.0.11", 6379)])
    ]
    await settle()
    release.set()
    await asyncio.gather(*probes)
    assert len(cluster.loads) == len(NODES)
    await loader.stop()


async def test_cancelled_caller_does_not_cancel_the_shared_load() -> None:
    client, loader = standalone_loader()
    slow = SlowLoad(client)
    cancelled, waiting = (asyncio.create_task(loader.load()) for _ in range(2))
    await settle()
    cancelled.cancel()
    await settle()
    assert cancelled.cancelled()
    slow.release.set()
    await waiting
    assert loader.loaded is True
    assert client.function_load.await_count == 1


async def test_reload_soon_loads_in_the_background() -> None:
    cluster = FakeCluster(*NODES)
    loader = LibraryLoader(cluster.store(), "code")
    await loader.load()
    cluster.library["172.25.0.12:6379"] = False
    loader.reload_soon()
    # Nothing happens inside the call: the caller (a request handler) is not delayed.
    assert len(cluster.loads) == 2
    await settle()
    assert len(cluster.loads) == 4
    assert cluster.library["172.25.0.12:6379"] is True


async def test_reload_soon_runs_one_reload_at_a_time() -> None:
    client, loader = standalone_loader(reload_interval_s=0)
    release = asyncio.Event()

    async def slow_load(*_: Any, **__: Any) -> bytes:
        await release.wait()
        return LIBRARY_NAME.encode()

    client.function_load.side_effect = slow_load
    for _ in range(5):
        loader.reload_soon()
    await settle()
    assert client.function_load.await_count == 1
    release.set()
    await settle()
    assert loader.loaded is True
    loader.reload_soon()
    await settle()
    assert client.function_load.await_count == 2
    await loader.stop()


async def test_reload_soon_is_rate_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [100.0]
    # Only the loader's clock: the event loop keeps the real one.
    monkeypatch.setattr(functions, "time", SimpleNamespace(monotonic=lambda: now[0]))
    client, loader = standalone_loader(reload_interval_s=1.0)
    loader.reload_soon()
    await settle()
    now[0] += 0.5
    loader.reload_soon()
    await settle()
    assert client.function_load.await_count == 1
    now[0] += 0.6
    loader.reload_soon()
    await settle()
    assert client.function_load.await_count == 2


async def test_failed_reload_is_logged_not_raised(caplog: pytest.LogCaptureFixture) -> None:
    client, loader = standalone_loader()
    client.function_load.side_effect = GlideTimeoutError("timed out")
    loader.reload_soon()
    await settle()
    assert loader.loaded is False
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == [
        "Function not found in a decision, loading the Functions library again",
        "cannot load the Functions library: timeout: timed out",
    ]
    await loader.stop()


async def test_stop_cancels_background_loads() -> None:
    client, loader = standalone_loader()
    blocked = asyncio.Event()

    async def hanging_load(*_: Any, **__: Any) -> bytes:
        await blocked.wait()
        return LIBRARY_NAME.encode()

    client.function_load.side_effect = hanging_load
    loader.start_retrying()
    loader.reload_soon()
    await settle()
    async with asyncio.timeout(1):
        await loader.stop()
    assert loader.loaded is False


async def test_stop_logs_a_failed_task_and_does_not_raise(
    caplog: pytest.LogCaptureFixture,
) -> None:
    client, loader = standalone_loader()
    # Not a GLIDE error, so nothing on the way turns it into LimiterUnavailable.
    client.function_load.side_effect = RuntimeError("bug")
    loader.reload_soon()
    await settle()
    await loader.stop()
    [error] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert error.getMessage() == "background library load failed"
    assert error.exc_info is not None and isinstance(error.exc_info[1], RuntimeError)
