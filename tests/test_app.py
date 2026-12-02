"""HTTP API, FAIL_MODE, decision log records and readiness without Valkey.

A test strategy returns a prepared decision or raises ``LimiterUnavailable``; the GLIDE
client behind the store is an autospec mock.
"""

import asyncio
import json
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import create_autospec

import pytest
from aiohttp.test_utils import TestClient
from fake_valkey import FakeCluster
from glide import ConnectionError as GlideConnectionError
from glide import GlideClient
from glide import TimeoutError as GlideTimeoutError
from pytest_aiohttp import AiohttpClient

from srpr import app as srpr_app
from srpr.app import LIBRARY, STRATEGIES, create_app
from srpr.config import Config, FailMode
from srpr.limiter import Decision, LimiterUnavailable
from srpr.limiter.functions import (
    LIBRARY_NAME,
    FixedWindowStrategy,
    SlidingWindowStrategy,
    library_code,
)
from srpr.limiter.keys import client_slot
from srpr.store import ValkeyStore

ALLOW = Decision(allowed=True, count=3, limit=100, remaining=97, reset_ms=59000, server_time_ms=17)
DENY = Decision(allowed=False, count=100, limit=100, remaining=0, reset_ms=1500, server_time_ms=18)
DOWN = LimiterUnavailable("timeout", "timed out")
CLIENT = {"X-Client-Id": "alice"}
# FUNCTION LIST LIBRARYNAME ratelimit of a node that has the library / does not have it.
HAS_LIBRARY = [{b"library_name": LIBRARY_NAME.encode(), b"engine": b"LUA", b"functions": []}]
NO_LIBRARY: list[Any] = []


class FakeStrategy:
    """Strategy with a fixed outcome that records its calls."""

    def __init__(self, outcome: Decision | Exception, delay_s: float = 0.0) -> None:
        self.name = "test"
        self.outcome = outcome
        self.delay_s = delay_s
        self.calls: list[tuple[str, str]] = []
        self.called = asyncio.Event()

    async def decide(self, client_id: str, request_id: str) -> Decision:
        self.calls.append((client_id, request_id))
        self.called.set()
        if self.delay_s:
            await asyncio.sleep(self.delay_s)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


type Client = TestClient[Any, Any]
type Start = Callable[..., Awaitable[Client]]


@pytest.fixture
def config(tmp_path: Path) -> Config:
    return Config(
        instance_id="app-1",
        valkey_mode="standalone",
        valkey_nodes=(("127.0.0.1", 6379),),
        limit=100,
        window_ms=60000,
        fail_mode="open",
        request_timeout_ms=500,
        topology_check_s=1,
        run_id="r1",
        decision_log_path=tmp_path / "decisions" / "app-1.jsonl",
        log_level="INFO",
        port=8080,
    )


def standalone_client() -> Any:
    """Autospec standalone GLIDE client on which loading and listing the library succeed."""
    valkey = create_autospec(GlideClient, instance=True)
    valkey.function_load.return_value = LIBRARY_NAME.encode()
    valkey.function_list.return_value = HAS_LIBRARY
    return valkey


@pytest.fixture
def start(aiohttp_client: AiohttpClient, config: Config) -> Start:
    """Start the app with an optional test strategy, FAIL_MODE, a failing PING or a prepared
    GLIDE client mock."""

    async def start(
        strategy: FakeStrategy | None = None,
        *,
        fail_mode: FailMode = "open",
        ping_error: Exception | None = None,
        valkey: Any = None,
        seeds: list[tuple[str, int]] | None = None,
    ) -> Client:
        if valkey is None:
            valkey = standalone_client()
        if ping_error is not None:
            valkey.ping.side_effect = ping_error

        async def store_factory(_: Config) -> ValkeyStore:
            return ValkeyStore(valkey, seeds or ())

        registry = {strategy.name: strategy} if strategy else {}
        app = create_app(
            replace(config, fail_mode=fail_mode),
            store_factory=store_factory,
            strategy_factory=lambda store, cfg: registry,
        )
        return await aiohttp_client(app)

    return start


async def decision_log(client: Client, config: Config) -> list[dict[str, Any]]:
    """Stop the app (which flushes the log) and return the decision log lines."""
    await client.close()
    text = config.decision_log_path.read_text()
    return [json.loads(line) for line in text.splitlines()]


async def test_healthz(start: Start) -> None:
    client = await start()
    response = await client.get("/healthz")
    assert response.status == 200
    assert await response.json() == {"status": "ok", "instance": "app-1"}


async def test_startup_loads_the_library(start: Start) -> None:
    valkey = standalone_client()
    client = await start(valkey=valkey)
    valkey.function_load.assert_awaited_once_with(library_code(), replace=True)
    response = await client.get("/readyz")
    assert response.status == 200
    assert await response.json() == {"ready": True, "instance": "app-1"}
    # Present on the server: checked, not loaded again.
    valkey.function_list.assert_awaited_once_with(LIBRARY_NAME)
    assert valkey.function_load.await_count == 1


async def test_readyz_valkey_down(start: Start) -> None:
    client = await start(ping_error=GlideConnectionError("broken pipe"))
    response = await client.get("/readyz")
    assert response.status == 503
    body = await response.json()
    assert body["ready"] is False
    assert body["error_type"] == "connection"
    assert body["error"] == "broken pipe"


async def test_starts_without_valkey_and_is_ready_after_loading(start: Start) -> None:
    valkey = standalone_client()
    valkey.function_load.side_effect = GlideTimeoutError("timed out")
    # Valkey is down at startup: the app starts anyway and reports 503 until the library is
    # loaded; /readyz itself tries to load it as well.
    client = await start(valkey=valkey)
    response = await client.get("/readyz")
    assert response.status == 503
    assert (await response.json())["error_type"] == "timeout"
    assert (await client.get("/healthz")).status == 200

    valkey.function_load.side_effect = None
    response = await client.get("/readyz")
    assert response.status == 200
    assert valkey.function_load.await_args_list[-1].args == (library_code(),)


async def test_background_loading_until_valkey_is_back(start: Start) -> None:
    attempts: list[float] = []
    loaded = asyncio.Event()

    def function_load(*_: Any, **__: Any) -> bytes:
        attempts.append(time.monotonic())
        if len(attempts) == 1:
            raise GlideTimeoutError("timed out")
        loaded.set()
        return LIBRARY_NAME.encode()

    valkey = standalone_client()
    valkey.function_load.side_effect = function_load
    await start(valkey=valkey)
    # Nobody calls /readyz here: the background task retries on its own, the first time
    # 0.5 s after the failed startup attempt.
    async with asyncio.timeout(3):
        await loaded.wait()
    assert len(attempts) == 2
    assert attempts[1] - attempts[0] >= 0.45


async def test_readyz_loads_a_missing_library_again(start: Start) -> None:
    valkey = standalone_client()
    client = await start(valkey=valkey)
    valkey.function_list.return_value = NO_LIBRARY
    response = await client.get("/readyz")
    assert response.status == 200
    assert valkey.function_load.await_count == 2

    valkey.function_load.side_effect = GlideConnectionError("broken pipe")
    response = await client.get("/readyz")
    assert response.status == 503
    assert (await response.json())["error_type"] == "connection"


NODES = ("172.25.0.11:6379", "172.25.0.12:6379")


async def test_readyz_cluster_ok(start: Start) -> None:
    cluster = FakeCluster(*NODES)
    client = await start(valkey=cluster.client, seeds=cluster.seeds)
    # Loaded on both primaries at startup.
    assert sorted(address for address, _, _ in cluster.loads) == list(NODES)
    response = await client.get("/readyz")
    assert response.status == 200
    assert len(cluster.loads) == 2
    cluster.client.ping.assert_not_awaited()


async def test_readyz_cluster_state_fail(start: Start) -> None:
    cluster = FakeCluster(*NODES)
    cluster.state["172.25.0.12:6379"] = "fail"
    client = await start(valkey=cluster.client, seeds=cluster.seeds)
    response = await client.get("/readyz")
    assert response.status == 503
    body = await response.json()
    assert body["error"] == "cluster_state not ok: 172.25.0.12:6379=fail"
    assert body["error_type"] is None
    # The library check is skipped while the cluster is not ok.
    cluster.client.function_list.assert_not_awaited()


async def test_readyz_cluster_primary_not_answering(start: Start) -> None:
    # A dead primary that has not been failed over yet still owns slots.
    cluster = FakeCluster(*NODES)
    client = await start(valkey=cluster.client, seeds=cluster.seeds)
    cluster.errors["172.25.0.12:6379"] = GlideTimeoutError("timed out")
    response = await client.get("/readyz")
    assert response.status == 503
    body = await response.json()
    assert body["error_type"] == "timeout"
    assert body["error"] == "172.25.0.12:6379: timed out"


async def test_readyz_cluster_library_missing_on_one_primary(start: Start) -> None:
    cluster = FakeCluster(*NODES)
    client = await start(valkey=cluster.client, seeds=cluster.seeds)
    cluster.library["172.25.0.12:6379"] = False
    response = await client.get("/readyz")
    assert response.status == 200
    assert cluster.library["172.25.0.12:6379"] is True
    assert len(cluster.loads) == 4


async def test_readyz_does_not_trust_a_load_of_another_topology(start: Start) -> None:
    def owner(address: str, epoch: int) -> dict[str, str]:
        view = f"id {address}@16379 master - 0 0 {epoch} connected 0-16383\n"
        return dict.fromkeys(NODES, view)

    cluster = FakeCluster(*NODES)
    cluster.views = owner(NODES[0], 1)
    client = await start(valkey=cluster.client, seeds=cluster.seeds)
    release = asyncio.Event()
    load = cluster.client.function_load.side_effect

    async def held(*args: Any, **kwargs: Any) -> bytes:
        await release.wait()
        return load(*args, **kwargs)

    cluster.client.function_load.side_effect = held
    client.app[LIBRARY].reload_soon()  # a background load of .11 hangs ...
    await asyncio.sleep(0.01)
    cluster.client.function_load.side_effect = load
    cluster.views = owner(NODES[1], 2)  # ... while .12, without the library, takes over
    cluster.library[NODES[1]] = False
    probe = asyncio.create_task(client.get("/readyz"))
    await asyncio.sleep(0.05)
    assert not probe.done()
    release.set()
    assert (await probe).status == 200
    assert cluster.library[NODES[1]] is True


NOT_FOUND = LimiterUnavailable(
    "server", "An error was signalled by the server: - ResponseError: Function not found"
)


@pytest.mark.parametrize(("fail_mode", "status"), [("open", 200), ("closed", 503)])
async def test_function_not_found_reloads_the_library_in_the_background(
    start: Start, config: Config, fail_mode: FailMode, status: int
) -> None:
    valkey = standalone_client()
    client = await start(FakeStrategy(NOT_FOUND), fail_mode=fail_mode, valkey=valkey)
    assert valkey.function_load.await_count == 1  # startup
    # The decisions are not retried: they go through FAIL_MODE like any other Valkey error.
    responses = [await client.get("/limited/test", headers=CLIENT) for _ in range(3)]
    assert [r.status for r in responses] == [status] * 3
    for _ in range(20):
        if valkey.function_load.await_count == 2:
            break
        await asyncio.sleep(0.01)
    # Three failing decisions in a row cause one reload (one at a time, rate limited).
    await asyncio.sleep(0.05)
    assert valkey.function_load.await_count == 2
    records = await decision_log(client, config)
    assert {(r["decision"], r["error_type"]) for r in records} == {(f"fail_{fail_mode}", "server")}


async def test_other_failures_do_not_reload_the_library(start: Start) -> None:
    valkey = standalone_client()
    client = await start(FakeStrategy(DOWN), valkey=valkey)
    for _ in range(3):
        await client.get("/limited/test", headers=CLIENT)
    await asyncio.sleep(0.05)
    assert valkey.function_load.await_count == 1


def test_main_logs_listening_only_once_the_server_listens(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    for name, value in {
        "INSTANCE_ID": "app-1",
        "VALKEY_MODE": "standalone",
        "VALKEY_NODES": "127.0.0.1:6379",
        "RL_LIMIT": "100",
        "RL_WINDOW_MS": "60000",
        "PORT": "8099",
    }.items():
        monkeypatch.setenv(name, value)
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(srpr_app.web, "run_app", lambda app, **kwargs: calls.append(kwargs))
    # setup_logging would replace the root handlers, including the one of caplog.
    monkeypatch.setattr(srpr_app, "setup_logging", lambda level: None)
    with caplog.at_level(logging.INFO):
        srpr_app.main()
        assert not any("listening" in r.getMessage() for r in caplog.records)
        # aiohttp calls print once every socket is listening.
        [kwargs] = calls
        kwargs["print"]("======== Running on http://0.0.0.0:8099 ========")
    assert [r.getMessage() for r in caplog.records if "listening" in r.getMessage()] == [
        "listening on port 8099"
    ]


async def test_production_registry(aiohttp_client: AiohttpClient, config: Config) -> None:
    valkey = standalone_client()
    valkey.fcall.return_value = [1, 1, 60000, 17]

    async def store_factory(_: Config) -> ValkeyStore:
        return ValkeyStore(valkey)

    app = create_app(config, store_factory=store_factory)
    client = await aiohttp_client(app)
    strategies = app[STRATEGIES]
    assert isinstance(strategies["fixed"], FixedWindowStrategy)
    assert isinstance(strategies["sliding"], SlidingWindowStrategy)
    assert sorted(strategies) == ["fixed", "sliding"]
    # The naive baseline is not part of this registry.
    assert (await client.get("/limited/naive", headers=CLIENT)).status == 404
    for name in ("fixed", "sliding"):
        response = await client.get(f"/limited/{name}", headers=CLIENT)
        assert response.status == 200
        assert response.headers["X-RateLimit-Remaining"] == "99"
    functions = [call.args[0] for call in valkey.fcall.await_args_list]
    assert functions == ["rl_fixed", "rl_sliding"]


async def test_unknown_strategy_is_404(start: Start, config: Config) -> None:
    client = await start(FakeStrategy(ALLOW))
    response = await client.get("/limited/other", headers=CLIENT)
    assert response.status == 404
    assert response.headers["X-Instance-Id"] == "app-1"
    assert "X-Request-Id" in response.headers
    assert await decision_log(client, config) == []


async def test_head_is_not_a_decision(start: Start) -> None:
    strategy = FakeStrategy(ALLOW)
    client = await start(strategy)
    assert (await client.head("/limited/test", headers=CLIENT)).status == 405
    assert strategy.calls == []


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"X-Client-Id": ""},
        {"X-Client-Id": "a b"},
        {"X-Client-Id": "{alice}"},
        {"X-Client-Id": "client:A"},
        {"X-Client-Id": "zażółć"},
        {"X-Client-Id": "a" * 65},
    ],
)
async def test_invalid_client_id_is_400(
    start: Start, config: Config, headers: dict[str, str]
) -> None:
    strategy = FakeStrategy(ALLOW)
    client = await start(strategy)
    response = await client.get("/limited/test", headers=headers)
    assert response.status == 400
    assert "X-Client-Id" in (await response.json())["error"]
    assert strategy.calls == []
    assert await decision_log(client, config) == []


@pytest.mark.parametrize("client_id", ["a", "A-z_0.9", "a" * 64])
async def test_valid_client_ids(start: Start, client_id: str) -> None:
    strategy = FakeStrategy(ALLOW)
    client = await start(strategy)
    response = await client.get("/limited/test", headers={"X-Client-Id": client_id})
    assert response.status == 200
    assert strategy.calls[0][0] == client_id


async def test_allow(start: Start) -> None:
    client = await start(FakeStrategy(ALLOW))
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.status == 200
    assert response.headers["X-RateLimit-Limit"] == "100"
    assert response.headers["X-RateLimit-Remaining"] == "97"
    assert response.headers["X-RateLimit-Reset"] == "59000"
    assert response.headers["X-Instance-Id"] == "app-1"
    assert "Retry-After" not in response.headers
    assert "X-RateLimit-Degraded" not in response.headers
    body = await response.json()
    assert body == {
        "allowed": True,
        "client_id": "alice",
        "strategy": "test",
        "instance": "app-1",
        "request_id": response.headers["X-Request-Id"],
    }


async def test_deny(start: Start) -> None:
    client = await start(FakeStrategy(DENY))
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.status == 429
    assert response.headers["Retry-After"] == "2"  # 1500 ms rounded up
    assert response.headers["X-RateLimit-Remaining"] == "0"
    assert (await response.json())["allowed"] is False


@pytest.mark.parametrize(
    ("reset_ms", "retry_after"), [(0, "1"), (1, "1"), (999, "1"), (1000, "1"), (1001, "2")]
)
async def test_retry_after_rounds_up_to_at_least_one_second(
    start: Start, reset_ms: int, retry_after: str
) -> None:
    client = await start(FakeStrategy(replace(DENY, reset_ms=reset_ms)))
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.headers["Retry-After"] == retry_after


async def test_remaining_is_never_negative(start: Start) -> None:
    client = await start(FakeStrategy(replace(DENY, remaining=-3)))
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.headers["X-RateLimit-Remaining"] == "0"


async def test_fail_open(start: Start) -> None:
    client = await start(FakeStrategy(DOWN), fail_mode="open")
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.status == 200
    assert response.headers["X-RateLimit-Degraded"] == "fail-open"
    assert "X-RateLimit-Limit" not in response.headers
    assert (await response.json())["allowed"] is True


async def test_fail_closed(start: Start) -> None:
    client = await start(FakeStrategy(DOWN), fail_mode="closed")
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.status == 503
    assert "X-RateLimit-Degraded" not in response.headers
    assert "X-RateLimit-Limit" not in response.headers
    assert (await response.json())["allowed"] is False


async def test_request_id_is_a_fresh_uuid4(start: Start) -> None:
    strategy = FakeStrategy(ALLOW)
    client = await start(strategy)
    headers = {**CLIENT, "X-Request-Id": "same-every-time"}
    ids = []
    for _ in range(3):
        response = await client.get("/limited/test", headers=headers)
        ids.append(response.headers["X-Request-Id"])
    assert len(set(ids)) == 3
    assert all(uuid.UUID(i).version == 4 for i in ids)
    # The limiter gets the application's id, never the client-controlled one.
    assert [request_id for _, request_id in strategy.calls] == ids


async def test_decision_log_allow_record(start: Start, config: Config) -> None:
    client = await start(FakeStrategy(ALLOW, delay_s=0.02))
    before = time.time_ns() // 1_000_000
    response = await client.get("/limited/test", headers={**CLIENT, "X-Request-Id": "gen-1"})
    after = time.time_ns() // 1_000_000
    [record] = await decision_log(client, config)
    latency_us = record.pop("decision_latency_us")
    app_time_ms = record.pop("app_time_ms")
    assert record == {
        "run_id": "r1",
        "instance": "app-1",
        "request_id": response.headers["X-Request-Id"],
        "client_request_id": "gen-1",
        "client_id": "alice",
        "strategy": "test",
        "decision": "allow",
        "count": 3,
        "limit": 100,
        "window_ms": 60000,
        "server_time_ms": 17,
        "slot": client_slot("alice"),
        "error_type": None,
        "error": None,
    }
    assert 20_000 <= latency_us < 1_000_000
    assert before <= app_time_ms <= after


async def test_decision_log_deny_and_failures(start: Start, config: Config) -> None:
    client = await start(FakeStrategy(DENY))
    await client.get("/limited/test", headers=CLIENT)
    [deny] = await decision_log(client, config)
    assert (deny["decision"], deny["count"], deny["client_request_id"]) == ("deny", 100, None)

    for fail_mode, expected in (("open", "fail_open"), ("closed", "fail_closed")):
        client = await start(FakeStrategy(DOWN), fail_mode=fail_mode)
        await client.get("/limited/test", headers=CLIENT)
        record = (await decision_log(client, config))[-1]
        assert record["decision"] == expected
        assert record["count"] is None
        assert record["server_time_ms"] is None
        assert record["limit"] == config.limit
        assert record["window_ms"] == config.window_ms
        assert record["error_type"] == "timeout"
        assert record["error"] == "timed out"
        assert record["slot"] == client_slot("alice")


@pytest.mark.parametrize(
    ("fail_mode", "status", "expected"),
    [("open", 200, "fail_open"), ("closed", 503, "fail_closed")],
)
async def test_unexpected_strategy_error_is_handled_like_unavailable(
    start: Start,
    config: Config,
    caplog: pytest.LogCaptureFixture,
    fail_mode: FailMode,
    status: int,
    expected: str,
) -> None:
    client = await start(FakeStrategy(RuntimeError("bug\nin strategy")), fail_mode=fail_mode)
    response = await client.get("/limited/test", headers=CLIENT)
    assert response.status == status
    [record] = await decision_log(client, config)
    assert record["decision"] == expected
    assert record["error_type"] == "other"
    assert record["error"] == "RuntimeError: bug in strategy"
    [error] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert record["request_id"] in error.getMessage()
    assert error.exc_info is not None and isinstance(error.exc_info[1], RuntimeError)


@pytest.mark.parametrize(("length", "status"), [(128, 200), (129, 400)])
async def test_client_request_id_length(
    start: Start, config: Config, length: int, status: int
) -> None:
    strategy = FakeStrategy(ALLOW)
    client = await start(strategy)
    headers = {**CLIENT, "X-Request-Id": "r" * length}
    response = await client.get("/limited/test", headers=headers)
    assert response.status == status
    body = await response.json()
    records = await decision_log(client, config)
    if status == 400:
        assert "X-Request-Id" in body["error"]
        assert strategy.calls == []
        assert records == []
    else:
        assert [r["client_request_id"] for r in records] == ["r" * length]


async def test_shutdown_waits_for_request_in_flight(start: Start, config: Config) -> None:
    strategy = FakeStrategy(ALLOW, delay_s=0.3)
    client = await start(strategy)
    request = asyncio.create_task(client.get("/limited/test", headers=CLIENT))
    await strategy.called.wait()
    # Stopping the server runs the cleanup (closing the decision log) only after the handler.
    await client.server.close()
    response = await request
    assert response.status == 200
    [record] = await decision_log(client, config)
    assert record["request_id"] == response.headers["X-Request-Id"]
