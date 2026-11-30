"""HTTP API, FAIL_MODE and decision log records without Valkey.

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
from glide import ConnectionError as GlideConnectionError
from glide import GlideClient
from pytest_aiohttp import AiohttpClient

from srpr.app import create_app
from srpr.config import Config, FailMode
from srpr.limiter import Decision, LimiterUnavailable
from srpr.limiter.keys import client_slot
from srpr.store import ValkeyStore

ALLOW = Decision(allowed=True, count=3, limit=100, remaining=97, reset_ms=59000, server_time_ms=17)
DENY = Decision(allowed=False, count=100, limit=100, remaining=0, reset_ms=1500, server_time_ms=18)
DOWN = LimiterUnavailable("timeout", "timed out")
CLIENT = {"X-Client-Id": "alice"}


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


@pytest.fixture
def start(aiohttp_client: AiohttpClient, config: Config) -> Start:
    """Start the app with an optional test strategy, FAIL_MODE and a failing PING."""

    async def start(
        strategy: FakeStrategy | None = None,
        *,
        fail_mode: FailMode = "open",
        ping_error: Exception | None = None,
    ) -> Client:
        valkey = create_autospec(GlideClient, instance=True)
        if ping_error is not None:
            valkey.ping.side_effect = ping_error

        async def store_factory(_: Config) -> ValkeyStore:
            return ValkeyStore(valkey)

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


async def test_readyz_ok(start: Start) -> None:
    client = await start()
    response = await client.get("/readyz")
    assert response.status == 200
    assert (await response.json())["ready"] is True


async def test_readyz_valkey_down(start: Start) -> None:
    client = await start(ping_error=GlideConnectionError("broken pipe"))
    response = await client.get("/readyz")
    assert response.status == 503
    body = await response.json()
    assert body["ready"] is False
    assert body["error_type"] == "connection"


async def test_production_registry_is_empty(aiohttp_client: AiohttpClient, config: Config) -> None:
    async def store_factory(_: Config) -> ValkeyStore:
        return ValkeyStore(create_autospec(GlideClient, instance=True))

    client = await aiohttp_client(create_app(config, store_factory=store_factory))
    for name in ("naive", "fixed", "sliding"):
        assert (await client.get(f"/limited/{name}", headers=CLIENT)).status == 404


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
