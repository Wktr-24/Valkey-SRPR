"""Integration tests of the whole application path on a real Valkey server (standalone mode).

HTTP request -> strategy -> FCALL of the Functions library -> response headers and decision
log, loading of the library by the application at startup and readiness (/readyz) while the
server is paused and after the library has disappeared (noticed by a decision or by /readyz).

Address: VALKEY_HOST and VALKEY_PORT (default 6379). Without VALKEY_HOST the module is skipped,
so a plain ``uv run pytest`` on a machine without Valkey still passes. With VALKEY_REQUIRED=1
(set in CI) a missing VALKEY_HOST is an error instead, so the tests can never be skipped silently.

They need a DEDICATED, disposable Valkey server, never one that holds experiment data: they
delete the ``ratelimit`` library and pause all clients of the server (CLIENT PAUSE). Each test
uses fresh client ids and deletes their keys afterwards. Loading the library on several
primaries and failovers need a cluster and are checked manually (see README).
"""

import asyncio
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from glide import GlideClient, GlideClientConfiguration, NodeAddress, RangeByIndex
from pytest_aiohttp import AiohttpClient

from srpr.app import create_app
from srpr.config import Config, load_config
from srpr.limiter.functions import LIBRARY_NAME
from srpr.limiter.keys import client_key, client_slot

VALKEY_HOST = os.environ.get("VALKEY_HOST")
VALKEY_PORT = int(os.environ.get("VALKEY_PORT", "6379"))
TIMEOUT_MS = 300  # request (and connection) timeout of the application under test

if os.environ.get("VALKEY_REQUIRED") == "1" and not VALKEY_HOST:
    pytest.fail("VALKEY_REQUIRED=1 but VALKEY_HOST is not set", pytrace=False)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not VALKEY_HOST,
        reason="integration tests need a Valkey server: set VALKEY_HOST (and VALKEY_PORT)",
    ),
]


def app_config(tmp_path: Path, limit: int = 3, window_ms: int = 60000) -> Config:
    """Configuration of one instance in standalone mode, decision log in ``tmp_path``."""
    return load_config(
        {
            "INSTANCE_ID": "it-app",
            "VALKEY_MODE": "standalone",
            "VALKEY_NODES": f"{VALKEY_HOST}:{VALKEY_PORT}",
            "RL_LIMIT": str(limit),
            "RL_WINDOW_MS": str(window_ms),
            "VALKEY_REQUEST_TIMEOUT_MS": str(TIMEOUT_MS),
            "RUN_ID": "it",
            "DECISION_LOG_PATH": str(tmp_path / "decisions" / "it-app.jsonl"),
        }
    )


def read_log(config: Config) -> list[dict[str, Any]]:
    return [json.loads(line) for line in config.decision_log_path.read_text().splitlines()]


@pytest.fixture
async def admin() -> AsyncIterator[GlideClient]:
    """A second connection for setup and checks, with a timeout longer than any pause."""
    assert VALKEY_HOST is not None
    c = await GlideClient.create(
        GlideClientConfiguration([NodeAddress(VALKEY_HOST, VALKEY_PORT)], request_timeout=5000)
    )
    yield c
    await c.close()


async def has_library(admin: GlideClient) -> bool:
    return bool(await admin.function_list(LIBRARY_NAME))


async def delete_library(admin: GlideClient) -> None:
    if await has_library(admin):
        await admin.function_delete(LIBRARY_NAME)


@pytest.fixture
async def client_id(admin: GlideClient) -> AsyncIterator[str]:
    """A fresh client id; its keys are deleted after the test."""
    cid = uuid.uuid4().hex
    yield cid
    await admin.delete([client_key(cid, "fw"), client_key(cid, "sw"), client_key(cid, "naive")])


@pytest.mark.parametrize("strategy", ["fixed", "sliding"])
async def test_http_decisions_through_the_library(
    aiohttp_client: AiohttpClient, tmp_path: Path, client_id: str, strategy: str
) -> None:
    config = app_config(tmp_path, limit=3, window_ms=60000)
    client = await aiohttp_client(create_app(config))
    headers = {"X-Client-Id": client_id}
    responses = []
    for i in range(4):
        response = await client.get(
            f"/limited/{strategy}", headers={**headers, "X-Request-Id": f"gen-{i}"}
        )
        # A copy keeps header lookups case-insensitive.
        responses.append((response.status, response.headers.copy(), await response.json()))

    assert [status for status, _, _ in responses] == [200, 200, 200, 429]
    assert [h["X-RateLimit-Remaining"] for _, h, _ in responses] == ["2", "1", "0", "0"]
    assert all(h["X-RateLimit-Limit"] == "3" for _, h, _ in responses)
    assert all(0 < int(h["X-RateLimit-Reset"]) <= 60000 for _, h, _ in responses)
    _, denied_headers, denied_body = responses[3]
    assert 1 <= int(denied_headers["Retry-After"]) <= 60
    assert denied_body["allowed"] is False
    assert "X-RateLimit-Degraded" not in denied_headers

    await client.close()
    records = read_log(config)
    assert [r["decision"] for r in records] == ["allow", "allow", "allow", "deny"]
    assert [r["count"] for r in records] == [1, 2, 3, 3]
    assert [r["client_request_id"] for r in records] == [f"gen-{i}" for i in range(4)]
    assert [r["request_id"] for r in records] == [h["X-Request-Id"] for _, h, _ in responses]
    times = [r["server_time_ms"] for r in records]
    assert all(isinstance(t, int) for t in times)
    assert times == sorted(times)
    assert {(r["strategy"], r["slot"], r["error_type"]) for r in records} == {
        (strategy, client_slot(client_id), None)
    }


async def test_naive_get_set_through_http(
    aiohttp_client: AiohttpClient, tmp_path: Path, client_id: str, admin: GlideClient
) -> None:
    config = app_config(tmp_path, limit=3, window_ms=60000)
    client = await aiohttp_client(create_app(config))
    headers = {"X-Client-Id": client_id}
    statuses = [(await client.get("/limited/naive", headers=headers)).status for _ in range(4)]
    assert statuses == [200, 200, 200, 429]
    # The counter got the window as TTL on the first SET and kept it on the later ones.
    key = client_key(client_id, "naive")
    assert await admin.get(key) == b"3"
    assert 0 < await admin.pttl(key) <= 60000

    await client.close()
    records = read_log(config)
    assert [r["decision"] for r in records] == ["allow", "allow", "allow", "deny"]
    assert {r["server_time_ms"] for r in records} == {None}


async def test_sliding_window_members_are_the_generated_request_ids(
    aiohttp_client: AiohttpClient, tmp_path: Path, client_id: str, admin: GlideClient
) -> None:
    config = app_config(tmp_path, limit=5)
    client = await aiohttp_client(create_app(config))
    # The same client X-Request-Id every time: it must not be used by the limiter.
    headers = {"X-Client-Id": client_id, "X-Request-Id": "same"}
    ids = []
    for _ in range(3):
        response = await client.get("/limited/sliding", headers=headers)
        assert response.status == 200
        ids.append(response.headers["X-Request-Id"])
    members = await admin.zrange(client_key(client_id, "sw"), RangeByIndex(0, -1))
    assert sorted(m.decode() for m in members) == sorted(ids)


async def test_app_loads_the_library_on_an_empty_server(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClient
) -> None:
    await delete_library(admin)
    client = await aiohttp_client(create_app(app_config(tmp_path)))
    # Loaded during startup, before the first request.
    assert await has_library(admin)
    response = await client.get("/readyz")
    assert response.status == 200
    assert await response.json() == {"ready": True, "instance": "it-app"}


async def test_function_not_found_reloads_the_library_at_once(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClient, client_id: str
) -> None:
    client = await aiohttp_client(create_app(app_config(tmp_path)))
    await delete_library(admin)
    response = await client.get("/limited/fixed", headers={"X-Client-Id": client_id})
    # Without the library the decision fails like any Valkey error (FAIL_MODE=open) and is
    # not retried; the reload starts in the background.
    assert response.status == 200
    assert response.headers["X-RateLimit-Degraded"] == "fail-open"
    for _ in range(50):
        if await has_library(admin):
            break
        await asyncio.sleep(0.01)
    assert await has_library(admin)
    response = await client.get("/limited/fixed", headers={"X-Client-Id": client_id})
    assert response.status == 200
    assert "X-RateLimit-Degraded" not in response.headers

    await client.close()
    first, last = read_log(app_config(tmp_path))
    assert (first["decision"], first["error_type"]) == ("fail_open", "server")
    assert "Function not found" in first["error"]
    assert (last["decision"], last["count"]) == ("allow", 1)


async def test_readyz_reloads_a_deleted_library(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClient
) -> None:
    # No decision in between: only the readiness check notices the missing library.
    client = await aiohttp_client(create_app(app_config(tmp_path)))
    await delete_library(admin)
    response = await client.get("/readyz")
    assert response.status == 200
    assert await has_library(admin)


async def test_readyz_503_while_paused_then_200_after_background_load(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClient
) -> None:
    await delete_library(admin)
    pause_ms = 1500
    paused_at = time.monotonic()
    await admin.custom_command(["CLIENT", "PAUSE", str(pause_ms), "ALL"])
    try:
        # The startup attempt times out; the instance starts anyway.
        client = await aiohttp_client(create_app(app_config(tmp_path)))
        response = await client.get("/readyz")
        assert response.status == 503
        body = await response.json()
        assert body["ready"] is False
        assert body["error_type"] in ("timeout", "connection")
    finally:
        # CLIENT UNPAUSE is itself held until the pause ends.
        await admin.custom_command(["CLIENT", "UNPAUSE"])
    assert time.monotonic() - paused_at < pause_ms / 1000 + 1

    # Without any /readyz call the background task loads the library (retries after 0.5 s,
    # 1 s, 2 s, ...).
    for _ in range(60):
        if await has_library(admin):
            break
        await asyncio.sleep(0.1)
    assert await has_library(admin)
    response = await client.get("/readyz")
    assert response.status == 200
