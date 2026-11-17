"""Integration tests of the GLIDE error mapping in ``srpr.store.ValkeyStore``.

The adapter turns every GLIDE exception into ``LimiterUnavailable`` with an ``error_type`` of
the decision log, partly by matching message texts; these tests check that mapping against a
real server and the pinned valkey-glide version, through ``ValkeyStore.create`` exactly as the
application configures the client (standalone mode).

Address: VALKEY_HOST and VALKEY_PORT (default 6379). Without VALKEY_HOST the module is skipped,
so a plain ``uv run pytest`` on a machine without Valkey still passes. With VALKEY_REQUIRED=1
(set in CI) a missing VALKEY_HOST is an error instead, so the tests can never be skipped silently.

They need a DEDICATED, disposable Valkey server, never one that holds experiment data: one test
pauses all clients of the server (CLIENT PAUSE) for a moment, another loads and deletes a small
Functions library. Cluster-only errors (recovery after a topology change, CLUSTERDOWN) need a
multi-node cluster and are not covered here.
"""

import os
import time
import uuid
from collections.abc import AsyncIterator, Awaitable

import pytest
from glide import GlideClient, GlideClientConfiguration, NodeAddress

from srpr.config import Config, load_config
from srpr.limiter import ErrorType, LimiterUnavailable
from srpr.store import ValkeyStore

VALKEY_HOST = os.environ.get("VALKEY_HOST")
VALKEY_PORT = int(os.environ.get("VALKEY_PORT", "6379"))
TIMEOUT_MS = 300  # request (and connection) timeout of the store under test
LIBRARY = "srpr_store_errors_test"
LIBRARY_CODE = f"""#!lua name={LIBRARY}
server.register_function('srpr_test_error', function(keys, args)
  return server.error_reply(args[1])
end)
"""

if os.environ.get("VALKEY_REQUIRED") == "1" and not VALKEY_HOST:
    pytest.fail("VALKEY_REQUIRED=1 but VALKEY_HOST is not set", pytrace=False)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not VALKEY_HOST,
        reason="integration tests need a Valkey server: set VALKEY_HOST (and VALKEY_PORT)",
    ),
]


def config(port: int = VALKEY_PORT) -> Config:
    """Application configuration for one standalone node at VALKEY_HOST:``port``."""
    return load_config(
        {
            "INSTANCE_ID": "it",
            "VALKEY_MODE": "standalone",
            "VALKEY_NODES": f"{VALKEY_HOST}:{port}",
            "RL_LIMIT": "1",
            "RL_WINDOW_MS": "1000",
            "VALKEY_REQUEST_TIMEOUT_MS": str(TIMEOUT_MS),
        }
    )


def key() -> str:
    """A fresh key; the functions called here never touch it."""
    return f"srpr-test:{{{uuid.uuid4().hex}}}"


@pytest.fixture
async def admin() -> AsyncIterator[GlideClient]:
    """A second connection for server-side setup, with a timeout longer than any pause."""
    assert VALKEY_HOST is not None
    c = await GlideClient.create(
        GlideClientConfiguration([NodeAddress(VALKEY_HOST, VALKEY_PORT)], request_timeout=5000)
    )
    yield c
    await c.close()


@pytest.fixture
async def store() -> AsyncIterator[ValkeyStore]:
    """The adapter under test, already connected."""
    s = await ValkeyStore.create(config())
    await s.ping()
    yield s
    await s.close()


async def error_type(call: Awaitable[object]) -> ErrorType:
    """Await ``call`` and return the ``error_type`` it fails with."""
    with pytest.raises(LimiterUnavailable) as info:
        await call
    return info.value.error_type


@pytest.mark.parametrize("reply", ["ERR srpr_test_error: invalid limit", "RLX custom code"])
async def test_server_error_reply(store: ValkeyStore, admin: GlideClient, reply: str) -> None:
    # Error replies of Functions (as the rate limiting functions return for invalid
    # arguments), including an error code the client does not know.
    assert await store.function_load(LIBRARY_CODE) == LIBRARY
    try:
        assert await error_type(store.fcall("srpr_test_error", key(), [reply])) == "server"
    finally:
        await admin.function_delete(LIBRARY)


async def test_function_not_found(store: ValkeyStore) -> None:
    with pytest.raises(LimiterUnavailable) as info:
        await store.fcall("srpr_test_no_such_function", key(), [])
    assert info.value.error_type == "server"
    assert "Function not found" in info.value.message


async def test_timeout(store: ValkeyStore, admin: GlideClient) -> None:
    # The command is sent but not answered within the request timeout. CLIENT UNPAUSE is
    # itself held until the pause ends, so the server is running normally when the test ends.
    await admin.custom_command(["CLIENT", "PAUSE", str(3 * TIMEOUT_MS), "ALL"])
    try:
        started = time.perf_counter()
        assert await error_type(store.fcall("srpr_test_no_such_function", key(), [])) == "timeout"
        assert time.perf_counter() - started < 2 * TIMEOUT_MS / 1000
    finally:
        await admin.custom_command(["CLIENT", "UNPAUSE"])


async def test_first_connection_is_bounded_by_the_request_timeout(admin: GlideClient) -> None:
    # A server that accepts TCP but does not answer while the client connects: the attempt
    # gives up after the request timeout, not after GLIDE's default 2000 ms.
    await admin.custom_command(["CLIENT", "PAUSE", str(5 * TIMEOUT_MS), "ALL"])
    s = await ValkeyStore.create(config())
    try:
        started = time.perf_counter()
        assert await error_type(s.fcall("srpr_test_no_such_function", key(), [])) == "connection"
        assert time.perf_counter() - started < 2 * TIMEOUT_MS / 1000
    finally:
        await admin.custom_command(["CLIENT", "UNPAUSE"])
        await s.close()


async def test_call_after_close(store: ValkeyStore) -> None:
    await store.close()
    assert await error_type(store.fcall("srpr_test_no_such_function", key(), [])) == "closing"


async def test_failed_connection() -> None:
    # Nothing listens on port 1: the first (lazy) connection fails.
    s = await ValkeyStore.create(config(port=1))
    try:
        assert await error_type(s.ping()) == "connection"
    finally:
        await s.close()
