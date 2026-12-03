"""Integration tests on a real cluster client (GlideClusterClient) against a one-node cluster.

The node runs in cluster mode and owns all 16384 slots; it is enough to exercise what unit tests
can only fake: reading the topology from CLUSTER NODES, addressing a primary with ByAddressRoute,
FUNCTION LOAD / FUNCTION LIST / CLUSTER INFO in cluster mode, the readiness check and the reload
of the library after "Function not found" through the whole HTTP path. Failovers need several
nodes and are checked manually (see README).

Address: VALKEY_CLUSTER_HOST and VALKEY_CLUSTER_PORT. The node must announce the address the
tests connect to (cluster-announce-ip), e.g.

    docker run -d --name valkey-cluster -p 127.0.0.1:7001:7001 valkey/valkey:9.2.0 \\
      valkey-server --port 7001 --cluster-enabled yes --cluster-announce-ip 127.0.0.1
    docker exec valkey-cluster valkey-cli -p 7001 cluster addslotsrange 0 16383

Without VALKEY_CLUSTER_HOST the module is skipped; with VALKEY_REQUIRED=1 (set in CI) that is
an error instead. Use a DEDICATED, disposable node: the tests delete the ratelimit library.
"""

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from glide import GlideClusterClient, GlideClusterClientConfiguration, NodeAddress
from pytest_aiohttp import AiohttpClient

from srpr.app import create_app
from srpr.config import Config, load_config
from srpr.limiter.functions import LIBRARY_NAME, library_code
from srpr.limiter.keys import client_key
from srpr.store import ValkeyStore

HOST = os.environ.get("VALKEY_CLUSTER_HOST")
PORT = int(os.environ.get("VALKEY_CLUSTER_PORT", "7001"))

if os.environ.get("VALKEY_REQUIRED") == "1" and not HOST:
    pytest.fail("VALKEY_REQUIRED=1 but VALKEY_CLUSTER_HOST is not set", pytrace=False)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not HOST,
        reason="cluster tests need a one-node Valkey cluster: set VALKEY_CLUSTER_HOST (and _PORT)",
    ),
]


def cluster_config(tmp_path: Path, limit: int = 3) -> Config:
    return load_config(
        {
            "INSTANCE_ID": "it-cluster",
            "VALKEY_MODE": "cluster",
            "VALKEY_NODES": f"{HOST}:{PORT}",
            "RL_LIMIT": str(limit),
            "RL_WINDOW_MS": "60000",
            "RUN_ID": "it",
            "DECISION_LOG_PATH": str(tmp_path / "decisions" / "it-cluster.jsonl"),
        }
    )


@pytest.fixture
async def admin() -> AsyncIterator[GlideClusterClient]:
    assert HOST is not None
    c = await GlideClusterClient.create(
        GlideClusterClientConfiguration([NodeAddress(HOST, PORT)], request_timeout=5000)
    )
    yield c
    await c.close()


async def has_library(admin: GlideClusterClient) -> bool:
    return bool(await admin.function_list(LIBRARY_NAME))


async def delete_library(admin: GlideClusterClient) -> None:
    if await has_library(admin):
        await admin.function_delete(LIBRARY_NAME)


@pytest.fixture
async def client_id(admin: GlideClusterClient) -> AsyncIterator[str]:
    cid = uuid.uuid4().hex
    yield cid
    await admin.delete([client_key(cid, "fw"), client_key(cid, "sw")])


async def test_store_on_a_cluster_client(tmp_path: Path, admin: GlideClusterClient) -> None:
    store = await ValkeyStore.create(cluster_config(tmp_path))
    try:
        assert store.is_cluster
        assert await store.primaries() == [(HOST, PORT)]
        assert await store.cluster_states() == {f"{HOST}:{PORT}": "ok"}
        await delete_library(admin)
        assert await store.library_loaded(LIBRARY_NAME) is False
        assert await store.function_load(library_code()) == LIBRARY_NAME
        assert await store.library_loaded(LIBRARY_NAME) is True
        assert await has_library(admin)
    finally:
        await store.close()


@pytest.mark.parametrize("strategy", ["fixed", "sliding"])
async def test_http_decisions_on_a_cluster(
    aiohttp_client: AiohttpClient, tmp_path: Path, client_id: str, strategy: str
) -> None:
    client = await aiohttp_client(create_app(cluster_config(tmp_path, limit=3)))
    assert (await client.get("/readyz")).status == 200
    statuses = []
    for _ in range(4):
        response = await client.get(f"/limited/{strategy}", headers={"X-Client-Id": client_id})
        statuses.append(response.status)
    assert statuses == [200, 200, 200, 429]


async def test_function_not_found_reloads_the_library_on_a_cluster(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClusterClient, client_id: str
) -> None:
    config = cluster_config(tmp_path)
    client = await aiohttp_client(create_app(config))
    await delete_library(admin)
    response = await client.get("/limited/sliding", headers={"X-Client-Id": client_id})
    assert response.headers["X-RateLimit-Degraded"] == "fail-open"
    for _ in range(50):
        if await has_library(admin):
            break
        await asyncio.sleep(0.01)
    assert await has_library(admin)
    response = await client.get("/limited/sliding", headers={"X-Client-Id": client_id})
    assert "X-RateLimit-Degraded" not in response.headers
    await client.close()
    records: list[dict[str, Any]] = [
        json.loads(line) for line in config.decision_log_path.read_text().splitlines()
    ]
    assert [(r["decision"], r["error_type"]) for r in records] == [
        ("fail_open", "server"),
        ("allow", None),
    ]


async def test_readyz_reloads_a_deleted_library_on_a_cluster(
    aiohttp_client: AiohttpClient, tmp_path: Path, admin: GlideClusterClient
) -> None:
    client = await aiohttp_client(create_app(cluster_config(tmp_path)))
    await delete_library(admin)
    response = await client.get("/readyz")
    assert response.status == 200
    assert await response.json() == {"ready": True, "instance": "it-cluster"}
    assert await has_library(admin)
