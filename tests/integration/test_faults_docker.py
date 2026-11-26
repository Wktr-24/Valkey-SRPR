"""Integration tests of srpr.faults on the real local cluster (infra/local/compose.yaml).

They kill, partition, delay, pause and throttle nodes of the running "rl" environment, so use a
DEDICATED environment without experiment data. Every test starts with wait_stable and leaves the
cluster healed (roles may be swapped after a failover). Marked "docker" and skipped unless
RL_DOCKER_TESTS=1::

    docker compose -f infra/local/compose.yaml up -d
    docker compose -f infra/local/compose.yaml wait cluster-init
    RL_DOCKER_TESTS=1 uv run pytest -m docker -v -s
    docker compose -f infra/local/compose.yaml --profile standalone down -v

Measured times (failover, recovery) are printed; run with -s to see them.
"""

import asyncio
import json
import os
import re
import statistics
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from srpr.faults import CommandError, Docker, FaultError, Faults, Node
from srpr.limiter.keys import client_slot

pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(
        os.environ.get("RL_DOCKER_TESTS") != "1",
        reason="needs the local environment (infra/local/compose.yaml) and RL_DOCKER_TESTS=1",
    ),
]

DOCKER = Docker()
STABLE_TIMEOUT = 180.0  # a replica resync after a failover takes about 5-6 s, plus stable_for


def log(message: str) -> None:
    print(f"\n[faults] {message}", flush=True)


def records(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def new_client() -> str:
    return f"faults-it-{uuid.uuid4().hex[:8]}"


async def cli(node: Node, *args: str, time_limit: float = 10.0) -> str:
    """valkey-cli inside the node's container (against the node itself unless -h is given)."""
    out = await DOCKER.run("exec", node.container, "valkey-cli", "-e", *args, time_limit=time_limit)
    return out.strip()


async def info_int(node: Node, field: str) -> int:
    for line in (await cli(node, "info", "replication")).splitlines():
        if line.startswith(f"{field}:"):
            return int(line.split(":", 1)[1])
    raise AssertionError(f"{field} missing in INFO replication of {node.name}")


async def outside_ping(ip: str) -> str:
    """PING from a fresh container on the "rl" network, i.e. a client that is not a cluster node."""
    args = ["valkey-cli", "-e", "-t", "2", "-h", ip, "ping"]
    out = await DOCKER.run("run", "--rm", "--network", "rl", "valkey/valkey:9.2.0", *args)
    return out.strip()


async def wait_for(check: Callable[[], Awaitable[bool]], limit: float, what: str) -> float:
    """Polls check until it returns True; returns the elapsed seconds."""
    started = time.monotonic()
    while not await check():
        if time.monotonic() - started > limit:
            raise AssertionError(f"{what}: not within {limit} s")
        await asyncio.sleep(0.1)
    return time.monotonic() - started


async def serves_slots(probe: Faults, name: str) -> bool:
    return name in (await probe.topology()).primaries()


async def replication_lag(primary: Node, replica: Node, key: str) -> float:
    """Seconds from a write on the primary (its offset read right after) until the replica has
    processed that offset; the resolution is one docker exec (about 40 ms)."""
    await cli(primary, "incr", key)
    target = await info_int(primary, "master_repl_offset")
    started = time.monotonic()
    while await info_int(replica, "slave_repl_offset") < target:
        if time.monotonic() - started > 10:
            raise AssertionError("replica did not catch up within 10 s")
    return time.monotonic() - started


async def ping_rtt_ms(helper: str, ip: str) -> float:
    out = await DOCKER.run("exec", helper, "ping", "-c", "4", "-i", "0.2", "-q", ip)
    match = re.search(r"= [\d.]+/([\d.]+)/", out)
    assert match, out
    return float(match.group(1))


async def shard(faults: Faults) -> tuple[str, str, str]:
    """(client, its primary, the primary's replica) on a stable cluster."""
    await faults.wait_stable(timeout=STABLE_TIMEOUT)
    client = new_client()
    primary = await faults.node_for(client)
    (replica,) = (await faults.topology()).replicas_of(primary)
    return client, primary, replica


async def test_topology_and_node_for(tmp_path: Path) -> None:
    events = tmp_path / "events.jsonl"
    faults = Faults(events)
    topo = await faults.wait_stable(timeout=STABLE_TIMEOUT)
    assert len(topo.primaries()) == 3 and all(n.reachable for n in topo.nodes)
    assert sum(b - a + 1 for p in topo.primaries() for a, b in topo.node(p).slots) == 16384
    assert all(len(topo.replicas_of(p)) == 1 for p in topo.primaries())
    client = new_client()
    owner = await faults.node_for(client)
    key = f"rl:{{{client}}}:fw"
    # The owner accepts the key; another primary answers MOVED (an error with valkey-cli -e).
    assert await cli(faults.node(owner), "set", key, "1") == "OK"
    other = next(p for p in topo.primaries() if p != owner)
    with pytest.raises(CommandError, match="MOVED"):
        await cli(faults.node(other), "set", key, "1")
    await cli(faults.node(owner), "del", key)
    # The slot of the decision log is the one Valkey computes.
    keyslot = int(await cli(faults.node(owner), "cluster", "keyslot", key))
    assert keyslot == client_slot(client)
    directory = await faults.save_snapshot(tmp_path / "run", "before")
    for node in faults.nodes:
        text = (directory / f"{node.name}.txt").read_text()
        assert "cluster_state:ok" in text and "myself" in text and "role:" in text
    recs = records(events)
    assert [r["action"] for r in recs] == ["wait_stable", "node_for", "snapshot"]
    assert all(r["ok"] for r in recs) and recs[1]["result"] == {"slot": keyslot, "node": owner}


async def test_config_set(tmp_path: Path) -> None:
    events = tmp_path / "events.jsonl"
    faults = Faults(events)
    await faults.wait_stable(timeout=STABLE_TIMEOUT)
    get = ("config", "get", "cluster-node-timeout")
    original = (await cli(faults.nodes[0], *get)).splitlines()[1]
    await faults.config_set("all", "cluster-node-timeout", 4000)
    try:
        for node in faults.nodes:
            assert (await cli(node, *get)).splitlines() == ["cluster-node-timeout", "4000"]
        await faults.config_set("valkey-2", "cluster-node-timeout", 4500)
        values = {n.name: (await cli(n, *get)).splitlines()[1] for n in faults.nodes}
        assert values == {n.name: "4500" if n.name == "valkey-2" else "4000" for n in faults.nodes}
    finally:
        await faults.config_set("all", "cluster-node-timeout", original)
    for node in faults.nodes:
        assert (await cli(node, *get)).splitlines()[1] == original
    with pytest.raises(FaultError, match="failed on"):
        await faults.config_set("all", "cluster-node-timeout", "not-a-number")
    recs = [r for r in records(events) if r["action"] == "config_set"]
    assert [(r["target"], r["ok"]) for r in recs] == [
        ("all", True),
        ("valkey-2", True),
        ("all", True),
        ("all", False),
    ]


async def test_wait_stable_under_writes() -> None:
    faults = Faults()
    client, name, _ = await shard(faults)
    primary, key = faults.node(name), f"rl:{{{client}}}:fw"
    before = await info_int(primary, "master_repl_offset")
    # About 100 writes/s for 8 s, while wait_stable has to see the cluster stable for 3 s.
    writer = asyncio.create_task(
        cli(primary, "-r", "800", "-i", "0.01", "incr", key, time_limit=60)
    )
    await asyncio.sleep(1)
    started = time.monotonic()
    topo = await faults.wait_stable(timeout=30, stable_for=3)
    log(f"wait_stable under writes: {time.monotonic() - started:.2f} s")
    assert not writer.done(), "writes ended before the cluster was seen stable"
    offset = topo.node(name).master_repl_offset
    assert offset is not None and offset > before
    await writer
    assert await cli(primary, "get", key) == "800"
    await cli(primary, "del", key)


async def test_kill_and_start(tmp_path: Path) -> None:
    events = tmp_path / "events.jsonl"
    faults, probe = Faults(events), Faults()
    _, primary, replica = await shard(faults)
    await faults.kill(primary)
    killed = time.monotonic()
    try:
        await wait_for(lambda: serves_slots(probe, replica), 60, "failover")
        failover = time.monotonic() - killed
        state = (await probe.topology()).node(primary)
        assert not state.reachable and "fail" in state.flags
        log(f"kill {primary}: {replica} serves the slots {failover:.2f} s after the kill")
    finally:
        await faults.start(primary)
    node = faults.node(primary)
    # The helper joined the new network namespace: it sees the node's address on eth0 and
    # tc works there.
    out = await DOCKER.run("exec", node.helper, "ip", "-o", "-4", "addr", "show", "dev", "eth0")
    assert f"{node.ip}/" in out
    await faults.delay(primary, 5)
    await faults.clear_delay(primary)
    started = time.monotonic()
    topo = await faults.wait_stable(timeout=STABLE_TIMEOUT)
    log(f"start {primary}: stable (as a replica) {time.monotonic() - started:.2f} s later")
    assert topo.node(primary).role == "replica" and topo.node(primary).primary == replica
    recs = records(events)
    assert all(r["ok"] for r in recs)
    start = next(r for r in recs if r["action"] == "start")
    log(f"start command (docker start + helper restart + PING): {start['duration_ms']:.0f} ms")
    assert [r["action"] for r in recs if r["action"] not in ("topology", "wait_stable")] == [
        "node_for",
        "kill",
        "start",
        "delay",
        "clear_delay",
    ]


async def test_stale_helper_is_reported() -> None:
    faults = Faults()
    _, _, replica = await shard(faults)
    node = faults.node(replica)
    # A restart of the node outside Faults.start leaves the helper in the old namespace.
    await faults.kill(replica)
    await DOCKER.run("start", node.container)
    try:
        with pytest.raises(CommandError, match="not in the network namespace"):
            await faults.partition(replica, faults.other_nodes(replica)[:1])
        with pytest.raises(CommandError, match="not in the network namespace"):
            await faults.delay(replica, 10)
    finally:
        await faults.start(replica)
    await faults.delay(replica, 10)
    await faults.clear_delay(replica)
    await faults.wait_stable(timeout=STABLE_TIMEOUT)


async def test_stop_with_failover() -> None:
    faults, probe = Faults(), Faults()
    _, primary, replica = await shard(faults)
    started = time.monotonic()
    await faults.stop(primary, failover=True)
    try:
        took = time.monotonic() - started
        await wait_for(lambda: serves_slots(probe, replica), 10, "failover on shutdown")
        total = time.monotonic() - started
        log(
            f"stop --failover {primary}: {replica} primary after {total:.2f} s "
            f"(stop command {took:.2f} s)"
        )
    finally:
        await faults.start(primary)
    topo = await faults.wait_stable(timeout=STABLE_TIMEOUT)
    assert topo.node(primary).primary == replica


async def test_partition_and_heal() -> None:
    faults, probe = Faults(), Faults()
    _, primary, replica = await shard(faults)
    node, peer = faults.node(primary), faults.node(replica)
    await faults.partition(primary, faults.other_nodes(primary))
    cut = time.monotonic()
    try:
        # Asymmetric: a client outside the cluster still reaches the node, a peer does not.
        assert await outside_ping(node.ip) == "PONG"
        with pytest.raises(CommandError):
            await cli(peer, "-t", "1", "-h", node.ip, "ping")
        await wait_for(lambda: serves_slots(probe, replica), 60, "failover")
        failover = time.monotonic() - cut
        topo = await probe.topology()
        assert topo.view_of != primary
        state = topo.node(primary)
        assert state.reachable and state.own_role == "primary"  # it does not know yet
        log(f"partition {primary}: majority promoted {replica} after {failover:.2f} s")
    finally:
        await faults.heal(primary)
    started = time.monotonic()
    topo = await faults.wait_stable(timeout=STABLE_TIMEOUT)
    log(f"heal {primary}: stable (as a replica) {time.monotonic() - started:.2f} s later")
    assert topo.node(primary).role == "replica" and topo.node(primary).primary == replica


async def test_replication_delay() -> None:
    faults, probe = Faults(), Faults()
    client, primary, replica = await shard(faults)
    p, r, key = faults.node(primary), faults.node(replica), f"rl:{{{client}}}:fw"
    before = [await replication_lag(p, r, key) for _ in range(3)]
    await faults.delay(primary, 500, only_replication_to=replica)
    try:
        await asyncio.sleep(3)  # lag spikes right after the switch, see Faults.delay
        during = [await replication_lag(p, r, key) for _ in range(5)]
        topo = await probe.topology()
        assert primary in topo.primaries()
        assert not any(f in n.flags for n in topo.nodes for f in ("fail", "fail?"))
    finally:
        await faults.clear_delay(primary)
    after = [await replication_lag(p, r, key) for _ in range(3)]
    await cli(p, "del", key)
    log(
        "replication lag [s] before / with 500 ms / after: "
        f"{statistics.median(before):.3f} / {statistics.median(during):.3f} / "
        f"{statistics.median(after):.3f}"
    )
    assert statistics.median(during) >= 0.4
    assert max(before) < 0.3 and max(after) < 0.3
    await faults.wait_stable(timeout=60)


async def test_node_delay() -> None:
    faults = Faults()
    await faults.wait_stable(timeout=STABLE_TIMEOUT)
    node, other = faults.node("valkey-1"), faults.node("valkey-2")
    before = await ping_rtt_ms(other.helper, node.ip)
    qdisc = ["exec", node.helper, "tc", "qdisc", "show", "dev", "eth0", "root"]
    await faults.delay(node.name, 100)
    try:
        assert "limit 100000 delay 100ms" in await DOCKER.run(*qdisc)
        during = await ping_rtt_ms(other.helper, node.ip)
    finally:
        await faults.clear_delay(node.name)
    after = await ping_rtt_ms(other.helper, node.ip)
    await faults.delay(node.name, 0)  # no-op: nothing installed
    assert "netem" not in await DOCKER.run(*qdisc)
    log(f"RTT to {node.name} [ms] before / with 100 ms / after: {before} / {during} / {after}")
    assert 95 <= during < 150 and before < 20 and after < 20
    await faults.wait_stable(timeout=60)


async def test_pause_and_unpause() -> None:
    faults, probe = Faults(), Faults()
    _, primary, replica = await shard(faults)
    await faults.pause(replica)
    try:
        state = (await probe.topology()).node(replica)
        assert not state.reachable and state.error and "paused" in state.error
        # The kernel still accepts the connection, but nothing answers.
        with pytest.raises(CommandError):
            await cli(faults.node(primary), "-h", faults.node(replica).ip, "ping", time_limit=2)
    finally:
        await faults.unpause(replica)
    assert await cli(faults.node(replica), "ping") == "PONG"
    await faults.wait_stable(timeout=60)


async def test_throttle_and_unthrottle() -> None:
    faults = Faults()
    _, _, replica = await shard(faults)
    node = faults.node(replica)
    inspect = ["inspect", "-f", "{{.HostConfig.NanoCpus}}", node.container]
    await faults.throttle_cpu(replica, 0.5)
    try:
        assert int(await DOCKER.run(*inspect)) == 500_000_000
        assert await cli(node, "ping") == "PONG"
    finally:
        await faults.unthrottle(replica)
    cpus = int(await DOCKER.run("info", "--format", "{{.NCPU}}"))
    assert int(await DOCKER.run(*inspect)) == cpus * 1_000_000_000


async def test_isolate_and_reconnect() -> None:
    faults, probe = Faults(), Faults()
    _, primary, replica = await shard(faults)
    node, peer = faults.node(replica), faults.node(primary)
    await faults.isolate(replica)
    try:
        with pytest.raises(CommandError):
            await cli(peer, "-t", "1", "-h", node.ip, "ping")
        # The injector also uses the node's address, so it does not reach the node either.
        state = (await probe.topology()).node(replica)
        assert not state.reachable and state.error
    finally:
        await faults.reconnect(replica)
    fmt = '{{(index .NetworkSettings.Networks "rl").IPAddress}}'
    assert (await DOCKER.run("inspect", "-f", fmt, node.container)).strip() == node.ip
    assert await cli(peer, "-h", node.ip, "ping") == "PONG"
    await faults.wait_stable(timeout=60)
