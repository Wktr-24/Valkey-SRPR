"""Unit tests of srpr.faults that need no Docker: parsing of cluster replies, the stability check
and the topology built from recorded outputs, the iptables / tc command builders, the commands the
injector runs (through a fake Docker that records them) and the records of the events file."""

import asyncio
import json
import time
import types
from pathlib import Path

import pytest

from srpr.faults import (
    ClusterUnstable,
    CommandError,
    Docker,
    FaultError,
    Faults,
    commands,
    local_nodes,
)
from srpr.faults import injector as injector_module
from srpr.faults.__main__ import format_topology, parser
from srpr.faults.cluster import (
    SEPARATOR,
    Node,
    build_topology,
    merge_slot_map,
    parse_cluster_nodes,
    parse_info,
    parse_snapshot,
    snapshot_script,
    stability_problems,
)
from srpr.limiter.keys import client_slot

NODES = local_nodes()

# CLUSTER NODES of rl-valkey-1 right after cluster-init (real output).
REAL_NODES = (
    "c42d60a14355ed5f773c412fc39eeb9070826ca4 172.25.0.11:6379@16379 myself,master - 0 0 1 "
    "connected 0-5460\n"
    "a3ff59116de63fca4040cf371ca0cc97eab8a97f 172.25.0.12:6379@16379 master - 0 1795765458326 2 "
    "connected 5461-10922\n"
    "43bda3be3ac3b82fee5de34be1654156f87601fd 172.25.0.15:6379@16379 slave "
    "c42d60a14355ed5f773c412fc39eeb9070826ca4 0 1795765458000 1 connected\n"
    "e557b6b105a57b5e95f5e509dc74c34698363294 172.25.0.14:6379@16379 slave "
    "124b59f343ec2e1d0ccb375783af1aec6f9e4790 0 1795765457522 3 connected\n"
    "aec1fbc55e62ebc9ce8d5c95b95e6907c077874c 172.25.0.16:6379@16379 slave "
    "a3ff59116de63fca4040cf371ca0cc97eab8a97f 0 1795765458827 2 connected\n"
    "124b59f343ec2e1d0ccb375783af1aec6f9e4790 172.25.0.13:6379@16379 master - 0 1795765457000 3 "
    "connected 10923-16383\n"
)


class FakeCluster:
    """Replies of a 6-node cluster (3 primaries + 3 replicas, the layout after cluster-init),
    with knobs to break it: per-view flags and links, cluster_state, offsets, unreachable nodes."""

    def __init__(self) -> None:
        self.ids = {n.name: f"{i:040x}" for i, n in enumerate(NODES, start=1)}
        self.slots = {"valkey-1": "0-5460", "valkey-2": "5461-10922", "valkey-3": "10923-16383"}
        self.primary_of = {"valkey-4": "valkey-3", "valkey-5": "valkey-1", "valkey-6": "valkey-2"}
        self.offsets = {n.name: 1000 for n in NODES}
        self.flags: dict[tuple[str, str], str] = {}  # (viewer, node) -> extra flags
        self.links: dict[tuple[str, str], str] = {}
        self.state: dict[str, str] = {}
        self.epoch: dict[str, int] = {}  # viewer -> cluster_current_epoch
        # configEpoch of the primaries; a replica's line carries the epoch of its primary.
        self.config_epochs = {"valkey-1": 1, "valkey-2": 2, "valkey-3": 3}
        self.views: dict[str, FakeCluster] = {}  # viewer -> another cluster seen by it
        self.down: dict[str, str] = {}  # container -> docker error

    def nodes_text(self, viewer: str) -> str:
        if viewer in self.views:
            return self.views[viewer].nodes_text(viewer)
        lines = []
        for n in NODES:
            role = "slave" if n.name in self.primary_of else "master"
            flags = ",".join(
                f
                for f in (
                    "myself" if n.name == viewer else "",
                    role,
                    self.flags.get((viewer, n.name), ""),
                )
                if f
            )
            parent = self.ids[self.primary_of[n.name]] if n.name in self.primary_of else "-"
            epoch = self.config_epochs.get(self.primary_of.get(n.name, n.name), 1)
            link = self.links.get((viewer, n.name), "connected")
            line = f"{self.ids[n.name]} {n.ip}:6379@16379 {flags} {parent} 0 0 {epoch} {link}"
            lines.append(f"{line} {self.slots[n.name]}" if n.name in self.slots else line)
        return "\n".join(lines) + "\n"

    def cluster_info(self, viewer: str) -> str:
        state = self.state.get(viewer, "ok")
        epoch = self.epoch.get(viewer, 6)
        return (
            f"cluster_state:{state}\r\ncluster_slots_assigned:16384\r\ncluster_slots_ok:16384\r\n"
            f"cluster_known_nodes:6\r\ncluster_size:3\r\ncluster_current_epoch:{epoch}\r\n"
        )

    def replication(self, name: str) -> str:
        off = self.offsets[name]
        if name in self.primary_of:
            parent = NODES[int(self.primary_of[name][-1]) - 1]
            return (
                f"# Replication\r\nrole:slave\r\nmaster_host:{parent.ip}\r\nmaster_port:6379\r\n"
                f"master_link_status:up\r\nslave_repl_offset:{off}\r\nmaster_repl_offset:{off}\r\n"
            )
        return f"# Replication\r\nrole:master\r\nconnected_slaves:1\r\nmaster_repl_offset:{off}\r\n"

    def snapshot(self, name: str) -> str:
        parts = [self.cluster_info(name), self.nodes_text(name), self.replication(name)]
        return f"\n{SEPARATOR}\n".join(parts)

    def collect(self):
        """(snapshots, errors) as Faults._collect would return them."""
        snaps = {
            n.name: parse_snapshot(self.snapshot(n.name))
            for n in NODES
            if n.container not in self.down
        }
        errors = {n.name: self.down[n.container] for n in NODES if n.container in self.down}
        return snaps, errors


class FakeDocker(Docker):
    """Records the commands and answers the inspection calls from a FakeCluster."""

    def __init__(self, cluster: FakeCluster | None = None) -> None:
        super().__init__()
        self.cluster = cluster or FakeCluster()
        self.calls: list[tuple[tuple[str, ...], str | None]] = []
        self.failures: dict[str, str] = {}  # first argument or container -> stderr of a failure
        self.exit_codes: dict[str, int] = {}  # container -> exit code of its failing exec
        self.on_replication = lambda name: None  # hook run before each INFO replication reply
        self.exec_delay = 0.0  # seconds every exec in a node container takes
        self.limits: list[tuple[float, float, float | None]] = []  # (at, timeout(1), docker limit)

    async def run(
        self, *args: str, input: str | None = None, time_limit: float | None = None
    ) -> str:
        self.calls.append((args, input))
        if args[0] in self.failures:
            raise CommandError(["docker", *args], 1, self.failures[args[0]])
        if args[0] == "info":
            return "32\n"
        if args[0] != "exec":
            return ""
        container, rest = (args[2], args[3:]) if args[1] == "-i" else (args[1], args[2:])
        if container in self.cluster.down or container in self.failures:
            error = self.cluster.down.get(container) or self.failures[container]
            raise CommandError(["docker", *args], self.exit_codes.get(container, 1), error)
        name = next((n.name for n in NODES if n.container == container), None)
        if name is None:  # helper container
            return ""
        assert rest[0] == "timeout" and float(rest[1]) <= 5, rest  # always under timeout(1)
        self.limits.append((time.monotonic(), float(rest[1]), time_limit))
        if self.exec_delay:
            await asyncio.sleep(self.exec_delay)
        rest = rest[2:]
        if rest[:2] == ("sh", "-c"):
            return self.cluster.snapshot(name)
        node = NODES[int(name[-1]) - 1]
        assert rest[:6] == ("valkey-cli", "-e", "-h", node.ip, "-p", "6379"), rest
        if rest[-2:] == ("info", "replication"):
            self.on_replication(name)
            return self.cluster.replication(name)
        if rest[-1] == "ping":
            return "PONG\n"
        return "OK\n"


def fake_faults(tmp_path: Path, cluster: FakeCluster | None = None) -> tuple[Faults, FakeDocker]:
    docker = FakeDocker(cluster)
    return Faults(tmp_path / "events.jsonl", docker=docker), docker


def records(tmp_path: Path) -> list[dict]:
    return [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]


def cli(node: Node, *args: str) -> tuple[str, ...]:
    """The docker arguments of one valkey-cli call of the injector."""
    head = ("exec", node.container, "timeout", "5", "valkey-cli", "-e", "-h", node.ip)
    return (*head, "-p", "6379", *args)


# --- parsing --------------------------------------------------------------------------------


def test_parse_info_skips_sections_and_handles_crlf() -> None:
    info = parse_info("# Replication\r\nrole:slave\r\nmaster_host:172.25.0.11\r\n\r\nx:a:b\r\n")
    assert info == {"role": "slave", "master_host": "172.25.0.11", "x": "a:b"}


def test_parse_cluster_nodes_real_output() -> None:
    nodes = parse_cluster_nodes(REAL_NODES)
    assert len(nodes) == 6
    me = nodes[0]
    assert me.address == "172.25.0.11:6379"
    assert me.role == "primary" and "myself" in me.flags and me.primary_id is None
    assert me.slots == ((0, 5460),) and me.config_epoch == 1 and me.link == "connected"
    replica = nodes[2]
    assert replica.role == "replica" and replica.primary_id == me.id and replica.slots == ()


def test_parse_cluster_nodes_special_entries() -> None:
    text = (
        "aaa 172.25.0.11:6379@16379,node-a master,fail - 1 2 7 disconnected\n"
        "bbb 172.25.0.12:6379@16379 myself,master - 0 0 8 connected 0-10 12 [13->-ccc] [14-<-ddd]\n"
        "ccc :0@0 noaddr,slave bbb 0 0 8 disconnected\n"
    )
    failed, me, noaddr = parse_cluster_nodes(text)
    assert failed.flags == {"master", "fail"} and failed.slots == ()
    assert failed.link == "disconnected" and failed.ip == "172.25.0.11" and failed.port == 6379
    assert me.slots == ((0, 10), (12, 12))
    assert noaddr.ip == "" and "noaddr" in noaddr.flags and noaddr.primary_id == "bbb"
    with pytest.raises(ValueError):
        parse_cluster_nodes("abc 172.25.0.11:6379@16379 master")


def test_parse_snapshot_keeps_raw_replies_and_epochs() -> None:
    snap = parse_snapshot(FakeCluster().snapshot("valkey-1"))
    assert snap.cluster_info_raw.startswith("cluster_state:ok\r\n")
    assert snap.cluster_nodes_raw.splitlines()[0].endswith("0-5460")
    assert snap.replication_raw.startswith("# Replication")
    assert snap.own_slots == ((0, 5460),) and snap.current_epoch == 6 and snap.config_epoch == 1
    with pytest.raises(ValueError):
        parse_snapshot(f"cluster_state:ok\n{SEPARATOR}\n")


def test_snapshot_script_uses_the_node_address() -> None:
    script = snapshot_script("172.25.0.12", 6380)
    assert script.count("valkey-cli -e -h 172.25.0.12 -p 6380 ") == 3


# --- topology -------------------------------------------------------------------------------


def test_topology_of_stable_cluster() -> None:
    cluster = FakeCluster()
    topo = build_topology(NODES, *cluster.collect())
    assert topo.primaries() == ["valkey-1", "valkey-2", "valkey-3"]
    assert topo.replicas_of("valkey-1") == ["valkey-5"]
    assert topo.owner(0) == "valkey-1" and topo.owner(6373) == "valkey-2"
    assert topo.owner(16383) == "valkey-3"
    v5 = topo.node("valkey-5")
    assert v5.role == "replica" and v5.primary == "valkey-1" and v5.slave_repl_offset == 1000
    assert v5.flags == ("slave",) and v5.link == "connected" and v5.reachable
    assert topo.node("valkey-2").own_slots == ((5461, 10922),) and v5.own_slots == ()
    assert v5.current_epoch == 6 and v5.config_epoch == 1
    assert topo.summary()["replicas"] == {
        "valkey-4": "valkey-3",
        "valkey-5": "valkey-1",
        "valkey-6": "valkey-2",
    }


def failed_over() -> FakeCluster:
    """The cluster after valkey-5 took over the slots of valkey-1 with configEpoch 7."""
    cluster = FakeCluster()
    cluster.slots = {"valkey-5": "0-5460", "valkey-2": "5461-10922", "valkey-3": "10923-16383"}
    cluster.primary_of = {"valkey-4": "valkey-3", "valkey-1": "valkey-5", "valkey-6": "valkey-2"}
    cluster.config_epochs["valkey-5"] = 7
    cluster.epoch = {n.name: 7 for n in NODES}
    return cluster


def client_in_slots(first: int, last: int) -> str:
    """A client id whose slot lies in [first, last]."""
    return next(f"c{i}" for i in range(100_000) if first <= client_slot(f"c{i}") <= last)


def test_topology_trusts_config_epochs_not_one_view() -> None:
    # valkey-1 is cut off and still sees the old layout (its own line: primary, configEpoch 1);
    # the others promoted valkey-5 with configEpoch 7.
    cluster = failed_over()
    cluster.epoch["valkey-1"] = 6
    cluster.views["valkey-1"] = FakeCluster()
    topo = build_topology(NODES, *cluster.collect())
    assert topo.view_of == "valkey-2"  # valkey-1 disagrees on 5461 slots
    assert topo.owner(0) == "valkey-5" and topo.primaries() == ["valkey-2", "valkey-3", "valkey-5"]
    v1 = topo.node("valkey-1")
    assert v1.role == "replica" and v1.primary == "valkey-5" and v1.slots == ()
    assert v1.own_slots == ((0, 5460),)  # it still claims its slots


async def test_stale_voter_with_equal_current_epoch(tmp_path: Path) -> None:
    # Review case: two views with current epoch 7. valkey-2 voted for valkey-5 (raising its
    # currentEpoch) but still lists valkey-1 as the owner; valkey-5 serves the slots with
    # configEpoch 7. Picking the first view with the highest currentEpoch returned valkey-1.
    cluster = failed_over()
    cluster.views["valkey-2"] = FakeCluster()
    cluster.down.update(
        {n.container: "not running" for n in NODES if n.name not in ("valkey-2", "valkey-5")}
    )
    snaps, errors = cluster.collect()
    assert list(snaps) == ["valkey-2", "valkey-5"]
    assert snaps["valkey-2"].current_epoch == snaps["valkey-5"].current_epoch == 7
    topo = build_topology(NODES, snaps, errors)
    assert topo.owner(0) == "valkey-5" and topo.view_of == "valkey-5"
    assert topo.node("valkey-5").role == "primary" and topo.node("valkey-1").role == "replica"
    faults, _ = fake_faults(tmp_path, cluster)
    assert await faults.node_for(client_in_slots(0, 5460)) == "valkey-5"
    problems = stability_problems(NODES, snaps, errors, {})
    assert "valkey-2: 5461 slots differ from the slot map by configEpoch" in problems


def test_stale_view_with_a_higher_current_epoch_loses() -> None:
    # A voter of a later, failed election has the highest currentEpoch but an old slot map.
    cluster = failed_over()
    cluster.views["valkey-2"] = FakeCluster()
    cluster.epoch["valkey-2"] = 9
    topo = build_topology(NODES, *cluster.collect())
    assert topo.owner(0) == "valkey-5" and topo.view_of != "valkey-2"


def test_rejoined_primary_is_a_replica_before_others_notice() -> None:
    # valkey-1 already follows valkey-5 (its own line carries configEpoch 7); the others still
    # list it as a failed primary without slots (configEpoch 1).
    cluster = failed_over()
    stale = failed_over()
    stale.primary_of = {"valkey-4": "valkey-3", "valkey-6": "valkey-2"}
    for n in NODES:
        if n.name != "valkey-1":
            cluster.views[n.name] = stale
            stale.flags[(n.name, "valkey-1")] = "fail"
    snaps, errors = cluster.collect()
    seen_by_peer = parse_cluster_nodes(stale.nodes_text("valkey-2"))[0]
    assert seen_by_peer.flags == {"master", "fail"} and seen_by_peer.config_epoch == 1
    v1 = build_topology(NODES, snaps, errors).node("valkey-1")
    assert v1.role == "replica" and v1.primary == "valkey-5"


def test_failed_primary_keeps_its_slots_until_the_failover() -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-1"] = "not running"
    cluster.flags.update({(n.name, "valkey-1"): "fail" for n in NODES})
    assert build_topology(NODES, *cluster.collect()).owner(100) == "valkey-1"


def test_merge_combines_news_from_different_views() -> None:
    # valkey-2 knows the failover of shard 1 (valkey-5, epoch 7), valkey-3 the one of shard 3
    # (valkey-4, epoch 8); nobody knows both yet.
    shard1 = failed_over()
    shard3 = FakeCluster()
    shard3.slots = {"valkey-1": "0-5460", "valkey-2": "5461-10922", "valkey-4": "10923-16383"}
    shard3.primary_of = {"valkey-3": "valkey-4", "valkey-5": "valkey-1", "valkey-6": "valkey-2"}
    shard3.config_epochs["valkey-4"] = 8
    merged = merge_slot_map(
        [
            parse_cluster_nodes(shard1.nodes_text("valkey-2")),
            parse_cluster_nodes(shard3.nodes_text("valkey-3")),
        ]
    )
    ids = FakeCluster().ids
    assert merged.owners[0] == ids["valkey-5"] and merged.owners[16383] == ids["valkey-4"]
    assert merged.owners[6000] == ids["valkey-2"] and merged.epochs[16383] == 8
    assert merged.ranges(ids["valkey-5"]) == ((0, 5460),) and not merged.conflicts


def test_merge_resolves_equal_config_epochs_to_the_smaller_id() -> None:
    a = "aaaa 172.25.0.11:6379@16379 master - 0 0 5 connected 0-99\n"
    b = "bbbb 172.25.0.12:6379@16379 master - 0 0 5 connected 50-199\n"
    merged = merge_slot_map([parse_cluster_nodes(b), parse_cluster_nodes(a)])
    assert merged.owners[60] == "aaaa" and merged.owners[150] == "bbbb"
    assert merged.conflicts == (
        "50 slots claimed by 172.25.0.11:6379 and 172.25.0.12:6379 with configEpoch 5",
    )
    # A greater epoch overrides the collision, so nothing is reported for the slots it wins.
    c = "cccc 172.25.0.13:6379@16379 master - 0 0 6 connected 50-99\n"
    merged = merge_slot_map(
        [parse_cluster_nodes(a), parse_cluster_nodes(b), parse_cluster_nodes(c)]
    )
    assert merged.owners[60] == "cccc" and not merged.conflicts


def test_merge_leaves_unassigned_slots_empty() -> None:
    merged = merge_slot_map(
        [parse_cluster_nodes("aaaa 172.25.0.11:6379@16379 master - 0 0 1 connected 0-10\n")]
    )
    assert merged.owners[10] == "aaaa" and merged.owners[11] is None and merged.epochs[11] == -1


def test_topology_marks_unreachable_nodes() -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-2"] = "container is not running"
    cluster.flags.update({(n.name, "valkey-2"): "fail?" for n in NODES})
    topo = build_topology(NODES, *cluster.collect())
    v2 = topo.node("valkey-2")
    assert not v2.reachable and v2.error == "container is not running"
    assert v2.role == "primary" and "fail?" in v2.flags and v2.cluster_state is None
    assert topo.owner(6373) == "valkey-2"  # still owns the slots until the failover


def test_format_topology_lists_every_node() -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-6"] = "container is paused"
    text = format_topology(build_topology(NODES, *cluster.collect()))
    assert "valkey-1  172.25.0.11:6379  primary" in text
    assert "unreachable: container is paused" in text


# --- stability --------------------------------------------------------------------------------


def problems_of(cluster: FakeCluster, later: dict[str, int] | None = None) -> list[str]:
    snaps, errors = cluster.collect()
    offsets = later if later is not None else {n: cluster.offsets[n] for n in cluster.primary_of}
    return stability_problems(NODES, snaps, errors, offsets)


def test_stable_cluster_has_no_problems() -> None:
    assert problems_of(FakeCluster()) == []


def test_replica_ahead_of_earlier_primary_offset_is_stable() -> None:
    # Under write traffic the offsets read later are higher than the primary's earlier offset.
    assert problems_of(FakeCluster(), {"valkey-4": 1500, "valkey-5": 1200, "valkey-6": 1000}) == []


def test_replica_behind_primary_is_not_stable() -> None:
    problems = problems_of(FakeCluster(), {"valkey-4": 1000, "valkey-5": 999, "valkey-6": 1000})
    assert problems == ["valkey-5: replica offset 999 behind primary valkey-1 offset 1000"]
    assert problems_of(FakeCluster(), {"valkey-4": 1000, "valkey-6": 1000})  # offset not read


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (
            lambda c: c.flags.__setitem__(("valkey-3", "valkey-2"), "fail?"),
            "valkey-3 sees: valkey-2",
        ),
        (lambda c: c.flags.__setitem__(("valkey-1", "valkey-4"), "handshake"), "valkey-1 sees"),
        (lambda c: c.links.__setitem__(("valkey-1", "valkey-2"), "disconnected"), "disconnected"),
        (lambda c: c.state.__setitem__("valkey-4", "fail"), "valkey-4: cluster_state=fail"),
        (lambda c: c.down.__setitem__("rl-valkey-3", "is paused"), "valkey-3: no reply"),
    ],
)
def test_unstable_conditions(change, expected: str) -> None:
    cluster = FakeCluster()
    change(cluster)
    assert any(expected in p for p in problems_of(cluster)), problems_of(cluster)


def test_replica_link_down_is_not_stable() -> None:
    cluster = FakeCluster()
    snaps, errors = cluster.collect()
    snaps["valkey-6"].replication["master_link_status"] = "down"
    problems = stability_problems(NODES, snaps, errors, {"valkey-4": 1000, "valkey-5": 1000})
    assert problems == ["valkey-6: replica with master_link_status=down"]


def test_wrong_layout_is_not_stable() -> None:
    cluster = FakeCluster()
    snaps, errors = cluster.collect()
    snaps["valkey-6"].replication.clear()
    snaps["valkey-6"].replication.update(
        role="master", connected_slaves="1", master_repl_offset="1"
    )
    problems = stability_problems(NODES, snaps, errors, {"valkey-4": 1000, "valkey-5": 1000})
    assert "4 primaries / 2 replicas, expected 3 / 3" in problems


def test_disagreeing_slot_maps_are_not_stable() -> None:
    cluster = FakeCluster()
    other = FakeCluster()
    other.slots = {"valkey-1": "0-5461", "valkey-2": "5462-10922", "valkey-3": "10923-16383"}
    cluster.views["valkey-4"] = other
    # Slot 5461: valkey-1 (configEpoch 1) in the view of valkey-4, valkey-2 (configEpoch 2) in
    # all the others; the greater epoch wins, so the view of valkey-4 is the one that differs.
    assert problems_of(cluster) == ["valkey-4: 1 slots differ from the slot map by configEpoch"]


async def test_wait_stable_waits_for_the_replicas(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    replies = {"n": 0}

    def lagging(name: str) -> None:
        # The first two checks see valkey-5 behind its primary, the following ones in sync.
        replies["n"] += 1
        docker.cluster.offsets["valkey-5"] = 900 if replies["n"] <= 6 else 1000

    docker.on_replication = lagging
    topo = await faults.wait_stable(timeout=10, stable_for=0, interval=0)
    assert topo.owner(0) == "valkey-1"
    (rec,) = records(tmp_path)
    assert rec["action"] == "wait_stable" and rec["ok"] and rec["result"]["checks"] == 3
    assert rec["result"]["primaries"] == {
        "valkey-1": "0-5460",
        "valkey-2": "5461-10922",
        "valkey-3": "10923-16383",
    }
    assert rec["t_start_mono_ns"] <= rec["result"]["stable_since_mono_ns"] <= rec["t_end_mono_ns"]
    assert rec["result"]["stable_since_host_ms"] >= rec["t_start_host_ms"]
    assert "problems" not in rec["result"]


async def test_wait_stable_restarts_the_window_after_a_problem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One check per second of a fake clock; check 3 sees a problem. With stable_for=2.5 the
    # window opened by check 1 would close at check 4; the problem restarts it at check 4, so
    # wait_stable may return only at check 7 (7 - 4 >= 2.5).
    faults, docker = fake_faults(tmp_path)
    clock = {"t": 0.0, "replies": 0}
    monkeypatch.setattr(
        injector_module, "time", types.SimpleNamespace(monotonic=lambda: clock["t"])
    )

    def tick(name: str) -> None:
        clock["replies"] += 1
        check = (clock["replies"] - 1) // 3 + 1  # three replicas are read per check
        clock["t"] = float(check)
        docker.cluster.offsets["valkey-5"] = 900 if check == 3 else 1000

    docker.on_replication = tick
    await faults.wait_stable(timeout=60, stable_for=2.5, interval=0)
    (rec,) = records(tmp_path)
    assert rec["result"]["checks"] == 7


async def test_wait_stable_timeout(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-2"] = "container is not running"
    faults, _ = fake_faults(tmp_path, cluster)
    with pytest.raises(ClusterUnstable) as err:
        await faults.wait_stable(timeout=0.2, stable_for=1, interval=0.05)
    assert "valkey-2: no reply (container is not running)" in err.value.problems
    (rec,) = records(tmp_path)
    assert not rec["ok"] and "container is not running" in rec["error"]
    assert rec["result"]["checks"] >= 2 and rec["result"]["problems"] == err.value.problems


async def test_wait_stable_does_not_succeed_after_the_deadline(tmp_path: Path) -> None:
    # Review case: a healthy cluster, but with interval > timeout the only check before the
    # deadline (at about 0 s) cannot confirm a 0.05 s window; the old loop slept the whole
    # interval and returned success after 0.25 s with ok=true.
    faults, _ = fake_faults(tmp_path)
    started = time.monotonic()
    with pytest.raises(ClusterUnstable, match="no check before the deadline confirmed 0.05 s"):
        await faults.wait_stable(timeout=0.1, stable_for=0.05, interval=0.25)
    assert time.monotonic() - started < 0.1 + 0.05
    (rec,) = records(tmp_path)
    assert rec["ok"] is False and rec["result"]["checks"] == 1
    assert rec["duration_ms"] < 150


async def test_wait_stable_never_waits_past_the_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Slow docker (30 ms per exec), a window that cannot be reached: every pause and every
    # in-container timeout must fit in the time left.
    faults, docker = fake_faults(tmp_path)
    docker.exec_delay = 0.03
    sleeps: list[tuple[float, float]] = []

    async def recording_sleep(seconds: float) -> None:
        sleeps.append((time.monotonic(), seconds))
        await asyncio.sleep(seconds)

    fake_asyncio = types.SimpleNamespace(
        sleep=recording_sleep, gather=asyncio.gather, timeout=asyncio.timeout
    )
    monkeypatch.setattr(injector_module, "asyncio", fake_asyncio)
    started = time.monotonic()
    deadline = started + 0.5
    with pytest.raises(ClusterUnstable):
        await faults.wait_stable(timeout=0.5, stable_for=10, interval=0.2)
    assert time.monotonic() <= deadline + 0.05
    assert sleeps and all(at + seconds <= deadline + 0.005 for at, seconds in sleeps)
    assert sleeps[-1][1] < 0.2  # the last pause was cut to the time left
    assert docker.limits and all(at + limit <= deadline + 0.005 for at, limit, _ in docker.limits)


async def test_wait_stable_ends_a_hanging_check_at_the_deadline(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    docker.exec_delay = 30  # docker exec never returns in time
    started = time.monotonic()
    with pytest.raises(ClusterUnstable, match="did not finish before the deadline"):
        await faults.wait_stable(timeout=0.2, stable_for=0, interval=0.05)
    assert time.monotonic() - started < 0.2 + 0.05
    assert not records(tmp_path)[0]["ok"]


@pytest.mark.parametrize(("limit", "succeeds"), [(3.0, True), (2.5, False)])
async def test_wait_stable_needs_the_full_window_before_the_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limit: float, succeeds: bool
) -> None:
    # Fake clock, one check per second, the cluster stable from the start: check 1 (t=1) opens
    # the window, check 3 (t=3) closes a 2 s window - in time only for a 3 s timeout.
    faults, docker = fake_faults(tmp_path)
    clock = {"t": 0.0, "replies": 0}
    monkeypatch.setattr(
        injector_module, "time", types.SimpleNamespace(monotonic=lambda: clock["t"])
    )

    def tick(name: str) -> None:
        clock["replies"] += 1
        clock["t"] = float((clock["replies"] - 1) // 3 + 1)  # three replicas per check

    docker.on_replication = tick
    if succeeds:
        await faults.wait_stable(timeout=limit, stable_for=2, interval=0)
    else:
        with pytest.raises(ClusterUnstable):
            await faults.wait_stable(timeout=limit, stable_for=2, interval=0)
    (rec,) = records(tmp_path)
    assert rec["ok"] is succeeds and rec["result"]["checks"] == 3


async def test_hung_valkey_cli_is_reported_as_no_reply(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    docker.failures["rl-valkey-4"] = ""
    docker.exit_codes["rl-valkey-4"] = 124  # timeout(1) in the container ended valkey-cli
    topo = await faults.topology()
    assert topo.node("valkey-4").error == "no reply within 5 s"


# --- operations -------------------------------------------------------------------------------


async def test_node_for_uses_the_application_slot(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    slot = client_slot("client-a")
    expected = "valkey-1" if slot <= 5460 else "valkey-2" if slot <= 10922 else "valkey-3"
    assert await faults.node_for("client-a") == expected
    assert all(c[2:4] == ("timeout", "5") and c[4] == "sh" for c, _ in docker.calls)
    (rec,) = records(tmp_path)
    assert rec["result"] == {"slot": slot, "node": expected}
    with pytest.raises(ValueError):
        await faults.node_for("a}b")
    assert not records(tmp_path)[1]["ok"]


async def test_start_restarts_the_helper_and_waits_for_ping(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.start("valkey-2")
    calls = [c for c, _ in docker.calls]
    assert calls[:2] == [("start", "rl-valkey-2"), ("restart", "-t", "0", "rl-net-2")]
    assert calls[2] == cli(NODES[1], "ping")
    result = records(tmp_path)[0]["result"]
    assert {"started_host_ms", "started_mono_ns"} <= set(result) and result["helper_restarted"]


async def test_failed_start_keeps_the_partial_result(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    docker.failures["restart"] = "No such container: rl-net-2"
    with pytest.raises(CommandError):
        await faults.start("valkey-2")
    (rec,) = records(tmp_path)
    assert not rec["ok"] and "started_mono_ns" in rec["result"]
    assert "helper_restarted" not in rec["result"]


async def test_process_commands(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.kill("valkey-1")
    await faults.stop("valkey-3", failover=True)
    await faults.pause("valkey-4")
    await faults.unpause("valkey-4")
    await faults.throttle_cpu("valkey-5", 0.25)
    await faults.unthrottle("valkey-5")
    await faults.isolate("valkey-6")
    await faults.reconnect("valkey-6")
    assert [c for c, _ in docker.calls] == [
        ("kill", "rl-valkey-1"),
        cli(NODES[2], "config", "set", "shutdown-on-sigterm", "failover"),
        ("stop", "rl-valkey-3"),
        ("pause", "rl-valkey-4"),
        ("unpause", "rl-valkey-4"),
        ("info", "--format", "{{.NCPU}}"),
        ("update", "--cpus", "0.25", "rl-valkey-5"),
        ("update", "--cpus", "32", "rl-valkey-5"),
        ("network", "disconnect", "rl", "rl-valkey-6"),
        ("network", "connect", "--ip", "172.25.0.16", "rl", "rl-valkey-6"),
    ]
    recs = records(tmp_path)
    assert [r["action"] for r in recs] == [
        "kill",
        "stop",
        "pause",
        "unpause",
        "throttle_cpu",
        "unthrottle",
        "isolate",
        "reconnect",
    ]
    stop = recs[1]
    assert stop["t_start_mono_ns"] < stop["result"]["stop_called_mono_ns"] < stop["t_end_mono_ns"]


async def test_config_set_on_all_nodes(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.config_set("all", "cluster-node-timeout", 2000)
    calls = sorted(c for c, _ in docker.calls)
    assert calls == [cli(n, "config", "set", "cluster-node-timeout", "2000") for n in NODES]
    (rec,) = records(tmp_path)
    assert (rec["action"], rec["target"], rec["ok"]) == ("config_set", "all", True)
    assert rec["params"] == {"parameter": "cluster-node-timeout", "value": 2000}
    assert rec["result"] == {"nodes": [n.name for n in NODES]}


async def test_config_set_on_one_node(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.config_set("valkey-3", "min-replicas-to-write", "1")
    expected = cli(NODES[2], "config", "set", "min-replicas-to-write", "1")
    assert [c for c, _ in docker.calls] == [expected]


async def test_config_set_reports_failed_nodes(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-2"] = "container is not running"
    faults, _ = fake_faults(tmp_path, cluster)
    with pytest.raises(FaultError, match="failed on valkey-2: container is not running"):
        await faults.config_set("all", "cluster-node-timeout", 2000)
    (rec,) = records(tmp_path)
    assert not rec["ok"] and rec["result"]["failed"] == ["valkey-2"]
    assert len(rec["result"]["nodes"]) == 5
    for bad in ["cluster node timeout", "x;y", ""]:
        with pytest.raises(ValueError):
            await faults.config_set("all", bad, 1)


async def test_throttle_rejects_zero(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    with pytest.raises(ValueError):
        await faults.throttle_cpu("valkey-1", 0)
    assert not any(c[0] == "update" for c, _ in docker.calls)


async def test_partition_from_cluster(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.partition("valkey-2", faults.other_nodes("valkey-2"))
    (args, rules) = docker.calls[0]
    assert args[:5] == ("exec", "-i", "rl-net-2", "sh", "-c")
    assert args[5].startswith(commands.helper_check_script("eth0", "172.25.0.12") + "; ")
    assert args[5].endswith("&& exec iptables-restore --noflush")
    assert rules == commands.partition_rules(
        ["172.25.0.11", "172.25.0.13", "172.25.0.14", "172.25.0.15", "172.25.0.16"]
    )
    rec = records(tmp_path)[0]
    assert rec["params"]["peers"] == ["valkey-1", "valkey-3", "valkey-4", "valkey-5", "valkey-6"]
    assert rec["result"]["addresses"][0] == "172.25.0.11/32"


@pytest.mark.parametrize("peer", ["valkey-2", "172.25.0.12", "172.25.0.0/24"])
async def test_partition_rejects_peers_with_the_node_address(tmp_path: Path, peer: str) -> None:
    faults, docker = fake_faults(tmp_path)
    with pytest.raises(ValueError, match="cut off from itself"):
        await faults.partition("valkey-2", ["valkey-1", peer])
    assert not docker.calls and not records(tmp_path)[0]["ok"]


async def test_partition_rejects_a_string_of_peers(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    with pytest.raises(TypeError, match="list of node names"):
        await faults.partition("valkey-1", "valkey-2")
    with pytest.raises(TypeError, match="list of port numbers"):
        await faults.partition("valkey-1", ["valkey-2"], 6379)  # type: ignore[arg-type]
    assert not docker.calls


def test_other_nodes_skip_nodes_sharing_the_address() -> None:
    # Two nodes per machine (host networking): rules by address would also hit the neighbour.
    nodes = [
        Node("a1", "a1", "h1", "10.0.0.1", 6379),
        Node("a2", "a2", "h1", "10.0.0.1", 6380),
        Node("b1", "b1", "h2", "10.0.0.2", 6379),
    ]
    faults = Faults(nodes=nodes, docker=FakeDocker())
    assert faults.other_nodes("a1") == ["b1"]


async def test_delay_commands(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.delay("valkey-1", 100, jitter=20, loss=1.5)
    await faults.delay("valkey-1", 500, only_replication_to="valkey-5")
    await faults.clear_delay("valkey-1")
    await faults.heal("valkey-1")
    whole, repl, clear, heal = (c for c, _ in docker.calls)
    assert whole[:4] == ("exec", "rl-net-1", "sh", "-c")
    check = commands.helper_check_script("eth0", "172.25.0.11")
    netem = "netem limit 100000 delay 100ms 20ms distribution normal loss 1.5%"
    assert whole[4] == f"{check}; exec tc qdisc replace dev eth0 root {netem}"
    assert repl[:4] == ("exec", "rl-net-1", "sh", "-c")
    assert "match ip dst 172.25.0.15/32 match ip sport 6379 0xffff flowid 1:4" in repl[4]
    assert "netem limit 100000 delay 500ms" in repl[4]
    assert clear[2:4] == heal[2:4] == ("sh", "-c")
    recs = records(tmp_path)
    assert recs[1]["params"] == {
        "ms": 500,
        "jitter": 0,
        "loss": 0,
        "only_replication_to": "valkey-5",
    }
    assert recs[0]["result"] == {"applied": True}


async def test_zero_delay_is_a_recorded_no_op(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    await faults.delay("valkey-1", 0, only_replication_to="valkey-5")
    assert not docker.calls
    (rec,) = records(tmp_path)
    assert rec["ok"] and rec["result"] == {"applied": False}
    with pytest.raises(ValueError):
        await faults.delay("valkey-1", 0, only_replication_to="valkey-9")


async def test_failed_command_raises_and_is_recorded(tmp_path: Path) -> None:
    faults, docker = fake_faults(tmp_path)
    docker.failures["kill"] = "Error response from daemon: container rl-valkey-2 is not running"
    with pytest.raises(CommandError, match="is not running"):
        await faults.kill("valkey-2")
    (rec,) = records(tmp_path)
    assert rec["action"] == "kill" and rec["target"] == "valkey-2" and rec["ok"] is False
    assert rec["error"].startswith("CommandError: docker kill rl-valkey-2: exit 1: Error response")


async def test_event_record_format(tmp_path: Path) -> None:
    faults, _ = fake_faults(tmp_path)
    await faults.pause("valkey-3")
    (rec,) = records(tmp_path)
    assert list(rec) == [
        "t_start_host_ms",
        "t_end_host_ms",
        "t_start_mono_ns",
        "t_end_mono_ns",
        "duration_ms",
        "action",
        "target",
        "params",
        "result",
        "ok",
        "error",
    ]
    assert rec["t_start_host_ms"] <= rec["t_end_host_ms"]
    assert rec["t_start_mono_ns"] <= rec["t_end_mono_ns"]
    assert rec["duration_ms"] == round((rec["t_end_mono_ns"] - rec["t_start_mono_ns"]) / 1e6, 3)
    assert (rec["action"], rec["target"], rec["params"], rec["result"], rec["ok"]) == (
        "pause",
        "valkey-3",
        {},
        None,
        True,
    )
    assert rec["error"] is None


async def test_no_events_file_without_path() -> None:
    faults = Faults(docker=FakeDocker())
    await faults.kill("valkey-1")
    assert faults.events.path is None


async def test_save_snapshot(tmp_path: Path) -> None:
    cluster = FakeCluster()
    cluster.down["rl-valkey-6"] = "container is paused"
    faults, _ = fake_faults(tmp_path, cluster)
    directory = await faults.save_snapshot(tmp_path / "run", "before")
    assert directory == tmp_path / "run" / "cluster" / "before"
    assert sorted(p.name for p in directory.iterdir()) == [f"{n.name}.txt" for n in NODES]
    text = (directory / "valkey-1.txt").read_text()
    assert text.startswith("## valkey-1 172.25.0.11:6379 taken_host_ms=")
    for header in (
        "## CLUSTER INFO\ncluster_state:ok",
        "## CLUSTER NODES\n",
        "## INFO replication",
    ):
        assert header in text
    assert "\r" not in text and "myself,master" in text
    assert (directory / "valkey-6.txt").read_text().endswith("## ERROR\ncontainer is paused\n")
    (rec,) = records(tmp_path)
    assert rec["action"] == "snapshot" and rec["result"]["unreachable"] == ["valkey-6"]
    for bad in ["..", "a/b", ""]:
        with pytest.raises(ValueError):
            await faults.save_snapshot(tmp_path / "run", bad)


# --- command builders -------------------------------------------------------------------------


def test_partition_rules_per_address() -> None:
    assert commands.partition_rules(["172.25.0.12", "172.25.0.31/32"]) == (
        "*filter\n"
        "-A RLFAULT -s 172.25.0.12/32 -j DROP\n-A RLFAULT -d 172.25.0.12/32 -j DROP\n"
        "-A RLFAULT -s 172.25.0.31/32 -j DROP\n-A RLFAULT -d 172.25.0.31/32 -j DROP\n"
        "COMMIT\n"
    )


def test_partition_rules_per_port() -> None:
    rules = commands.partition_rules(["10.0.0.5"], ports=[6379, 16379]).splitlines()
    assert len(rules) == 2 + 2 * 4
    assert "-A RLFAULT -s 10.0.0.5/32 -p tcp --dport 6379 -j DROP" in rules
    assert "-A RLFAULT -d 10.0.0.5/32 -p tcp --sport 16379 -j DROP" in rules


@pytest.mark.parametrize("peer", ["172.25.0.12\n-F", "valkey-x", "", "::1", "172.25.0.300"])
def test_partition_rules_reject_invalid_peers(peer: str) -> None:
    with pytest.raises(ValueError):
        commands.partition_rules([peer])


def test_partition_rules_reject_bad_input() -> None:
    with pytest.raises(ValueError):
        commands.partition_rules([])
    with pytest.raises(ValueError):
        commands.partition_rules(["172.25.0.12"], ports=[0])


def test_netem_args() -> None:
    limit = ["limit", "100000"]
    assert commands.netem_args(500) == [*limit, "delay", "500ms"]
    assert commands.netem_args(0.5) == [*limit, "delay", "0.5ms"]
    assert commands.netem_args(100, 20) == [
        *limit,
        "delay",
        "100ms",
        "20ms",
        "distribution",
        "normal",
    ]
    assert commands.netem_args(0, loss_pct=10) == [*limit, "delay", "0ms", "loss", "10%"]
    assert commands.netem_args(0) == []  # nothing to install
    for bad in [(-1, 0, 0), (100, 200, 0), (10, 0, 101), (0, 5, 0), (70_000, 0, 0)]:
        with pytest.raises(ValueError):
            commands.netem_args(*bad)


def test_shell_scripts() -> None:
    setup = commands.chain_setup_script()
    assert "iptables -N RLFAULT" in setup and "iptables -I INPUT 1 -j RLFAULT" in setup
    assert "iptables -I OUTPUT 1 -j RLFAULT" in setup
    assert commands.heal_script().endswith("exec iptables -F RLFAULT")
    assert "tc qdisc del dev eth1 root" in commands.clear_delay_script("eth1")
    with pytest.raises(ValueError):
        commands.replication_delay_script("eth0", "172.25.0.15; reboot", 6379, ["delay", "1ms"])


async def test_shell_scripts_are_valid_sh() -> None:
    scripts = [
        commands.helper_check_script("eth0", "172.25.0.11") + "; " + commands.chain_setup_script(),
        commands.heal_script(),
        commands.clear_delay_script("eth0"),
        commands.replication_delay_script("eth0", "172.25.0.15", 6379, commands.netem_args(500)),
        snapshot_script("172.25.0.11", 6379),
    ]
    sh = Docker(executable="sh")
    for script in scripts:
        await sh.run("-n", "-c", script)  # parse only


# --- docker runner and CLI ----------------------------------------------------------------------


async def test_runner_returns_stdout_and_reports_stderr() -> None:
    sh = Docker(executable="sh")
    assert await sh.run("-c", "cat", input="hello") == "hello"
    with pytest.raises(CommandError) as err:
        await sh.run("-c", "echo out; echo boom >&2; exit 3")
    assert err.value.returncode == 3 and err.value.output == "boom"
    with pytest.raises(CommandError) as err:
        await sh.run("-c", "sleep 5", time_limit=0.2)
    assert err.value.returncode is None


def test_cli_arguments() -> None:
    args = parser().parse_args(["--events", "e.jsonl", "partition", "valkey-1", "--from-cluster"])
    assert (args.command, args.node, args.from_cluster, args.events) == (
        "partition",
        "valkey-1",
        True,
        "e.jsonl",
    )
    args = parser().parse_args(["config-set", "all", "cluster-node-timeout", "2000"])
    assert (args.command, args.node, args.parameter, args.value) == (
        "config-set",
        "all",
        "cluster-node-timeout",
        "2000",
    )
    args = parser().parse_args(["snapshot", "results/r1", "before"])
    assert (args.command, args.run_dir, args.label) == ("snapshot", "results/r1", "before")
    args = parser().parse_args(["delay", "valkey-1", "500", "--replication-to", "valkey-5"])
    assert (args.ms, args.jitter, args.replication_to) == (500.0, 0, "valkey-5")
