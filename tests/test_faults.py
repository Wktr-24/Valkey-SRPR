"""Unit tests of srpr.faults that need no Docker: parsing of cluster replies, the stability check
and the topology built from recorded outputs, the iptables / tc command builders, the commands the
injector runs (through a fake Docker that records them) and the records of the events file."""

import pytest

from srpr.faults import (
    CommandError,
    Docker,
    commands,
    local_nodes,
)
from srpr.faults.cluster import (
    SEPARATOR,
    build_topology,
    merge_slot_map,
    parse_cluster_nodes,
    parse_info,
    parse_snapshot,
    snapshot_script,
    stability_problems,
)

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
