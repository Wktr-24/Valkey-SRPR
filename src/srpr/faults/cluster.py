"""Cluster state as seen by the fault injector.

Parsing of the replies of CLUSTER INFO, CLUSTER NODES and INFO replication, the topology built
from them (which node is a primary, which slots it serves, who replicates whom) and the
stability check that has to pass before every injected fault. Everything here is pure: the
replies are collected elsewhere (see ``srpr.faults.injector``), so the logic can be tested on
recorded outputs.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass

TOTAL_SLOTS = 16384
# Flags that make a node unusable in the view of a peer: suspected or confirmed failure, a
# node still being added (handshake) or one without a known address.
BAD_FLAGS = frozenset({"fail", "fail?", "handshake", "noaddr"})
# Separates the three replies printed by one snapshot call (see snapshot_script).
SEPARATOR = "----- srpr-faults -----"

type SlotRanges = tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class Node:
    """One cluster node of the environment and the containers that run it."""

    name: str  # name used by the API and the CLI, e.g. "valkey-2"
    container: str  # container running valkey-server
    helper: str  # helper container sharing the node's network namespace (iptables, tc)
    ip: str
    port: int = 6379
    interface: str = "eth0"  # interface of the node in its network namespace

    @property
    def address(self) -> str:
        return f"{self.ip}:{self.port}"


def local_nodes(count: int = 6) -> tuple[Node, ...]:
    """Nodes of infra/local/compose.yaml: valkey-N runs in rl-valkey-N at 172.25.0.(10+N),
    its helper is rl-net-N."""
    return tuple(
        Node(f"valkey-{n}", f"rl-valkey-{n}", f"rl-net-{n}", f"172.25.0.{10 + n}")
        for n in range(1, count + 1)
    )


def parse_info(text: str) -> dict[str, str]:
    """Parses an INFO or CLUSTER INFO reply: "name:value" lines (LF or CRLF), "# Section"
    headers and empty lines skipped."""
    fields: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition(":")
        if sep:
            fields[name] = value
    return fields


@dataclass(frozen=True)
class ClusterNode:
    """One line of CLUSTER NODES, i.e. one node as seen by the node that answered."""

    id: str
    ip: str
    port: int
    flags: frozenset[str]
    primary_id: str | None  # for a replica: id of its primary
    config_epoch: int
    link: str  # "connected" / "disconnected"
    slots: SlotRanges  # inclusive ranges; slots being migrated/imported are left out

    @property
    def address(self) -> str:
        return f"{self.ip}:{self.port}"

    @property
    def role(self) -> str | None:
        if "master" in self.flags:
            return "primary"
        if "slave" in self.flags:
            return "replica"
        return None


def parse_cluster_nodes(text: str) -> list[ClusterNode]:
    """Parses a CLUSTER NODES reply.

    Line format: ``id ip:port@cport[,hostname] flags primary ping-sent pong-recv config-epoch
    link-state slot...``, where a slot is ``N`` or ``A-B``, and ``[N->-id]`` / ``[N-<-id]`` mark
    a slot being migrated (not owned yet, so skipped). Raises ValueError on a malformed line.
    """
    nodes: list[ClusterNode] = []
    for line in text.splitlines():
        fields = line.split()
        if not fields:
            continue
        if len(fields) < 8:
            raise ValueError(f"malformed CLUSTER NODES line: {line!r}")
        ip, _, port = fields[1].split("@", 1)[0].rpartition(":")
        slots: list[tuple[int, int]] = []
        for item in fields[8:]:
            if item.startswith("["):
                continue
            first, _, last = item.partition("-")
            slots.append((int(first), int(last or first)))
        nodes.append(
            ClusterNode(
                id=fields[0],
                ip=ip,
                port=int(port),
                flags=frozenset(fields[2].split(",")),
                primary_id=None if fields[3] == "-" else fields[3],
                config_epoch=int(fields[6]),
                link=fields[7],
                slots=tuple(slots),
            )
        )
    return nodes


@dataclass(frozen=True)
class NodeSnapshot:
    """Replies of one node collected by one call: CLUSTER INFO, CLUSTER NODES and INFO
    replication, both raw (for the cluster/ snapshots of a run) and parsed."""

    cluster_info_raw: str
    cluster_nodes_raw: str
    replication_raw: str
    cluster_info: dict[str, str]
    nodes: tuple[ClusterNode, ...]
    replication: dict[str, str]

    @property
    def myself(self) -> ClusterNode | None:
        return next((n for n in self.nodes if "myself" in n.flags), None)

    @property
    def own_slots(self) -> SlotRanges:
        """Slots the node itself claims; during a partition a cut-off primary still claims slots
        the majority has already given to another node."""
        me = self.myself
        return me.slots if me else ()

    @property
    def current_epoch(self) -> int | None:
        """cluster_current_epoch: the highest epoch the node knows of."""
        return _int(self.cluster_info.get("cluster_current_epoch"))

    @property
    def config_epoch(self) -> int | None:
        """Configuration epoch of the node (of its primary for a replica), from its own line."""
        me = self.myself
        return me.config_epoch if me else None


def snapshot_script(ip: str, port: int) -> str:
    """sh script printing the three replies of a snapshot, separated by SEPARATOR.

    valkey-cli connects to the node's own address (it may listen on that address only) and with
    -e exits non-zero on an error reply (e.g. LOADING), so a node that is not ready fails the call.
    """
    cli = f"valkey-cli -e -h {ip} -p {port}"
    sep = f"echo '{SEPARATOR}'"
    return f"{cli} cluster info && {sep} && {cli} cluster nodes && {sep} && {cli} info replication"


def parse_snapshot(text: str) -> NodeSnapshot:
    """Parses the output of snapshot_script. Raises ValueError if it is incomplete."""
    parts = [part.strip("\r\n") for part in text.split(SEPARATOR)]
    if len(parts) != 3:
        raise ValueError(f"incomplete snapshot output ({len(parts)} of 3 parts)")
    return NodeSnapshot(
        cluster_info_raw=parts[0],
        cluster_nodes_raw=parts[1],
        replication_raw=parts[2],
        cluster_info=parse_info(parts[0]),
        nodes=tuple(parse_cluster_nodes(parts[1])),
        replication=parse_info(parts[2]),
    )


def snapshot_text(
    node: Node, snapshot: NodeSnapshot | None, error: str | None, taken_host_ms: int
) -> str:
    """Contents of one file of a cluster snapshot: the raw replies of the node (line endings
    normalised to LF) under "## ..." headers, or the error if the node did not answer."""
    lines = [f"## {node.name} {node.address} taken_host_ms={taken_host_ms}"]
    if snapshot is None:
        lines += ["## ERROR", error or "no reply"]
    else:
        lines += ["## CLUSTER INFO", snapshot.cluster_info_raw]
        lines += ["## CLUSTER NODES", snapshot.cluster_nodes_raw]
        lines += ["## INFO replication", snapshot.replication_raw]
    return "\n".join(lines).replace("\r\n", "\n") + "\n"


def format_slots(slots: SlotRanges) -> str:
    """Slot ranges as in CLUSTER NODES: "0-5460,10923" (empty string for no slots)."""
    return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in slots)


def _int(value: str | None) -> int | None:
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


@dataclass(frozen=True)
class NodeState:
    """State of one configured node in a Topology.

    slots come from the merged slot map, role and primary from the most recent line about the
    node, flags and link from the reference view (see Topology); the other fields come from the
    node itself and are None (own_slots empty) when it did not answer.
    """

    name: str
    address: str
    id: str | None
    role: str | None  # "primary" / "replica", None if no view knows the node
    primary: str | None  # replica: name of its primary (or its address if not a known node)
    slots: SlotRanges  # slots it serves in the merged slot map
    flags: tuple[str, ...]
    link: str | None
    reachable: bool
    error: str | None  # why the node did not answer
    own_role: str | None  # role the node reports itself (INFO replication)
    cluster_state: str | None
    master_link_status: str | None  # replica: link to its primary
    master_repl_offset: int | None  # replication offset of the node's own stream
    slave_repl_offset: int | None  # replica: offset processed from its primary
    own_slots: SlotRanges  # slots the node claims in its own view
    current_epoch: int | None  # cluster_current_epoch of the node
    config_epoch: int | None  # config epoch in the node's own line


@dataclass(frozen=True)
class Topology:
    """Nodes of the cluster with their roles and slots, combined from the views of all nodes.

    No single view is trusted as a whole: after a failover or during a partition some views are
    stale, also ones with the highest currentEpoch (a node that voted in an election has already
    raised it, but may not know the new slot owner yet). So:
    - slots: the merged slot map (merge_slot_map), i.e. for every slot the claim with the highest
      configEpoch, as Valkey Cluster itself resolves conflicting claims;
    - role and primary: from the line about the node with the highest config epoch in any view
      (a replica's line carries its primary's epoch, so a rejoined old primary that already
      follows the new one is a replica even while others still list it as a failed primary);
    - flags and link: from the reference view, the reachable node whose view agrees with the
      merged slot map on the most slots (then the highest currentEpoch, then node order).
    """

    nodes: tuple[NodeState, ...]
    view_of: str | None  # reference view (flags, links); None if no node answered

    def node(self, name: str) -> NodeState:
        for state in self.nodes:
            if state.name == name:
                return state
        raise KeyError(name)

    def primaries(self) -> list[str]:
        """Names of the primaries that serve at least one slot."""
        return [n.name for n in self.nodes if n.role == "primary" and n.slots]

    def replicas_of(self, name: str) -> list[str]:
        return [n.name for n in self.nodes if n.role == "replica" and n.primary == name]

    def owner(self, slot: int) -> str | None:
        """Name of the node serving the slot in the merged slot map."""
        for state in self.nodes:
            if any(a <= slot <= b for a, b in state.slots):
                return state.name
        return None

    def summary(self) -> dict[str, object]:
        """Compact form for the events file: primaries with slots, replicas with primaries."""
        return {
            "view_of": self.view_of,
            "primaries": {n: format_slots(self.node(n).slots) for n in self.primaries()},
            "replicas": {n.name: n.primary for n in self.nodes if n.role == "replica"},
            "unreachable": [n.name for n in self.nodes if not n.reachable],
        }

    def to_dict(self) -> dict[str, object]:
        return {"view_of": self.view_of, "nodes": [asdict(n) for n in self.nodes]}


def _own_role(replication: dict[str, str]) -> str | None:
    return {"master": "primary", "slave": "replica"}.get(replication.get("role", ""))


def view_slot_owners(view: Sequence[ClusterNode]) -> list[str | None]:
    """Owner (node id) of every slot in one CLUSTER NODES view; None for an unassigned slot."""
    owners: list[str | None] = [None] * TOTAL_SLOTS
    for line in view:
        if line.role == "primary":
            for a, b in line.slots:
                owners[a : b + 1] = [line.id] * (b - a + 1)
    return owners


@dataclass(frozen=True)
class SlotMap:
    """Owner of every slot merged from several views (see merge_slot_map)."""

    owners: tuple[str | None, ...]  # node id per slot; None if no view assigns the slot
    epochs: tuple[int, ...]  # configEpoch of the winning claim per slot (-1: unassigned)
    lines: dict[str, ClusterNode]  # owner id -> its line with the highest config epoch
    conflicts: tuple[str, ...]  # claims of different owners with the same configEpoch

    def ranges(self, node_id: str) -> SlotRanges:
        """Slots of one owner as inclusive ranges."""
        ranges: list[tuple[int, int]] = []
        for slot, owner in enumerate(self.owners):
            if owner != node_id:
                continue
            if ranges and ranges[-1][1] == slot - 1:
                ranges[-1] = (ranges[-1][0], slot)
            else:
                ranges.append((slot, slot))
        return tuple(ranges)


def merge_slot_map(views: Sequence[Sequence[ClusterNode]]) -> SlotMap:
    """Merges the slot assignments of several CLUSTER NODES views.

    Conflicting claims are resolved like Valkey Cluster does (cluster spec, "Configuration
    epoch" and hash slots configuration propagation, rule 2): a slot belongs to the claim with
    the greater configEpoch. Two different owners with the same configEpoch are a collision the
    cluster resolves on its own: every node but the one with the greatest node id moves to a new,
    higher epoch, so the smaller id ends up winning; it is taken here and the collision is
    reported in conflicts.
    """
    claims = {
        (line.config_epoch, line.id, a, b)
        for view in views
        for line in view
        if line.role == "primary"
        for a, b in line.slots
    }
    owners: list[str | None] = [None] * TOTAL_SLOTS
    epochs = [-1] * TOTAL_SLOTS
    # Ascending epoch, so a later (greater) epoch overrides; within one epoch the descending id
    # order lets the smallest id win a collision.
    ordered = sorted(claims, key=lambda c: c[1], reverse=True)
    ordered.sort(key=lambda c: c[0])  # stable: keeps the id order within one epoch
    for epoch, node_id, a, b in ordered:
        owners[a : b + 1] = [node_id] * (b - a + 1)
        epochs[a : b + 1] = [epoch] * (b - a + 1)
    lines: dict[str, ClusterNode] = {}
    for view in views:
        for line in view:
            known = lines.get(line.id)
            if line.role == "primary" and (known is None or line.config_epoch > known.config_epoch):
                lines[line.id] = line
    conflicts: list[str] = []
    by_epoch: dict[int, dict[str, set[int]]] = {}
    for epoch, node_id, a, b in claims:
        by_epoch.setdefault(epoch, {}).setdefault(node_id, set()).update(range(a, b + 1))
    for epoch, owned in sorted(by_epoch.items()):
        if len(owned) < 2:
            continue
        ids = sorted(owned)
        for i, first in enumerate(ids):
            for second in ids[i + 1 :]:
                both = [s for s in owned[first] & owned[second] if epochs[s] == epoch]
                if both:
                    a, b = (lines[i].address if i in lines else i for i in (first, second))
                    conflicts.append(
                        f"{len(both)} slots claimed by {a} and {b} with configEpoch {epoch}"
                    )
    return SlotMap(tuple(owners), tuple(epochs), lines, tuple(conflicts))


def reference_view(
    nodes: Sequence[Node], snapshots: Mapping[str, NodeSnapshot], slot_map: SlotMap
) -> str | None:
    """The reachable node whose view agrees with the merged slot map on the most slots; ties go
    to the higher cluster_current_epoch, then to node order."""
    best: str | None = None
    best_key: tuple[int, int] | None = None
    for node in nodes:
        snap = snapshots.get(node.name)
        if snap is None:
            continue
        owners = view_slot_owners(snap.nodes)
        agree = sum(
            1 for mine, merged in zip(owners, slot_map.owners, strict=True) if mine == merged
        )
        key = (agree, snap.current_epoch or 0)
        if best_key is None or key > best_key:
            best, best_key = node.name, key
    return best


def _latest_line(
    lines: Sequence[tuple[str, ClusterNode]], reference: str | None
) -> ClusterNode | None:
    """The line with the highest config epoch; on a tie the one from the reference view, then
    the first one (lines are in node order of their viewers)."""
    best: ClusterNode | None = None
    best_key: tuple[int, bool] | None = None
    for viewer, line in lines:
        key = (line.config_epoch, viewer == reference)
        if best_key is None or key > best_key:
            best, best_key = line, key
    return best


def build_topology(
    nodes: Sequence[Node], snapshots: Mapping[str, NodeSnapshot], errors: Mapping[str, str]
) -> Topology:
    """Combines the snapshots of the reachable nodes into a Topology (see its docstring)."""
    names = {node.address: node.name for node in nodes}
    views = [(node.name, snapshots[node.name]) for node in nodes if node.name in snapshots]
    slot_map = merge_slot_map([snap.nodes for _, snap in views])
    reference = reference_view(nodes, snapshots, slot_map)
    ref_view = {c.address: c for c in snapshots[reference].nodes} if reference else {}
    by_id = {line.id: line for _, snap in views for line in snap.nodes}
    states: list[NodeState] = []
    for node in nodes:
        about = [
            (viewer, c) for viewer, snap in views for c in snap.nodes if c.address == node.address
        ]
        latest = _latest_line(about, reference)
        observed = ref_view.get(node.address, latest)
        snap = snapshots.get(node.name)
        repl = snap.replication if snap else {}
        primary = None
        if latest and latest.role == "replica" and latest.primary_id:
            parent = by_id.get(latest.primary_id)
            primary = names.get(parent.address, parent.address) if parent else latest.primary_id
        flags = ()
        if observed is not None and latest is not None:
            role_flags = {"master", "slave"}
            flags = tuple(
                sorted((observed.flags - role_flags - {"myself"}) | (latest.flags & role_flags))
            )
        node_id = latest.id if latest else (snap.myself.id if snap and snap.myself else None)
        states.append(
            NodeState(
                name=node.name,
                address=node.address,
                id=node_id,
                role=latest.role if latest else None,
                primary=primary,
                slots=slot_map.ranges(node_id) if node_id else (),
                flags=flags,
                link=observed.link if observed else None,
                reachable=snap is not None,
                error=errors.get(node.name),
                own_role=_own_role(repl),
                cluster_state=snap.cluster_info.get("cluster_state") if snap else None,
                master_link_status=repl.get("master_link_status"),
                master_repl_offset=_int(repl.get("master_repl_offset")),
                slave_repl_offset=_int(repl.get("slave_repl_offset")),
                own_slots=snap.own_slots if snap else (),
                current_epoch=snap.current_epoch if snap else None,
                config_epoch=snap.config_epoch if snap else None,
            )
        )
    return Topology(nodes=tuple(states), view_of=reference)


def stability_problems(
    nodes: Sequence[Node],
    snapshots: Mapping[str, NodeSnapshot],
    errors: Mapping[str, str],
    replica_offsets: Mapping[str, int],
    replicas_per_primary: int = 1,
) -> list[str]:
    """Problems that make the cluster not stable; an empty list means stable.

    The same conditions as in infra/local/cluster-init.sh, checked on every node:
    - it answers; cluster_state:ok, all 16384 slots ok, all nodes known and listed in
      CLUSTER NODES, none of them flagged fail / fail? / handshake / noaddr, every link connected;
    - a primary has at least ``replicas_per_primary`` connected replicas; a replica has
      master_link_status:up and has reached the offset of its primary: replica_offsets holds
      offsets read AFTER the snapshots, so "replica offset >= primary offset from the snapshot"
      holds under write traffic too (equality of two reads would never hold then);
    - the number of primaries and replicas matches the layout (e.g. 3 + 3);
    - every view agrees with the slot map merged by configEpoch (merge_slot_map), and no two
      owners claim a slot with the same configEpoch.
    """
    problems = [f"{name}: no reply ({err})" for name, err in errors.items()]
    count = len(nodes)
    names = {node.address: node.name for node in nodes}
    primaries = replicas = 0
    slot_owners: dict[str, list[str | None]] = {}
    for node in nodes:
        snap = snapshots.get(node.name)
        if snap is None:
            if node.name not in errors:
                problems.append(f"{node.name}: no reply")
            continue
        info = snap.cluster_info
        if info.get("cluster_state") != "ok":
            problems.append(f"{node.name}: cluster_state={info.get('cluster_state')}")
        if info.get("cluster_slots_ok") != str(TOTAL_SLOTS):
            problems.append(f"{node.name}: cluster_slots_ok={info.get('cluster_slots_ok')}")
        if info.get("cluster_known_nodes") != str(count):
            problems.append(f"{node.name}: cluster_known_nodes={info.get('cluster_known_nodes')}")
        if len(snap.nodes) != count:
            problems.append(f"{node.name}: CLUSTER NODES lists {len(snap.nodes)} nodes")
        bad = [
            f"{names.get(c.address, c.address)}({','.join(sorted(c.flags))},{c.link})"
            for c in snap.nodes
            if c.flags & BAD_FLAGS or c.link != "connected"
        ]
        if bad:
            problems.append(f"{node.name} sees: {' '.join(bad)}")
        slot_owners[node.name] = view_slot_owners(snap.nodes)

        repl = snap.replication
        role = repl.get("role")
        if role == "master":
            primaries += 1
            connected = _int(repl.get("connected_slaves"))
            if connected is None or connected < replicas_per_primary:
                problems.append(f"{node.name}: primary with connected_slaves={connected}")
        elif role == "slave":
            replicas += 1
            if repl.get("master_link_status") != "up":
                problems.append(
                    f"{node.name}: replica with master_link_status={repl.get('master_link_status')}"
                )
                continue
            primary = names.get(f"{repl.get('master_host')}:{repl.get('master_port')}")
            psnap = snapshots.get(primary) if primary else None
            poff = _int(psnap.replication.get("master_repl_offset")) if psnap else None
            roff = replica_offsets.get(node.name)
            if poff is None or roff is None or roff < poff:
                problems.append(
                    f"{node.name}: replica offset {roff} behind primary {primary} offset {poff}"
                )
        else:
            problems.append(f"{node.name}: role={role}")

    expected = count // (replicas_per_primary + 1)
    if not errors and (primaries, replicas) != (expected, count - expected):
        problems.append(
            f"{primaries} primaries / {replicas} replicas, expected {expected} / {count - expected}"
        )
    merged = merge_slot_map([snap.nodes for snap in snapshots.values()])
    problems.extend(merged.conflicts)
    for name, owners in slot_owners.items():
        differ = sum(1 for mine, best in zip(owners, merged.owners, strict=True) if mine != best)
        if differ:
            problems.append(f"{name}: {differ} slots differ from the slot map by configEpoch")
    return problems
