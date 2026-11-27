"""Command line interface of the fault injector, for manual use and demos.

Examples (from the repository root, with the local environment running)::

    uv run python -m srpr.faults topology
    uv run python -m srpr.faults stable
    uv run python -m srpr.faults node-for client-a
    uv run python -m srpr.faults --events results/demo/events.jsonl kill valkey-2
    uv run python -m srpr.faults start valkey-2
    uv run python -m srpr.faults partition valkey-1 --from-cluster
    uv run python -m srpr.faults heal valkey-1
    uv run python -m srpr.faults delay valkey-1 500 --replication-to valkey-5
    uv run python -m srpr.faults clear-delay valkey-1
    uv run python -m srpr.faults config-set all cluster-node-timeout 2000
    uv run python -m srpr.faults snapshot results/demo before

Exit code 0 on success, 1 when the operation failed (the reason is printed on stderr).
"""

import argparse
import asyncio
import json
import sys
import time
from collections.abc import Awaitable, Callable

from srpr.faults.cluster import Topology, format_slots
from srpr.faults.docker import FaultError
from srpr.faults.injector import ClusterUnstable, Faults


def format_topology(topo: Topology) -> str:
    """Table with one row per node. offset: own stream (primary) or processed (replica);
    flags: other than master/slave, e.g. fail?."""
    header = ("node", "address", "role", "primary", "slots", "flags", "link", "offset", "state")
    rows: list[tuple[str, ...]] = [header]
    for n in topo.nodes:
        offset = n.slave_repl_offset if n.role == "replica" else n.master_repl_offset
        if not n.reachable:
            state = f"unreachable: {n.error}"
        else:
            state = n.cluster_state or "?"
            if n.own_role and n.own_role != n.role:
                state += f", says {n.own_role}"
            if n.master_link_status and n.master_link_status != "up":
                state += f", link to primary {n.master_link_status}"
        rows.append(
            (
                n.name,
                n.address,
                n.role or "?",
                n.primary or "-",
                format_slots(n.slots) or "-",
                ",".join(f for f in n.flags if f not in ("master", "slave")) or "-",
                n.link or "?",
                "-" if offset is None else str(offset),
                state,
            )
        )
    widths = [max(len(r[i]) for r in rows) for i in range(len(header) - 1)]
    lines = [
        "  ".join(c.ljust(w) for c, w in zip(r, widths, strict=False)) + "  " + r[-1] for r in rows
    ]
    lines.append(f"(roles, slots and flags as seen by {topo.view_of or 'no node'})")
    return "\n".join(lines)


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m srpr.faults",
        description="Fault injection in the local Valkey Cluster (infra/local/compose.yaml).",
    )
    p.add_argument("--events", metavar="PATH", help="append event records to this file")
    sub = p.add_subparsers(dest="command", required=True, metavar="COMMAND")

    def command(name: str, help: str, *, node: bool = True) -> argparse.ArgumentParser:
        sp = sub.add_parser(name, help=help, description=help)
        if node:
            sp.add_argument("node", help="node name, e.g. valkey-2")
        return sp

    sp = command("topology", "show roles, slots, flags and offsets of all nodes", node=False)
    sp.add_argument("--json", action="store_true", help="print JSON instead of a table")
    sp = command("stable", "wait until the cluster is stable", node=False)
    sp.add_argument("--timeout", type=float, default=120.0, help="seconds (default 120)")
    sp.add_argument("--stable-for", type=float, default=5.0, help="seconds (default 5)")
    sp = command("node-for", "print the primary serving a client's keys", node=False)
    sp.add_argument("client", help="client id (X-Client-Id)")
    sp = command(
        "snapshot", "save CLUSTER INFO/NODES and INFO replication of all nodes", node=False
    )
    sp.add_argument("run_dir", help="run directory, e.g. results/<run_id>")
    sp.add_argument("label", help="e.g. before, during, after")
    sp = command("config-set", "CONFIG SET on one node or all nodes (until a restart)", node=False)
    sp.add_argument("node", help='node name or "all"')
    sp.add_argument("parameter", help="e.g. cluster-node-timeout")
    sp.add_argument("value")
    command("kill", "docker kill the node")
    command("start", "start the node, restart its helper, wait for PING")
    sp = command("stop", "docker stop the node (planned shutdown)")
    sp.add_argument("--failover", action="store_true", help="hand the primary role over first")
    command("pause", "docker pause the node")
    command("unpause", "docker unpause the node")
    sp = command("throttle", "limit the node's CPUs (docker update --cpus)")
    sp.add_argument("cpus", type=float)
    command("unthrottle", "remove the CPU limit")
    sp = command("partition", "cut the node off from peers (iptables)")
    peers = sp.add_mutually_exclusive_group(required=True)
    peers.add_argument("--from-cluster", action="store_true", help="from all other nodes")
    peers.add_argument("--peers", nargs="+", metavar="PEER", help="node names or IPv4 addresses")
    sp.add_argument("--ports", nargs="+", type=int, metavar="PORT", help="only these TCP ports")
    command("heal", "remove the node's partition rules")
    command("isolate", "disconnect the node from the Docker network")
    command("reconnect", "connect the node back with its address")
    sp = command("delay", "delay (and/or drop) packets sent by the node (tc netem)")
    sp.add_argument("ms", type=float, help="delay in ms")
    sp.add_argument("--jitter", type=float, default=0, help="ms, normal distribution")
    sp.add_argument("--loss", type=float, default=0, help="percent of dropped packets")
    sp.add_argument("--replication-to", metavar="REPLICA", help="only the stream to this replica")
    command("clear-delay", "remove the node's delay")
    return p


async def run(args: argparse.Namespace) -> int:
    faults = Faults(args.events)
    cmd: str = args.command
    if cmd == "topology":
        topo = await faults.topology()
        print(json.dumps(topo.to_dict(), indent=2) if args.json else format_topology(topo))
        return 0
    if cmd == "stable":
        started = time.monotonic()
        try:
            topo = await faults.wait_stable(args.timeout, args.stable_for)
        except ClusterUnstable as exc:
            print("not stable:", *exc.problems, sep="\n  ", file=sys.stderr)
            return 1
        print(format_topology(topo))
        print(f"stable after {time.monotonic() - started:.1f} s")
        return 0
    if cmd == "node-for":
        print(await faults.node_for(args.client))
        return 0
    if cmd == "snapshot":
        print(await faults.save_snapshot(args.run_dir, args.label))
        return 0

    node: str = args.node
    actions: dict[str, Callable[[], Awaitable[None]]] = {
        "config-set": lambda: faults.config_set(node, args.parameter, args.value),
        "kill": lambda: faults.kill(node),
        "start": lambda: faults.start(node),
        "stop": lambda: faults.stop(node, failover=args.failover),
        "pause": lambda: faults.pause(node),
        "unpause": lambda: faults.unpause(node),
        "throttle": lambda: faults.throttle_cpu(node, args.cpus),
        "unthrottle": lambda: faults.unthrottle(node),
        "partition": lambda: faults.partition(
            node, faults.other_nodes(node) if args.from_cluster else args.peers, args.ports
        ),
        "heal": lambda: faults.heal(node),
        "isolate": lambda: faults.isolate(node),
        "reconnect": lambda: faults.reconnect(node),
        "delay": lambda: faults.delay(
            node, args.ms, args.jitter, args.loss, only_replication_to=args.replication_to
        ),
        "clear-delay": lambda: faults.clear_delay(node),
    }
    started = time.monotonic()
    await actions[cmd]()
    print(f"{cmd} {node}: ok ({time.monotonic() - started:.2f} s)")
    return 0


def main() -> int:
    args = parser().parse_args()
    try:
        return asyncio.run(run(args))
    except (FaultError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
