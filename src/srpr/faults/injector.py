"""Fault injection API of the local Docker Compose environment (infra/local/compose.yaml).

All operations are coroutines and every call appends a record to the events file (see
``srpr.faults.events``), also when it fails; a failed command raises CommandError with its
stderr. Typical use in an experiment::

    faults = Faults("results/<run_id>/events.jsonl")
    await faults.wait_stable()                  # before every fault
    primary = await faults.node_for("client-a")
    await faults.kill(primary)
    ...
    await faults.start(primary)                 # comes back as a replica after a failover
    await faults.wait_stable()

Nodes are addressed by name ("valkey-1" ... "valkey-6"). Cluster state is read with valkey-cli
inside the node containers (docker exec, against the node's own address), so a partition or a
delay does not hide a node from the injector; a killed, paused or isolated node does not answer.
"""

import asyncio
import ipaddress
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path

from srpr.faults import commands
from srpr.faults.cluster import (
    Node,
    NodeSnapshot,
    Topology,
    build_topology,
    local_nodes,
    parse_info,
    parse_snapshot,
    snapshot_script,
    snapshot_text,
    stability_problems,
)
from srpr.faults.docker import CommandError, Docker, FaultError
from srpr.faults.events import EventLog, make_record, now
from srpr.limiter.keys import CLIENT_ID, client_slot

LOCAL_NETWORK = "rl"
# Names of configuration parameters (e.g. cluster-node-timeout, min-replicas-to-write).
CONFIG_PARAMETER = re.compile(r"[a-z][a-z0-9-]*")
# Label of a cluster snapshot; it becomes a directory name.
SNAPSHOT_LABEL = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}")


class ClusterUnstable(FaultError):
    """wait_stable timed out; problems lists what the last check found."""

    def __init__(self, timeout: float, problems: list[str]) -> None:
        self.problems = problems
        super().__init__(f"cluster not stable within {timeout} s: {'; '.join(problems)}")


def write_snapshot_files(directory: Path, files: dict[str, str]) -> None:
    """Writes the files of one cluster snapshot (file name -> contents)."""
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in files.items():
        (directory / name).write_text(text, encoding="utf-8")


class Faults:
    """Fault injection and cluster inspection.

    events_path: events file of the run (results/<run_id>/events.jsonl); None = no records.
    nodes, network: the environment (default: the local Compose environment).
    replicas_per_primary: expected layout, used by wait_stable.
    call_timeout: limit of one inspection call (valkey-cli in a node container), seconds; the
    command runs under timeout(1) in the container, so it never outlives the call.
    """

    def __init__(
        self,
        events_path: str | Path | None = None,
        *,
        nodes: Sequence[Node] | None = None,
        network: str = LOCAL_NETWORK,
        docker: Docker | None = None,
        replicas_per_primary: int = 1,
        call_timeout: float = 5.0,
    ) -> None:
        self.nodes = tuple(nodes) if nodes is not None else local_nodes()
        self._by_name = {n.name: n for n in self.nodes}
        self.network = network
        self.docker = docker or Docker()
        self.replicas_per_primary = replicas_per_primary
        self.call_timeout = call_timeout
        self.events = EventLog(events_path)
        self._host_cpus: int | None = None

    def node(self, name: str) -> Node:
        """Configuration of a node; ValueError for an unknown name."""
        try:
            return self._by_name[name]
        except KeyError:
            known = ", ".join(self._by_name)
            raise ValueError(f"unknown node {name!r} (known: {known})") from None

    def other_nodes(self, name: str) -> list[str]:
        """The peers of a full partition: all cluster nodes except the given one and except nodes
        with the same address (several nodes on one machine with host networking), because rules
        by address would cut the node off from itself."""
        me = self.node(name)
        return [n.name for n in self.nodes if n.name != name and n.ip != me.ip]

    async def _record[T](
        self,
        action: str,
        target: str | None,
        params: dict[str, object],
        operation: Callable[[], Awaitable[T]],
        *,
        details: dict[str, object] | None = None,
        result: Callable[[T], dict[str, object]] | None = None,
    ) -> T:
        """Runs the operation and appends its record, whether it succeeds or fails.

        The record's result merges details (filled in by the operation as it goes, so a failed
        operation keeps what it did before the failure) with result(value) on success."""
        start = now()
        try:
            value = await operation()
        except BaseException as exc:
            self.events.write(
                make_record(action, target, params, start, now(), exc, details or None)
            )
            raise
        end = now()
        summary = {**(details or {}), **(result(value) if result else {})}
        self.events.write(make_record(action, target, params, start, end, None, summary or None))
        return value

    # --- inspection -------------------------------------------------------------------------

    async def _in_node(self, node: Node, *argv: str, limit: float | None = None) -> str:
        """Runs a command in the node container under timeout(1), which ends it (with all its
        children) after call_timeout, or after limit seconds if that is shorter; Docker's own
        limit is a little longer."""
        seconds = self.call_timeout if limit is None else min(self.call_timeout, limit)
        text = f"{max(seconds, 0.001):.3f}".rstrip("0").rstrip(".")
        try:
            return await self.docker.run(
                "exec", node.container, "timeout", text, *argv, time_limit=seconds + 2
            )
        except CommandError as exc:
            if exc.returncode == 124:  # exit code of timeout(1) when the limit was hit
                raise CommandError(exc.command, 124, f"no reply within {text} s") from None
            raise

    async def _cli(self, node: Node, *args: str, limit: float | None = None) -> str:
        """One valkey-cli command against the node's own address; its reply without the newline."""
        cli = ["valkey-cli", "-e", "-h", node.ip, "-p", str(node.port), *args]
        return (await self._in_node(node, *cli, limit=limit)).strip()

    async def _snapshot(self, node: Node, limit: float | None = None) -> NodeSnapshot:
        script = snapshot_script(node.ip, node.port)
        return parse_snapshot(await self._in_node(node, "sh", "-c", script, limit=limit))

    async def _collect(
        self, limit: float | None = None
    ) -> tuple[dict[str, NodeSnapshot], dict[str, str]]:
        """Snapshots of all nodes (taken in parallel) and errors of nodes that did not answer."""
        results = await asyncio.gather(
            *(self._snapshot(n, limit) for n in self.nodes), return_exceptions=True
        )
        snapshots: dict[str, NodeSnapshot] = {}
        errors: dict[str, str] = {}
        for node, res in zip(self.nodes, results, strict=True):
            if isinstance(res, NodeSnapshot):
                snapshots[node.name] = res
            elif isinstance(res, CommandError):
                errors[node.name] = res.output or str(res)
            elif isinstance(res, ValueError):
                errors[node.name] = str(res)
            else:
                raise res
        return snapshots, errors

    async def _replica_offsets(
        self, snapshots: dict[str, NodeSnapshot], limit: float | None = None
    ) -> dict[str, int]:
        """slave_repl_offset of every replica, read after (and so later than) the snapshots."""
        names = [name for name, s in snapshots.items() if s.replication.get("role") == "slave"]
        replies = await asyncio.gather(
            *(self._cli(self._by_name[name], "info", "replication", limit=limit) for name in names),
            return_exceptions=True,
        )
        offsets: dict[str, int] = {}
        for name, reply in zip(names, replies, strict=True):
            if isinstance(reply, str):
                value = parse_info(reply).get("slave_repl_offset", "")
                if value.isdigit():
                    offsets[name] = int(value)
            elif not isinstance(reply, CommandError):
                raise reply
        return offsets

    async def _topology(self) -> Topology:
        snapshots, errors = await self._collect()
        return build_topology(self.nodes, snapshots, errors)

    async def topology(self) -> Topology:
        """Current topology: roles, primaries, slots, flags, links, epochs and offsets."""
        return await self._record("topology", None, {}, self._topology, result=Topology.summary)

    async def save_snapshot(self, run_dir: str | Path, label: str) -> Path:
        """Writes the raw CLUSTER INFO, CLUSTER NODES and INFO replication of every node to
        <run_dir>/cluster/<label>/<node>.txt (the cluster/ directory of a run, e.g. labels
        "before", "during", "after"). A node that does not answer gets a file with the error.
        Returns the directory."""
        details: dict[str, object] = {}

        async def run() -> Path:
            if not SNAPSHOT_LABEL.fullmatch(label):
                raise ValueError(f"invalid snapshot label {label!r} (allowed: [A-Za-z0-9._-])")
            directory = Path(run_dir) / "cluster" / label
            taken = now()
            snapshots, errors = await self._collect()
            files = {
                f"{n.name}.txt": snapshot_text(
                    n, snapshots.get(n.name), errors.get(n.name), taken[0]
                )
                for n in self.nodes
            }
            write_snapshot_files(directory, files)
            details.update(directory=str(directory), unreachable=sorted(errors))
            return directory

        params: dict[str, object] = {"run_dir": str(run_dir), "label": label}
        return await self._record("snapshot", None, params, run, details=details)

    async def node_for(self, client_id: str) -> str:
        """Name of the primary serving the slot of the client's keys. The slot is computed like
        in the application's decision log (srpr.limiter.keys.client_slot); its owner comes from
        topology()."""
        details: dict[str, object] = {}

        async def run() -> str:
            if not CLIENT_ID.fullmatch(client_id):
                raise ValueError(f"invalid client id {client_id!r} (as for X-Client-Id)")
            slot = client_slot(client_id)
            details["slot"] = slot
            owner = (await self._topology()).owner(slot)
            details["node"] = owner
            if owner is None:
                raise FaultError(f"no primary serves slot {slot}")
            return owner

        params: dict[str, object] = {"client_id": client_id}
        return await self._record("node_for", None, params, run, details=details)

    async def wait_stable(
        self,
        timeout: float = 120.0,  # noqa: ASYNC109 - bounds the whole polling loop
        stable_for: float = 5.0,
        interval: float = 0.5,
    ) -> Topology:
        """Waits until the cluster is stable (see cluster.stability_problems) on every check for
        at least stable_for seconds; a problem on any check starts the window again. Returns the
        topology of the last check; the record's result has the moment since which the cluster
        was stable (stable_since_host_ms / stable_since_mono_ns).

        The deadline is strict: it succeeds only if a check completed no later than timeout
        seconds after the call confirms the full stable_for window. Every pause between checks
        and every command of a check is cut to the time left, so the call returns by the deadline
        (plus the time to kill a running docker command). Otherwise it raises ClusterUnstable
        with the last problems. With interval close to timeout there may be only one check
        before the deadline, which cannot confirm a window longer than zero.

        Run it before every fault: a replica that has not finished its sync does not take over
        its primary. It cannot pass while the replication stream is delayed under write traffic
        (the replica is always behind), so call it before delay(only_replication_to=...)."""
        details: dict[str, object] = {}

        async def run() -> Topology:
            started = time.monotonic()
            deadline = started + timeout
            since: float | None = None
            checks = 0
            problems: list[str] = []
            while (left := deadline - time.monotonic()) > 0:
                try:
                    # The whole check (all docker exec calls) must end by the deadline.
                    async with asyncio.timeout(left):
                        snapshots, errors = await self._collect(limit=left)
                        left = deadline - time.monotonic()
                        offsets = await self._replica_offsets(snapshots, limit=left)
                except TimeoutError:
                    problems = [*problems, "the last check did not finish before the deadline"]
                    break
                problems = stability_problems(
                    self.nodes, snapshots, errors, offsets, self.replicas_per_primary
                )
                checks += 1
                current = time.monotonic()
                details.update(checks=checks, waited_s=round(current - started, 3))
                if current > deadline:
                    break  # a check completed after the deadline does not count
                if problems:
                    since = None
                    details["problems"] = problems
                    details.pop("stable_since_host_ms", None)
                    details.pop("stable_since_mono_ns", None)
                else:
                    if since is None:
                        since = current
                        host_ms, mono_ns = now()
                        details.update(stable_since_host_ms=host_ms, stable_since_mono_ns=mono_ns)
                    if current - since >= stable_for:
                        details.pop("problems", None)
                        return build_topology(self.nodes, snapshots, errors)
                left = deadline - time.monotonic()
                if left > 0:
                    await asyncio.sleep(min(interval, left))  # never past the deadline
            details["waited_s"] = round(time.monotonic() - started, 3)
            if not problems:
                problems = [f"no check before the deadline confirmed {stable_for} s of stability"]
            details["problems"] = problems
            raise ClusterUnstable(timeout, problems)

        params: dict[str, object] = {"timeout": timeout, "stable_for": stable_for}
        return await self._record(
            "wait_stable", None, params, run, details=details, result=Topology.summary
        )

    async def config_set(self, node: str, parameter: str, value: str | int) -> None:
        """CONFIG SET on one node or on every node (node="all"), in parallel.

        For changing experiment parameters (cluster-node-timeout, min-replicas-to-write, ...)
        between runs without recreating the containers. The change is not persisted: a restarted
        node (start after kill or stop) comes back with the values from its command line. Raises
        FaultError naming the nodes that refused or did not answer; the others keep the new value.
        """
        details: dict[str, object] = {}

        async def run() -> None:
            if not CONFIG_PARAMETER.fullmatch(parameter):
                raise ValueError(f"invalid configuration parameter {parameter!r}")
            targets = list(self.nodes) if node == "all" else [self.node(node)]
            text = str(value)
            replies = await asyncio.gather(
                *(self._cli(n, "config", "set", parameter, text) for n in targets),
                return_exceptions=True,
            )
            done: list[str] = []
            failed: dict[str, str] = {}
            for n, reply in zip(targets, replies, strict=True):
                if isinstance(reply, CommandError):
                    failed[n.name] = reply.output
                elif isinstance(reply, BaseException):
                    raise reply
                else:
                    done.append(n.name)
            details["nodes"] = done
            if failed:
                details["failed"] = list(failed)
                reasons = "; ".join(f"{name}: {why}" for name, why in failed.items())
                raise FaultError(f"CONFIG SET {parameter} {text} failed on {reasons}")

        params: dict[str, object] = {"parameter": parameter, "value": value}
        await self._record("config_set", node, params, run, details=details)

    # --- process faults ---------------------------------------------------------------------

    async def kill(self, node: str) -> None:
        """SIGKILL of the node (docker kill): the process and its network namespace disappear,
        clients get timeouts rather than refused connections."""
        await self._record(
            "kill", node, {}, lambda: self.docker.run("kill", self.node(node).container)
        )

    async def start(self, node: str, ready_timeout: float = 30.0) -> None:
        """Starts a stopped node and waits until it answers PING.

        The helper container is restarted right after the start: it shares the node's network
        namespace, a restarted node gets a new one, and the helper would otherwise stay in the
        old one (seeing only lo). iptables and tc rules of the old namespace are gone. The record
        has the moment docker start returned (started_host_ms / started_mono_ns).
        """
        details: dict[str, object] = {}

        async def run() -> None:
            n = self.node(node)
            await self.docker.run("start", n.container)
            host_ms, mono_ns = now()
            details.update(started_host_ms=host_ms, started_mono_ns=mono_ns)
            await self.docker.run("restart", "-t", "0", n.helper)
            details["helper_restarted"] = True
            await self._wait_ping(n, ready_timeout)

        await self._record("start", node, {}, run, details=details)

    async def _wait_ping(self, node: Node, limit: float) -> None:
        deadline = time.monotonic() + limit
        last = "no reply"
        while True:
            try:
                reply = await self._cli(node, "ping")
                if reply == "PONG":
                    return
                last = reply
            except CommandError as exc:
                last = exc.output
            if time.monotonic() >= deadline:
                raise FaultError(f"{node.name} did not answer PING within {limit} s: {last}")
            await asyncio.sleep(0.1)

    async def stop(self, node: str, failover: bool = False) -> None:
        """Planned shutdown (docker stop, SIGTERM). With failover=True the node first sets
        shutdown-on-sigterm to failover, so a primary hands its role to a replica before exiting
        (about 0.1 s instead of a failure detection of about 1.5 x cluster-node-timeout). The
        record has the moment docker stop was called (stop_called_host_ms / _mono_ns)."""
        details: dict[str, object] = {}

        async def run() -> None:
            n = self.node(node)
            mode = "failover" if failover else "default"
            await self._cli(n, "config", "set", "shutdown-on-sigterm", mode)
            host_ms, mono_ns = now()
            details.update(stop_called_host_ms=host_ms, stop_called_mono_ns=mono_ns)
            await self.docker.run("stop", n.container)

        await self._record("stop", node, {"failover": failover}, run, details=details)

    async def pause(self, node: str) -> None:
        """Freezes the node (docker pause): connections stay open, nothing is answered. Shorter
        than cluster-node-timeout it acts like a long GC pause, longer it causes a failover."""
        await self._record(
            "pause", node, {}, lambda: self.docker.run("pause", self.node(node).container)
        )

    async def unpause(self, node: str) -> None:
        """Resumes a paused node."""
        await self._record(
            "unpause", node, {}, lambda: self.docker.run("unpause", self.node(node).container)
        )

    async def _cpu_count(self) -> int:
        """Number of CPUs of the Docker host (cached)."""
        if self._host_cpus is None:
            self._host_cpus = int(await self.docker.run("info", "--format", "{{.NCPU}}"))
        return self._host_cpus

    async def throttle_cpu(self, node: str, cpus: float) -> None:
        """Limits the node to the given number of CPUs (docker update --cpus). Has a visible
        effect only under a load close to the node's capacity."""

        async def run() -> None:
            n = self.node(node)
            host = await self._cpu_count()
            if not 0.01 <= cpus <= host:
                raise ValueError(f"cpus must be within 0.01-{host}, got {cpus}")
            await self.docker.run("update", "--cpus", f"{cpus:g}", n.container)

        await self._record("throttle_cpu", node, {"cpus": cpus}, run)

    async def unthrottle(self, node: str) -> None:
        """Removes the CPU limit by setting it to all host CPUs. "--cpus 0" would not do it:
        Docker accepts it without an error and keeps the old limit."""

        async def run() -> int:
            n = self.node(node)
            host = await self._cpu_count()
            await self.docker.run("update", "--cpus", str(host), n.container)
            return host

        await self._record("unthrottle", node, {}, run, result=lambda host: {"cpus": host})

    # --- network faults ---------------------------------------------------------------------

    def _peer_network(self, node: Node, peer: str) -> str:
        """CIDR network of a peer given by node name or as an IPv4 address/network. Rejects
        peers that include the node's own address (also another node on the same machine)."""
        known = self._by_name.get(peer)
        network = commands.peer_network(known.ip if known else peer)
        if ipaddress.IPv4Address(node.ip) in ipaddress.IPv4Network(network):
            raise ValueError(
                f"peer {peer!r} ({network}) includes the address of {node.name}: "
                "the node would be cut off from itself"
            )
        return network

    async def partition(
        self, node: str, peers: Sequence[str], ports: Sequence[int] | None = None
    ) -> None:
        """Cuts the node off from the peers (both directions) with iptables rules in its network
        namespace; everyone else (applications, the host) still reaches it, so the partition is
        asymmetric. Peers are node names or IPv4 addresses/networks (a list, not one string).
        With ports only TCP traffic on these ports is dropped; see commands.partition_rules for
        why that does not isolate one of two nodes sharing a machine with host networking.
        Rules add up over calls until heal."""
        details: dict[str, object] = {}

        async def run() -> None:
            if isinstance(peers, str):
                raise TypeError(f"peers must be a list of node names or addresses, not {peers!r}")
            if isinstance(ports, int):
                raise TypeError(f"ports must be a list of port numbers, not {ports!r}")
            n = self.node(node)
            addresses = [self._peer_network(n, p) for p in peers]
            details["addresses"] = addresses
            rules = commands.partition_rules(addresses, ports)
            check = commands.helper_check_script(n.interface, n.ip)
            setup = commands.chain_setup_script()
            script = f"{check}; {setup} && exec iptables-restore --noflush"
            await self.docker.run("exec", "-i", n.helper, "sh", "-c", script, input=rules)

        params: dict[str, object] = {
            "peers": peers if isinstance(peers, str) else list(peers),
            "ports": list(ports) if ports and not isinstance(ports, int) else ports,
        }
        await self._record("partition", node, params, run, details=details)

    async def heal(self, node: str) -> None:
        """Removes all partition rules of the node (no-op when there are none)."""
        await self._record(
            "heal",
            node,
            {},
            lambda: self.docker.run(
                "exec", self.node(node).helper, "sh", "-c", commands.heal_script()
            ),
        )

    async def isolate(self, node: str) -> None:
        """Disconnects the node from the Docker network: nobody reaches it, not even the
        applications (unlike partition) or the injector's valkey-cli, which uses the node's
        address. Local environment only."""
        await self._record(
            "isolate",
            node,
            {},
            lambda: self.docker.run(
                "network", "disconnect", self.network, self.node(node).container
            ),
        )

    async def reconnect(self, node: str) -> None:
        """Connects an isolated node back with its own address. Without --ip Docker would assign
        the lowest free address and break every address-to-node mapping. tc rules are gone (the
        interface is new), iptables rules stay."""

        async def run() -> None:
            n = self.node(node)
            await self.docker.run("network", "connect", "--ip", n.ip, self.network, n.container)

        await self._record("reconnect", node, {}, run)

    async def delay(
        self,
        node: str,
        ms: float,
        jitter: float = 0,
        loss: float = 0,
        only_replication_to: str | None = None,
    ) -> None:
        """Adds delay (ms, optional normally distributed jitter) and/or packet loss (percent)
        to the traffic the node sends (tc netem on its interface; egress only). Replaces any
        delay set before. ms=0 without loss is a no-op (recorded with applied=false), so a series
        of runs can use D=0 as its baseline; an existing delay stays, use clear_delay for that.

        With only_replication_to=<replica> only the replication stream from this node to that
        replica is delayed: the cluster sees no failure and clients see no latency, but the
        replica lags behind by about ms. Right after the delay is switched on the lag shows spikes
        of up to a few seconds, so wait a few seconds before the next fault.

        Limitations with host networking (several services per machine): the filter of the
        replication variant matches the replica's address and the node's port, so it also delays
        the replies to applications on the replica's machine; the plain variant delays all
        traffic the machine sends, not only that of the node."""
        details: dict[str, object] = {}

        async def run() -> None:
            n = self.node(node)
            replica = self.node(only_replication_to) if only_replication_to else None
            if replica is n:
                raise ValueError("only_replication_to must be another node")
            netem = commands.netem_args(ms, jitter, loss)
            details["applied"] = bool(netem)
            if not netem:
                return
            if replica is None:
                tc = f"exec tc qdisc replace dev {n.interface} root netem {' '.join(netem)}"
            else:
                tc = commands.replication_delay_script(n.interface, replica.ip, n.port, netem)
            check = commands.helper_check_script(n.interface, n.ip)
            await self.docker.run("exec", n.helper, "sh", "-c", f"{check}; {tc}")

        params: dict[str, object] = {
            "ms": ms,
            "jitter": jitter,
            "loss": loss,
            "only_replication_to": only_replication_to,
        }
        await self._record("delay", node, params, run, details=details)

    async def clear_delay(self, node: str) -> None:
        """Removes the delay/loss of the node (no-op when there is none)."""

        async def run() -> None:
            n = self.node(node)
            await self.docker.run(
                "exec", n.helper, "sh", "-c", commands.clear_delay_script(n.interface)
            )

        await self._record("clear_delay", node, {}, run)
