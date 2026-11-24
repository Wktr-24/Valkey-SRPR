"""Builders of the iptables and tc commands run in the network namespace of a node.

The commands run in the node's helper container (it shares the node's network namespace and has
NET_ADMIN), so the Valkey container itself needs no extra capabilities. Every value that ends up
in a command is validated here: the rules are fed to iptables-restore and sh, so an unchecked
string could add arbitrary rules or commands.
"""

import ipaddress
from collections.abc import Sequence

# Chain holding the partition rules; it is hooked at the top of INPUT and OUTPUT once, a partition
# appends DROP rules to it and heal flushes it.
CHAIN = "RLFAULT"


def _number(value: float) -> str:
    """Decimal notation without an exponent or trailing zeros: 0.5 -> "0.5", 500.0 -> "500"."""
    return f"{value:.6f}".rstrip("0").rstrip(".")


def peer_network(peer: str) -> str:
    """Validates an IPv4 address or network and returns it in CIDR form ("172.25.0.12/32")."""
    try:
        return str(ipaddress.IPv4Network(peer, strict=False))
    except ValueError as exc:
        raise ValueError(f"invalid peer address {peer!r}: {exc}") from None


def helper_check_script(interface: str, ip: str) -> str:
    """sh command that exits with an error unless the interface with the node's address exists.

    The helper joins the node's network namespace when it starts. After a restart of the node it
    stays in the old namespace (only lo is left there), where iptables would accept the rules
    without any effect on the node; this check turns that into an explicit error.
    """
    return (
        f"ip -o -4 addr show dev {interface} 2>/dev/null | grep -qF 'inet {ip}/' || "
        f"{{ echo 'no {interface} with {ip}: the helper is not in the network namespace of the "
        "node (restart the helper after every restart of the node)' >&2; exit 1; }"
    )


def chain_setup_script(chain: str = CHAIN) -> str:
    """sh command list creating the chain and hooking it at the top of INPUT and OUTPUT if not
    done yet; safe to run before every partition, fails if any step fails."""
    return (
        f"{{ iptables -S {chain} >/dev/null 2>&1 || iptables -N {chain}; }} && "
        f"{{ iptables -C INPUT -j {chain} 2>/dev/null || iptables -I INPUT 1 -j {chain}; }} && "
        f"{{ iptables -C OUTPUT -j {chain} 2>/dev/null || iptables -I OUTPUT 1 -j {chain}; }}"
    )


def partition_rules(
    peers: Sequence[str], ports: Sequence[int] | None = None, chain: str = CHAIN
) -> str:
    """iptables-restore input that drops the traffic between the node and the peers.

    Without ports all traffic to and from each peer is dropped (both directions), which is
    enough when every node has its own address. With ports only TCP traffic with one of these
    ports on either side is dropped: for each peer and port the rules cover packets from and to
    the peer, with the port as the source or the destination. iptables-restore applies the whole
    input as one transaction, so all rules take effect at once.

    Limitation of the port mode with host networking: the rules live in the network namespace of
    the whole machine. They spare the services on other ports (e.g. SSH), but they do not cut off
    a single node when the machine runs two nodes: the other node's connections to the peers'
    ports in the list are dropped as well, because outgoing connections of both nodes differ only
    in ephemeral source ports. Cutting off one node of such a machine needs another mechanism.
    """
    if not peers:
        raise ValueError("partition needs at least one peer")
    networks = [peer_network(p) for p in peers]
    lines = ["*filter"]
    for net in networks:
        if not ports:
            lines += [f"-A {chain} -s {net} -j DROP", f"-A {chain} -d {net} -j DROP"]
            continue
        for port in ports:
            if not 0 < port < 65536:
                raise ValueError(f"invalid port {port}")
            for side in ("-s", "-d"):
                for match in ("--dport", "--sport"):
                    lines.append(f"-A {chain} {side} {net} -p tcp {match} {port} -j DROP")
    lines.append("COMMIT")
    return "\n".join(lines) + "\n"


def heal_script(chain: str = CHAIN) -> str:
    """sh script removing all partition rules (the chain and its hooks stay, empty); succeeds
    when the chain does not exist (nothing to heal, e.g. after a restart of the node)."""
    return f"iptables -S {chain} >/dev/null 2>&1 || exit 0; exec iptables -F {chain}"


# Queue length of the netem qdisc in packets. The default (1000) holds only the packets of
# delay x rate < 1000: at 5000 packets/s and 500 ms netem would silently drop most of them.
NETEM_LIMIT = 100_000


def netem_args(delay_ms: float, jitter_ms: float = 0, loss_pct: float = 0) -> list[str]:
    """Parameters of the netem qdisc: ``limit N delay Xms [Yms distribution normal] [loss Z%]``.

    Returns an empty list for no delay and no loss (nothing to install)."""
    if not 0 <= delay_ms <= 60_000:
        raise ValueError(f"delay must be within 0-60000 ms, got {delay_ms}")
    if not 0 <= jitter_ms <= delay_ms:
        raise ValueError(f"jitter must be within 0-{delay_ms} ms, got {jitter_ms}")
    if not 0 <= loss_pct <= 100:
        raise ValueError(f"loss must be within 0-100 %, got {loss_pct}")
    if delay_ms == 0 and loss_pct == 0:
        return []
    args = ["limit", str(NETEM_LIMIT), "delay", f"{_number(delay_ms)}ms"]
    if jitter_ms:
        args += [f"{_number(jitter_ms)}ms", "distribution", "normal"]
    if loss_pct:
        args += ["loss", f"{_number(loss_pct)}%"]
    return args


def replication_delay_script(
    interface: str, replica_ip: str, port: int, netem: Sequence[str]
) -> str:
    """sh script delaying only the packets sent from the node's port to one replica.

    A replica reads the replication stream over its connection to the primary's client port, so
    the stream is the traffic with source port ``port`` and destination ``replica_ip``. A prio
    qdisc with 4 bands is installed as root: bands 1-3 get the regular traffic (default priomap),
    band 4 gets a netem child and a u32 filter sends the selected packets there. Client traffic
    and the cluster bus are not affected, so the cluster does not see any failure.
    """
    dst = peer_network(replica_ip)
    if not 0 < port < 65536:
        raise ValueError(f"invalid port {port}")
    dev = f"dev {interface}"
    return (
        f"tc qdisc del {dev} root 2>/dev/null; "
        f"tc qdisc add {dev} root handle 1: prio bands 4 && "
        f"tc qdisc add {dev} parent 1:4 handle 40: netem {' '.join(netem)} && "
        f"tc filter add {dev} parent 1:0 protocol ip prio 1 u32 "
        f"match ip dst {dst} match ip sport {port} 0xffff flowid 1:4"
    )


def clear_delay_script(interface: str) -> str:
    """sh script removing a netem or prio root qdisc installed by delay; succeeds when there is
    none, fails when the interface does not exist."""
    dev = f"dev {interface}"
    return (
        f"q=$(tc qdisc show {dev} root) || exit 1; "
        f'case "$q" in *"qdisc netem"* | *"qdisc prio"*) exec tc qdisc del {dev} root ;; esac'
    )
