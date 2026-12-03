"""Thin Valkey adapter over valkey-glide: one interface for cluster and standalone mode.

``GlideClusterClient`` and ``GlideClient`` differ only in routing (in cluster mode FUNCTION LOAD,
FUNCTION LIST and CLUSTER INFO go to every primary that owns slots), so strategies use the same
calls in both modes.

Every GLIDE error is translated into ``LimiterUnavailable`` with an ``error_type`` of the decision
log. The adapter never retries: the outcome of a failed call is unknown, because after a timeout
the server may still execute the command. GLIDE itself only retries errors where the server
certainly did not execute the command (MOVED/ASK, TRYAGAIN, CLUSTERDOWN, ...), and only within
``request_timeout``.
"""

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable, Sequence
from typing import NamedTuple

from glide import (
    AdvancedGlideClientConfiguration,
    AdvancedGlideClusterClientConfiguration,
    ByAddressRoute,
    ClosingError,
    ExpirySet,
    ExpiryType,
    GlideClient,
    GlideClientConfiguration,
    GlideClusterClient,
    GlideClusterClientConfiguration,
    GlideError,
    NodeAddress,
    PeriodicChecksManualInterval,
    RequestError,
    Route,
    TResult,
)
from glide import ConnectionError as GlideConnectionError
from glide import TimeoutError as GlideTimeoutError

from srpr.config import Config
from srpr.limiter import ErrorType, LimiterUnavailable

# (host, port) of a cluster node.
type Primary = tuple[str, int]

logger = logging.getLogger(__name__)

# Hash slots of a Valkey cluster.
TOTAL_SLOTS = 16384

# The decision log keeps only the beginning of an error message (field ``error``).
MAX_ERROR_LENGTH = 200

# Message formats of plain RequestError, checked against GLIDE 2.6.0 and Valkey 9.2.0:
# - server error reply: "An error was signalled by the server: - ResponseError: Function not found"
#   or, for codes unknown to the client, "<CODE>: <detail>" (e.g. "WRONGTYPE: ...");
# - requests failed while the cluster client re-discovers the topology: "Connection in recovery";
# - the first (lazy) connection could not be established: "Standalone connect failed - ..."
#   or "Failed to create initial connections - ...".
_SERVER_ERROR_PREFIX = "An error was signalled by the server"
_SERVER_ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]*: ")
_RECOVERY = "Connection in recovery"
_CONNECT_FAILED = ("connect failed", "Failed to create initial connections")


def classify_error(exc: GlideError) -> ErrorType:
    """Map a GLIDE exception to an ``error_type`` of the decision log."""
    if isinstance(exc, GlideTimeoutError):
        return "timeout"
    if isinstance(exc, GlideConnectionError):
        return "connection"
    if isinstance(exc, ClosingError):
        return "closing"
    # Subclasses not handled above (ExecAbortError, ConfigurationError, ...) are "other".
    if type(exc) is RequestError:
        message = str(exc)
        if _RECOVERY in message:
            return "recovery"
        if message.startswith(_SERVER_ERROR_PREFIX) or _SERVER_ERROR_CODE.match(message):
            return "server"
        if any(marker in message for marker in _CONNECT_FAILED):
            return "connection"
    return "other"


def shorten(message: str) -> str:
    """One line of at most ``MAX_ERROR_LENGTH`` characters, for the decision log field ``error``."""
    return " ".join(message.split())[:MAX_ERROR_LENGTH]


def to_unavailable(exc: GlideError) -> LimiterUnavailable:
    """Wrap a GLIDE exception as ``LimiterUnavailable`` with a one-line, shortened message."""
    return LimiterUnavailable(classify_error(exc), shorten(str(exc)))


class ValkeyStore:
    """Valkey access used by the application and strategies (one client per process)."""

    def __init__(
        self, client: GlideClusterClient | GlideClient, seeds: Sequence[Primary] = ()
    ) -> None:
        self._client = client
        # Cluster mode: the nodes asked for the slot map (VALKEY_NODES), see ``primaries``.
        self._seeds = tuple(seeds)

    @classmethod
    async def create(cls, config: Config) -> "ValkeyStore":
        """Create the GLIDE client described by ``config`` without connecting yet.

        ``lazy_connect=True``: GLIDE 2.6.0 ``create()`` blocks the whole event loop while it
        connects (up to the connection timeout, issue #7773); a lazy client connects on the
        first command without blocking and keeps retrying while Valkey is down.

        The connection timeout equals the request timeout: a decision must not wait longer than
        one Valkey call may take, also while the first connection is being established (the
        GLIDE default of 2000 ms would apply there otherwise).

        Cluster mode: periodic topology checks every ``topology_check_s`` (GLIDE default: 60 s).
        A primary that is cut off from the cluster but still reachable keeps its connections
        open and answers CLUSTERDOWN, never MOVED, and a timeout does not make GLIDE refresh its
        slot map; only a check that finds the new topology moves the shard's requests to the
        promoted replica. It does not help when the old primary is frozen (process stopped): a
        check that picks it waits without a timeout and blocks the following checks until the
        node resumes (seen with GLIDE 2.6.0). GLIDE also throttles slot refreshes to one per
        15-30 s, which can delay one that follows shortly after another topology change.
        """
        addresses = [NodeAddress(host, port) for host, port in config.valkey_nodes]
        timeout_ms = config.request_timeout_ms
        if config.valkey_mode == "cluster":
            cluster_config = GlideClusterClientConfiguration(
                addresses,
                request_timeout=timeout_ms,
                lazy_connect=True,
                periodic_checks=PeriodicChecksManualInterval(config.topology_check_s),
                advanced_config=AdvancedGlideClusterClientConfiguration(
                    connection_timeout=timeout_ms
                ),
            )
            return cls(await GlideClusterClient.create(cluster_config), config.valkey_nodes)
        standalone_config = GlideClientConfiguration(
            addresses,
            request_timeout=timeout_ms,
            lazy_connect=True,
            advanced_config=AdvancedGlideClientConfiguration(connection_timeout=timeout_ms),
        )
        return cls(await GlideClient.create(standalone_config))

    # Each method translates errors with its own try/except: a context manager would add its
    # overhead to every limiter decision.

    async def fcall(self, function: str, key: str, args: Sequence[str]) -> TResult:
        """Call a Valkey Function on the primary that owns ``key``."""
        try:
            return await self._client.fcall(function, keys=[key], arguments=list(args))
        except GlideError as exc:
            raise to_unavailable(exc) from exc

    async def get(self, key: str) -> bytes | None:
        """GET ``key`` (used only by the naive strategy); None when the key does not exist."""
        try:
            return await self._client.get(key)
        except GlideError as exc:
            raise to_unavailable(exc) from exc

    async def set(self, key: str, value: str, px: int | None = None) -> None:
        """SET ``key`` with PX ``px`` ms, or with KEEPTTL when ``px`` is None (naive strategy)."""
        expiry = ExpirySet(ExpiryType.MILLSEC, px) if px else ExpirySet(ExpiryType.KEEP_TTL, None)
        try:
            await self._client.set(key, value, expiry=expiry)
        except GlideError as exc:
            raise to_unavailable(exc) from exc

    async def function_load(
        self, code: str, replace: bool = True, primaries: Sequence[Primary] | None = None
    ) -> str:
        """Load a Functions library on every primary (FUNCTION LOAD [REPLACE]); returns its name.

        Cluster mode: on each of ``primaries`` (default: ``self.primaries()``), addressed
        directly and concurrently.
        """
        if isinstance(self._client, GlideClusterClient):
            client = self._client
            names = await self._on_primaries(
                lambda route: client.function_load(code, replace=replace, route=route), primaries
            )
            return next(iter(names.values())).decode()
        try:
            name = await self._client.function_load(code, replace=replace)
        except GlideError as exc:
            raise to_unavailable(exc) from exc
        return name.decode()

    async def library_loaded(self, name: str, primaries: Sequence[Primary] | None = None) -> bool:
        """True when every primary (the server in standalone mode) has the Functions library."""
        if isinstance(self._client, GlideClusterClient):
            client = self._client
            replies = await self._on_primaries(
                lambda route: client.function_list(name, route=route), primaries
            )
            libraries = list(replies.values())
        else:
            try:
                libraries = [await self._client.function_list(name)]
            except GlideError as exc:
                raise to_unavailable(exc) from exc
        # LIBRARYNAME is a pattern, so the exact name is compared as well.
        wanted = name.encode()
        return all(
            isinstance(node_libraries, list)
            and any(library.get(b"library_name") == wanted for library in node_libraries)
            for node_libraries in libraries
        )

    async def cluster_states(self, primaries: Sequence[Primary] | None = None) -> dict[str, str]:
        """``cluster_state`` from CLUSTER INFO of every primary that owns slots, by address.

        Cluster mode only. A primary that does not answer (e.g. dead and not failed over yet)
        makes the call fail with ``LimiterUnavailable`` naming that node.
        """
        assert isinstance(self._client, GlideClusterClient)
        client = self._client
        replies = await self._on_primaries(
            lambda route: client.custom_command(["CLUSTER", "INFO"], route=route), primaries
        )
        return {address: _cluster_state(_text(info)) for address, info in replies.items()}

    async def primaries(self) -> list[Primary]:
        """Primaries that own slots, from CLUSTER NODES of the seed nodes (VALKEY_NODES).

        Cluster mode only. Every seed is asked directly and concurrently, each within the request
        timeout; the views that arrived are merged slot by slot (``_slot_owners``): a slot that
        they assign to different primaries belongs to the one with the highest config epoch, the
        rule the cluster itself uses (so a partitioned or paused old primary loses against its
        promoted replica). Not taken from the client: GLIDE's AllPrimaries route reaches only the
        connected primaries of the client's own slot map, which changes only with traffic to the
        shard or a periodic check; it skips a dead primary that still owns slots and a newly
        promoted one, and may reach a former primary that has come back as a replica (seen with
        GLIDE 2.6.0).

        Raises:
            LimiterUnavailable: no seed answered (the first error is reported) or no slot is
                assigned (the cluster has not been created yet).
        """
        assert isinstance(self._client, GlideClusterClient)
        client = self._client
        results = await asyncio.gather(
            *(
                client.custom_command(["CLUSTER", "NODES"], route=ByAddressRoute(host, port))
                for host, port in self._seeds
            ),
            return_exceptions=True,
        )
        claims: list[_SlotClaim] = []
        first_error: tuple[str, GlideError] | None = None
        for (host, port), result in zip(self._seeds, results, strict=True):
            if isinstance(result, GlideError):
                first_error = first_error or (f"{host}:{port}", result)
                continue
            if isinstance(result, BaseException):
                raise result
            claims += _slot_claims(_text(result), host)
        if not claims:
            if first_error is not None:
                address, exc = first_error
                message = shorten(f"CLUSTER NODES of {address}: {exc}")
                raise LimiterUnavailable(classify_error(exc), message) from exc
            raise LimiterUnavailable("other", "CLUSTER NODES: no slot is assigned to a primary")
        return _slot_owners(claims)

    async def _on_primaries[T](
        self, call: Callable[[Route], Awaitable[T]], primaries: Sequence[Primary] | None
    ) -> dict[str, T]:
        """Run ``call(route)`` concurrently on every primary, each addressed directly.

        ``primaries`` defaults to ``self.primaries()``; passing them lets several calls share
        one reading of the topology. Each node gets the request timeout.

        Raises:
            LimiterUnavailable: some node failed (the first one is named in the message; the
                call may have succeeded on the others).
        """
        owners = list(primaries) if primaries is not None else await self.primaries()
        results = await asyncio.gather(
            *(call(ByAddressRoute(host, port)) for host, port in owners), return_exceptions=True
        )
        replies: dict[str, T] = {}
        for (host, port), result in zip(owners, results, strict=True):
            address = f"{host}:{port}"
            if isinstance(result, GlideError):
                error_type = classify_error(result)
                raise LimiterUnavailable(error_type, shorten(f"{address}: {result}")) from result
            if isinstance(result, BaseException):
                raise result
            replies[address] = result
        return replies

    async def ping(self) -> None:
        """PING Valkey (in cluster mode GLIDE sends it to the primaries it knows).

        Success only shows that the client reaches Valkey: with a whole shard down (primary and
        replica) PING still succeeded in tests.
        """
        try:
            await self._client.ping()
        except GlideError as exc:
            raise to_unavailable(exc) from exc

    async def close(self) -> None:
        """Close the client; later calls raise ``LimiterUnavailable("closing", ...)``."""
        await self._client.close()

    @property
    def is_cluster(self) -> bool:
        """True for a cluster client (VALKEY_MODE=cluster)."""
        return isinstance(self._client, GlideClusterClient)


class _SlotClaim(NamedTuple):
    """One slot range that a CLUSTER NODES reply assigns to a primary."""

    first: int
    last: int  # inclusive
    epoch: int  # config epoch of the primary
    node_id: str
    owner: Primary


def _slot_owners(claims: Sequence[_SlotClaim]) -> list[Primary]:
    """Primaries left with at least one slot once conflicting claims are settled.

    Settled per slot, because the ranges of two views need not have the same boundaries (e.g.
    after resharding): the highest config epoch wins and, as the cluster itself ends up doing
    for equal epochs, then the smallest node id.
    """
    owners: list[Primary | None] = [None] * TOTAL_SLOTS
    # Paint the weakest claims first, so that the winning one is painted last.
    by_id = sorted(claims, key=lambda claim: claim.node_id, reverse=True)
    for claim in sorted(by_id, key=lambda claim: claim.epoch):  # stable: keeps the id order
        owners[claim.first : claim.last + 1] = [claim.owner] * (claim.last - claim.first + 1)
    return sorted({owner for owner in owners if owner is not None})


def _slot_claims(nodes: str, seed_host: str) -> list[_SlotClaim]:
    """Slot ranges of every primary that owns slots in a CLUSTER NODES reply of the node
    ``seed_host``.

    Line format: id addr flags primary ping-sent pong-recv config-epoch link-state slot... with
    addr = host:port@cport[,hostname]. Slots being imported or migrated (``[...]``) are not
    owned yet. A node that does not know its own address reports an empty host (e.g. a single
    node cluster without cluster-announce-ip); for the node itself the seed host is used.
    """
    claims: list[_SlotClaim] = []
    for line in nodes.splitlines():
        fields = line.split()
        if len(fields) < 9 or "master" not in fields[2].split(","):
            continue
        flags = fields[2].split(",")
        if "noaddr" in flags or "handshake" in flags:
            continue
        host, _, port = fields[1].split("@")[0].rpartition(":")
        if not host and "myself" in flags:
            host = seed_host
        if not host or not port.isdecimal() or not fields[6].isdecimal():
            continue
        owner = (host, int(port))
        for token in fields[8:]:
            first, _, last = token.partition("-")
            if first.isdecimal() and (not last or last.isdecimal()):
                claims.append(
                    _SlotClaim(int(first), int(last or first), int(fields[6]), fields[0], owner)
                )
    return claims


def _text(value: object) -> str:
    """GLIDE replies carry bytes (sometimes str); node addresses and INFO texts are ASCII."""
    return value.decode() if isinstance(value, bytes) else str(value)


def _cluster_state(info: str) -> str:
    """Value of ``cluster_state`` in a CLUSTER INFO reply ("missing" when absent)."""
    for line in info.splitlines():
        field, _, value = line.partition(":")
        if field == "cluster_state":
            return value.strip()
    return "missing"
