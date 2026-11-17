"""Thin Valkey adapter over valkey-glide: one interface for cluster and standalone mode.

``GlideClusterClient`` and ``GlideClient`` differ only in routing (``route=AllPrimaries()`` for
FUNCTION LOAD in cluster mode), so strategies use the same calls in both modes.

Every GLIDE error is translated into ``LimiterUnavailable`` with an ``error_type`` of the decision
log. The adapter never retries: the outcome of a failed call is unknown, because after a timeout
the server may still execute the command. GLIDE itself only retries errors where the server
certainly did not execute the command (MOVED/ASK, TRYAGAIN, CLUSTERDOWN, ...), and only within
``request_timeout``.
"""

import logging
import re
from collections.abc import Sequence

from glide import (
    AdvancedGlideClientConfiguration,
    AdvancedGlideClusterClientConfiguration,
    AllPrimaries,
    ClosingError,
    GlideClient,
    GlideClientConfiguration,
    GlideClusterClient,
    GlideClusterClientConfiguration,
    GlideError,
    NodeAddress,
    RequestError,
    TResult,
)
from glide import ConnectionError as GlideConnectionError
from glide import TimeoutError as GlideTimeoutError

from srpr.config import Config
from srpr.limiter import ErrorType, LimiterUnavailable

logger = logging.getLogger(__name__)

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

    def __init__(self, client: GlideClusterClient | GlideClient) -> None:
        self._client = client

    @classmethod
    async def create(cls, config: Config) -> "ValkeyStore":
        """Create the GLIDE client described by ``config`` without connecting yet.

        ``lazy_connect=True``: GLIDE 2.6.0 ``create()`` blocks the whole event loop while it
        connects (up to the connection timeout, issue #7773); a lazy client connects on the
        first command without blocking and keeps retrying while Valkey is down.

        The connection timeout equals the request timeout: a decision must not wait longer than
        one Valkey call may take, also while the first connection is being established (the
        GLIDE default of 2000 ms would apply there otherwise).
        """
        addresses = [NodeAddress(host, port) for host, port in config.valkey_nodes]
        timeout_ms = config.request_timeout_ms
        if config.valkey_mode == "cluster":
            cluster_config = GlideClusterClientConfiguration(
                addresses,
                request_timeout=timeout_ms,
                lazy_connect=True,
                advanced_config=AdvancedGlideClusterClientConfiguration(
                    connection_timeout=timeout_ms
                ),
            )
            return cls(await GlideClusterClient.create(cluster_config))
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

    async def function_load(self, code: str, replace: bool = True) -> str:
        """Load a Functions library on every primary (FUNCTION LOAD [REPLACE]); returns its name."""
        try:
            if isinstance(self._client, GlideClusterClient):
                name = await self._client.function_load(code, replace=replace, route=AllPrimaries())
            else:
                name = await self._client.function_load(code, replace=replace)
        except GlideError as exc:
            raise to_unavailable(exc) from exc
        return name.decode()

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
