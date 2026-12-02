"""Instance configuration read from environment variables.

All problems are collected and reported together, so a misconfigured instance fails at
startup with one readable message instead of failing on the first request.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

type ValkeyMode = Literal["cluster", "standalone"]
type FailMode = Literal["open", "closed"]

DEFAULT_VALKEY_PORT = 6379
VALKEY_MODES: tuple[ValkeyMode, ...] = ("cluster", "standalone")
FAIL_MODES: tuple[FailMode, ...] = ("open", "closed")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

# The Valkey Functions accept integers up to 2^53 - 1 (Lua numbers are doubles); a greater limit or
# window would start fine and then make every decision fail.
MAX_FUNCTION_INT = 2**53 - 1

# Identifiers that end up in file names, HTTP headers and the decision log.
_IDENTIFIER = re.compile(r"[A-Za-z0-9._-]{1,128}")


class ConfigError(ValueError):
    """The environment does not describe a valid instance configuration."""


@dataclass(frozen=True, slots=True)
class Config:
    """Validated configuration of one application instance."""

    instance_id: str
    valkey_mode: ValkeyMode
    valkey_nodes: tuple[tuple[str, int], ...]  # (host, port) seed addresses
    limit: int  # L: requests allowed per window
    window_ms: int  # W: window length in ms
    fail_mode: FailMode
    request_timeout_ms: int  # timeout of a single Valkey call and of connecting (no retries)
    topology_check_s: int  # cluster mode: interval of the client's periodic topology checks
    run_id: str
    decision_log_path: Path
    log_level: str
    port: int


def load_config(env: Mapping[str, str]) -> Config:
    """Build a ``Config`` from ``env`` (usually ``os.environ``).

    Required: INSTANCE_ID, VALKEY_MODE, VALKEY_NODES, RL_LIMIT, RL_WINDOW_MS.
    Optional (default): FAIL_MODE (open), VALKEY_REQUEST_TIMEOUT_MS (500),
    VALKEY_TOPOLOGY_CHECK_S (1, cluster mode only), RUN_ID (local),
    RESULTS_DIR (results, relative to the working directory; the Docker image sets /results),
    DECISION_LOG_PATH (<RESULTS_DIR>/<RUN_ID>/decisions/<INSTANCE_ID>.jsonl), LOG_LEVEL (INFO),
    PORT (8080).

    Raises:
        ConfigError: listing every invalid or missing variable.
    """
    errors: list[str] = []

    def get(name: str, default: str | None = None) -> str | None:
        value = env.get(name, "").strip()
        if value:
            return value
        if default is None:
            errors.append(f"{name}: required")
        return default

    def integer(name: str, default: str | None, minimum: int, maximum: int | None = None) -> int:
        raw = get(name, default)
        if raw is None:
            return 0
        # Only ASCII digits: int() would also accept "1_000", "+5" or non-ASCII digits.
        value = int(raw) if raw.isascii() and raw.isdecimal() else None
        if value is None or value < minimum or (maximum is not None and value > maximum):
            upper = f" and <= {maximum}" if maximum is not None else ""
            errors.append(f"{name}: expected an integer >= {minimum}{upper}, got {raw!r}")
            return 0
        return value

    def identifier(name: str, default: str | None) -> str:
        raw = get(name, default)
        if raw is not None and not _IDENTIFIER.fullmatch(raw):
            errors.append(f"{name}: expected 1-128 characters [A-Za-z0-9._-], got {raw!r}")
        return raw or ""

    def choice[T: str](name: str, default: str | None, allowed: tuple[T, ...]) -> T:
        raw = get(name, default)
        if raw is None:
            return allowed[0]
        for option in allowed:
            if raw.lower() == option.lower():
                return option
        errors.append(f"{name}: expected one of {', '.join(allowed)}, got {raw!r}")
        return allowed[0]

    instance_id = identifier("INSTANCE_ID", None)
    valkey_mode: ValkeyMode = choice("VALKEY_MODE", None, VALKEY_MODES)
    nodes_raw = get("VALKEY_NODES")
    valkey_nodes = _parse_nodes(nodes_raw, errors) if nodes_raw is not None else ()
    limit = integer("RL_LIMIT", None, minimum=1, maximum=MAX_FUNCTION_INT)
    # W >= 2: the fixed window sets PEXPIRE W-1, which must stay positive.
    window_ms = integer("RL_WINDOW_MS", None, minimum=2, maximum=MAX_FUNCTION_INT)
    fail_mode: FailMode = choice("FAIL_MODE", "open", FAIL_MODES)
    request_timeout_ms = integer("VALKEY_REQUEST_TIMEOUT_MS", "500", minimum=1)
    topology_check_s = integer("VALKEY_TOPOLOGY_CHECK_S", "1", minimum=1, maximum=3600)
    run_id = identifier("RUN_ID", "local")
    results_dir = get("RESULTS_DIR", "results")
    log_path_raw = get("DECISION_LOG_PATH", f"{results_dir}/{run_id}/decisions/{instance_id}.jsonl")
    log_level = choice("LOG_LEVEL", "INFO", LOG_LEVELS)
    port = integer("PORT", "8080", minimum=1, maximum=65535)

    if errors:
        raise ConfigError("invalid configuration:\n" + "\n".join(f"  - {e}" for e in errors))
    return Config(
        instance_id=instance_id,
        valkey_mode=valkey_mode,
        valkey_nodes=valkey_nodes,
        limit=limit,
        window_ms=window_ms,
        fail_mode=fail_mode,
        request_timeout_ms=request_timeout_ms,
        topology_check_s=topology_check_s,
        run_id=run_id,
        decision_log_path=Path(log_path_raw or ""),
        log_level=log_level,
        port=port,
    )


def _parse_nodes(raw: str, errors: list[str]) -> tuple[tuple[str, int], ...]:
    """Parse ``host[:port],host[:port],...``; the port defaults to 6379 (IPv6 not supported)."""
    nodes: list[tuple[str, int]] = []
    for item in raw.split(","):
        item = item.strip()
        host, sep, port_raw = item.partition(":")
        port = DEFAULT_VALKEY_PORT
        if sep:
            # isdigit() would accept e.g. "²", which int() rejects with a traceback.
            port = int(port_raw) if port_raw.isascii() and port_raw.isdecimal() else 0
        if not host or ":" in port_raw or not 1 <= port <= 65535:
            errors.append(f"VALKEY_NODES: expected host[:port], got {item!r}")
            continue
        nodes.append((host, port))
    return tuple(nodes)
