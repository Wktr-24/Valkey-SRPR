"""HTTP application of one rate limiter instance; run with ``python -m srpr.app``.

Every ``GET /limited/{strategy}`` is exactly one limiter decision. The application generates
a fresh ``request_id`` for it, measures how long the strategy took, applies FAIL_MODE when
the strategy cannot decide (Valkey unavailable or an unexpected error), answers with rate limit
headers and writes one line to the decision log. It never retries a Valkey call: after a failure
the outcome is unknown, so a retry could count the same request twice.
"""

import logging
import os
import re
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping

from aiohttp import web

from srpr.config import Config, ConfigError, load_config
from srpr.decision_log import DecisionKind, DecisionLog, DecisionRecord
from srpr.limiter import Decision, LimiterUnavailable, Strategy
from srpr.limiter.keys import client_slot
from srpr.logs import setup_logging
from srpr.store import ValkeyStore, shorten

logger = logging.getLogger(__name__)

# X-Client-Id becomes part of a key name: braces would change the hash tag.
CLIENT_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
# X-Request-Id is only copied to the decision log; the bound keeps log lines small.
MAX_CLIENT_REQUEST_ID = 128

type StoreFactory = Callable[[Config], Awaitable[ValkeyStore]]
type StrategyFactory = Callable[[ValkeyStore, Config], Mapping[str, Strategy]]

CONFIG = web.AppKey("config", Config)
STORE = web.AppKey("store", ValkeyStore)
STRATEGIES = web.AppKey[Mapping[str, Strategy]]("strategies")
DECISION_LOG = web.AppKey("decision_log", DecisionLog)


def build_strategies(store: ValkeyStore, config: Config) -> dict[str, Strategy]:
    """Production strategy registry, keyed by the name used in ``/limited/{strategy}``.

    Still empty: the atomic strategies (fixed, sliding) arrive with the Valkey Functions
    library and the naive baseline separately; until then every strategy name returns 404.
    """
    return {}


def create_app(
    config: Config,
    *,
    store_factory: StoreFactory = ValkeyStore.create,
    strategy_factory: StrategyFactory = build_strategies,
) -> web.Application:
    """Build the aiohttp application; the factories let tests run without Valkey."""
    app = web.Application()
    app[CONFIG] = config

    async def decision_log_ctx(app: web.Application) -> AsyncIterator[None]:
        log = DecisionLog(config.decision_log_path)
        await log.open()
        app[DECISION_LOG] = log
        yield
        # Cleanup runs after in-flight requests finished, so every decision gets written.
        await log.close()

    async def valkey_ctx(app: web.Application) -> AsyncIterator[None]:
        store = await store_factory(config)
        app[STORE] = store
        app[STRATEGIES] = strategy_factory(store, config)
        # Loading the Functions library on every primary (FUNCTION LOAD REPLACE) goes here.
        logger.info("strategies: %s", ", ".join(sorted(app[STRATEGIES])) or "(none)")
        yield
        await store.close()

    app.cleanup_ctx.append(decision_log_ctx)
    app.cleanup_ctx.append(valkey_ctx)
    app.add_routes(
        [
            web.get("/limited/{strategy}", limited, allow_head=False),
            web.get("/healthz", healthz),
            web.get("/readyz", readyz),
        ]
    )
    return app


async def healthz(request: web.Request) -> web.Response:
    """Liveness: the process answers HTTP; Valkey is not contacted."""
    return web.json_response({"status": "ok", "instance": request.app[CONFIG].instance_id})


async def readyz(request: web.Request) -> web.Response:
    """Readiness: 200 when Valkey answers PING, 503 otherwise.

    Only shows that the client reaches Valkey; a dead shard or a missing Functions library is
    not detected yet.
    """
    instance = request.app[CONFIG].instance_id
    try:
        await request.app[STORE].ping()
    except LimiterUnavailable as exc:
        body = {"ready": False, "instance": instance, "error_type": exc.error_type}
        return web.json_response({**body, "error": exc.message}, status=503)
    return web.json_response({"ready": True, "instance": instance})


async def limited(request: web.Request) -> web.Response:
    """The protected resource: one limiter decision per call."""
    app_time_ms = time.time_ns() // 1_000_000
    request_id = str(uuid.uuid4())
    config = request.app[CONFIG]
    name = request.match_info["strategy"]
    headers = {"X-Instance-Id": config.instance_id, "X-Request-Id": request_id}

    strategy = request.app[STRATEGIES].get(name)
    if strategy is None:
        return _error(404, f"unknown strategy {name!r}", headers)
    client_id = request.headers.get("X-Client-Id")
    if client_id is None or not CLIENT_ID.fullmatch(client_id):
        return _error(400, "X-Client-Id must have 1-64 characters [A-Za-z0-9._-]", headers)
    client_request_id = request.headers.get("X-Request-Id") or None
    if client_request_id is not None and len(client_request_id) > MAX_CLIENT_REQUEST_ID:
        return _error(
            400, f"X-Request-Id must have at most {MAX_CLIENT_REQUEST_ID} characters", headers
        )

    decision: Decision | None = None
    failure: LimiterUnavailable | None = None
    unexpected: Exception | None = None
    # perf_counter_ns is monotonic; the latency excludes HTTP parsing and response writing.
    started = time.perf_counter_ns()
    try:
        decision = await strategy.decide(client_id, request_id)
    except LimiterUnavailable as exc:
        failure = exc
    except Exception as exc:
        unexpected = exc
    latency_us = (time.perf_counter_ns() - started) // 1000
    if unexpected is not None:
        # A bug in a strategy must not turn into a 500 without a decision record: it is handled
        # like an unavailable limiter (FAIL_MODE, error_type "other"), with the full traceback.
        logger.error("strategy %s failed request_id=%s", name, request_id, exc_info=unexpected)
        failure = LimiterUnavailable("other", shorten(f"{type(unexpected).__name__}: {unexpected}"))

    kind: DecisionKind
    if decision is not None:
        kind = "allow" if decision.allowed else "deny"
        status = 200 if decision.allowed else 429
        headers["X-RateLimit-Limit"] = str(decision.limit)
        headers["X-RateLimit-Remaining"] = str(max(decision.remaining, 0))
        headers["X-RateLimit-Reset"] = str(decision.reset_ms)
        if not decision.allowed:
            # Whole seconds rounded up, at least 1, so a client never retries "after 0 s".
            headers["Retry-After"] = str(max(1, -(-decision.reset_ms // 1000)))
    elif config.fail_mode == "open":
        kind, status = "fail_open", 200
        headers["X-RateLimit-Degraded"] = "fail-open"
    else:
        # Deliberately not 429: the client is not over its limit, the limiter is down.
        kind, status = "fail_closed", 503

    request.app[DECISION_LOG].write(
        DecisionRecord(
            run_id=config.run_id,
            instance=config.instance_id,
            request_id=request_id,
            client_request_id=client_request_id,
            client_id=client_id,
            strategy=name,
            decision=kind,
            count=decision.count if decision else None,
            limit=decision.limit if decision else config.limit,
            window_ms=config.window_ms,
            server_time_ms=decision.server_time_ms if decision else None,
            app_time_ms=app_time_ms,
            decision_latency_us=latency_us,
            slot=client_slot(client_id),
            error_type=failure.error_type if failure else None,
            error=failure.message if failure else None,
        )
    )
    if failure is not None and unexpected is None:
        logger.debug("limiter unavailable (%s) request_id=%s: %s", kind, request_id, failure)
    body = {
        "allowed": kind in ("allow", "fail_open"),
        "client_id": client_id,
        "strategy": name,
        "instance": config.instance_id,
        "request_id": request_id,
    }
    return web.json_response(body, status=status, headers=headers)


def _error(status: int, message: str, headers: Mapping[str, str]) -> web.Response:
    """Small JSON error response for requests rejected before any decision (400, 404)."""
    return web.json_response({"error": message}, status=status, headers=headers)


def main() -> None:
    """Entry point: read the environment, configure logging and serve HTTP on PORT."""
    try:
        config = load_config(os.environ)
    except ConfigError as exc:
        print(exc, file=sys.stderr)
        raise SystemExit(2) from None
    setup_logging(config.log_level)
    logger.info(
        "instance=%s run_id=%s valkey=%s %s limit=%d window_ms=%d fail_mode=%s timeout_ms=%d",
        config.instance_id,
        config.run_id,
        config.valkey_mode,
        ",".join(f"{host}:{port}" for host, port in config.valkey_nodes),
        config.limit,
        config.window_ms,
        config.fail_mode,
        config.request_timeout_ms,
    )
    # Access lines cost time on every request, so they are written only when debugging.
    access_log = logging.getLogger("aiohttp.access") if logger.isEnabledFor(logging.DEBUG) else None
    logger.info("listening on port %d", config.port)
    web.run_app(
        create_app(config),
        port=config.port,
        access_log=access_log,
        print=None,
        # Listen queue for connection bursts from the load generator (aiohttp default: 128).
        backlog=1024,
        # Below Docker's 10 s stop timeout, so cleanup (decision log flush) runs before SIGKILL.
        shutdown_timeout=5.0,
    )


if __name__ == "__main__":
    main()
