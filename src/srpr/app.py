"""HTTP application of one rate limiter instance; run with ``python -m srpr.app``.

Every ``GET /limited/{strategy}`` is exactly one limiter decision. The application generates
a fresh ``request_id`` for it, measures how long the strategy took, applies FAIL_MODE when
the strategy cannot decide (Valkey unavailable or an unexpected error), answers with rate limit
headers and writes one line to the decision log. It never retries a Valkey call: after a failure
the outcome is unknown, so a retry could count the same request twice.

At startup the instance loads the Valkey Functions library of the atomic strategies on every
primary; /readyz keeps checking that it is still there (see ``srpr.limiter.functions``).
"""

import logging
import os
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping

from aiohttp import web

from srpr.config import Config, ConfigError, load_config
from srpr.decision_log import DecisionKind, DecisionLog, DecisionRecord
from srpr.limiter import Decision, ErrorType, LimiterUnavailable, Strategy
from srpr.limiter.functions import (
    FixedWindowStrategy,
    LibraryLoader,
    SlidingWindowStrategy,
    is_missing_library,
    library_code,
)
from srpr.limiter.keys import CLIENT_ID, client_slot
from srpr.limiter.naive import NaiveStrategy
from srpr.logs import setup_logging
from srpr.store import ValkeyStore, shorten

logger = logging.getLogger(__name__)

# X-Request-Id is only copied to the decision log; the bound keeps log lines small.
MAX_CLIENT_REQUEST_ID = 128

type StoreFactory = Callable[[Config], Awaitable[ValkeyStore]]
type StrategyFactory = Callable[[ValkeyStore, Config], Mapping[str, Strategy]]

CONFIG = web.AppKey("config", Config)
STORE = web.AppKey("store", ValkeyStore)
STRATEGIES = web.AppKey[Mapping[str, Strategy]]("strategies")
LIBRARY = web.AppKey("library", LibraryLoader)
DECISION_LOG = web.AppKey("decision_log", DecisionLog)


def build_strategies(store: ValkeyStore, config: Config) -> dict[str, Strategy]:
    """Production strategy registry, keyed by the name used in ``/limited/{strategy}``.

    The atomic strategies run in the Valkey Functions library; ``naive`` is the non-atomic
    GET/SET baseline they are compared with.
    """
    strategies: list[Strategy] = [
        FixedWindowStrategy(store, config.limit, config.window_ms),
        SlidingWindowStrategy(store, config.limit, config.window_ms),
        NaiveStrategy(store, config.limit, config.window_ms),
    ]
    return {strategy.name: strategy for strategy in strategies}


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
        logger.info("strategies: %s", ", ".join(sorted(app[STRATEGIES])) or "(none)")
        loader = LibraryLoader(store, library_code())
        app[LIBRARY] = loader
        # One attempt before the server starts listening, so that normally the library is on
        # every primary before the first request. When Valkey is not reachable yet, the instance
        # starts anyway and keeps trying in the background; /readyz answers 503 until then.
        try:
            await loader.load()
        except LimiterUnavailable as exc:
            logger.warning("cannot load the Functions library, retrying in the background: %s", exc)
            loader.start_retrying()
        yield
        await loader.stop()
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
    """Readiness: 200 when decisions can be made in Valkey, 503 otherwise.

    Cluster mode: every primary that owns slots answers CLUSTER INFO with ``cluster_state:ok``
    (a dead primary that has not been failed over yet does not answer, which also gives 503).
    Standalone mode: the server answers PING. In both modes the Functions library must have been
    loaded by this instance and still be present on every primary; a primary without it (e.g. one
    that came back empty before a failover) gets it loaded again here. Every Valkey call is
    bounded by the request timeout and runs on the shared client next to the decisions, without
    blocking them.
    """
    instance = request.app[CONFIG].instance_id
    store = request.app[STORE]

    def not_ready(error: str, error_type: ErrorType | None = None) -> web.Response:
        body = {"ready": False, "instance": instance, "error_type": error_type, "error": error}
        return web.json_response(body, status=503)

    try:
        primaries = None
        if store.is_cluster:
            # One reading of the topology for both checks (and a reload), so they see the same
            # primaries.
            primaries = await store.primaries()
            states = await store.cluster_states(primaries)
            failing = [f"{node}={state}" for node, state in sorted(states.items()) if state != "ok"]
            if failing:
                return not_ready("cluster_state not ok: " + ", ".join(failing))
        else:
            await store.ping()
        await request.app[LIBRARY].ensure(primaries)
    except LimiterUnavailable as exc:
        return not_ready(exc.message, exc.error_type)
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
        if is_missing_library(failure):
            # A primary without the library (e.g. back empty before a failover): this decision
            # has already gone through FAIL_MODE, the reload runs in the background.
            request.app[LIBRARY].reload_soon()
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
    web.run_app(
        create_app(config),
        port=config.port,
        access_log=access_log,
        # run_app calls print once the sockets are listening (after startup, which loads the
        # Functions library), so the line below marks the moment the instance accepts requests.
        print=lambda *_: logger.info("listening on port %d", config.port),
        # Listen queue for connection bursts from the load generator (aiohttp default: 128).
        backlog=1024,
        # Below Docker's 10 s stop timeout, so cleanup (decision log flush) runs before SIGKILL.
        shutdown_timeout=5.0,
    )


if __name__ == "__main__":
    main()
