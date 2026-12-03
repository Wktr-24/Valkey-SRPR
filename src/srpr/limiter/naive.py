"""Naive, non-atomic fixed window counter: the baseline for the concurrency experiment.

Each decision is GET -> compare in Python -> SET, i.e. two network round trips with nothing
that stops another instance from running the same steps in between. Under concurrent requests
of one client several instances read the same count and all admit, so more than ``limit``
requests get through. This is intentional: the strategy exists only to be compared with the
atomic ones (``srpr.limiter.functions``).
"""

from srpr.limiter import Decision
from srpr.limiter.keys import client_key
from srpr.store import ValkeyStore


class NaiveStrategy:
    """GET/SET counter on key ``rl:{client}:naive``; rejected requests are not counted."""

    name = "naive"

    def __init__(self, store: ValkeyStore, limit: int, window_ms: int) -> None:
        self._store = store
        self._limit = limit
        self._window_ms = window_ms

    async def decide(self, client_id: str, request_id: str) -> Decision:
        """Read the counter, decide in Python and write the new value back (not atomic)."""
        key = client_key(client_id, "naive")
        raw = await self._store.get(key)
        count = int(raw) if raw is not None else 0
        allowed = count < self._limit
        if allowed:
            count += 1
            # The first request opens the window (PX window_ms); later ones keep its TTL.
            # If the key expires between our GET and SET, SET ... KEEPTTL creates a counter
            # without a TTL that never resets. Harmless for the short concurrency experiment,
            # which uses fresh client ids in every run.
            await self._store.set(key, str(count), px=self._window_ms if count == 1 else None)
        return Decision(
            allowed=allowed,
            count=count,
            limit=self._limit,
            remaining=max(0, self._limit - count),
            # Without a TTL read the time left is unknown; the whole window is an upper bound.
            reset_ms=self._window_ms,
            server_time_ms=None,
        )
