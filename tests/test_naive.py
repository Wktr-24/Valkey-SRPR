"""Naive GET/SET strategy on an autospec GLIDE client (no Valkey needed)."""

from typing import Any
from unittest.mock import create_autospec

import pytest
from glide import ExpirySet, ExpiryType, GlideClient
from glide import TimeoutError as GlideTimeoutError

from srpr.limiter import LimiterUnavailable
from srpr.limiter.naive import NaiveStrategy
from srpr.store import ValkeyStore

KEY = "rl:{alice}:naive"


def strategy(stored: bytes | None, limit: int = 3, window_ms: int = 1000) -> tuple[Any, Any]:
    """Strategy whose GET returns ``stored``, and the mocked client behind it."""
    valkey = create_autospec(GlideClient, instance=True)
    valkey.get.return_value = stored
    return NaiveStrategy(ValkeyStore(valkey), limit, window_ms), valkey


async def test_first_request_opens_window() -> None:
    naive, valkey = strategy(None)
    decision = await naive.decide("alice", "r1")
    assert decision.allowed and decision.count == 1 and decision.remaining == 2
    assert decision.reset_ms == 1000 and decision.server_time_ms is None
    valkey.get.assert_awaited_once_with(KEY)
    valkey.set.assert_awaited_once_with(KEY, "1", expiry=ExpirySet(ExpiryType.MILLSEC, 1000))


async def test_next_request_keeps_ttl() -> None:
    naive, valkey = strategy(b"2")
    decision = await naive.decide("alice", "r2")
    assert decision.allowed and decision.count == 3 and decision.remaining == 0
    valkey.set.assert_awaited_once_with(KEY, "3", expiry=ExpirySet(ExpiryType.KEEP_TTL, None))


async def test_over_limit_denies_without_write() -> None:
    naive, valkey = strategy(b"3")
    decision = await naive.decide("alice", "r3")
    assert not decision.allowed and decision.count == 3
    valkey.set.assert_not_awaited()


async def test_valkey_error_is_unavailable() -> None:
    naive, valkey = strategy(None)
    valkey.get.side_effect = GlideTimeoutError("timed out")
    with pytest.raises(LimiterUnavailable) as info:
        await naive.decide("alice", "r4")
    assert info.value.error_type == "timeout"
