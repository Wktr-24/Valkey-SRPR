"""Integration tests of the Valkey Functions library ``ratelimit`` (src/srpr/limiter/ratelimit.lua).

The tests run against a real standalone Valkey server (valkey/valkey:9.2.0 in CI) through the
valkey-glide client (``GlideClient``). Address: VALKEY_HOST and VALKEY_PORT (default 6379).
Without VALKEY_HOST the module is skipped, so a plain ``uv run pytest`` on a machine without
Valkey still passes. With VALKEY_REQUIRED=1 (set in CI) a missing VALKEY_HOST is an error
instead, so the tests can never be skipped silently.

Use a DEDICATED, disposable Valkey server, never one that holds experiment data: the tests
replace the library with FUNCTION LOAD REPLACE and read server-wide counters. Each test works
on fresh client ids (random hash tags) and deletes its keys afterwards.

Not covered here, because it needs a multi-node cluster: routing across slots, replication of
the library and of the limiter state to replicas, failover and loading the library on all
primaries. For the same reason "a denial writes nothing" is checked through the server's dirty
counter (rdb_changes_since_last_save), not through the replication offset: a server without
replicas keeps no replication backlog, so its offset never moves, while the dirty counter is
exactly what decides whether a command gets propagated to replicas and the AOF.
"""

import asyncio
import os
import re
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from glide import (
    Batch,
    GlideClient,
    GlideClientConfiguration,
    InfoSection,
    NodeAddress,
    RangeByIndex,
    RequestError,
)

LUA_PATH = Path(__file__).resolve().parents[2] / "src" / "srpr" / "limiter" / "ratelimit.lua"
VALKEY_HOST = os.environ.get("VALKEY_HOST")
VALKEY_PORT = int(os.environ.get("VALKEY_PORT", "6379"))
MAX_SAFE_INT = 2**53 - 1

if os.environ.get("VALKEY_REQUIRED") == "1" and not VALKEY_HOST:
    pytest.fail("VALKEY_REQUIRED=1 but VALKEY_HOST is not set", pytrace=False)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not VALKEY_HOST,
        reason="integration tests need a Valkey server: set VALKEY_HOST (and VALKEY_PORT)",
    ),
]


async def connect() -> GlideClient:
    """Opens a standalone GLIDE client to the server under test."""
    assert VALKEY_HOST is not None
    config = GlideClientConfiguration([NodeAddress(VALKEY_HOST, VALKEY_PORT)], request_timeout=5000)
    return await GlideClient.create(config)


@pytest.fixture
async def client() -> AsyncIterator[GlideClient]:
    """A connected client, with the library (re)loaded on the server."""
    c = await connect()
    assert await c.function_load(LUA_PATH.read_text(), replace=True) == b"ratelimit"
    yield c
    await c.close()


class KeyFactory:
    """Hands out the fixed and sliding window keys of fresh rate-limited clients (random hash
    tags) and remembers them for the cleanup."""

    def __init__(self) -> None:
        self.created: list[str] = []

    def new(self) -> tuple[str, str]:
        cid = uuid.uuid4().hex
        fixed_key, sliding_key = f"rl:{{{cid}}}:fw", f"rl:{{{cid}}}:sw"
        self.created += [fixed_key, sliding_key]
        return fixed_key, sliding_key


@pytest.fixture
async def keys(client: GlideClient) -> AsyncIterator[KeyFactory]:
    """Key factory whose keys are deleted after the test, so that no TTL of one test keeps
    running (and expiring keys) while a later test measures server counters."""
    factory = KeyFactory()
    yield factory
    if factory.created:
        await client.delete(list(factory.created))


def decision(reply: object) -> list[int]:
    """Checks the reply shape {allowed, count, reset_ms, server_time_ms} and returns it."""
    assert isinstance(reply, list) and len(reply) == 4, reply
    assert all(isinstance(v, int) for v in reply), reply
    return [int(v) for v in reply]


async def fixed(c: GlideClient, key: str, limit: int, window_ms: int) -> list[int]:
    return decision(await c.fcall("rl_fixed", keys=[key], arguments=[str(limit), str(window_ms)]))


async def sliding(
    c: GlideClient, key: str, limit: int, window_ms: int, request_id: str
) -> list[int]:
    return decision(
        await c.fcall("rl_sliding", keys=[key], arguments=[str(limit), str(window_ms), request_id])
    )


async def server_time_ms(c: GlideClient) -> int:
    sec, usec = await c.time()
    return int(sec) * 1000 + int(usec) // 1000


def info_field(info: str, name: str) -> int:
    match = re.search(rf"^{name}:(\d+)", info, re.MULTILINE)
    assert match, f"{name} missing in INFO"
    return int(match.group(1))


async def write_counters(c: GlideClient) -> tuple[int, tuple[int, int, int]]:
    """(dirty counter, guards) from one INFO call. The dirty counter also grows when keys
    expire or get evicted, and a finished background save resets it; the guards (last save
    time, expired keys, evicted keys) tell whether any of that happened in between."""
    info = (await c.info([InfoSection.PERSISTENCE, InfoSection.STATS])).decode()
    guards = (
        info_field(info, "rdb_last_save_time"),
        info_field(info, "expired_keys"),
        info_field(info, "evicted_keys"),
    )
    return info_field(info, "rdb_changes_since_last_save"), guards


# ---------------------------------------------------------------- fixed window


async def test_fixed_admits_up_to_limit_and_denies_without_counting(
    client: GlideClient, keys: KeyFactory
) -> None:
    key, _ = keys.new()
    w = 60000
    replies = [await fixed(client, key, 3, w) for _ in range(5)]

    assert [r[0] for r in replies] == [1, 1, 1, 0, 0]
    assert [r[1] for r in replies] == [1, 2, 3, 3, 3]
    assert await client.get(key) == b"3"
    start = replies[0][3]
    assert replies[0][2] == w
    # Every decision reports the same window end: denials do not extend the window.
    assert [t + reset for _, _, reset, t in replies] == [start + w] * 5
    # Valkey expires a key only when now > expire_at, so TTL W-1 gives [start, start + W).
    assert await client.pexpiretime(key) == start + w - 1


async def test_fixed_opens_a_new_window_after_expiry(client: GlideClient, keys: KeyFactory) -> None:
    key, _ = keys.new()
    first = await fixed(client, key, 1, 300)
    denied = await fixed(client, key, 1, 300)
    assert first[:3] == [1, 1, 300]
    assert denied[:2] == [0, 1]

    await asyncio.sleep(denied[2] / 1000 + 0.05)
    again = await fixed(client, key, 1, 300)
    assert again[:3] == [1, 1, 300]
    assert again[3] >= first[3] + 300


async def test_fixed_count_may_exceed_a_lowered_limit(
    client: GlideClient, keys: KeyFactory
) -> None:
    key, _ = keys.new()
    for _ in range(3):
        await fixed(client, key, 3, 60000)
    assert (await fixed(client, key, 2, 60000))[:2] == [0, 3]


# ---------------------------------------------------------------- sliding window


# Window of the tests with an expired entry: long enough that the live entry stays in the
# window for about half a second after the expired one has left it, even on a loaded machine.
STALE_W = 1000


async def sliding_with_expired_entry(
    c: GlideClient, keys: KeyFactory, w: int
) -> tuple[str, int, int]:
    """A fresh sliding window key holding an expired entry "old" and a live entry "live"
    (admitted 0.6 * w later, it keeps the key alive). Returns (key, score of old, score of
    live) right after "old" has left the window; "live" stays in it for about 0.55 * w more."""
    _, key = keys.new()
    old = await sliding(c, key, 2, w, "old")
    await asyncio.sleep(0.6 * w / 1000)
    live = await sliding(c, key, 2, w, "live")
    assert [old[0], live[0]] == [1, 1]
    await asyncio.sleep((old[3] + w - live[3]) / 1000 + 0.05)
    return key, old[3], live[3]


async def calls_with_expired_entry(
    c: GlideClient, keys: KeyFactory, limit: int, request_id: str
) -> tuple[str, int, int, list[list[int]], tuple[int, int], int] | None:
    """Ten rl_sliding calls with `request_id` on a key from sliding_with_expired_entry.
    Returns (key, score of old, score of live, replies, server time before and after the
    calls, dirty-counter growth), or None when an expiry, an eviction or a background save
    changed the dirty counter meanwhile."""
    w = STALE_W
    key, old, live = await sliding_with_expired_entry(c, keys, w)
    dirty0, guards0 = await write_counters(c)
    before = await server_time_ms(c)
    replies = [await sliding(c, key, limit, w, request_id) for _ in range(10)]
    after = await server_time_ms(c)
    dirty1, guards1 = await write_counters(c)
    # "old" has left the window and "live" is still in it during all calls.
    assert old + w <= before <= after < live + w
    if guards0 != guards1:
        return None
    return key, old, live, replies, (before, after), dirty1 - dirty0


async def test_sliding_deny_with_expired_entries_writes_nothing(
    client: GlideClient, keys: KeyFactory
) -> None:
    """A denial must not trim expired entries (that would be a write); it counts and reports
    live entries only. The expired entry is removed by the next admission."""
    result = None
    for _attempt in range(3):
        result = await calls_with_expired_entry(client, keys, 1, "denied")
        if result is not None:
            break
    assert result is not None, "expiries, evictions or saves disturbed every measurement"
    key, old, live, replies, _, dirty = result
    w = STALE_W

    assert [r[:3] for r in replies] == [[0, 1, live + w - r[3]] for r in replies]
    assert dirty == 0
    assert await client.zcard(key) == 2
    assert dict(await client.zrange_withscores(key, RangeByIndex(0, -1))) == {
        b"old": old,
        b"live": live,
    }
    assert await client.pexpiretime(key) == live + w

    admitted = await sliding(client, key, 2, w, "new")
    assert admitted[:3] == [1, 2, live + w - admitted[3]]
    assert dict(await client.zrange_withscores(key, RangeByIndex(0, -1))) == {
        b"live": live,
        b"new": admitted[3],
    }


async def test_sliding_retry_with_expired_entries_writes_nothing(
    client: GlideClient, keys: KeyFactory
) -> None:
    """A retry of a still live request, after an older entry has expired, is allowed with the
    original admission time, without trimming the expired entry; count and reset_ms ignore
    the expired entry."""
    result = None
    for _attempt in range(3):
        result = await calls_with_expired_entry(client, keys, 1, "live")
        if result is not None:
            break
    assert result is not None, "expiries, evictions or saves disturbed every measurement"
    key, old, live, replies, (before, after), dirty = result
    w = STALE_W

    assert [r[:2] for r in replies] == [[1, 1]] * len(replies)
    assert all(r[3] == live for r in replies)
    # reset_ms is measured from the current time, to the live entry (the expired one would
    # give a value <= 0).
    assert all(live + w - after <= r[2] <= live + w - before for r in replies)
    assert dirty == 0
    assert await client.zcard(key) == 2
    assert dict(await client.zrange_withscores(key, RangeByIndex(0, -1))) == {
        b"old": old,
        b"live": live,
    }


async def test_sliding_stores_only_admitted_requests(client: GlideClient, keys: KeyFactory) -> None:
    _, key = keys.new()
    w = 60000
    replies = [await sliding(client, key, 3, w, f"r{i}") for i in range(1, 6)]

    assert [r[0] for r in replies] == [1, 1, 1, 0, 0]
    assert [r[1] for r in replies] == [1, 2, 3, 3, 3]
    t1, t3 = replies[0][3], replies[2][3]
    zset = await client.zrange_withscores(key, RangeByIndex(0, -1))
    assert dict(zset) == {b"r1": t1, b"r2": replies[1][3], b"r3": t3}
    # reset_ms = time until the oldest entry (r1) leaves the window.
    assert [r[2] for r in replies] == [t1 + w - r[3] for r in replies]
    # The TTL is refreshed by the last admission only, not by denials.
    assert await client.pexpiretime(key) == t3 + w


async def test_sliding_frees_slots_one_by_one_and_expires(
    client: GlideClient, keys: KeyFactory
) -> None:
    _, key = keys.new()
    w = 1000
    a1 = await sliding(client, key, 2, w, "a1")
    await asyncio.sleep(0.3)
    a2 = await sliding(client, key, 2, w, "a2")
    d1 = await sliding(client, key, 2, w, "d1")
    assert [a1[0], a2[0], d1[0]] == [1, 1, 0]
    assert d1[2] == a1[3] + w - d1[3]

    # Exactly one slot frees up when a1 leaves the window; a2 still holds the other one
    # (about 200 ms of margin before a2 leaves as well).
    await asyncio.sleep(d1[2] / 1000 + 0.1)
    a3 = await sliding(client, key, 2, w, "a3")
    d2 = await sliding(client, key, 2, w, "d2")
    assert a3[:2] == [1, 2]
    assert d2[:2] == [0, 2]
    assert a1[3] + w <= a3[3] < a2[3] + w
    assert d2[2] == a2[3] + w - d2[3]

    # PEXPIRE removes the whole key window_ms after the last admission.
    await asyncio.sleep(await client.pttl(key) / 1000 + 0.1)
    assert await client.exists([key]) == 0


async def test_sliding_retry_of_admitted_request_is_idempotent(
    client: GlideClient, keys: KeyFactory
) -> None:
    _, key = keys.new()
    w = 60000
    r1 = await sliding(client, key, 3, w, "r1")
    await sliding(client, key, 3, w, "r2")
    expire_at = await client.pexpiretime(key)
    await asyncio.sleep(0.01)
    before = await server_time_ms(client)

    retry = await sliding(client, key, 3, w, "r1")
    # Allowed again without a second slot; server_time_ms is the original admission time.
    assert retry[:2] == [1, 2]
    assert retry[3] == r1[3] < before
    # reset_ms is still measured from the current time.
    assert 0 < retry[2] <= w - (before - r1[3])
    assert await client.zcard(key) == 2
    assert await client.zscore(key, "r1") == r1[3]
    assert await client.pexpiretime(key) == expire_at


async def test_sliding_same_request_id_after_window_is_a_new_admission(
    client: GlideClient, keys: KeyFactory
) -> None:
    """A request_id whose entry has expired (but is still in the set) is not a retry: it is
    evaluated as a new request, so it is denied while the window is full and, once admitted,
    stored with a new score."""
    w = STALE_W
    key, old, live = await sliding_with_expired_entry(client, keys, w)

    denied = await sliding(client, key, 1, w, "old")
    assert denied[:3] == [0, 1, live + w - denied[3]]
    again = await sliding(client, key, 2, w, "old")
    assert again[:3] == [1, 2, live + w - again[3]]
    assert old + w <= denied[3] <= again[3] < live + w
    assert dict(await client.zrange_withscores(key, RangeByIndex(0, -1))) == {
        b"live": live,
        b"old": again[3],
    }


@pytest.mark.parametrize("lowered", [1, 2])
async def test_sliding_deny_reset_after_lowering_the_limit(
    client: GlideClient, keys: KeyFactory, lowered: int
) -> None:
    """Three admissions spread over the window, then the limit drops from 3 to `lowered`.
    A denial must report the moment the next request is admitted: when the entry at position
    count - limit leaves the window (the newest one for limit 1, the middle one for limit 2),
    not when the oldest one does. Calls in a loop around that moment check it: every call
    before it is denied and points at the same moment, the first call at or after it is
    admitted."""
    _, key = keys.new()
    w, margin = 1000, 100
    admitted = []
    for i in range(3):
        if i:
            await asyncio.sleep(0.2)
        admitted.append(await sliding(client, key, 3, w, f"a{i}"))
    assert [r[:2] for r in admitted] == [[1, 1], [1, 2], [1, 3]]
    target = admitted[3 - lowered][3] + w

    denied = await sliding(client, key, lowered, w, "probe")
    assert denied[:2] == [0, 3]
    assert denied[3] + denied[2] == target

    await asyncio.sleep(max(0, target - 3 * margin - denied[3]) / 1000)
    replies: list[list[int]] = []
    deadline = time.monotonic() + 5
    while (not replies or replies[-1][0] == 0) and time.monotonic() < deadline:
        replies.append(await sliding(client, key, lowered, w, f"probe-{len(replies)}"))
    *denials, first_allow = replies
    assert denials, "the loop started too late to observe a denial"
    assert all(r[0] == 0 and r[3] < target and r[3] + r[2] == target for r in denials), denials
    # Just before the moment: still denied; at or just after it: admitted.
    assert target - margin <= denials[-1][3] < target
    assert first_allow[:2] == [1, lowered]
    assert target <= first_allow[3] <= target + margin


async def test_sliding_retry_after_deny_is_evaluated_again(
    client: GlideClient, keys: KeyFactory
) -> None:
    _, key = keys.new()
    w = 300
    a = await sliding(client, key, 1, w, "a")
    b1 = await sliding(client, key, 1, w, "b")
    b2 = await sliding(client, key, 1, w, "b")
    assert [a[0], b1[0], b2[0]] == [1, 0, 0]

    await asyncio.sleep(b2[2] / 1000 + 0.05)
    b3 = await sliding(client, key, 1, w, "b")
    assert b3[:2] == [1, 1]
    assert dict(await client.zrange_withscores(key, RangeByIndex(0, -1))) == {b"b": b3[3]}


async def test_sliding_in_one_transaction_shares_server_time(
    client: GlideClient, keys: KeyFactory
) -> None:
    _, key = keys.new()
    batch = Batch(is_atomic=True)
    for rid in ["m1", "m2", "m3", "m2"]:
        batch.fcall("rl_sliding", keys=[key], arguments=["10", "60000", rid])
    replies = [decision(r) for r in await client.exec(batch, raise_on_error=True) or []]

    # TIME is frozen at the start of EXEC; the repeated m2 is a retry, not a new slot.
    assert [r[:3] for r in replies] == [[1, 1, 60000], [1, 2, 60000], [1, 3, 60000], [1, 3, 60000]]
    assert len({r[3] for r in replies}) == 1
    assert await client.zcard(key) == 3


# ---------------------------------------------------------------- both strategies


@pytest.mark.parametrize("fn", ["rl_fixed", "rl_sliding"])
async def test_window_boundaries_in_tight_loop(
    client: GlideClient, keys: KeyFactory, fn: str
) -> None:
    """L=1, W=2: sequential calls in a tight loop. For L=1 both strategies admit a request
    iff t >= last_admission + W; a denial reports reset_ms = last_admission + W - t, which
    must lie in 1..W. The loop runs until the boundaries were actually exercised (at least
    10 admissions exactly W after the previous one and both possible reset values), or for
    at most 5 s; only then the replies are checked."""
    fixed_key, sliding_key = keys.new()
    key, w = (fixed_key if fn == "rl_fixed" else sliding_key), 2
    replies: list[list[int]] = []
    exact_gaps, deny_resets, last = 0, set[int](), None
    deadline = time.monotonic() + 5
    while (exact_gaps < 10 or deny_resets != set(range(1, w + 1))) and time.monotonic() < deadline:
        rid = [f"e-{len(replies)}"] if fn == "rl_sliding" else []
        reply = decision(await client.fcall(fn, keys=[key], arguments=["1", str(w), *rid]))
        replies.append(reply)
        allowed, _, reset, t = reply
        if allowed:
            exact_gaps += last is not None and t - last == w
            last = t
        else:
            deny_resets.add(reset)

    times = [r[3] for r in replies]
    assert times == sorted(times)
    violations, admitted, last = [], [], None
    for allowed, count, reset, t in replies:
        expected = last is None or t >= last + w
        if allowed != int(expected) or count != 1:
            violations.append((allowed, count, reset, t, last))
        if allowed:
            if reset != w:
                violations.append(("allow reset", reset, t))
            last = t
            admitted.append(t)
        elif last is None or reset != last + w - t:
            violations.append(("deny reset", reset, t, last))
    assert violations == []

    gaps = Counter(b - a for a, b in zip(admitted, admitted[1:], strict=False))
    assert min(gaps) >= w
    # The model check above implies that a call landing exactly at s + W is admitted; a
    # longer gap only means that no call landed in that millisecond.
    assert gaps[w] >= 10, gaps
    assert deny_resets == set(range(1, w + 1))


async def dirty_deltas(c: GlideClient, keys: KeyFactory) -> tuple[int, int] | None:
    """Dirty-counter growth caused by (denials and retries, one admission) on a fresh client,
    or None when an expiry, an eviction or a background save changed the counter meanwhile."""
    fixed_key, sliding_key = keys.new()
    assert (await fixed(c, fixed_key, 1, 60000))[0] == 1
    assert (await sliding(c, sliding_key, 1, 60000, "first"))[0] == 1
    dirty0, guards0 = await write_counters(c)
    for _ in range(10):
        assert (await fixed(c, fixed_key, 1, 60000))[0] == 0
        assert (await sliding(c, sliding_key, 1, 60000, "other"))[0] == 0
        assert (await sliding(c, sliding_key, 1, 60000, "first"))[0] == 1
    dirty1, guards1 = await write_counters(c)
    assert (await sliding(c, sliding_key, 2, 60000, "second"))[0] == 1
    dirty2, guards2 = await write_counters(c)
    assert await c.get(fixed_key) == b"1"
    assert await c.zcard(sliding_key) == 2
    if not guards0 == guards1 == guards2:
        return None
    return dirty1 - dirty0, dirty2 - dirty1


async def test_denials_and_retries_write_nothing(client: GlideClient, keys: KeyFactory) -> None:
    """A denied request, and a retry of an admitted one, must not modify the dataset; only then
    nothing is propagated to replicas or the AOF, and rejected requests cost no replication."""
    deltas = None
    for _attempt in range(5):
        deltas = await dirty_deltas(client, keys)
        if deltas is not None:
            break
    assert deltas is not None, "expiries, evictions or saves disturbed every measurement"
    deny_delta, allow_delta = deltas
    assert deny_delta == 0
    assert allow_delta > 0


# ---------------------------------------------------------------- arguments


@pytest.mark.parametrize(
    ("fn", "args", "message"),
    [
        ("rl_fixed", ["3", "1"], "window_ms must be an integer in range 2..2^53-1"),
        ("rl_fixed", ["3", "0"], "window_ms must be an integer in range 2..2^53-1"),
        ("rl_fixed", ["3", "-100"], "window_ms must be an integer"),
        ("rl_fixed", ["3", "2.5"], "window_ms must be an integer"),
        ("rl_fixed", ["3", "10s"], "window_ms must be an integer"),
        ("rl_fixed", ["3", str(MAX_SAFE_INT + 1)], "window_ms must be an integer"),
        ("rl_fixed", ["0", "1000"], "limit must be an integer in range 1..2^53-1"),
        ("rl_fixed", ["-1", "1000"], "limit must be an integer"),
        ("rl_fixed", ["abc", "1000"], "limit must be an integer"),
        ("rl_fixed", ["1.5", "1000"], "limit must be an integer"),
        ("rl_fixed", ["1e3", "1000"], "limit must be an integer"),
        ("rl_fixed", ["0x10", "1000"], "limit must be an integer"),
        ("rl_fixed", [" 5", "1000"], "limit must be an integer"),
        ("rl_fixed", ["", "1000"], "limit must be an integer"),
        ("rl_fixed", [str(MAX_SAFE_INT + 1), "1000"], "limit must be an integer"),
        ("rl_fixed", ["1" + "0" * 400, "1000"], "limit must be an integer"),
        ("rl_fixed", ["3"], "expected 1 key and 2 arguments"),
        ("rl_fixed", ["3", "1000", "x"], "expected 1 key and 2 arguments"),
        ("rl_sliding", ["3", "1", "r"], "window_ms must be an integer in range 2..2^53-1"),
        ("rl_sliding", ["3", "2.5", "r"], "window_ms must be an integer"),
        ("rl_sliding", ["0", "1000", "r"], "limit must be an integer"),
        ("rl_sliding", ["abc", "1000", "r"], "limit must be an integer"),
        ("rl_sliding", ["1e3", "1000", "r"], "limit must be an integer"),
        ("rl_sliding", ["3", "1000", ""], "request_id must not be empty"),
        ("rl_sliding", ["3", "1000"], "expected 1 key and 3 arguments"),
        ("rl_sliding", ["3", "1000", "r", "x"], "expected 1 key and 3 arguments"),
    ],
)
async def test_invalid_arguments_are_rejected_before_any_write(
    client: GlideClient, keys: KeyFactory, fn: str, args: list[str], message: str
) -> None:
    fixed_key, sliding_key = keys.new()
    key = fixed_key if fn == "rl_fixed" else sliding_key
    # GLIDE reports the server error without its "ERR " code prefix.
    with pytest.raises(RequestError, match=re.escape(f"{fn}: {message}")):
        await client.fcall(fn, keys=[key], arguments=list(args))
    assert await client.exists([fixed_key, sliding_key]) == 0


@pytest.mark.parametrize("fn", ["rl_fixed", "rl_sliding"])
async def test_wrong_number_of_keys_is_rejected(
    client: GlideClient, keys: KeyFactory, fn: str
) -> None:
    fixed_key, sliding_key = keys.new()
    args = ["3", "1000"] + (["r"] if fn == "rl_sliding" else [])
    for key_list in ([], [fixed_key, sliding_key]):
        with pytest.raises(RequestError, match="expected 1 key"):
            await client.fcall(fn, keys=list(key_list), arguments=list(args))
    assert await client.exists([fixed_key, sliding_key]) == 0


async def test_key_of_wrong_type_is_rejected_by_the_server(
    client: GlideClient, keys: KeyFactory
) -> None:
    fixed_key, sliding_key = keys.new()
    await client.zadd(fixed_key, {"x": 1})
    await client.set(sliding_key, "x")
    with pytest.raises(RequestError, match="WRONGTYPE"):
        await fixed(client, fixed_key, 3, 1000)
    with pytest.raises(RequestError, match="WRONGTYPE"):
        await sliding(client, sliding_key, 3, 1000, "r")
    assert dict(await client.zrange_withscores(fixed_key, RangeByIndex(0, -1))) == {b"x": 1}
    assert await client.get(sliding_key) == b"x"


async def test_boundary_values_are_accepted(client: GlideClient, keys: KeyFactory) -> None:
    fixed_key, sliding_key = keys.new()
    assert (await fixed(client, fixed_key, 1, 2))[:3] == [1, 1, 2]
    assert (await sliding(client, sliding_key, 1, 2, "r"))[:3] == [1, 1, 2]
    fixed_key, sliding_key = keys.new()
    m = MAX_SAFE_INT
    assert (await fixed(client, fixed_key, m, m))[:3] == [1, 1, m]
    assert (await sliding(client, sliding_key, m, m, "r"))[:3] == [1, 1, m]


# ---------------------------------------------------------------- concurrency


@pytest.mark.parametrize("fn", ["rl_fixed", "rl_sliding"])
async def test_concurrent_calls_admit_exactly_the_limit(
    client: GlideClient, keys: KeyFactory, fn: str
) -> None:
    """16 clients (separate connections) x 25 concurrent calls on one limiter key, L=50."""
    fixed_key, sliding_key = keys.new()
    limit, n_clients, per_client = 50, 16, 25
    clients = await asyncio.gather(*(connect() for _ in range(n_clients)))
    try:
        replies = await asyncio.gather(
            *(
                fixed(c, fixed_key, limit, 60000)
                if fn == "rl_fixed"
                else sliding(c, sliding_key, limit, 60000, f"req-{i}-{j}")
                for i, c in enumerate(clients)
                for j in range(per_client)
            )
        )
    finally:
        await asyncio.gather(*(c.close() for c in clients))

    admitted = sorted(r[1] for r in replies if r[0] == 1)
    # Each admission saw a distinct count 1..L: the calls were fully serialized.
    assert admitted == list(range(1, limit + 1))
    assert all(r[1] == limit for r in replies if r[0] == 0)
    if fn == "rl_fixed":
        assert await client.get(fixed_key) == str(limit).encode()
    else:
        assert await client.zcard(sliding_key) == limit
