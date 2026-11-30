"""Valkey adapter: GLIDE exception mapping (decision log error_type), client configuration and
routing in both client modes.

GLIDE clients are replaced by autospec mocks, so no Valkey is needed. The exception messages
are the ones observed with GLIDE 2.6.0 against Valkey 9.2.0.
"""

from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import create_autospec

import pytest
from fake_valkey import FakeCluster
from glide import (
    ClosingError,
    ConfigurationError,
    ExecAbortError,
    GlideClient,
    GlideClientConfiguration,
    GlideClusterClient,
    GlideClusterClientConfiguration,
    GlideError,
    PeriodicChecksManualInterval,
    RequestError,
)
from glide import ConnectionError as GlideConnectionError
from glide import TimeoutError as GlideTimeoutError

from srpr.config import Config, ValkeyMode
from srpr.limiter import ErrorType, LimiterUnavailable
from srpr.store import (
    MAX_ERROR_LENGTH,
    ValkeyStore,
    _slot_claims,
    classify_error,
    to_unavailable,
)

CASES: list[tuple[GlideError, ErrorType]] = [
    (GlideTimeoutError("timed out"), "timeout"),
    (
        GlideConnectionError(
            "Received connection error `Cluster: Failed to receive command response from "
            "internal sender. RecvError(())`. Will attempt to reconnect"
        ),
        "connection",
    ),
    (
        ClosingError("Unable to execute requests; the client is closed."),
        "closing",
    ),
    (RequestError("Connection in recovery- ClientError"), "recovery"),
    (
        RequestError("An error was signalled by the server: - ResponseError: Function not found"),
        "server",
    ),
    (RequestError("An error was signalled by the server: - ResponseError: rl_x: boom"), "server"),
    (RequestError("RLX: custom code"), "server"),  # error code unknown to the client
    (
        RequestError(
            "Standalone connect failed - IoError: Received error for address "
            "`172.35.0.20:6379`: timed out\n"
        ),
        "connection",
    ),
    (
        RequestError(
            "Failed to create initial connections - IoError: Failed to refresh both "
            "connections - IoError: Node: ReadyToDialAddress(...) received errors: `timed out`"
        ),
        "connection",
    ),
    (RequestError("Received an unexpected response"), "other"),
    (ExecAbortError("Transaction aborted"), "other"),
    (ConfigurationError("bad configuration"), "other"),
    (GlideError("generic"), "other"),
]


@pytest.mark.parametrize(("exc", "expected"), CASES)
def test_classify_error(exc: GlideError, expected: ErrorType) -> None:
    assert classify_error(exc) == expected


def test_unavailable_message_is_one_shortened_line() -> None:
    exc = to_unavailable(RequestError("line one\nline two " + "x" * 500))
    assert exc.error_type == "other"
    assert "\n" not in exc.message
    assert exc.message.startswith("line one line two x")
    assert len(exc.message) == MAX_ERROR_LENGTH


async def test_cluster_fcall_routes_by_key() -> None:
    client = create_autospec(GlideClusterClient, instance=True)
    client.fcall.return_value = [1, 2]
    store = ValkeyStore(client)
    assert await store.fcall("rl_fixed", "rl:{a}:fw", ["100", "60000"]) == [1, 2]
    client.fcall.assert_awaited_once_with(
        "rl_fixed", keys=["rl:{a}:fw"], arguments=["100", "60000"]
    )


async def test_cluster_function_load_on_every_slot_owner() -> None:
    cluster = FakeCluster("172.25.0.11:6379", "172.25.0.12:6379", "172.25.0.13:6379")
    assert await cluster.store().function_load("#!lua name=ratelimit") == "ratelimit"
    assert sorted(cluster.loads) == [
        ("172.25.0.11:6379", "#!lua name=ratelimit", True),
        ("172.25.0.12:6379", "#!lua name=ratelimit", True),
        ("172.25.0.13:6379", "#!lua name=ratelimit", True),
    ]


async def test_cluster_function_load_fails_when_a_slot_owner_does_not_answer() -> None:
    # A dead primary that still owns slots (no failover yet): AllPrimaries would skip it.
    cluster = FakeCluster("172.25.0.11:6379", "172.25.0.12:6379")
    cluster.errors["172.25.0.12:6379"] = GlideTimeoutError("timed out")
    with pytest.raises(LimiterUnavailable) as info:
        await cluster.store().function_load("code")
    assert info.value.error_type == "timeout"
    assert info.value.message == "172.25.0.12:6379: timed out"
    # The live primary got the library anyway.
    assert [address for address, _, _ in cluster.loads] == ["172.25.0.11:6379"]


async def test_standalone_function_load_has_no_route() -> None:
    client = create_autospec(GlideClient, instance=True)
    client.function_load.return_value = b"ratelimit"
    assert await ValkeyStore(client).function_load("code", replace=False) == "ratelimit"
    client.function_load.assert_awaited_once_with("code", replace=False)


@pytest.mark.parametrize("client_class", [GlideClusterClient, GlideClient])
async def test_errors_become_limiter_unavailable(client_class: type) -> None:
    client = create_autospec(client_class, instance=True)
    client.fcall.side_effect = GlideTimeoutError("timed out")
    client.ping.side_effect = GlideConnectionError("broken pipe")
    store = ValkeyStore(client)
    with pytest.raises(LimiterUnavailable) as fcall_error:
        await store.fcall("f", "k", [])
    with pytest.raises(LimiterUnavailable) as ping_error:
        await store.ping()
    assert fcall_error.value.error_type == "timeout"
    assert fcall_error.value.message == "timed out"
    assert isinstance(fcall_error.value.__cause__, GlideTimeoutError)
    assert ping_error.value.error_type == "connection"


async def test_standalone_library_errors_become_limiter_unavailable() -> None:
    client = create_autospec(GlideClient, instance=True)
    client.function_load.side_effect = RequestError("Connection in recovery- ClientError")
    client.function_list.side_effect = GlideConnectionError("broken pipe")
    store = ValkeyStore(client)
    with pytest.raises(LimiterUnavailable) as load_error:
        await store.function_load("code")
    with pytest.raises(LimiterUnavailable) as list_error:
        await store.library_loaded("ratelimit")
    assert load_error.value.error_type == "recovery"
    assert list_error.value.error_type == "connection"


LIBRARY = [{b"library_name": b"ratelimit", b"engine": b"LUA", b"functions": []}]
NODES = ("172.25.0.11:6379", "172.25.0.12:6379", "172.25.0.13:6379")


async def test_cluster_library_loaded_on_every_slot_owner() -> None:
    cluster = FakeCluster(*NODES)
    store = cluster.store()
    assert await store.library_loaded("ratelimit") is True
    cluster.library["172.25.0.13:6379"] = False
    assert await store.library_loaded("ratelimit") is False


async def test_cluster_library_loaded_compares_the_exact_name() -> None:
    # LIBRARYNAME is a pattern: a library with another name must not count.
    cluster = FakeCluster(*NODES)
    cluster.client.function_list.side_effect = None
    cluster.client.function_list.return_value = [{b"library_name": b"ratelimit2"}]
    assert await cluster.store().library_loaded("ratelimit") is False


@pytest.mark.parametrize(("reply", "expected"), [(LIBRARY, True), ([], False)])
async def test_standalone_library_loaded(reply: list[Any], expected: bool) -> None:
    client = create_autospec(GlideClient, instance=True)
    client.function_list.return_value = reply
    assert await ValkeyStore(client).library_loaded("ratelimit") is expected
    client.function_list.assert_awaited_once_with("ratelimit")


async def test_cluster_states_of_every_slot_owner() -> None:
    cluster = FakeCluster(*NODES)
    cluster.state["172.25.0.12:6379"] = "fail"
    assert await cluster.store().cluster_states() == {
        "172.25.0.11:6379": "ok",
        "172.25.0.12:6379": "fail",
        "172.25.0.13:6379": "ok",
    }


# CLUSTER NODES of Valkey 9.2 after a failover: .16 (epoch 7) took over 5461-10922 from .12.
NEW_VIEW = """\
a1 172.25.0.11:6379@16379 myself,master - 0 0 1 connected 0-5460
b2 172.25.0.12:6379@16379 slave f6 0 1795770397000 7 connected
c3 172.25.0.13:6379@16379 master - 0 1795770397542 3 connected 10923-16383
d4 172.25.0.14:6379@16379 slave c3 0 1795770398000 3 connected
e5 172.25.0.15:6379@16379 slave a1 0 1795770397000 1 connected
f6 172.25.0.16:6379@16379 master - 0 1795770398000 7 connected 5461-10922
"""
# The view of the old primary .12 while it is partitioned: it still claims its slots (epoch 2).
OLD_VIEW = """\
a1 172.25.0.11:6379@16379 master,fail? - 0 0 1 connected 0-5460
b2 172.25.0.12:6379@16379 myself,master - 0 0 2 connected 5461-10922
c3 172.25.0.13:6379@16379 master,fail? - 0 0 3 connected 10923-16383 [12000->-f6]
f6 172.25.0.16:6379@16379 slave,fail? b2 0 0 2 connected
"""


def test_slot_claims_of_a_cluster_nodes_reply() -> None:
    assert _slot_claims(NEW_VIEW, "172.25.0.11") == [
        (0, 5460, 1, "a1", ("172.25.0.11", 6379)),
        (10923, 16383, 3, "c3", ("172.25.0.13", 6379)),
        (5461, 10922, 7, "f6", ("172.25.0.16", 6379)),
    ]
    # Single slots, migrating slots ([...]) and a node that does not know its own address.
    reply = "x :7001@17001 myself,master - 0 0 4 connected 0-99 100 [101->-y]\n"
    assert _slot_claims(reply, "127.0.0.1") == [
        (0, 99, 4, "x", ("127.0.0.1", 7001)),
        (100, 100, 4, "x", ("127.0.0.1", 7001)),
    ]


async def test_conflicting_views_are_settled_by_config_epoch() -> None:
    nodes = ("172.25.0.11:6379", "172.25.0.12:6379", "172.25.0.13:6379", "172.25.0.16:6379")
    cluster = FakeCluster(*nodes)
    cluster.views = {
        "172.25.0.11:6379": NEW_VIEW,
        "172.25.0.12:6379": OLD_VIEW,
        "172.25.0.13:6379": NEW_VIEW,
        "172.25.0.16:6379": NEW_VIEW,
    }
    # The partitioned old primary .12 loses against the promoted .16 (epoch 7 > 2).
    assert await cluster.store().primaries() == [
        ("172.25.0.11", 6379),
        ("172.25.0.13", 6379),
        ("172.25.0.16", 6379),
    ]
    # Only the old view arrives: .12 is the owner as far as anyone knows.
    for address in ("172.25.0.11:6379", "172.25.0.13:6379", "172.25.0.16:6379"):
        cluster.errors[address] = GlideTimeoutError("timed out")
    assert ("172.25.0.12", 6379) in await cluster.store().primaries()


def view(*claims: tuple[str, str, int, str]) -> str:
    """CLUSTER NODES with one primary per (node id, host, config epoch, slots)."""
    return "".join(
        f"{node_id} {host}:6379@16379 master - 0 0 {epoch} connected {slots}\n"
        for node_id, host, epoch, slots in claims
    )


@pytest.mark.parametrize(
    ("old_view", "new_view", "owners"),
    [
        # The stale owner's range was split between two newer ones: it owns nothing any more.
        (
            view(("a", "h1", 2, "0-5999")),
            view(("b", "h2", 7, "0-2999"), ("c", "h3", 8, "3000-5999")),
            ["h2", "h3"],
        ),
        # Two stale ranges merged into one newer range.
        (
            view(("a", "h1", 2, "0-2999"), ("b", "h2", 3, "3000-5999")),
            view(("c", "h3", 7, "0-5999")),
            ["h3"],
        ),
        # Partial overlap: the stale owner keeps the slots nobody newer claims.
        (
            view(("a", "h1", 2, "0-5999")),
            view(("b", "h2", 7, "3000-8999")),
            ["h1", "h2"],
        ),
        # A single slot taken over from the middle of a range.
        (
            view(("a", "h1", 2, "0-5999")),
            view(("b", "h2", 7, "100")),
            ["h1", "h2"],
        ),
        # Equal epochs (a collision the cluster has not resolved yet): the smaller id wins.
        (
            view(("a", "h1", 5, "0-5999")),
            view(("b", "h2", 5, "0-5999")),
            ["h1"],
        ),
    ],
)
@pytest.mark.parametrize("stale_first", [True, False])
async def test_overlapping_ranges_are_settled_per_slot(
    old_view: str, new_view: str, owners: list[str], stale_first: bool
) -> None:
    cluster = FakeCluster("h1:6379", "h2:6379")
    first, second = (old_view, new_view) if stale_first else (new_view, old_view)
    cluster.views = {"h1:6379": first, "h2:6379": second}
    assert await cluster.store().primaries() == [(host, 6379) for host in owners]


async def test_seeds_that_do_not_answer_are_skipped() -> None:
    cluster = FakeCluster(*NODES)
    cluster.errors["172.25.0.12:6379"] = GlideTimeoutError("timed out")
    # The paused seed is skipped, the others still describe the whole cluster (including it).
    assert await cluster.store().primaries() == [
        ("172.25.0.11", 6379),
        ("172.25.0.12", 6379),
        ("172.25.0.13", 6379),
    ]
    # Every call that uses the topology reaches the node directly and fails with its address.
    with pytest.raises(LimiterUnavailable) as info:
        await cluster.store().cluster_states()
    assert info.value.message == "172.25.0.12:6379: timed out"


async def test_topology_errors_become_limiter_unavailable() -> None:
    cluster = FakeCluster(*NODES)
    for address in NODES:
        cluster.errors[address] = GlideTimeoutError("timed out")
    with pytest.raises(LimiterUnavailable) as no_answer:
        await cluster.store().primaries()
    assert no_answer.value.error_type == "timeout"
    assert no_answer.value.message == "CLUSTER NODES of 172.25.0.11:6379: timed out"
    # No slots assigned (e.g. the cluster has not been created yet).
    cluster.errors.clear()
    cluster.views = {
        address: "x 1.2.3.4:6379@16379 myself,master - 0 0 0 connected\n" for address in NODES
    }
    with pytest.raises(LimiterUnavailable) as empty:
        await cluster.store().library_loaded("ratelimit")
    assert empty.value.error_type == "other"
    assert "no slot" in empty.value.message


async def test_calls_share_a_given_topology() -> None:
    cluster = FakeCluster(*NODES)
    store = cluster.store()
    primaries = [("172.25.0.11", 6379)]
    assert await store.cluster_states(primaries) == {"172.25.0.11:6379": "ok"}
    assert await store.library_loaded("ratelimit", primaries) is True
    await store.function_load("code", primaries=primaries)
    assert [address for address, _, _ in cluster.loads] == ["172.25.0.11:6379"]
    nodes_calls = [
        c
        for c in cluster.client.custom_command.await_args_list
        if c.args[0] == ["CLUSTER", "NODES"]
    ]
    assert nodes_calls == []


def test_is_cluster() -> None:
    assert ValkeyStore(create_autospec(GlideClusterClient, instance=True)).is_cluster is True
    assert ValkeyStore(create_autospec(GlideClient, instance=True)).is_cluster is False


async def test_close_closes_client() -> None:
    client = create_autospec(GlideClient, instance=True)
    await ValkeyStore(client).close()
    client.close.assert_awaited_once()


CONFIG = Config(
    instance_id="app-1",
    valkey_mode="cluster",
    valkey_nodes=(("172.25.0.11", 6379), ("172.25.0.12", 6380)),
    limit=100,
    window_ms=60000,
    fail_mode="open",
    request_timeout_ms=750,
    topology_check_s=3,
    run_id="r1",
    decision_log_path=Path("unused.jsonl"),
    log_level="INFO",
    port=8080,
)


@pytest.mark.parametrize(
    ("mode", "client_class", "config_class"),
    [
        ("cluster", GlideClusterClient, GlideClusterClientConfiguration),
        ("standalone", GlideClient, GlideClientConfiguration),
    ],
)
async def test_create_configures_the_client(
    monkeypatch: pytest.MonkeyPatch, mode: ValkeyMode, client_class: type, config_class: type
) -> None:
    created: list[Any] = []
    client = create_autospec(client_class, instance=True)

    async def fake_create(configuration: Any) -> Any:
        created.append(configuration)
        return client

    monkeypatch.setattr(GlideClusterClient, "create", fake_create)
    monkeypatch.setattr(GlideClient, "create", fake_create)
    store = await ValkeyStore.create(replace(CONFIG, valkey_mode=mode))

    [configuration] = created
    assert type(configuration) is config_class
    assert configuration.request_timeout == 750
    # Also the first connection must not take longer than one request may.
    assert configuration.advanced_config.connection_timeout == 750
    assert configuration.lazy_connect is True
    if mode == "cluster":
        # Periodic topology checks every VALKEY_TOPOLOGY_CHECK_S (GLIDE default: 60 s).
        assert isinstance(configuration.periodic_checks, PeriodicChecksManualInterval)
        assert configuration.periodic_checks.duration_in_sec == 3
        assert store._seeds == CONFIG.valkey_nodes
    assert [(a.host, a.port) for a in configuration.addresses] == list(CONFIG.valkey_nodes)
    client.ping.return_value = b"PONG"
    await store.ping()
    client.ping.assert_awaited_once()
