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
from glide import (
    AllPrimaries,
    ClosingError,
    ConfigurationError,
    ExecAbortError,
    GlideClient,
    GlideClientConfiguration,
    GlideClusterClient,
    GlideClusterClientConfiguration,
    GlideError,
    RequestError,
)
from glide import ConnectionError as GlideConnectionError
from glide import TimeoutError as GlideTimeoutError

from srpr.config import Config, ValkeyMode
from srpr.limiter import ErrorType, LimiterUnavailable
from srpr.store import MAX_ERROR_LENGTH, ValkeyStore, classify_error, to_unavailable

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


async def test_cluster_function_load_goes_to_all_primaries() -> None:
    client = create_autospec(GlideClusterClient, instance=True)
    client.function_load.return_value = b"ratelimit"
    assert await ValkeyStore(client).function_load("#!lua name=ratelimit") == "ratelimit"
    _, kwargs = client.function_load.call_args
    assert kwargs["replace"] is True
    assert isinstance(kwargs["route"], AllPrimaries)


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
    client.function_load.side_effect = RequestError("Connection in recovery- ClientError")
    store = ValkeyStore(client)
    with pytest.raises(LimiterUnavailable) as fcall_error:
        await store.fcall("f", "k", [])
    with pytest.raises(LimiterUnavailable) as ping_error:
        await store.ping()
    with pytest.raises(LimiterUnavailable) as load_error:
        await store.function_load("code")
    assert fcall_error.value.error_type == "timeout"
    assert fcall_error.value.message == "timed out"
    assert isinstance(fcall_error.value.__cause__, GlideTimeoutError)
    assert ping_error.value.error_type == "connection"
    assert load_error.value.error_type == "recovery"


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
    assert [(a.host, a.port) for a in configuration.addresses] == list(CONFIG.valkey_nodes)
    client.ping.return_value = b"PONG"
    await store.ping()
    client.ping.assert_awaited_once()
