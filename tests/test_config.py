"""Environment parsing and validation of the instance configuration."""

from pathlib import Path

import pytest

from srpr.config import ConfigError, load_config

REQUIRED = {
    "INSTANCE_ID": "app-1",
    "VALKEY_MODE": "cluster",
    "VALKEY_NODES": "172.25.0.11:6379,172.25.0.12:6379",
    "RL_LIMIT": "100",
    "RL_WINDOW_MS": "60000",
}


def test_required_variables_and_defaults() -> None:
    config = load_config(REQUIRED)
    assert config.instance_id == "app-1"
    assert config.valkey_mode == "cluster"
    assert config.valkey_nodes == (("172.25.0.11", 6379), ("172.25.0.12", 6379))
    assert (config.limit, config.window_ms) == (100, 60000)
    assert config.fail_mode == "open"
    assert config.request_timeout_ms == 500
    assert config.topology_check_s == 1
    assert config.run_id == "local"
    assert config.decision_log_path == Path("results/local/decisions/app-1.jsonl")
    assert config.log_level == "INFO"
    assert config.port == 8080


def test_all_variables() -> None:
    env = {
        **REQUIRED,
        "VALKEY_MODE": "Standalone",
        "VALKEY_NODES": " 172.25.0.20 ",
        "FAIL_MODE": "CLOSED",
        "VALKEY_REQUEST_TIMEOUT_MS": "750",
        "VALKEY_TOPOLOGY_CHECK_S": "3600",
        "RUN_ID": "20261201-143005-E3-r04",
        "DECISION_LOG_PATH": "/results/x/decisions/app-1.jsonl",
        "LOG_LEVEL": "debug",
        "PORT": "9000",
    }
    config = load_config(env)
    assert config.valkey_mode == "standalone"
    assert config.valkey_nodes == (("172.25.0.20", 6379),)  # default port
    assert config.fail_mode == "closed"
    assert config.request_timeout_ms == 750
    assert config.topology_check_s == 3600
    assert config.run_id == "20261201-143005-E3-r04"
    assert config.decision_log_path == Path("/results/x/decisions/app-1.jsonl")
    assert config.log_level == "DEBUG"
    assert config.port == 9000


def test_default_log_path_uses_run_id() -> None:
    config = load_config({**REQUIRED, "RUN_ID": "r1"})
    assert config.decision_log_path == Path("results/r1/decisions/app-1.jsonl")


def test_default_log_path_uses_results_dir() -> None:
    config = load_config({**REQUIRED, "RUN_ID": "r1", "RESULTS_DIR": "/results"})
    assert config.decision_log_path == Path("/results/r1/decisions/app-1.jsonl")


def test_explicit_log_path_wins_over_results_dir() -> None:
    env = {**REQUIRED, "RESULTS_DIR": "/results", "DECISION_LOG_PATH": "/tmp/x.jsonl"}
    assert load_config(env).decision_log_path == Path("/tmp/x.jsonl")


def test_minimal_window_is_two_ms() -> None:
    assert load_config({**REQUIRED, "RL_WINDOW_MS": "2"}).window_ms == 2


def test_greatest_limit_and_window_match_the_functions() -> None:
    greatest = str(2**53 - 1)
    config = load_config({**REQUIRED, "RL_LIMIT": greatest, "RL_WINDOW_MS": greatest})
    assert (config.limit, config.window_ms) == (2**53 - 1, 2**53 - 1)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("INSTANCE_ID", "app 1"),
        ("INSTANCE_ID", "app/1"),
        ("VALKEY_MODE", "sentinel"),
        ("VALKEY_NODES", "host:port"),
        ("VALKEY_NODES", "a:6379,,b:6379"),
        ("VALKEY_NODES", "a:0"),
        ("VALKEY_NODES", "a:65536"),
        ("VALKEY_NODES", "::1:6379"),
        ("VALKEY_NODES", "a:²"),
        ("VALKEY_NODES", "a:６３７９"),
        ("RL_LIMIT", "0"),
        ("RL_LIMIT", str(2**53)),
        ("RL_LIMIT", "1.5"),
        ("RL_LIMIT", "²"),
        ("RL_LIMIT", "１００"),
        ("RL_LIMIT", "1_000"),
        ("RL_LIMIT", "+5"),
        ("RL_WINDOW_MS", "1"),
        ("RL_WINDOW_MS", str(2**53)),
        ("FAIL_MODE", "maybe"),
        ("VALKEY_REQUEST_TIMEOUT_MS", "0"),
        ("VALKEY_TOPOLOGY_CHECK_S", "0"),
        ("VALKEY_TOPOLOGY_CHECK_S", "3601"),
        ("VALKEY_TOPOLOGY_CHECK_S", "0.5"),
        ("RUN_ID", "a b"),
        ("LOG_LEVEL", "VERBOSE"),
        ("LOG_LEVEL", "TRACE"),
        ("PORT", "0"),
        ("PORT", "70000"),
    ],
)
def test_invalid_value_is_reported(name: str, value: str) -> None:
    with pytest.raises(ConfigError, match=name):
        load_config({**REQUIRED, name: value})


def test_all_problems_are_reported_together() -> None:
    with pytest.raises(ConfigError) as info:
        load_config({"RL_WINDOW_MS": "1", "FAIL_MODE": "x"})
    message = str(info.value)
    for name in ("INSTANCE_ID", "VALKEY_MODE", "VALKEY_NODES", "RL_LIMIT", "RL_WINDOW_MS"):
        assert name in message
    assert "FAIL_MODE" in message


def test_empty_value_counts_as_missing() -> None:
    with pytest.raises(ConfigError, match="INSTANCE_ID: required"):
        load_config({**REQUIRED, "INSTANCE_ID": "  "})
