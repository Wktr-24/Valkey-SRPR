"""Key layout and slot computation (CRC16/XMODEM with the cluster hash tag rule)."""

import pytest

from srpr.limiter.keys import CLIENT_ID, client_key, client_slot, key_slot

# Expected slots were checked with CLUSTER KEYSLOT on Valkey 9.2.0.
VECTORS = [
    ("rate:client:A", 10049),
    ("rate:client:B", 5922),
    ("rate:client:C", 1795),
    ("{client:A}:fw", 1078),
    ("rl:{alice}:sw", 749),
    ("rl:{client-1}:fw", 8261),
    ("a{b}{c}", 3300),  # only the first tag counts
    ("a{}b", 13694),  # empty tag: the whole key is hashed
    ("{}{a}", 13650),  # first "{" closes with an empty tag: whole key
    ("x{y", 2740),  # no closing brace: whole key
    ("{a", 10276),
    ("", 0),
]


@pytest.mark.parametrize(("key", "slot"), VECTORS)
def test_key_slot_matches_valkey(key: str, slot: int) -> None:
    assert key_slot(key) == slot


def test_client_key_uses_hash_tag() -> None:
    assert client_key("alice", "fw") == "rl:{alice}:fw"
    assert client_key("alice", "sw") == "rl:{alice}:sw"


def test_all_keys_of_a_client_share_its_slot() -> None:
    slot = client_slot("client:A")
    assert slot == 1078
    for suffix in ("naive", "fw", "sw"):
        assert key_slot(client_key("client:A", suffix)) == slot


@pytest.mark.parametrize("client_id", ["alice", "client-1", "a.b_C-9", "x" * 64])
def test_client_id_accepts_valid_ids(client_id: str) -> None:
    assert CLIENT_ID.fullmatch(client_id)


@pytest.mark.parametrize("client_id", ["", "x" * 65, "a{b}", "a b", "a:b", "zażółć"])
def test_client_id_rejects_ids_that_could_change_the_key(client_id: str) -> None:
    assert not CLIENT_ID.fullmatch(client_id)
