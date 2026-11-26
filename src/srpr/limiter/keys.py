"""Key layout of the limiter and Valkey Cluster slot computation.

All keys of one client share the ``{client_id}`` hash tag, so they live in a single slot
and a strategy can touch several of them in one atomic function call.
"""

import binascii
import re

KEY_PREFIX = "rl"
CLUSTER_SLOTS = 16384
# Valid client id (X-Client-Id header): it becomes part of a key name, and braces would change
# the hash tag (and so the slot).
CLIENT_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")


def client_key(client_id: str, suffix: str) -> str:
    """Key of ``client_id`` for one strategy, e.g. ``rl:{alice}:fw``.

    ``client_id`` must already be validated (CLIENT_ID), otherwise the hash tag would change.
    """
    return f"{KEY_PREFIX}:{{{client_id}}}:{suffix}"


def key_slot(key: str) -> int:
    """Cluster slot of ``key``, computed exactly like Valkey Cluster does.

    Hash tag rule: if the key contains ``{`` followed later by ``}`` with at least one
    character between them, only the part between the first ``{`` and the first ``}`` after
    it is hashed. An empty tag (``{}``) does not count, so the whole key is hashed.
    """
    raw = key.encode()
    start = raw.find(b"{")
    if start != -1:
        end = raw.find(b"}", start + 1)
        if end > start + 1:
            raw = raw[start + 1 : end]
    # binascii.crc_hqx with initial value 0 is CRC16/XMODEM, the checksum used by the cluster.
    return binascii.crc_hqx(raw, 0) % CLUSTER_SLOTS


def client_slot(client_id: str) -> int:
    """Slot shared by all keys of ``client_id`` (they all use the same hash tag)."""
    return key_slot(client_key(client_id, ""))
