"""A GLIDE cluster client mock that answers like a cluster of primaries (no Valkey needed).

The store reads the slot map with CLUSTER NODES from the seed nodes and sends FUNCTION LOAD,
FUNCTION LIST and CLUSTER INFO to every primary, all with ByAddressRoute. This fake implements
exactly these calls on an autospec ``GlideClusterClient``.
"""

from typing import Any
from unittest.mock import create_autospec

from glide import ByAddressRoute, GlideClusterClient, Route

from srpr.store import ValkeyStore

LIBRARY = {b"library_name": b"ratelimit", b"engine": b"LUA", b"functions": []}


class FakeCluster:
    """Primaries with a cluster_state and the library present or not, per address.

    The primaries are also the seeds. ``errors[address]`` is raised by every call addressed to
    that node. ``views[address]`` overrides the CLUSTER NODES reply of that node (default:
    every primary owns one slot range with config epoch = its position + 1).
    """

    def __init__(self, *addresses: str) -> None:
        self.client: Any = create_autospec(GlideClusterClient, instance=True)
        self.state = {address: "ok" for address in addresses}
        self.library = {address: True for address in addresses}
        self.errors: dict[str, Exception] = {}
        self.views: dict[str, str] = {}
        self.seeds = [(a.rpartition(":")[0], int(a.rpartition(":")[2])) for a in addresses]
        self.loads: list[tuple[str, str, bool]] = []  # (address, code, replace)
        self.client.custom_command.side_effect = self._custom_command
        self.client.function_list.side_effect = self._function_list
        self.client.function_load.side_effect = self._function_load

    def store(self) -> ValkeyStore:
        return ValkeyStore(self.client, self.seeds)

    def nodes_reply(self) -> str:
        """CLUSTER NODES: one slot range per primary, each with one replica."""
        lines = []
        for i, address in enumerate(self.state):
            lines.append(
                f"id{i} {address}@1{address.rpartition(':')[2]} master - 0 0 {i + 1} connected "
                f"{i * 100}-{i * 100 + 99}"
            )
            lines.append(f"rid{i} 10.0.0.{i}:6379@16379 slave id{i} 0 0 {i + 1} connected")
        return "\n".join(lines) + "\n"

    def _node(self, route: Route | None) -> str:
        assert isinstance(route, ByAddressRoute), route
        address = f"{route.host}:{route.port}"
        if address in self.errors:
            raise self.errors[address]
        return address

    def _custom_command(self, args: list[str], route: Route | None = None) -> Any:
        address = self._node(route)
        if args == ["CLUSTER", "NODES"]:
            return self.views.get(address, self.nodes_reply()).encode()
        if args == ["CLUSTER", "INFO"]:
            return f"cluster_enabled:1\r\ncluster_state:{self.state[address]}\r\n".encode()
        raise AssertionError(f"unexpected command {args}")

    def _function_list(self, pattern: str, route: Route | None = None) -> Any:
        assert pattern == "ratelimit"
        return [LIBRARY] if self.library[self._node(route)] else []

    def _function_load(self, code: str, replace: bool = False, route: Route | None = None) -> bytes:
        address = self._node(route)
        self.loads.append((address, code, replace))
        self.library[address] = True
        return b"ratelimit"
