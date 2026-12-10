from hashlib import sha256

from sortedcontainers import SortedList


class ConsistentHashRing:
    """Map each key to the node at the next clockwise position."""

    def __init__(self, virtual_nodes: int = 128) -> None:
        if virtual_nodes < 1:
            raise ValueError("Virtual nodes per physical node must be positive")

        self._virtual_nodes = virtual_nodes
        self._positions = SortedList()
        self._nodes: dict[str, list[tuple[int, str]]] = {}

    def add_node(self, node_id: str) -> None:
        if not node_id:
            raise ValueError("Node ID must be non-empty")
        if node_id in self._nodes:
            return

        positions = [
            (self._hash(f"vnode:{replica}:{node_id}"), node_id)
            for replica in range(self._virtual_nodes)
        ]
        for position in positions:
            self._positions.add(position)
        self._nodes[node_id] = positions

    def remove_node(self, node_id: str) -> None:
        for position in self._nodes.pop(node_id, []):
            self._positions.remove(position)

    def owner(self, key: str) -> str:
        if not self._positions:
            raise ValueError("The hash ring has no nodes")

        token = self._hash(f"key:{key}")
        return self.owner_token(token)

    def boundaries(self):
        return (token for token, _ in self._positions)

    def owner_token(self, token: int) -> str:
        index = self._positions.bisect_left((token, ""))
        # Past the last position, continue from the beginning of the ring.
        return self._positions[index % len(self._positions)][1]

    @staticmethod
    def _hash(value: str) -> int:
        return int.from_bytes(sha256(value.encode("utf-8")).digest(), "big")
