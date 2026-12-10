from __future__ import annotations

import bisect
import hashlib


def digest(key: str) -> int:
    raw = key.encode("utf-8")
    return int.from_bytes(hashlib.sha256(b"key\0" + len(raw).to_bytes(4, "big") + raw).digest(), "big")


class ConsistentHashRing:
    def __init__(self, nodes: list[str] | tuple[str, ...], vnodes: int = 256):
        if not 1 <= vnodes <= 4096 or len(set(nodes)) != len(nodes):
            raise ValueError("Invalid virtual-node count or duplicate node")
        self.nodes = tuple(sorted(nodes))
        entries = []
        for node in self.nodes:
            raw = node.encode()
            for index in range(vnodes):
                seed = b"vnode\0" + len(raw).to_bytes(4, "big") + raw + index.to_bytes(4, "big")
                entries.append((int.from_bytes(hashlib.sha256(seed).digest(), "big"), node))
        entries.sort()
        self.tokens = tuple(token for token, _ in entries)
        self.owners = tuple(node for _, node in entries)

    def owner_digest(self, token: int) -> str:
        if not self.tokens:
            raise ValueError("Empty ring")
        return self.owners[bisect.bisect_left(self.tokens, token) % len(self.tokens)]

    def owner(self, key: str) -> str:
        return self.owner_digest(digest(key))
