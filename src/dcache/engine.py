from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass


@dataclass(frozen=True)
class Record:
    payload: bytes
    expires_at: float
    version: int


class CacheEngine:
    """A byte-bounded LRU with per-entry expiry."""

    def __init__(self, max_bytes: int):
        if max_bytes <= 0:
            raise ValueError("Cache capacity must be positive")
        self.max_bytes = max_bytes
        self.records: OrderedDict[str, Record] = OrderedDict()
        self.live_bytes = 0
        self.version = 0

    @staticmethod
    def cost(key: str, payload: bytes) -> int:
        return len(key.encode("utf-8")) + len(payload) + 256

    def get(self, key: str) -> Record | None:
        record = self.records.get(key)
        if record is not None and record.expires_at <= time.time():
            self.remove(key)
            return None
        if record is not None:
            self.records.move_to_end(key)
        return record

    def put(self, key: str, payload: bytes, ttl: float) -> Record:
        cost = self.cost(key, payload)
        if cost > self.max_bytes:
            raise ValueError("Value exceeds cache capacity")
        self.remove(key)
        while self.live_bytes + cost > self.max_bytes:
            oldest_key, oldest = self.records.popitem(last=False)
            self.live_bytes -= self.cost(oldest_key, oldest.payload)
        self.version += 1
        record = Record(payload, time.time() + ttl, self.version)
        self.records[key] = record
        self.live_bytes += cost
        return record

    def remove(self, key: str) -> None:
        record = self.records.pop(key, None)
        if record is not None:
            self.live_bytes -= self.cost(key, record.payload)

    def expire(self) -> None:
        now = time.time()
        for key in [key for key, record in self.records.items() if record.expires_at <= now]:
            self.remove(key)
