from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256


@dataclass(eq=False)
class _Entry:
    key: str
    value: str
    previous: _Entry | None = field(default=None, repr=False)
    next: _Entry | None = field(default=None, repr=False)


class LruCache:
    """Keep up to `capacity` string entries in order of most recent use."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("Cache capacity must be positive")

        self._capacity = capacity
        self._buckets: list[set[str]] = [set() for _ in range(256)]
        self.evictions = 0
        self._entries: dict[str, _Entry] = {}
        self._most_recent: _Entry | None = None
        self._least_recent: _Entry | None = None

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def capacity(self) -> int:
        return self._capacity

    @staticmethod
    def token(key: str) -> int:
        return int.from_bytes(sha256(f"key:{key}".encode()).digest(), "big")

    def bucket_keys(self, bucket: int):
        return iter(self._buckets[bucket])

    def peek(self, key: str) -> str:
        return self._entries[key].value

    def remove(self, key: str) -> None:
        self._unlink(self._entries.pop(key))
        self._buckets[self.token(key) >> 248].remove(key)

    def get(self, key: str) -> str | None:
        entry = self._entries.get(key)
        if entry is None:
            return None

        self._unlink(entry)
        self._push_front(entry)
        return entry.value

    def snapshot(self):
        values = {}
        entry = self._least_recent
        while entry:
            values[entry.key] = entry.value
            entry = entry.previous
        return values

    def restore(self, values):
        for key in list(self._entries):
            self.remove(key)
        for key, value in values.items():
            self.put(key, value)

    def put(self, key: str, value: str) -> str | None:
        entry = self._entries.get(key)
        if entry is None:
            entry = _Entry(key, value)
            self._entries[key] = entry
            self._buckets[self.token(key) >> 248].add(key)
        else:
            entry.value = value
            self._unlink(entry)

        self._push_front(entry)

        if len(self._entries) > self._capacity:
            oldest = self._least_recent
            assert oldest is not None
            self.remove(oldest.key)
            self.evictions += 1
            return oldest.key

    def _unlink(self, entry: _Entry) -> None:
        if entry.previous is None:
            self._most_recent = entry.next
        else:
            entry.previous.next = entry.next

        if entry.next is None:
            self._least_recent = entry.previous
        else:
            entry.next.previous = entry.previous

        entry.previous = None
        entry.next = None

    def _push_front(self, entry: _Entry) -> None:
        entry.next = self._most_recent
        if self._most_recent is None:
            self._least_recent = entry
        else:
            self._most_recent.previous = entry

        self._most_recent = entry
