from dcache import engine
from dcache.ring import ConsistentHashRing


def test_ring_only_moves_keys_to_or_from_changed_member():
    two = ConsistentHashRing(["cache-nodes-1", "cache-nodes-0"])
    three = ConsistentHashRing([*two.nodes, "cache-nodes-2"])
    assert two.tokens == ConsistentHashRing(list(two.nodes)).tokens
    assert two.owner_digest(two.tokens[-1] + 1) == two.owners[0]
    moved = 0
    for index in range(500):
        key = str(index)
        before, after = two.owner(key), three.owner(key)
        if before != after:
            assert after == "cache-nodes-2"
            moved += 1
    assert 0 < moved < 500


def test_lru_and_expiration(monkeypatch):
    now = 100.0

    class Clock:
        @staticmethod
        def time():
            return now

    monkeypatch.setattr(engine, "time", Clock)
    cache = engine.CacheEngine(520)
    cache.put("a", b"1", 60)
    cache.put("b", b"2", 60)
    assert cache.get("a").payload == b"1"
    cache.put("c", b"3", 10)
    assert cache.get("b") is None
    now = 111.0
    cache.expire()
    assert cache.live_bytes == cache.cost("a", b"1")
    assert list(cache.records) == ["a"]
