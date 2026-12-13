import os
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from lru_cache import LruCache
from replication import Grant, Replication, Update


class ReplicationTests(unittest.TestCase):
    def setUp(self):
        with patch.dict(os.environ, CACHE_NODE_ID="replica-0", CACHE_TRANSFER_TOKEN="test"):
            self.member = Replication(LruCache(2))
        self.grant = Grant(boot=self.member.boot, epoch=1, primary=False, expires=time.time() + 10,
                           peer="http://cache-0", peer_boot="source")
        self.member.assign(self.grant)

    def update(self, seq, **fields):
        return self.member.apply(Update(boot=self.member.boot, source="source", epoch=1,
                                        sequence=seq, **fields))

    def test_eviction_replay_and_gap(self):
        self.update(1, snapshot={"a": "one", "b": "two"})
        self.update(2, changes=[{"b": None, "c": "three"}])
        self.update(1, snapshot={"a": "stale"})
        with self.assertRaises(HTTPException):
            self.update(4, changes=[{"a": "missed a write"}])
        self.assertEqual(self.member.cache.snapshot(), {"a": "one", "c": "three"})
        self.update(4, snapshot={"new": "snapshot"})
        self.assertEqual(self.member.cache.snapshot(), {"new": "snapshot"})

    def test_promotion_fences_old_messages_and_expires(self):
        self.update(1, snapshot={"k": "v"})
        self.member.assign(self.grant.model_copy(update={"epoch": 2, "primary": True}))
        self.member.check_primary("2")
        with self.assertRaises(HTTPException):
            self.member.check_primary("1")
        with self.assertRaises(HTTPException):
            self.update(2, changes=[{"k": "obsolete"}])
        with self.assertRaises(HTTPException):
            self.member.assign(self.grant)
        self.assertEqual(self.member.cache.get("k"), "v")
        with patch("replication.time.time", return_value=self.grant.expires + 1):
            with self.assertRaises(HTTPException):
                self.member.check_primary("2")


if __name__ == "__main__":
    unittest.main()
