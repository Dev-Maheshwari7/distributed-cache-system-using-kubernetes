import asyncio
import os
import unittest
from unittest.mock import patch

from fastapi import FastAPI, HTTPException

from lru_cache import LruCache
from transfers import Batch, install_transfers


class ImportTests(unittest.TestCase):
    def test_capacity_and_delayed_requests(self):
        cache = LruCache(1)
        cache.put("existing", "keep")
        app = FastAPI()
        with patch.dict(os.environ, CACHE_TRANSFER_TOKEN="test", CACHE_NODE_ID="cache-1"):
            install_transfers(app, cache)
        handler = app.routes[-1].endpoint
        token = cache.token("moved")
        batch = Batch(bucket=token >> 248, ranges=[(token, token)], values={"moved": "fresh"}, serial=2)

        def replace(request):
            return asyncio.run(handler("replace", request, "Bearer test", "cache-1"))

        with self.assertRaises(HTTPException) as refused:
            replace(batch)
        self.assertEqual(refused.exception.status_code, 409)
        self.assertEqual(cache.get("existing"), "keep")
        self.assertEqual(cache.evictions, 0)

        cache.remove("existing")
        replace(batch)
        with self.assertRaises(HTTPException) as delayed:
            replace(batch.model_copy(update={"serial": 1, "values": {}}))
        self.assertEqual(delayed.exception.status_code, 409)
        self.assertEqual(cache.get("moved"), "fresh")


if __name__ == "__main__":
    unittest.main()
