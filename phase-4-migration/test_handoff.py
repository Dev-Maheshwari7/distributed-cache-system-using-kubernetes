"""Run with the router requirements and phase-2-cache-router on PYTHONPATH."""
import asyncio
import hashlib
import tempfile
import unittest
from pathlib import Path

import httpx

from migration import Migration


class HandoffTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, failure):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "placement.db"
        migration = Migration(path, "test")
        hosts = {name: httpx.URL(f"http://{name}") for name in ("a", "b", "c")}
        stores = {name: {} for name in hosts}
        migration.discover({n: hosts[n] for n in ("a", "b")})
        await migration.reconcile(None)
        expected = {f"item-{i}": str(i) for i in range(120)}
        for key, value in expected.items():
            stores[migration.old.owner(key)][key] = value

        paused = asyncio.Event()
        proceed = asyncio.Event()
        moving = []
        failed = False

        async def rpc(client, node, address, action, bucket, spans, values=None):
            nonlocal failed
            selected = {}
            for key, value in stores[node].items():
                token = int.from_bytes(hashlib.sha256(f"key:{key}".encode()).digest(), "big")
                if any(lo <= token <= hi for lo, hi in spans):
                    selected[key] = value
            if action == "export":
                if selected and not moving:
                    moving.append(next(iter(selected)))
                    paused.set()
                    await proceed.wait()
                return selected
            if not failed and ((failure == "capacity" and values) or
                               (failure == "cleanup" and selected and values is None)):
                failed = True
                raise httpx.RequestError("simulated transfer failure")
            for key in selected:
                del stores[node][key]
            stores[node].update(values or {})

        migration.rpc = rpc
        migration.discover(hosts)
        work = asyncio.create_task(migration.reconcile(None))
        await asyncio.wait_for(paused.wait(), 3)
        key = moving[0]

        async def write():
            async with migration.route(key) as url:
                stores[url.host][key] = "updated"
        writer = asyncio.create_task(write())
        await asyncio.sleep(0)
        self.assertFalse(writer.done())
        proceed.set()
        with self.assertRaises(httpx.RequestError):
            await work
        await writer
        expected[key] = "updated"
        migration.db.close()

        recovered = Migration(path, "test")
        recovered.discover(hosts)
        recovered.rpc = rpc
        await recovered.reconcile(None)
        for key, value in expected.items():
            async with recovered.route(key) as url:
                self.assertEqual(stores[url.host][key], value)
            self.assertEqual(sum(key in entries for entries in stores.values()), 1)
        recovered.db.close()

    async def test_retry_after_destination_refusal(self):
        await self.exercise("capacity")

    async def test_restart_after_cutover_before_cleanup(self):
        await self.exercise("cleanup")


if __name__ == "__main__":
    unittest.main()
