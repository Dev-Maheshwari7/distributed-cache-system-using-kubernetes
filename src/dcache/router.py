from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from urllib.parse import quote

import httpx

from .membership import PodWatch, running_watch


class HashRingRouter:
    def __init__(self, watch: PodWatch):
        self.watch = watch

    async def request(self, method: str, key: str, **kwargs) -> httpx.Response:
        if not key or len(key.encode("utf-8")) > 1024:
            raise ValueError("Cache keys must be 1 to 1024 UTF-8 bytes")
        current = self.watch.current
        if current is None or not current.ring.nodes:
            raise RuntimeError("No ready cache pods in the hash ring")
        owner = current.ring.owner(key)
        headers = dict(kwargs.pop("headers", {}) or {})
        headers["X-Cache-Node-UID"] = current.pods[owner]
        # Send the key in a query parameter so slashes and dot segments survive API proxying.
        return await self.watch.api.request(method, f"{self.watch.path}/{quote(owner)}:8000/proxy/v1/cache",
                                            params={"key": key}, headers=headers, **kwargs)


@asynccontextmanager
async def open_router(api_url: str = "http://127.0.0.1:8001", namespace: str = "dcsk8"):
    async with httpx.AsyncClient(base_url=api_url, trust_env=False) as client:
        watch = PodWatch(client, namespace)
        async with running_watch(watch):
            await asyncio.wait_for(watch.synced.wait(), timeout=10)
            yield HashRingRouter(watch)
