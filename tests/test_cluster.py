import asyncio
import json

import httpx
import pytest

from dcache.membership import PodWatch, running_watch
from dcache.node import create_app
from dcache.router import HashRingRouter


def pod(ordinal, version, *, ready=True, terminating=False):
    metadata = {"name": f"cache-nodes-{ordinal}", "uid": f"uid-{ordinal}", "resourceVersion": str(version)}
    if terminating:
        metadata["deletionTimestamp"] = "2026-12-03T00:00:00Z"
    return {
        "metadata": metadata,
        "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": str(ready)}]},
    }


class WatchStream(httpx.AsyncByteStream):
    def __init__(self):
        self.events = asyncio.Queue()

    async def __aiter__(self):
        while True:
            kind, payload = await self.events.get()
            yield json.dumps({"type": kind, "object": payload}).encode() + b"\n"
            if kind == "ERROR":
                return


async def wait_for(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.001)


async def test_watch_updates_router_and_relists_after_expiration():
    stream = WatchStream()
    watches = []
    listings = 0

    def handle(request):
        nonlocal listings
        if "/proxy/" in request.url.path:
            return httpx.Response(200, json={"pod": request.url.path.split("/")[-4],
                                            "key": request.url.params["key"],
                                            "uid": request.headers["x-cache-node-uid"]})
        if request.url.params.get("watch") == "true":
            watches.append(request.url.params["resourceVersion"])
            return httpx.Response(200, stream=stream)
        assert request.url.params["labelSelector"] == "app=cache-node"
        listings += 1
        items = [pod(0, 10)]
        if listings == 2:
            items.append(pod(2, 20))
        return httpx.Response(200, json={"items": items, "metadata": {"resourceVersion": str(listings * 10)}})

    async with httpx.AsyncClient(base_url="http://api", transport=httpx.MockTransport(handle)) as client:
        watch = PodWatch(client, "dcsk8")
        router = HashRingRouter(watch)
        async with running_watch(watch):
            await wait_for(lambda: watches == ["10"])
            original = watch.current
            await stream.events.put(("ADDED", pod(1, 11, ready=False)))
            await wait_for(lambda: len(watch.pods) == 2)
            assert watch.current is original

            await stream.events.put(("MODIFIED", pod(1, 12)))
            await wait_for(lambda: len(watch.current.pods) == 2)
            key = next(f"../雪/{index}?" for index in range(100)
                       if watch.current.ring.owner(f"../雪/{index}?") == "cache-nodes-1")
            response = await router.request("GET", key)
            assert response.json() == {"pod": "cache-nodes-1:8000", "uid": "uid-1", "key": key}

            await stream.events.put(("MODIFIED", pod(1, 13, terminating=True)))
            await wait_for(lambda: len(watch.current.pods) == 1)
            assert (await router.request("GET", key)).json()["uid"] == "uid-0"
            await stream.events.put(("DELETED", pod(1, 14, terminating=True)))
            await wait_for(lambda: len(watch.pods) == 1)

            await stream.events.put(("ERROR", {"code": 410}))
            await wait_for(lambda: watch.current is None)
            with pytest.raises(RuntimeError, match="No ready cache pods"):
                await router.request("GET", key)
            await wait_for(lambda: watches == ["10", "20"])
            assert watch.current.ring.nodes == ("cache-nodes-0", "cache-nodes-2")


async def test_node_crud_metrics_and_replaced_pod():
    transport = httpx.ASGITransport(app=create_app(max_bytes=1000, node_id="uid-1"))
    async with httpx.AsyncClient(base_url="http://node", transport=transport) as client:
        params = {"key": "../unicode/雪?"}
        response = await client.put("/v1/cache", params=params, json={"value": {"arbitrary": 1}})
        assert response.status_code == 200
        assert (await client.get("/v1/cache", params=params)).json()["value"] == {"arbitrary": 1}
        rejected = await client.delete("/v1/cache", params=params, headers={"X-Cache-Node-UID": "old"})
        assert rejected.status_code == 503
        response = await client.get("/metrics")
        assert 'cache_capacity_bytes{node_id="uid-1"} 1000.0' in response.text
        assert 'process_cpu_seconds_total{node_id="uid-1"}' in response.text
        assert (await client.delete("/v1/cache", params=params)).status_code == 204
        assert (await client.get("/v1/cache", params=params)).status_code == 404
