"""Run inside the router container with the README's local verification thresholds."""
import asyncio
import uuid

import httpx

from hash_ring import ConsistentHashRing


async def wait_settled(client, count):
    async with asyncio.timeout(480):
        while True:
            state = (await client.get("/internal/placement")).raise_for_status().json()
            if (len(state["active"]) == count and len(state["observed"]) == count
                    and not state["moving"] and not state["draining"]):
                return state
            await asyncio.sleep(1)


async def verify():
    four = ConsistentHashRing()
    for ordinal in range(4):
        four.add_node(f"cache-{ordinal}")
    prefix = uuid.uuid4().hex
    key = next(k for i in range(1000) if four.owner(k := f"{prefix}-{i}") == "cache-3")
    path = f"/cache/{key}"
    async with httpx.AsyncClient(base_url="http://router:8000", timeout=20, trust_env=False) as client:
        await wait_settled(client, 3)
        (await client.put(path, json={"value": "before-scale"})).raise_for_status()
        settled = asyncio.create_task(wait_settled(client, 4))
        try:
            while not settled.done():
                for response in await asyncio.gather(*(client.get(path) for _ in range(12))):
                    assert response.raise_for_status().json()["value"] == "before-scale"
                await asyncio.sleep(0.005)
            state = await settled
        finally:
            settled.cancel()
            await asyncio.gather(settled, return_exceptions=True)
        pair = state["pairs"]["cache-3"]
        for pod in (pair["primary"], pair["replica"]):
            assert (await client.get(f"http://{pod}.cache-headless:8000" + path)).json()["value"] == "before-scale"
        (await client.put(path, json={"value": "written-on-fourth"})).raise_for_status()
        print("Load added the fourth pod; the old value migrated there. Updated the value.", flush=True)
        remaining = await wait_settled(client, 3)
        assert (await client.get(path)).raise_for_status().json()["value"] == "written-on-fourth"
        three = ConsistentHashRing()
        for node in remaining["active"]:
            three.add_node(node)
        replica = remaining["pairs"][three.owner(key)]["replica"]
        assert (await client.get(f"http://{replica}.cache-headless:8000" + path)).json()["value"] == "written-on-fourth"
        print("Idle load drained and removed the fourth pod; the acknowledged update survived.", flush=True)


if __name__ == "__main__":
    asyncio.run(verify())
