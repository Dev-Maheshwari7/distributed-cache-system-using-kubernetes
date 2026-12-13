"""Run in the router of an isolated three-pair cluster. Stop the printed pod when prompted."""
import time
from uuid import uuid4

import httpx

from hash_ring import ConsistentHashRing


def wait_for(check):
    for _ in range(120):
        try:
            if result := check():
                return result
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise TimeoutError("Failover check timed out")


def verify(client):
    def placement():
        return client.get("/internal/placement").raise_for_status().json()

    state = placement()
    assert not state["moving"] and not state["draining"] and len(state["active"]) == 3
    ring = ConsistentHashRing()
    for name in state["active"]:
        ring.add_node(name)
    key = uuid4().hex
    owner = ring.owner(key)
    before = state["pairs"][owner]
    assert before["synced"]
    path = "/cache/" + key

    def read(pod):
        return client.get(f"http://{pod}.cache-headless:8000{path}").raise_for_status().json()["value"]

    client.put(path, json={"value": "original"}).raise_for_status()
    wait_for(lambda: read(before["replica"]) == "original")
    print("Replica has the value. Delete primary pod", before["primary"], flush=True)

    def promoted():
        pair = placement()["pairs"].get(owner)
        return pair and pair["primary"] == before["replica"] and pair["epoch"] > before["epoch"]

    wait_for(promoted)
    assert client.get(path).raise_for_status().json()["value"] == "original"
    client.put(path, json={"value": "after-promotion"}).raise_for_status()
    wait_for(lambda: read(before["primary"]) == "after-promotion")
    assert placement()["active"] == state["active"]
    print("Promotion, routed read, new write and replacement resynchronization passed.")


if __name__ == "__main__":
    with httpx.Client(base_url="http://router:8000", timeout=3, trust_env=False) as client:
        verify(client)
