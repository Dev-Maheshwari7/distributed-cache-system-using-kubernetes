"""Run inside the router container in an idle, three-pair acceptance cluster."""

import time
from uuid import uuid4

import httpx


def query(client, expression):
    response = client.get("http://prometheus:9090/api/v1/query", params={"query": expression})
    response.raise_for_status()
    return response.json()["data"]["result"]


def total(client, expression):
    result = query(client, f"sum({expression})")
    return float(result[0]["value"][1]) if result else 0


def wait_until(check, message):
    for _ in range(60):
        if check():
            return
        time.sleep(1)
    raise AssertionError(message)


def verify(client):
    def targets_ready():
        targets = query(client, 'up{job=~"cache-node|cache-router"} == 1')
        cache_pods = {t["metric"]["pod"] for t in targets if t["metric"]["job"] == "cache-node"}
        return cache_pods == {f"{side}-{i}" for side in ("cache", "replica") for i in range(3)} and len(targets) == 7

    wait_until(targets_ready, "Expected three pairs and one healthy router")
    assert len(query(client, 'process_resident_memory_bytes{job="cache-node"} > 0')) == 6
    wait_until(lambda: total(client, "cache_primary") == total(client, "cache_replica_synced") == 3,
               "Expected three primaries and three synchronized replicas")
    expected = {
        "cache_hits_total": 10,
        "cache_misses_total": 5,
        'http_requests_total{job="cache-router",handler="/cache/{key}"}': 16,
        'http_requests_total{job="cache-node",handler="/cache/{key}"}': 16,
    }
    before = {metric: total(client, metric) for metric in expected}
    url = f"http://router:8000/cache/metrics-{uuid4().hex}"
    assert client.put(url, json={"value": "test"}).status_code == 204
    for _ in range(10):
        assert client.get(url).json() == {"value": "test"}
    for _ in range(5):
        assert client.get(url + "-absent").status_code == 404

    def counts_match():
        return all(total(client, m) - before[m] == n for m, n in expected.items())

    wait_until(counts_match, "Scraped request, hit or miss counts differed from the workload")
    for job in ("cache-node", "cache-router"):
        assert total(client, f'http_request_duration_seconds_count{{job="{job}"}}') >= 16
    print("Seven healthy targets. Three pairs, 16 requests at each layer, 10 hits and 5 misses.")


if __name__ == "__main__":
    with httpx.Client(timeout=5, trust_env=False) as client:
        verify(client)
