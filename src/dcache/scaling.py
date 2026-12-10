from __future__ import annotations

import math
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class ScalingPolicy:
    minimum: int = 1
    maximum: int = 5
    high_cpu: float = 0.70
    low_cpu: float = 0.30
    high_memory: float = 0.75
    low_memory: float = 0.40
    out_window: float = 120
    in_window: float = 900
    out_cooldown: float = 300
    in_cooldown: float = 1200


class Autoscaler:
    def __init__(self, policy: ScalingPolicy):
        self.policy = policy
        self.high_since: float | None = None
        self.low_since: float | None = None

    def reset(self) -> None:
        self.high_since = self.low_since = None

    def decide(self, cpu: list[float], memory: list[float], *, count: int, last_scale: float, now: float) -> int:
        if (count <= 0 or len(cpu) != count or len(memory) != count
                or any(not math.isfinite(value) or value < 0 for value in cpu + memory)):
            self.reset()
            return 0
        p = self.policy
        if count < p.minimum:
            return 1
        if count > p.maximum:
            return -1
        high = max(cpu) > p.high_cpu or max(memory) > p.high_memory
        low = max(cpu) < p.low_cpu and max(memory) < p.low_memory
        self.high_since = (now if self.high_since is None else self.high_since) if high else None
        self.low_since = (now if self.low_since is None else self.low_since) if low else None
        if (self.high_since is not None and now - self.high_since >= p.out_window
                and now - last_scale >= p.out_cooldown and count < p.maximum):
            self.reset()
            return 1
        if (self.low_since is not None and now - self.low_since >= p.in_window
                and now - last_scale >= p.in_cooldown and count > p.minimum
                and sum(memory) / (count - 1) < 0.65 and sum(cpu) / (count - 1) < 0.60):
            self.reset()
            return -1
        return 0


async def prometheus_samples(
    client: httpx.AsyncClient, url: str, expected: tuple[str, ...],
) -> tuple[list[float], list[float]]:
    """Read a fresh CPU and memory sample for every ready pod UID."""
    cpu = 'process_cpu_seconds_total{job="cache-nodes"}'
    used = 'cache_live_bytes{job="cache-nodes"}'
    capacity = 'cache_capacity_bytes{job="cache-nodes"}'
    queries = (
        f"rate({cpu}[2m]) and (time() - timestamp({cpu}) <= 45)",
        f"({used} / {capacity}) and (time() - timestamp({used}) <= 45)"
        f" and (time() - timestamp({capacity}) <= 45)",
    )
    output = []
    for query in queries:
        response = await client.get(url.rstrip("/") + "/api/v1/query", params={"query": query})
        response.raise_for_status()
        result = response.json()
        if result.get("status") != "success" or result.get("warnings"):
            raise ValueError("Prometheus measurements unavailable")
        samples = {}
        for item in result["data"]["result"]:
            identity = item["metric"].get("node_id")
            if identity in expected:
                value = float(item["value"][1])
                if identity in samples or not math.isfinite(value) or value < 0:
                    raise ValueError("Duplicate or invalid CPU/memory measurement")
                samples[identity] = value
        if set(samples) != set(expected):
            raise ValueError("Missing or stale CPU/memory measurements")
        output.append([samples[node] for node in expected])
    return output[0], output[1]
