from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

import httpx

from .ring import ConsistentHashRing

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Membership:
    ring: ConsistentHashRing
    pods: Mapping[str, str]  # StatefulSet pod name -> pod UID


class PodWatch:
    def __init__(self, api: httpx.AsyncClient, namespace: str):
        self.api = api
        self.path = f"/api/v1/namespaces/{namespace}/pods"
        self.selector = {"labelSelector": "app=cache-node"}
        self.current: Membership | None = None
        self.synced = asyncio.Event()
        self.pods: dict[str, dict] = {}

    def publish(self) -> None:
        ready = {}
        for name, pod in self.pods.items():
            status = pod.get("status", {})
            if (not pod["metadata"].get("deletionTimestamp") and status.get("phase") == "Running"
                    and any(condition["type"] == "Ready" and condition["status"] == "True"
                            for condition in status.get("conditions", []))):
                ready[name] = pod["metadata"]["uid"]

        if self.current is None or ready != self.current.pods:
            self.current = Membership(ConsistentHashRing(list(ready)), MappingProxyType(ready))
            log.info("Ready cache pods %s", ", ".join(self.current.ring.nodes) or "(none)")
        self.synced.set()

    async def run(self) -> None:
        version = None
        while True:
            try:
                if version is None:
                    response = await self.api.get(self.path, params=self.selector)
                    response.raise_for_status()
                    result = response.json()
                    self.pods = {pod["metadata"]["name"]: pod for pod in result["items"]}
                    version = result["metadata"]["resourceVersion"]
                    self.publish()

                # Watch from the list or last event to cover changes between HTTP requests.
                params = self.selector | {
                    "watch": "true", "resourceVersion": version,
                    "allowWatchBookmarks": "true", "timeoutSeconds": "30",
                }
                async with self.api.stream("GET", self.path, params=params, timeout=40) as response:
                    response.raise_for_status()
                    async for line in response.aiter_lines():
                        if not line:
                            continue
                        event = json.loads(line)
                        kind, pod = event["type"], event["object"]
                        if kind == "ERROR":
                            raise ValueError(f"Kubernetes watch returned {pod.get('code')}")
                        version = pod["metadata"]["resourceVersion"]
                        if kind == "BOOKMARK":
                            continue
                        name = pod["metadata"]["name"]
                        if kind == "DELETED":
                            self.pods.pop(name, None)
                        elif kind in ("ADDED", "MODIFIED"):
                            self.pods[name] = pod
                        self.publish()
            except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                # A 410 or broken stream requires a fresh snapshot before routing again.
                self.current = None
                self.synced.clear()
                version = None
                log.warning("Cache membership unavailable, retrying: %s", exc)
                await asyncio.sleep(1)


@asynccontextmanager
async def running_watch(watch: PodWatch):
    task = asyncio.create_task(watch.run())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
