from __future__ import annotations

import asyncio
import logging
import time

import httpx

from .membership import PodWatch, running_watch
from .scaling import Autoscaler, ScalingPolicy, prometheus_samples

log = logging.getLogger(__name__)


class ScaleController:
    def __init__(self, watch: PodWatch, policy: ScalingPolicy, prometheus_url: str, namespace: str):
        self.watch = watch
        self.autoscaler = Autoscaler(policy)
        self.scale_path = f"/apis/apps/v1/namespaces/{namespace}/statefulsets/cache-nodes/scale"
        self.prometheus_url = prometheus_url
        self.last_scale = float("-inf")
        self.previous_count: int | None = None
        self.previous_membership = None

    async def reconcile(self) -> None:
        current = self.watch.current
        if current is not self.previous_membership:
            self.autoscaler.reset()
            self.previous_membership = current
        if current is None:
            return
        api = self.watch.api
        response = await api.get(self.scale_path)
        response.raise_for_status()
        scale = response.json()
        desired = scale["spec"]["replicas"]
        now = time.monotonic()
        if self.previous_count is not None and desired != self.previous_count:
            self.autoscaler.reset()
            self.last_scale = now
        self.previous_count = desired
        expected_names = {f"cache-nodes-{ordinal}" for ordinal in range(desired)}
        if scale["status"]["replicas"] != desired or current.pods.keys() != expected_names:
            self.autoscaler.reset()
            return

        if desired == 0:
            # A manually scaled-to-zero cache has no metrics to query.
            step = 1
        else:
            cpu, memory = await prometheus_samples(api, self.prometheus_url, tuple(current.pods.values()))
            if self.watch.current is not current:
                self.autoscaler.reset()
                return
            step = self.autoscaler.decide(cpu, memory, count=desired, last_scale=self.last_scale, now=now)
        if step == 0:
            return

        # Scale carries the resourceVersion from GET so a competing edit causes a conflict.
        target = desired + step
        scale["spec"]["replicas"] = target
        response = await api.put(self.scale_path, json=scale)
        response.raise_for_status()
        self.last_scale = time.monotonic()
        self.previous_count = target
        log.info("Scaled cache StatefulSet from %s to %s pods", desired, target)

    async def run(self, interval: float) -> None:
        async with running_watch(self.watch):
            while True:
                try:
                    await self.reconcile()
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                    self.autoscaler.reset()
                    log.warning("Autoscaling paused: %s", exc)
                await asyncio.sleep(interval)
