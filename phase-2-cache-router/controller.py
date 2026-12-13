"""Reconcile one CacheCluster with its StatefulSet after safe range handoffs."""
import logging
import time
from pathlib import Path

import httpx
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from prometheus_client.parser import text_string_to_metric_families
from urllib3.exceptions import HTTPError

LOG = logging.getLogger("cache-controller")
GROUP = "cache.dcsk8.io"
VERSION = "v1alpha1"


class Controller:
    def __init__(self, apps, custom, namespace, http):
        self.apps = apps
        self.custom = custom
        self.namespace = namespace
        self.resource = (GROUP, VERSION, namespace, "cacheclusters", "cache")
        self.http = http

    def fits(self, endpoints, departing):
        # Read the existing node gauges directly. Prometheus can be offline.
        slots = {}
        for name, origin in endpoints.items():
            body = self.http.get(origin.rstrip("/") + "/metrics").raise_for_status().text
            gauges = {s.name: s.value for family in text_string_to_metric_families(body)
                      for s in family.samples if s.name in ("cache_entries", "cache_capacity_entries")}
            slots[name] = (gauges["cache_entries"], gauges["cache_capacity_entries"])
        return all(cap - used >= slots[departing][0] for name, (used, cap) in slots.items() if name != departing)

    def reconcile(self):
        obj = self.custom.get_namespaced_custom_object(*self.resource, _request_timeout=10)
        desired = obj["spec"]["replicas"]
        scale = self.apps.read_namespaced_stateful_set_scale("cache", self.namespace, _request_timeout=10)
        count = scale.spec.replicas
        actual = scale.status.replicas or 0
        state = self.http.get("/internal/placement").raise_for_status().json()
        pairs = state.get("pairs", {})
        selector = "app=cache-node"
        if "pairs" in state:
            primaries = sorted(pair["primary"] for pair in pairs.values())
            selector = "statefulset.kubernetes.io/pod-name in (" + ",".join(primaries or ["unavailable"]) + ")"
            # The cache StatefulSet is the durable count. Repair a partial resize on every pass.
            replicas = self.apps.read_namespaced_stateful_set_scale("replica", self.namespace, _request_timeout=10)
            if replicas.spec.replicas != count:
                self.apps.patch_namespaced_stateful_set_scale(
                    "replica", self.namespace, {"metadata": {"resourceVersion": replicas.metadata.resource_version},
                                                "spec": {"replicas": count}}, _request_timeout=10)
        phase = self.step(desired, count, actual, state, scale)
        status = {"replicas": actual, "selector": selector, "phase": phase,
                  "observedGeneration": obj["metadata"]["generation"]}
        if status != obj.get("status"):
            self.custom.patch_namespaced_custom_object_status(
                *self.resource, {"metadata": {"resourceVersion": obj["metadata"]["resourceVersion"]},
                                 "status": status}, _request_timeout=10)
            LOG.info("Desired=%d actual=%d phase=%s", desired, actual, phase)

    def step(self, desired, count, actual, state, scale):
        expected = {f"cache-{i}" for i in range(count)}
        if state["failed"]:
            return "MigrationFailed"
        if "pairs" in state and any(not state["pairs"].get(n, {}).get("synced") for n in expected):
            return "Replicating"
        if actual != count or set(state["observed"]) != expected or state["moving"]:
            return "Reconciling"
        last = f"cache-{count-1}"
        def resize(size):
            self.apps.patch_namespaced_stateful_set_scale(
                "cache", self.namespace, {"metadata": {"resourceVersion": scale.metadata.resource_version},
                                         "spec": {"replicas": size}}, _request_timeout=10)

        if state["draining"]:
            if last not in state["draining"]:
                return "Reconciling"
            if state["draining"] == [last] and desired >= count:
                self.http.post(f"/internal/resume/{last}").raise_for_status()
                return "Reconciling"
            if state["draining"] == [last] and set(state["active"]) == expected - {last} and count > desired:
                self.http.get(f"/internal/drained/{last}").raise_for_status()
                resize(count - 1)
            return "Draining"
        if set(state["active"]) != expected:
            return "Reconciling"
        if desired > count:
            resize(count + 1)
            return "AddingPod"
        if desired < count:
            if not self.fits(state["observed"], last):
                return "InsufficientCapacity"
            self.http.post(f"/internal/drain/{last}").raise_for_status()
            return "Draining"
        return "Ready"


def main():
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    config.load_incluster_config()
    namespace = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read_text().strip()
    with client.ApiClient() as api, httpx.Client(base_url="http://127.0.0.1:8000", timeout=8, trust_env=False) as http:
        controller = Controller(client.AppsV1Api(api), client.CustomObjectsApi(api), namespace, http)
        while True:
            try:
                controller.reconcile()
            except (httpx.HTTPError, ApiException, HTTPError, OSError, ValueError, KeyError) as exc:
                LOG.warning("Reconciliation paused: %s", exc)
            time.sleep(3)


if __name__ == "__main__":
    main()
