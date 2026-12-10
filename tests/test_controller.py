import json

import httpx
import pytest
from test_cluster import pod

from dcache.controller import ScaleController
from dcache.membership import PodWatch
from dcache.scaling import Autoscaler, ScalingPolicy


def test_autoscaler_hysteresis_and_unknown_metrics():
    scaler = Autoscaler(ScalingPolicy(out_window=2, in_window=5, out_cooldown=0, in_cooldown=0))

    def decide(now, cpu, memory):
        return scaler.decide(cpu, memory, count=2, last_scale=0, now=now)

    assert decide(1, [0.9, 0.3], [0.3, 0.3]) == 0
    assert decide(4, [0.9, 0.3], [0.3, 0.3]) == 1
    assert decide(5, [], []) == 0
    assert decide(10, [0.1, 0.1], [0.2, 0.2]) == 0
    assert decide(16, [0.1, 0.1], [0.2, 0.2]) == -1


async def test_controller_scales_up_waits_for_membership_then_scales_down():
    desired = 1
    observed = 1
    high = True
    writes = []
    queries = []

    def handle(request):
        nonlocal desired
        if request.url.path.endswith("/scale"):
            if request.method == "PUT":
                payload = json.loads(request.content)
                assert payload["metadata"]["resourceVersion"] == "7"
                desired = payload["spec"]["replicas"]
                writes.append(desired)
            return httpx.Response(200, json={
                "metadata": {"resourceVersion": "7"}, "spec": {"replicas": desired},
                "status": {"replicas": observed},
            })
        query = request.url.params["query"]
        queries.append(query)
        assert "<= 45" in query
        value = 0.8 if high else 0.1
        return httpx.Response(200, json={"status": "success", "data": {"result": [
            {"metric": {"node_id": f"uid-{ordinal}"}, "value": [100, str(value)]}
            for ordinal in range(observed)
        ]}})

    async with httpx.AsyncClient(base_url="http://api", transport=httpx.MockTransport(handle)) as client:
        watch = PodWatch(client, "dcsk8")
        watch.pods["cache-nodes-0"] = pod(0, 1)
        watch.publish()
        policy = ScalingPolicy(out_window=0, in_window=0, out_cooldown=0, in_cooldown=0)
        controller = ScaleController(watch, policy, "/prometheus", "dcsk8")
        await controller.reconcile()
        assert writes == [2]
        await controller.reconcile()
        assert len(queries) == 2

        observed = 2
        high = False
        watch.pods["cache-nodes-1"] = pod(1, 2)
        watch.publish()
        await controller.reconcile()
        assert writes == [2, 1]


async def test_controller_skips_scaling_with_missing_metrics():
    def handle(request):
        assert request.method == "GET"
        if request.url.path.endswith("/scale"):
            return httpx.Response(200, json={"spec": {"replicas": 1}, "status": {"replicas": 1}})
        return httpx.Response(200, json={"status": "success", "data": {"result": []}})

    async with httpx.AsyncClient(base_url="http://api", transport=httpx.MockTransport(handle)) as client:
        watch = PodWatch(client, "dcsk8")
        watch.pods["cache-nodes-0"] = pod(0, 1)
        watch.publish()
        controller = ScaleController(watch, ScalingPolicy(out_window=0), "/prometheus", "dcsk8")
        with pytest.raises(ValueError, match="Missing or stale"):
            await controller.reconcile()
