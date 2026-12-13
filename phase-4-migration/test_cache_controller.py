import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import httpx

from controller import Controller
from pairs import choose_primary


class AutoscalingTests(unittest.TestCase):
    def test_promotion_requires_expiry_and_a_synced_copy(self):
        now = datetime.now(timezone.utc)
        lease = SimpleNamespace(spec=SimpleNamespace(
            holder_identity="old", lease_transitions=4, renew_time=now, lease_duration_seconds=16))
        members = {"cache": dict(boot="replacement", epoch=0, synced=False),
                   "replica": dict(boot="standby", epoch=4, synced=True)}
        self.assertIsNone(choose_primary(lease, members, now))
        later = now + timedelta(seconds=17)
        self.assertEqual(choose_primary(lease, members, later), ("replica", 5))
        members["replica"]["synced"] = False
        self.assertIsNone(choose_primary(lease, members, later))

    def setUp(self):
        self.custom = Mock()
        self.obj = {"spec": {"replicas": 3}, "metadata": {"generation": 1, "resourceVersion": "50"}}
        self.custom.get_namespaced_custom_object.return_value = self.obj
        self.state = {
            "active": [f"cache-{i}" for i in range(4)],
            "observed": {f"cache-{i}": f"http://10.0.0.{i+1}:8000" for i in range(4)},
            "moving": False, "failed": False, "draining": [],
        }
        self.api = Mock()
        self.api.read_namespaced_stateful_set_scale.return_value = SimpleNamespace(
            spec=SimpleNamespace(replicas=4), status=SimpleNamespace(replicas=4),
            metadata=SimpleNamespace(resource_version="123"),
        )
        self.drain_status = 200
        self.http = httpx.Client(base_url="http://router", transport=httpx.MockTransport(self.reply))
        self.addCleanup(self.http.close)
        self.controller = Controller(self.api, self.custom, "test", self.http)

    def reply(self, request):
        if request.url.path == "/internal/placement":
            return httpx.Response(200, json=self.state)
        if request.url.path.startswith("/internal/drained/"):
            return httpx.Response(self.drain_status)
        if request.url.path == "/metrics":
            return httpx.Response(200, text="cache_entries 8\ncache_capacity_entries 10\n")
        return httpx.Response(200)

    def test_scale_in_waits_for_capacity(self):
        self.controller.reconcile()
        self.assertEqual(self.custom.patch_namespaced_custom_object_status.call_args.args[-1]["status"]["phase"],
                         "InsufficientCapacity")
        self.api.patch_namespaced_stateful_set_scale.assert_not_called()

    def test_scale_up_advances_only_one_step(self):
        self.obj["spec"]["replicas"] = 8
        self.controller.reconcile()
        self.assertEqual(self.api.patch_namespaced_stateful_set_scale.call_args.args[2]["spec"]["replicas"], 5)

    def test_unsettled_placement_blocks_scale_up(self):
        self.obj["spec"]["replicas"] = 8
        self.state["moving"] = True
        self.controller.reconcile()
        self.api.patch_namespaced_stateful_set_scale.assert_not_called()

    def test_reversed_drain_resumes_node(self):
        self.obj["spec"]["replicas"] = 4
        self.state["draining"] = ["cache-3"]
        from unittest.mock import patch
        with patch.object(self.http, "post", wraps=self.http.post) as post:
            self.controller.reconcile()
            post.assert_called_once_with("/internal/resume/cache-3")
        self.api.patch_namespaced_stateful_set_scale.assert_not_called()

    def test_controller_restart_resumes_only_confirmed_drain(self):
        self.state["draining"] = ["cache-3"]
        self.controller.reconcile()
        self.api.patch_namespaced_stateful_set_scale.assert_not_called()
        self.state["active"].remove("cache-3")
        self.drain_status = 409
        with self.assertRaises(httpx.HTTPStatusError):
            self.controller.reconcile()
        self.api.patch_namespaced_stateful_set_scale.assert_not_called()
        self.drain_status = 200
        self.controller.reconcile()
        self.api.patch_namespaced_stateful_set_scale.assert_called_once_with(
            "cache", "test", {"metadata":{"resourceVersion":"123"}, "spec":{"replicas":3}}, _request_timeout=10
        )


if __name__ == "__main__":
    unittest.main()

