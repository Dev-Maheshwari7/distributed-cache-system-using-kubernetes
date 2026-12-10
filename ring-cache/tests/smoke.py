"""Run against a fresh three-node demo before enabling the HPA."""
import json
import sys
import time
import uuid
from urllib.error import HTTPError
from urllib.request import Request, urlopen

base = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"
prefix = "smoke-" + uuid.uuid4().hex[:10] + "-"
keys = [prefix + str(i) for i in range(64)]


def api(path, body=None):
    req = Request(base + path, headers={"Content-Type": "application/json"},
                  data=None if body is None else json.dumps(body).encode())
    with urlopen(req, timeout=15) as response:
        return json.load(response)


def item(op, key, value=""):
    return api("/api/item", {"op": op, "key": key, "value": value})


def wait_nodes(count):
    for _ in range(90):
        try:
            state = api("/api/cluster")
            if len(state["nodes"]) == count:
                return state
        except HTTPError as error:
            if error.code != 503:
                raise
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {count} nodes")


def read_all():
    owners = {}
    for key in keys:
        result = item("get", key)
        assert result["value"] == "value/" + key
        owners[key] = result["node"]
    return owners


initial = wait_nodes(3)
assert not any(node["keys"] for node in initial["nodes"]), "Use a fresh empty demo"
for key in keys:
    item("put", key, "value/" + key)
before = read_all()
api("/api/nodes/add", {})
wait_nodes(4)
after = read_all()
changed = [k for k in keys if before[k] != after[k]]
assert changed and all(after[k] == "cache-3" for k in changed)
api("/api/nodes/remove", {})
wait_nodes(3)
assert read_all() == before
for key in keys:
    item("delete", key)
try:
    item("get", keys[0])
except HTTPError as error:
    assert error.code == 404
else:
    raise AssertionError("Deleted key still exists")
print(f"Passed: 64 values survived both changes, {len(changed)} moved to cache-3 and back.")
