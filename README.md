# dcsk8

For the cache with an in-cluster router, key migration, and CPU-based Kubernetes autoscaling, follow the [deployment guide](phase-4-migration/README.md). The [workload manifest](phase-4-migration/cluster.yaml) runs the system.

## Earlier client-side routing implementation

A small distributed in-memory cache. Kubernetes runs one cache process per StatefulSet pod. A Python client watches pod membership and routes requests with consistent hashing. A separate Python autoscaler reads Prometheus and adjusts the StatefulSet replica count.

## Run on Kubernetes

Use a development cluster, Python 3.12 or 3.13, and a kubeconfig that can list/watch pods, use the pod and Service proxy subresources, and read/update the StatefulSet scale subresource. The manifests create no project-specific RBAC. The client and autoscaler run on your workstation, and the cluster workloads run without mounted service account tokens.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -c requirements-runtime.txt -e '.[dev]'
docker build -t dcsk8:dev .
kubectl apply -f deploy/kubernetes
kubectl -n dcsk8 rollout status statefulset/cache-nodes
kubectl -n dcsk8 rollout status deployment/prometheus
```

Make `dcsk8:dev` available to the cluster before applying the manifests. With kind, run `kind load docker-image dcsk8:dev` after building it. For a remote cluster, push the image to a registry the cluster can reach and set the image in [10-cache.yaml](deploy/kubernetes/10-cache.yaml) accordingly. Use a fresh development cluster or namespace if you still have resources from the previous deployment.

In one terminal, keep a loopback Kubernetes API proxy open.

```powershell
kubectl proxy --address=127.0.0.1 --port=8001
```

In another terminal, start one autoscaler.

```powershell
.\.venv\Scripts\python -m dcache autoscaler --min-nodes 1 --max-nodes 5
```

The Kubernetes API proxy uses your kubeconfig identity. Keep it bound to loopback. Cache requests travel through the API server’s per-pod proxy in this development setup. Cache pods have no public ingress or application authentication.

Run one node locally with `python -m dcache node`. Its OpenAPI interface is available at `http://127.0.0.1:8000/docs`.

## Use the hash ring client

Keep the router open for the lifetime of your application so it can watch membership continuously.

```python
import asyncio

from dcache.router import open_router


async def main():
    async with open_router() as cache:
        written = await cache.request("PUT", "hello", json={"value": "world", "ttl_seconds": 60})
        written.raise_for_status()

        read = await cache.request("GET", "hello")
        read.raise_for_status()
        print(read.json()["value"])


asyncio.run(main())
```

GET returns 404 for a cache miss. PUT accepts JSON values up to 1 MiB and defaults to a 60-second TTL. DELETE returns 204. The node also accepts direct requests at `/v1/cache/{key}`.

## Who updates the ring?

1. Each client’s `PodWatch` lists cache pods and builds a ring from the Ready, non-terminating pods. It starts a Kubernetes API watch at the list’s `resourceVersion` to catch changes that happened after the list.
2. Kubernetes streams pod creation, readiness, termination, and deletion events. The watcher replaces the in-memory ring whenever membership changes. The ring hashes stable StatefulSet pod names, and the router checks the pod UID on requests so a replacement with the same name cannot receive a request intended for its predecessor.
3. A new pod joins when it becomes Ready. An unready or terminating pod leaves as soon as its update arrives. The watcher resumes from the last event across clean watch timeouts. On an expired watch or connection error, it relists before routing again. [Kubernetes API watch behavior](https://kubernetes.io/docs/reference/using-api/api-concepts/#efficient-detection-of-changes)

To see add/remove events without waiting for load, leave the API proxy running, stop the autoscaler, and scale the StatefulSet manually:

```powershell
kubectl -n dcsk8 scale statefulset/cache-nodes --replicas=2
kubectl -n dcsk8 get pods -w
# In another terminal, after the new pod becomes Ready
kubectl -n dcsk8 scale statefulset/cache-nodes --replicas=1
```

A client with an open router follows both changes. Each cache node has 256 virtual positions, so adding or removing a node changes ownership only for the affected key ranges. The cache is volatile and uses no replication or key migration. Remapped keys can miss or expose an older copy until its TTL expires if ownership returns to a previous pod. Use a backing store for authoritative reads and writes.

## How Prometheus scales the cache

Prometheus uses the headless Service’s DNS records to discover Ready cache pods. Every 15 seconds, the autoscaler queries CPU in cores and live cache bytes as a fraction of each pod’s configured byte capacity. The pod UID ties each measurement to the correct pod incarnation. [Prometheus DNS discovery](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#dns_sd_config)

- **Add one pod** after any pod stays above 0.70 CPU cores or 75% cache usage for 2 minutes.
- **Remove one pod** after all pods stay below 0.30 CPU cores and 40% cache usage for 15 minutes, with an aggregate headroom check for the remaining pods.
- The default cooldowns are 5 minutes for scale-out and 20 minutes for scale-in, measured from the last replica change observed by the running autoscaler. Missing or stale metrics and an incomplete resize pause the scaling decision.

The autoscaler changes the StatefulSet’s `/scale` resource. Kubernetes creates or terminates a pod, then the watch updates the routers. Scale windows and cooldowns can be set with `python -m dcache autoscaler --help`. Here, a cache node means a cache pod. The Kubernetes worker count is independent.

## Tests

```powershell
python -m ruff check src tests
python -m pytest -q
```
