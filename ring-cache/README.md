# Ring Cache

A small distributed cache written in C++17. The browser talks to one coordinator. A consistent hash ring selects a cache pod for each key. The console supports Put, Get, Delete, Add node and Remove last, and shows the keys currently owned by each node.

## Try it with Docker

From this folder, run:

```sh
docker build -t ring-cache:demo .
docker run --rm -p 127.0.0.1:8080:8080 ring-cache:demo
```

Open [the console](http://localhost:8080). Start with three nodes. Put several different keys, add a node, then get one of the keys that moved. Remove the last node to see its keys return to the surviving nodes. A small set of keys can all stay on the same owners when a node joins.

Local mode runs real HTTP cache listeners on separate loopback ports inside one process. Kubernetes runs the same cache implementation in separate pods.

## Run on Kubernetes

Use a local cluster with kubectl configured for it. Build the image as above. For kind, load it into the named cluster. For a remote cluster, push the image to a registry and update both image references in `k8s/cluster.yaml`.

```sh
kind load docker-image ring-cache:demo --name YOUR_CLUSTER
kubectl apply -f k8s/cluster.yaml
kubectl -n ring-cache rollout status statefulset/cache
kubectl -n ring-cache port-forward svc/coordinator 8080:8080
```

Open [the same console](http://localhost:8080). All application resources use the `ring-cache` namespace. The UI changes the StatefulSet's replica count. Kubernetes adds or removes the highest-numbered pod, and the console updates when the coordinator has migrated its keys.

The existing `dcsk8` kind cluster in this workspace already has the project deployed. To reopen its console after closing the port-forward, run the following from this folder and open [the Kubernetes console](http://localhost:18081).

```powershell
kubectl --kubeconfig ../.local/dcsk8.kubeconfig -n ring-cache port-forward svc/coordinator 18081:8080
```

### Monitoring and autoscaling

```sh
kubectl apply -f k8s/prometheus.yaml
kubectl top pods -n ring-cache
kubectl apply -f k8s/autoscale.yaml
kubectl -n ring-cache get hpa -w
```

The CPU-based HPA targets 60% of each cache pod's 50m CPU request and scales between one and six pods. It can revise a manual size change as load changes. A five-minute stabilization window and a one-pod-per-minute scale-down limit reduce churn. For a manual demo, apply the HPA after trying the buttons.

The HPA requires the cluster's resource metrics API. If `kubectl top` reports that metrics are unavailable, install a Metrics Server release compatible with the cluster and confirm it can reach and authenticate the kubelets. [Metrics Server installation](https://github.com/kubernetes-sigs/metrics-server#installation) · [Kubernetes HPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)

Prometheus scrapes the coordinator every ten seconds. Run `kubectl -n ring-cache port-forward svc/prometheus 9090:9090` and open [Prometheus](http://localhost:9090). Query `ring_cache_nodes`, `ring_cache_operations_total` or `ring_cache_keys_moved_total`. Counters restart with the coordinator.

## How key movement works

- Each node has 128 virtual positions on a deterministic hash ring. A key belongs to the next position clockwise. On a join, only keys assigned to the newcomer change owner.
- The coordinator lists cache pods at startup and then streams Kubernetes watch events over HTTPS. It reacts when a pod becomes ready or starts terminating. After a stream error, it refreshes the pod list before reopening the watch. A departing pod's preStop hook keeps its HTTP server available while the coordinator reads its keys using its pod IP.
- During a membership change, the coordinator serializes cache operations, takes in-memory snapshots and sends each surviving node its new contents. It publishes the new ring after every target acknowledges its snapshot. Temporary write failures retain the migration plan for retry.
- Each pod holds up to 128 entries. Reads and writes update LRU order. Migration preserves relative order within each source snapshot. Entries from different sources merge in node-name order. A full destination evicts the oldest entries in its resulting list.
- Values live in RAM with one copy per key during normal operation. A crashed pod, a forced deletion, or a drain that exceeds its grace period can lose entries. There is one coordinator and no durable migration log. Keep the console and its unauthenticated API on localhost or a trusted cluster network.

## API and verification

| Request | Purpose |
| --- | --- |
| `POST /api/item` | JSON containing `op` (put, get or delete), `key`, and a text `value` for put. Replies include the owner. A miss returns HTTP 404. |
| `GET /api/cluster` | Current nodes, key placement, capacity and cumulative migrations. |
| `POST /api/nodes/add` or `/api/nodes/remove` | Change desired size by one. Kubernetes returns HTTP 202 while it reconciles. |
| `GET /metrics` | Prometheus exposition. |

Keys are 1–128 UTF-8 bytes. Values may be empty and are limited to 4096 UTF-8 bytes.

With a fresh, empty three-node instance and the HPA disabled, run:

```sh
python tests/smoke.py http://localhost:8080
```

The smoke test writes 64 unique values, checks every value after adding and removing a node, verifies consistent hash ownership, then deletes its test keys.

## Files

- `src/cache.hpp` implements the LRU cache, node endpoints and hash ring.
- `src/kubernetes.hpp` handles pod discovery and versioned StatefulSet scaling.
- `src/main.cpp` implements the coordinator, rebalance logic and local launcher.
- `web/` contains the browser console. It has no frontend build step.
- `k8s/` contains the application, Prometheus and HPA manifests.
