# Automatically scaled cache

Clients send GET and PUT requests to the router. Kubernetes Metrics Server measures CPU usage on each cache pod. The HorizontalPodAutoscaler (HPA) uses those measurements to set the desired pod count on a CacheCluster resource. The controller in the router pod compares that number with the actual StatefulSet and moves one pod at a time.

## What happens when the count changes

- **Adding a pod.** The controller increases the StatefulSet by one. The router discovers the ready endpoint and copies the ranges whose owner changed. The controller waits for placement to settle before the next change.
- **Removing a pod.** The controller checks space using the cache pods’ own entry and capacity gauges. It asks the router to drain the highest ordinal and only reduces the StatefulSet after the router confirms the handoff. The space check is conservative. Every survivor must have enough free slots to accept all entries from the departing pod.
- **Changing direction.** If the HPA raises the target during a drain, an in-progress transfer finishes before the controller reactivates the node. The placement checkpoint allows the router to resume an interrupted handoff.
- **Monitoring.** Prometheus continues to collect request, hit, miss and latency metrics. CPU includes both client work and internal work such as moving keys.

The default HPA targets **60 millicores per cache pod** averaged across the pods, with a minimum of three and maximum of eight. This absolute target works without changing the running cache pods’ CPU requests. Scale-up has a 30-second stabilization window and scale-down has a five-minute window. Tune the target using representative traffic and measured latency. The manifest leaves both desired replica fields under their respective controllers’ ownership.

## Run on the local kind cluster

These commands assume PowerShell 7 and the existing kind cluster `dcsk8-phase3`. Build both images for a fresh installation.

```powershell
docker build -t dcsk8-cache:migration-v1 phase-1-cache-node
docker build -t dcsk8-router:hpa-v2 phase-2-cache-router
./.local/kind.exe load docker-image dcsk8-cache:migration-v1 dcsk8-router:hpa-v2 --name dcsk8-phase3
$k = @('--kubeconfig', '.local/dcsk8-phase3.kubeconfig', '--context', 'kind-dcsk8-phase3')
```

For a fresh installation, create the namespace and shared transfer secret once. The installed Phase 4 cluster already has both.

```powershell
kubectl @k create namespace dcsk8-phase4
$token = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
@{apiVersion='v1'; kind='Secret'; metadata=@{name='cache-transfer'}; stringData=@{token=$token}} |
    ConvertTo-Json -Depth 4 | kubectl @k -n dcsk8-phase4 create -f -
```

The cluster needs a storage class for the placement and Prometheus volumes, plus a working resource metrics API. Check CPU collection with `kubectl @k top nodes`. On a fresh cluster, install the [Metrics Server release](https://github.com/kubernetes-sigs/metrics-server/releases/tag/v0.9.1) or use your provider’s installation. Metrics Server must reach each kubelet at an address in its serving certificate and trust the issuer. This local single-node kind installation mounts the node’s public serving certificate as a trust anchor and resolves its certified hostname using a host alias. Reconfigure trust or addressing if the local node is replaced.

Install the cluster-wide resource definition before creating the namespaced CacheCluster and HPA.

```powershell
kubectl @k apply --server-side --field-manager=dcsk8-final -f phase-4-migration/cachecluster-crd.yaml
kubectl @k wait --for=condition=Established crd/cacheclusters.cache.dcsk8.io
kubectl @k apply --server-side --field-manager=dcsk8-final -f phase-4-migration/cluster.yaml
kubectl @k -n dcsk8-phase4 get hpa,cachecluster,pods
kubectl @k -n dcsk8-phase4 logs deployment/router -c controller
kubectl @k -n dcsk8-phase4 port-forward svc/router 8080:8000
```

## Ownership and verification

Application traffic must go through the router. It checkpoints each hash-range batch before retiring the source copy. A moving batch briefly queues affected requests. SQLite stores routing progress and transfer sequence numbers. Values live in cache pod RAM, so an unexpected owner crash can lose its keys. Use a single router replica with the Recreate strategy for this coordinator.

For the repeatable live test, use an isolated deployment with HPA min/max 3/4, average CPU target 18m and scale-up/down stabilization windows of 0/10 seconds. The test requires the idle CPU average to be below the target and sustained load to exceed it. Wait for three settled owners, then run:

```powershell
Get-Content -Raw phase-4-migration/verify_autoscaling.py |
    kubectl @k -n dcsk8-phase4 exec -i deployment/router -c router -- python -
```

The test generates reads until the controller adds a pod, updates a moved key on the fourth owner through the router, stops generating cache traffic, and checks the updated value after automatic drain and removal. Restore your normal settings after the test.

