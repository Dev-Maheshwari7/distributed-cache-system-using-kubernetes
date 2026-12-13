# Replicated cache

Each logical node has two pods. For example, `cache-0` and `replica-0` share the hash-ring identity `cache-0`. Either member can be primary. Clients use the router. See `GET /internal/placement` for each pair's primary, standby, epoch and initial synchronization status.

- **Writes.** The primary queues each change before acknowledging the client. One background task sends ordered batches, including LRU evictions. A new standby or a backlog beyond 2,048 operations triggers a full in-memory snapshot. Reads go to the primary. Access order can differ after promotion.
- **Failover.** The router's pair controller probes both processes and renews one Kubernetes Lease per logical node. Each process has a unique boot ID. Primary permission expires after 10 seconds and the Lease lasts 16 seconds. Keep cluster clocks synchronized. After expiry, the controller can promote a standby that received a snapshot for the current epoch. Requests to that pair can fail during the transition. The replacement rejoins as standby.
- **Limits.** Async replication can lose recent acknowledged updates. A synchronized standby can still have pending updates. Losing both copies loses the pair's data. Scheduling prefers separate workers, which requires multiple workers. The single router and Kubernetes API are required for renewing grants.
- **Scaling.** The HPA targets 60 millicores averaged over the current primaries, with 3–8 logical nodes (6–16 cache pods). The scaling controller grows or shrinks the two StatefulSets one pair at a time. Each destination confirms replication before migration retires a source copy. Scale-in waits for a drain and checks that each survivor has room for the departing entries.
- **Monitoring.** Prometheus collects `cache_primary`, `cache_replica_synced` and `cache_replication_lag` alongside cache statistics.

## Run on the local kind cluster

These commands assume PowerShell 7 and the existing kind cluster `dcsk8-phase3`. Build both images for a fresh installation.

```powershell
docker build -t dcsk8-cache:pairs-v1 phase-1-cache-node
docker build -t dcsk8-router:pairs-v1 phase-2-cache-router
./.local/kind.exe load docker-image dcsk8-cache:pairs-v1 dcsk8-router:pairs-v1 --name dcsk8-phase3
$k = @('--kubeconfig', '.local/dcsk8-phase3.kubeconfig', '--context', 'kind-dcsk8-phase3')
```

For a fresh installation, create the namespace and shared transfer secret once. Use a fresh namespace when upgrading an unreplicated deployment. Applying the new pod template directly restarts the old in-memory cache. For the isolated local deployment, substitute `dcsk8-pairs` for `dcsk8-phase4` throughout the workload manifest and commands.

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

Application traffic must go through the router. It checkpoints each hash-range batch before retiring the source copy. A moving batch briefly queues affected requests. SQLite stores routing progress and transfer sequence numbers. Both copies live in RAM. Use a single router replica with the Recreate strategy for this coordinator.

For the repeatable live test, use an isolated deployment with HPA min/max 3/4, average CPU target 28m and scale-up/down stabilization windows of 0/30 seconds. The test requires the idle CPU average to be below the target and sustained load to exceed it. Wait for three settled owners, then run:

```powershell
Get-Content -Raw phase-4-migration/verify_autoscaling.py |
    kubectl @k -n dcsk8-phase4 exec -i deployment/router -c router -- python -
```

The test generates reads until the controller adds a pod, updates a moved key on the fourth owner through the router, stops generating cache traffic, and checks the updated value after automatic drain and removal. Restore your normal settings after the test.

## Check failover

In the isolated three-pair deployment, run the command below. Once the script confirms a standby copy, delete the printed primary in another terminal using `kubectl --kubeconfig .local/dcsk8-phase3.kubeconfig -n dcsk8-pairs delete pod <printed-name>`. The script checks promotion, reads the original value through the router, writes a new value and checks the replacement standby.

```powershell
Get-Content -Raw phase-4-migration/verify_failover.py |
    kubectl @k -n dcsk8-pairs exec -i deployment/router -c router -- python -
```
