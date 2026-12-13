# Distributed cache on Kubernetes

A Python cache with consistent hashing, a request router, dedicated asynchronous replicas, automatic failover, pod discovery, CPU-based autoscaling and key migration.

| Folder | Contents |
|---|---|
| [phase-1-cache-node](phase-1-cache-node/) | In-memory LRU cache and key transfer endpoints |
| [phase-2-cache-router](phase-2-cache-router/) | Router, hash ring, discovery, migration and Kubernetes controller |
| [phase-3-kubernetes](phase-3-kubernetes/) | Prometheus metrics verification |
| [phase-4-migration](phase-4-migration/) | Kubernetes deployment, CacheCluster CRD and scaling and migration tests |

Follow the [deployment guide](phase-4-migration/README.md) to run the project. With the router port-forward running, open the [interactive cache API](http://127.0.0.1:8080/docs).
