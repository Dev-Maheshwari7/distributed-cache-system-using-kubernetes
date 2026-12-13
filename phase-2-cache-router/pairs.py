"""Lease controller for the router's logical cache nodes."""
import asyncio
import logging
from datetime import datetime, timezone
from pathlib import Path

import httpx
from kubernetes.aio import client, config
from kubernetes.aio.client.exceptions import ApiException

LOG = logging.getLogger("uvicorn.error")
LEASE_SECONDS = 16
# Stop serving before another holder can be elected. Cluster clocks must be synchronized.
GRANT_SECONDS = 10


def choose_primary(lease, members, now):
    """Identify a process by its boot ID, even if its pod name and IP were reused."""
    if lease is None:
        return ("cache", 1) if len(members) == 2 else None
    spec = lease.spec
    epoch = spec.lease_transitions
    for side, member in members.items():
        if member["boot"] == spec.holder_identity:
            return side, epoch
    if (now - spec.renew_time).total_seconds() < spec.lease_duration_seconds:
        return None
    for side, member in members.items():
        if member["epoch"] == epoch and member["synced"]:
            return side, epoch + 1
    # Both processes restarted or this ordinal was recreated after a drain.
    if len(members) == 2 and all(m["epoch"] == 0 for m in members.values()):
        LOG.warning("Both cache processes are new; starting this pair empty")
        return "cache", epoch + 1
    return None


class Pairs:
    def __init__(self, migration):
        self.migration = migration
        self.addresses = {}
        self.status = {}
        self.headers = {"Authorization": "Bearer " + migration.secret}

    def discover(self, addresses):
        self.addresses = {name: str(url).rstrip("/") for name, url in addresses.items()}

    async def probe(self, http, name):
        url = self.addresses.get(name)
        if url:
            try:
                response = await http.get(url + "/internal/member", headers=self.headers, timeout=1)
                member = response.raise_for_status().json()
                if member["name"] == name:
                    return dict(member, url=url)
            except httpx.HTTPError:
                pass
        return None

    async def reconcile(self, http, leases, namespace, node):
        ordinal = node.split("-")[-1]
        sides = ("cache", "replica")
        replies = await asyncio.gather(*(self.probe(http, f"{side}-{ordinal}") for side in sides))
        members = {side: info for side, info in zip(sides, replies) if info}
        if not members:
            return None
        try:
            lease = await leases.read_namespaced_lease(node, namespace, _request_timeout=2)
        except ApiException as exc:
            if exc.status != 404:
                raise
            lease = None

        now = datetime.now(timezone.utc)
        choice = choose_primary(lease, members, now)
        if not choice:
            return None
        side, epoch = choice
        primary = members[side]
        standby = members.get("replica" if side == "cache" else "cache")
        spec = client.V1LeaseSpec(holder_identity=primary["boot"], renew_time=now,
                                  lease_duration_seconds=LEASE_SECONDS, lease_transitions=epoch)
        if lease:
            lease.spec = spec
            await leases.replace_namespaced_lease(node, namespace, lease, _request_timeout=2)
        else:
            body = client.V1Lease(metadata=client.V1ObjectMeta(name=node), spec=spec)
            await leases.create_namespaced_lease(namespace, body, _request_timeout=2)

        async def grant(member, peer, leader):
            assignment = dict(boot=member["boot"], epoch=epoch, primary=leader,
                              expires=now.timestamp() + GRANT_SECONDS,
                              peer=peer["url"] if peer else None, peer_boot=peer["boot"] if peer else None)
            response = await http.post(member["url"] + "/internal/grant", headers=self.headers,
                                       json=assignment, timeout=1)
            response.raise_for_status()

        await grant(primary, standby, True)
        synced = False
        if standby:
            try:
                await grant(standby, primary, False)
                synced = standby["synced"] and standby["epoch"] == epoch
            except httpx.HTTPError:
                LOG.warning("Replica grant failed for %s", node)
        if self.status.get(node, {}).get("primary") != primary["name"]:
            LOG.info("%s primary is %s at epoch %d", node, primary["name"], epoch)
        return dict(primary=primary["name"], replica=standby["name"] if standby else None,
                    url=primary["url"], epoch=epoch, synced=synced)

    async def run(self, http):
        config.load_incluster_config()
        namespace = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read_text().strip()
        async with client.ApiClient() as api:
            leases = client.CoordinationV1Api(api)
            while True:
                nodes = sorted({name.replace("replica-", "cache-") for name in self.addresses})
                results = await asyncio.gather(
                    *(self.reconcile(http, leases, namespace, node) for node in nodes),
                    return_exceptions=True)
                status = {}
                for node, result in zip(nodes, results):
                    if isinstance(result, Exception):
                        LOG.warning("Cannot renew %s: %s", node, result)
                    elif result:
                        status[node] = result
                self.status = status
                self.migration.epochs = {node: str(info["epoch"]) for node, info in status.items()}
                # Disappearance is a failure, never a request to shrink the hash ring.
                active = self.migration.state["active"]
                origins = {node: info["url"] for node, info in status.items()
                           if info["synced"] or node in active}
                self.migration.discover(origins, present=nodes)
                await asyncio.sleep(2)
