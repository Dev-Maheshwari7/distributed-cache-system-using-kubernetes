"""Single-router handoff coordinator. SQLite stores routing progress only."""
import asyncio
import json
import logging
import sqlite3
from collections import defaultdict
from contextlib import asynccontextmanager

import httpx
from fastapi import HTTPException

from hash_ring import ConsistentHashRing

LOG = logging.getLogger("uvicorn.error")
MAX_TOKEN = (1 << 256) - 1


def update_ring(ring, old, new):
    for node in new.keys() - old.keys():
        ring.add_node(node)
    for node in old.keys() - new.keys():
        ring.remove_node(node)


def transfers(old, new):
    """Group changed clockwise intervals by hash prefix and physical owner pair."""
    batches = defaultdict(lambda: defaultdict(list))
    start = 0
    for end in sorted(set(old.boundaries()) | set(new.boundaries()) | {MAX_TOKEN}):
        source, target = old.owner_token(end), new.owner_token(end)
        if source != target:
            for bucket in range(start >> 248, (end >> 248) + 1):
                lo = max(start, bucket << 248)
                hi = min(end, ((bucket + 1) << 248) - 1)
                batches[bucket][source, target].append((lo, hi))
        start = end + 1
    return batches


class Migration:
    def __init__(self, path, secret):
        self.secret = secret
        self.db = sqlite3.connect(path)
        self.db.execute("CREATE TABLE IF NOT EXISTS placement (id INTEGER PRIMARY KEY, data TEXT NOT NULL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY, reserved INTEGER NOT NULL)")
        self.serial = self.reserved = 0
        self.failed = False
        row = self.db.execute("SELECT data FROM placement WHERE id=1").fetchone()
        self.state = json.loads(row[0]) if row else dict(active={}, target=None, cursor=0, draining=[])
        self.old = ConsistentHashRing()
        self.new = ConsistentHashRing()
        update_ring(self.old, {}, self.state["active"])
        update_ring(self.new, {}, self.state["target"] or self.state["active"])
        self.observed = None
        self.epochs = {}
        self.changed = asyncio.Event()
        self.blocked = None
        self.unblocked = asyncio.Event()
        self.inflight = defaultdict(set)
        self.batches = None

    def next_serial(self):
        # Reserve a block durably so delayed RPCs from before a restart can be fenced.
        if self.serial == self.reserved:
            with self.db:
                row = self.db.execute(
                    "INSERT INTO sequence VALUES (1, 4096) ON CONFLICT(id) DO UPDATE "
                    "SET reserved=reserved+4096 RETURNING reserved"
                ).fetchone()
            self.reserved = row[0]
            self.serial = self.reserved - 4096
        self.serial += 1
        return self.serial

    def save(self):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO placement VALUES (1, ?)", (json.dumps(self.state),))

    def discover(self, origins, present=None):
        self.observed = {node: str(url) for node, url in origins.items()}
        draining = self.state["draining"]
        present = origins if present is None else present
        released = [n for n in draining if n not in present and self.drained(n)]
        if released:
            self.state["draining"] = [n for n in draining if n not in released]
            self.save()
        # A replacement of a stable pod ID may have a different address.
        for group in (self.state["active"], self.state["target"]):
            if group:
                group.update({n: self.observed[n] for n in group.keys() & self.observed.keys()})
        self.changed.set()

    @asynccontextmanager
    async def route(self, key, *, include_owner=False):
        token = self.old._hash(f"key:{key}")
        bucket = token >> 248
        while self.blocked == bucket and self.old.owner_token(token) != self.new.owner_token(token):
            await self.unblocked.wait()
        if self.failed or not self.state["active"] or self.observed is None:
            raise HTTPException(503, "Membership is initializing")
        moved = self.state["target"] is not None and bucket < self.state["cursor"]
        owner = (self.new if moved else self.old).owner_token(token)
        if owner not in self.observed:
            raise HTTPException(503, "Waiting for primary failover")
        address = self.state["target" if moved else "active"][owner]
        done = asyncio.get_running_loop().create_future()
        pending = self.inflight[bucket]
        pending.add(done)
        try:
            origin = httpx.URL(address)
            yield (owner, origin) if include_owner else origin
        finally:
            pending.remove(done)
            done.set_result(None)

    async def rpc(self, client, node, address, action, bucket, spans, values=None):
        if node not in self.observed:
            raise httpx.RequestError("Waiting for primary failover")
        response = await client.post(
            f"{address.rstrip('/')}/internal/transfer/{action}",
            headers={"Authorization": f"Bearer {self.secret}", "X-Cache-Node": node,
                     "X-Cache-Epoch": self.epochs.get(node, "")},
            json={"bucket": bucket, "ranges": spans, "values": values or {},
                  "serial": self.next_serial() if action == "replace" else 0},
            timeout=30,
        )
        response.raise_for_status()
        return response.json()

    async def reconcile(self, client):
        s = self.state
        active = s["active"]
        if self.observed is None:
            return
        desired = {n: url for n, url in self.observed.items() if n not in s["draining"]}
        if s["target"] is None:
            if active.keys() - self.observed.keys():
                return
            if not active and desired:
                update_ring(self.old, {}, desired)
                update_ring(self.new, {}, desired)
                s["active"] = desired
                self.save()
                return
            if not desired or active.keys() == desired.keys():
                return
            target = active.copy()
            joining = sorted(desired.keys() - active.keys())
            if joining:
                target[joining[0]] = desired[joining[0]]
            else:
                del target[sorted(active.keys() - desired.keys())[-1]]
            update_ring(self.new, active, target)
            s.update(target=target, cursor=0)
            self.save()

        target = s["target"]
        if self.batches is None:
            self.batches = transfers(self.old, self.new)
        for bucket, pairs in sorted(self.batches.items()):
            if bucket + 1 < s["cursor"]:
                continue
            if bucket >= s["cursor"]:
                self.blocked = bucket
                self.unblocked.clear()
                try:
                    pending = list(self.inflight[bucket])
                    if pending:
                        await asyncio.gather(*pending)
                    for (source, dest), spans in pairs.items():
                        values = await self.rpc(client, source, active[source], "export", bucket, spans)
                        await self.rpc(client, dest, target[dest], "replace", bucket, spans, values)
                    s["cursor"] = bucket + 1
                    self.save()
                finally:
                    self.blocked = None
                    self.unblocked.set()
            # The durable cutover precedes deletion. A retry repeats this safely.
            for (source, _), spans in pairs.items():
                await self.rpc(client, source, active[source], "replace", bucket, spans)
        update_ring(self.old, active, target)
        s.update(active=target, target=None, cursor=0)
        self.batches = None
        self.save()
        LOG.info("Migration complete; active cache nodes: %s", sorted(target))
        self.changed.set()

    async def run(self, client):
        while True:
            await self.changed.wait()
            self.changed.clear()
            try:
                await self.reconcile(client)
            except httpx.HTTPError as exc:
                LOG.warning("Handoff paused; will retry: %s", exc)
                await asyncio.sleep(1)
                self.changed.set()
            except Exception:
                self.failed = True
                LOG.exception("Migration coordinator stopped; routing suspended")
                raise

    def drained(self, node):
        return (self.observed is not None and bool(self.state["active"])
                and node not in self.state["active"] and node not in (self.state["target"] or {}))
