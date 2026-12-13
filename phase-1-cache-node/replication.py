"""One asynchronous, ordered stream per primary. A lost batch triggers a snapshot."""
import asyncio
import hmac
import os
import time
from collections import deque
from uuid import uuid4

import httpx
from fastapi import Header, HTTPException
from prometheus_client import Gauge
from pydantic import BaseModel


class Grant(BaseModel):
    boot: str
    epoch: int
    primary: bool
    expires: float
    peer: str | None
    peer_boot: str | None


class Update(BaseModel):
    boot: str
    epoch: int
    source: str
    sequence: int
    snapshot: dict[str, str] | None = None
    changes: list[dict[str, str | None]] = []


class Replication:
    def __init__(self, cache):
        self.cache = cache
        self.name = os.environ["CACHE_NODE_ID"]
        self.logical = self.name.replace("replica-", "cache-")
        self.auth = "Bearer " + os.environ["CACHE_TRANSFER_TOKEN"]
        self.boot = uuid4().hex
        self.grant = None
        self.epoch = 0
        self.sequence = 0
        self.acked = -1
        self.synced = False
        self.pending = deque(maxlen=2048)
        self.changed = asyncio.Event()
        self.progress = asyncio.Event()

    def check_auth(self, header):
        if not hmac.compare_digest(header.encode(), self.auth.encode()):
            raise HTTPException(403)

    def primary(self):
        return bool(self.grant and self.grant.primary and time.time() < self.grant.expires)

    def check_primary(self, epoch):
        if not self.primary() or str(self.epoch) != epoch:
            raise HTTPException(503, "Primary lease unavailable or stale")

    def assign(self, grant):
        if grant.boot != self.boot or grant.epoch < self.epoch or grant.expires <= time.time():
            raise HTTPException(409, "Expired or obsolete assignment")
        if self.grant and grant.epoch == self.epoch:
            if grant.primary != self.grant.primary or grant.expires < self.grant.expires:
                raise HTTPException(409, "Stale assignment")
        if grant.epoch != self.epoch:
            self.synced = grant.primary
            self.sequence = 0
            self.pending.clear()
            self.acked = -1
        if not self.grant or self.grant.peer_boot != grant.peer_boot:
            self.acked = -1
        self.epoch = grant.epoch
        self.grant = grant
        self.changed.set()

    def record(self, changes):
        self.sequence += 1
        self.pending.append(changes)
        self.changed.set()

    async def replicated(self):
        # A migration can retire its source only after the destination has two copies.
        epoch, required = self.epoch, self.sequence
        try:
            async with asyncio.timeout(5):
                while self.acked < required:
                    self.check_primary(str(epoch))
                    self.progress.clear()
                    await self.progress.wait()
        except TimeoutError:
            raise HTTPException(503, "Waiting for replica")
        self.check_primary(str(epoch))

    def apply(self, update):
        grant = self.grant
        if (not grant or grant.primary or update.boot != self.boot or update.epoch != self.epoch
                or update.source != grant.peer_boot or time.time() >= grant.expires):
            raise HTTPException(409, "Stale replication stream")
        if self.synced and update.sequence <= self.sequence:
            return self.sequence
        if update.snapshot is not None:
            self.cache.restore(update.snapshot)
        else:
            if not self.synced or update.sequence != self.sequence + len(update.changes):
                raise HTTPException(409, "Snapshot required")
            for changes in update.changes:
                for key, value in changes.items():
                    if value is None:
                        self.cache.remove(key)
                for key, value in changes.items():
                    if value is not None:
                        self.cache.put(key, value)
        self.synced = True
        self.sequence = update.sequence
        return self.sequence

    async def run(self):
        async with httpx.AsyncClient(timeout=3, trust_env=False) as client:
            while True:
                await self.changed.wait()
                self.changed.clear()
                grant = self.grant
                if not self.primary() or not grant.peer or self.acked == self.sequence:
                    continue
                seq = self.sequence
                payload = dict(boot=grant.peer_boot, source=self.boot, epoch=self.epoch, sequence=seq)
                if self.acked < 0 or seq - self.acked > len(self.pending):
                    payload["snapshot"] = self.cache.snapshot()
                else:
                    payload["changes"] = list(self.pending)[-(seq - self.acked):]
                try:
                    result = await client.post(grant.peer + "/internal/replicate", json=payload,
                                               headers={"Authorization": self.auth})
                    result.raise_for_status()
                except httpx.HTTPError as exc:
                    if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 409:
                        self.acked = -1
                    await asyncio.sleep(0.25)
                    self.changed.set()
                    continue
                if self.epoch == grant.epoch and self.grant.peer_boot == grant.peer_boot:
                    self.acked = seq
                    while len(self.pending) > self.sequence - seq:
                        self.pending.popleft()
                    self.progress.set()

    def install(self, app, registry):
        Gauge("cache_primary", "Valid primary grant", registry=registry).set_function(self.primary)
        Gauge("cache_replication_lag", "Pending updates on primary", registry=registry).set_function(
            lambda: self.sequence - max(0, self.acked) if self.primary() else 0)
        Gauge("cache_replica_synced", "Replica has received a snapshot", registry=registry).set_function(
            lambda: self.synced and not self.grant.primary)

        @app.get("/internal/member", include_in_schema=False)
        async def member(authorization: str = Header("")):
            self.check_auth(authorization)
            return dict(name=self.name, boot=self.boot, epoch=self.epoch, synced=self.synced,
                        sequence=self.sequence, acked=self.acked, primary=self.primary())

        @app.post("/internal/grant", include_in_schema=False)
        async def assign(body: Grant, authorization: str = Header("")):
            self.check_auth(authorization)
            self.assign(body)

        @app.post("/internal/replicate", include_in_schema=False)
        async def replicate(body: Update, authorization: str = Header("")):
            self.check_auth(authorization)
            return self.apply(body)
