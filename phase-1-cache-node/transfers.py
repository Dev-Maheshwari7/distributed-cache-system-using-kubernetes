"""Internal transfer batches. Bounds are inclusive SHA-256 token intervals."""

import hmac
import os
from bisect import bisect_right

from fastapi import Header, HTTPException
from pydantic import BaseModel, Field


class Batch(BaseModel):
    bucket: int
    ranges: list[tuple[int, int]]
    values: dict[str, str] = Field(default_factory=dict)
    serial: int = 0


def install_transfers(app, cache, replica=None):
    secret = os.environ.get("CACHE_TRANSFER_TOKEN")
    identity = replica.logical if replica else os.environ.get("CACHE_NODE_ID")
    last_serial = 0

    @app.post("/internal/transfer/{action}", include_in_schema=False)
    async def transfer(action: str, batch: Batch, authorization: str = Header(""),
                       x_cache_node: str = Header(""), x_cache_epoch: str = Header("")):
        nonlocal last_serial
        if not secret or not hmac.compare_digest(authorization.encode(), f"Bearer {secret}".encode()):
            raise HTTPException(403)
        if x_cache_node != identity:
            raise HTTPException(409, "Cache node identity changed")
        if replica:
            replica.check_primary(x_cache_epoch)
        if not 0 <= batch.bucket < 256 or not batch.ranges:
            raise HTTPException(422, "Invalid transfer bounds")
        intervals = sorted(batch.ranges)
        starts = [start for start, _ in intervals]

        def included(key):
            token = cache.token(key)
            index = bisect_right(starts, token) - 1
            return token >> 248 == batch.bucket and index >= 0 and token <= intervals[index][1]

        keys = {key for key in cache.bucket_keys(batch.bucket) if included(key)}
        if action == "export":
            return {key: cache.peek(key) for key in keys}
        if action != "replace" or any(not included(key) for key in batch.values):
            raise HTTPException(422, "Invalid transfer batch")
        if batch.serial <= last_serial:
            raise HTTPException(409, "Stale transfer request")
        if len(cache) - len(keys) + len(batch.values) > cache.capacity:
            raise HTTPException(409, "Destination cache capacity exceeded")
        for key in keys - batch.values.keys():
            cache.remove(key)
        for key, value in batch.values.items():
            cache.put(key, value)
        last_serial = batch.serial
        if replica:
            changes = dict.fromkeys(keys - batch.values.keys())
            changes.update(batch.values)
            if changes:
                replica.record(changes)
            await replica.replicated()
        return {"count": len(batch.values)}
