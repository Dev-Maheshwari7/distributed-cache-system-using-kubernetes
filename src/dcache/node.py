from __future__ import annotations

import json
import os
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from .common import BodyLimit
from .engine import CacheEngine
from .metrics import NodeMetrics


class SetValue(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: Any
    ttl_seconds: float | None = Field(default=None, gt=0, le=2_592_000, allow_inf_nan=False)


def create_app(max_bytes: int | None = None, node_id: str | None = None) -> FastAPI:
    if max_bytes is None:
        max_bytes = int(os.getenv("CACHE_MAX_BYTES", str(128 * 1024 * 1024)))
    node_id = node_id or os.getenv("CACHE_NODE_UID", "local")
    cache = CacheEngine(max_bytes)
    registry = CollectorRegistry()
    registry.register(NodeMetrics(cache, node_id))
    app = FastAPI(title="dcsk8 cache node")
    app.add_middleware(BodyLimit, limit=4 * 1024 * 1024)

    def validate_key(key: str, request: Request) -> None:
        if not key or len(key.encode("utf-8")) > 1024:
            raise HTTPException(400, "Cache keys must be 1 to 1024 UTF-8 bytes")
        target = request.headers.get("x-cache-node-uid")
        if target is not None and target != node_id:
            raise HTTPException(503, "Cache pod has been replaced")

    @app.get("/v1/cache")
    @app.get("/v1/cache/{key:path}")
    async def get(key: str, request: Request):
        validate_key(key, request)
        record = cache.get(key)
        if record is None:
            raise HTTPException(404, "Cache miss")
        return {"value": json.loads(record.payload), "version": record.version, "expires_at": record.expires_at}

    @app.put("/v1/cache")
    @app.put("/v1/cache/{key:path}")
    async def put(key: str, body: SetValue, request: Request):
        validate_key(key, request)
        try:
            payload = json.dumps(body.value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise HTTPException(400, "Value must be valid UTF-8 JSON") from exc
        if len(payload) > 1024 * 1024:
            raise HTTPException(413, "Value exceeds 1 MiB")
        try:
            record = cache.put(key, payload, body.ttl_seconds or 60)
        except ValueError as exc:
            raise HTTPException(413, str(exc)) from exc
        return {"version": record.version, "expires_at": record.expires_at}

    @app.delete("/v1/cache")
    @app.delete("/v1/cache/{key:path}")
    async def delete(key: str, request: Request):
        validate_key(key, request)
        cache.remove(key)
        return Response(status_code=204)

    @app.get("/health/ready")
    async def ready():
        return {"ok": True}

    @app.get("/metrics")
    async def metrics():
        return Response(generate_latest(registry), headers={"content-type": CONTENT_TYPE_LATEST})

    return app
