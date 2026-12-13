import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from prometheus_client import CollectorRegistry, Counter, Gauge, ProcessCollector
from prometheus_client.core import CounterMetricFamily
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel

from lru_cache import LruCache
from replication import Replication
from transfers import install_transfers


class CacheValue(BaseModel):
    value: str


def create_app() -> FastAPI:
    capacity = int(os.environ.get("CACHE_CAPACITY", "1000"))
    cache = LruCache(capacity=capacity)
    replica = Replication(cache) if os.getenv("CACHE_PAIRED") else None

    @asynccontextmanager
    async def lifespan(app):
        worker = asyncio.create_task(replica.run()) if replica else None
        try:
            yield
        finally:
            if worker:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

    app = FastAPI(title="Cache Node", lifespan=lifespan)
    install_transfers(app, cache, replica)
    registry = CollectorRegistry()
    if replica:
        replica.install(app, registry)
    ProcessCollector(registry=registry)
    Instrumentator(
        registry=registry,
        excluded_handlers=["/metrics", "/health/ready", "/internal/.*"],
        should_ignore_untemplated=True,
    ).instrument(app).expose(app, include_in_schema=False)
    hits = Counter("cache_hits", "Successful cache lookups", registry=registry)
    misses = Counter("cache_misses", "Unsuccessful cache lookups", registry=registry)
    Gauge("cache_entries", "Resident entries", registry=registry).set_function(lambda: len(cache))
    Gauge("cache_capacity_entries", "Maximum resident entries", registry=registry).set(capacity)

    class Evictions:
        def collect(self):
            yield CounterMetricFamily("cache_evictions", "Entries evicted by the LRU", value=cache.evictions)

    registry.register(Evictions())

    @app.put("/cache/{key}", status_code=204)
    async def put_value(key: str, body: CacheValue, request: Request) -> None:
        if replica:
            replica.check_auth(request.headers.get("authorization", ""))
            replica.check_primary(request.headers.get("x-cache-epoch"))
        evicted = cache.put(key, body.value)
        if replica:
            changes = {key: body.value}
            if evicted is not None:
                changes[evicted] = None
            replica.record(changes)

    @app.get("/cache/{key}")
    async def get_value(key: str, request: Request) -> CacheValue:
        if replica and "x-cache-epoch" in request.headers:
            replica.check_primary(request.headers["x-cache-epoch"])
        value = cache.get(key)
        if value is None:
            misses.inc()
            raise HTTPException(status_code=404, detail="Cache miss")
        hits.inc()
        return CacheValue(value=value)

    return app
