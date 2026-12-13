import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from urllib.parse import quote

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CollectorRegistry, ProcessCollector
from prometheus_fastapi_instrumentator import Instrumentator

from discovery import watch_service
from hash_ring import ConsistentHashRing
from migration import Migration
from pairs import Pairs


log = logging.getLogger("uvicorn.error")


def static_origins() -> dict[str, httpx.URL]:
    nodes = json.loads(os.environ.get("CACHE_NODES", "{}"))
    if not isinstance(nodes, dict) or not nodes:
        raise ValueError("CACHE_NODES must be a JSON object mapping node IDs to HTTP origins")

    origins: dict[str, httpx.URL] = {}
    for node_id, address in nodes.items():
        if not isinstance(address, str):
            raise ValueError(f"Address for {node_id!r} must be a string")
        origin = httpx.URL(address)
        if (
            origin.scheme not in ("http", "https")
            or not origin.host
            or origin.userinfo
            or origin.raw_path != b"/"
            or origin.fragment
        ):
            raise ValueError(f"Address for {node_id!r} must be an HTTP or HTTPS origin")
        origins[node_id] = origin
    return origins


def create_app() -> FastAPI:
    service = os.environ.get("CACHE_DISCOVERY_SERVICE")
    path = os.environ.get("CACHE_PLACEMENT_DB")
    migration = Migration(path, os.environ["CACHE_TRANSFER_TOKEN"]) if path else None
    pairs = Pairs(migration) if os.getenv("CACHE_PAIRED") else None
    ring = ConsistentHashRing()
    origins: dict[str, httpx.URL] = {}

    def publish(updated: dict[str, httpx.URL]) -> None:
        nonlocal origins
        if migration:
            migration.discover(updated)
            return
        if updated == origins:
            return
        for node_id in updated.keys() - origins.keys():
            ring.add_node(node_id)
        for node_id in origins.keys() - updated.keys():
            ring.remove_node(node_id)
        origins = updated
        log.info("Ready cache nodes: %s", ", ".join(sorted(origins)) or "(none)")

    if not service:
        publish(static_origins())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with httpx.AsyncClient(timeout=5.0, trust_env=False) as client:
            app.state.client = client
            if not service:
                yield
                return
            tasks = [asyncio.create_task(watch_service(service, pairs.discover if pairs else publish))]
            if migration:
                tasks.append(asyncio.create_task(migration.run(client)))
            if pairs:
                tasks.append(asyncio.create_task(pairs.run(client)))
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if migration:
                    migration.db.close()

    app = FastAPI(title="Cache Router", lifespan=lifespan)
    registry = CollectorRegistry()
    ProcessCollector(registry=registry)
    Instrumentator(
        registry=registry,
        excluded_handlers=["/metrics", "/health/ready", "/internal/.*"],
        should_ignore_untemplated=True,
    ).instrument(app).expose(app, include_in_schema=False)

    @app.get("/health/ready")
    async def ready() -> dict[str, bool]:
        ready_nodes = origins if not migration else migration.state["active"]
        if not ready_nodes or (migration and (migration.observed is None or migration.failed)):
            raise HTTPException(503, "No ready cache nodes")
        return {"ready": True}

    @app.get("/internal/drained/{node}", include_in_schema=False)
    async def drained(node: str):
        if not migration or migration.failed or not migration.drained(node):
            raise HTTPException(409, "Node still owns ranges")
        return {"drained": True}

    @app.get("/internal/placement", include_in_schema=False)
    async def placement():
        if not migration:
            raise HTTPException(404)
        return {"active": sorted(migration.state["active"]), "moving": migration.state["target"] is not None,
                "pairs": pairs.status if pairs else {},
                "observed": migration.observed or {}, "draining": migration.state["draining"],
                "cursor": migration.state["cursor"], "failed": migration.failed}

    @app.post("/internal/drain/{node}", include_in_schema=False)
    async def drain(node: str, request: Request):
        if not migration or request.client.host not in ("127.0.0.1", "::1"):
            raise HTTPException(403)
        if not migration.observed or node not in migration.observed:
            raise HTTPException(409, "Node is not ready")
        if not (migration.observed.keys() - set(migration.state["draining"]) - {node}):
            raise HTTPException(409, "The last cache node cannot drain")
        if node not in migration.state["draining"]:
            migration.state["draining"].append(node)
            migration.save()
            migration.changed.set()
        return {"drained": migration.drained(node)}

    @app.post("/internal/resume/{node}", include_in_schema=False)
    async def resume(node: str, request: Request):
        if not migration or request.client.host not in ("127.0.0.1", "::1"):
            raise HTTPException(403)
        if migration.state["target"] is not None:
            raise HTTPException(409, "Range migration in progress")
        if node in migration.state["draining"]:
            migration.state["draining"].remove(node)
            migration.save()
            migration.changed.set()
        return {"resumed": True}

    @app.get("/cache/{key}")
    @app.put("/cache/{key}", status_code=204, openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {
                "schema": {"type": "object", "required": ["value"],
                           "properties": {"value": {"type": "string"}}},
                "example": {"value": "hello"},
            }},
        },
    })
    async def forward(key: str, request: Request) -> Response:
        content = await request.body() if request.method == "PUT" else None
        if migration:
            async with migration.route(key, include_owner=True) as (owner, origin):
                return await proxy(origin, key, request, content, owner)
        if not origins:
            raise HTTPException(503, "No ready cache nodes")
        return await proxy(origins[ring.owner(key)], key, request, content)

    async def proxy(origin, key, request, content, node=None):
        segment = quote(key, safe="")
        if key in (".", ".."):
            segment = segment.replace(".", "%2E")
        upstream_url = origin.copy_with(raw_path=f"/cache/{segment}".encode("ascii"))

        headers = {}
        if pairs:
            if node not in migration.epochs:
                raise HTTPException(503, "Waiting for primary")
            headers["Authorization"] = "Bearer " + migration.secret
            headers["X-Cache-Epoch"] = migration.epochs[node]
        if "content-type" in request.headers:
            headers["content-type"] = request.headers["content-type"]

        try:
            upstream = await request.app.state.client.request(
                request.method, upstream_url, content=content, headers=headers
            )
        except httpx.TimeoutException as exc:
            raise HTTPException(504, "Cache node timed out") from exc
        except httpx.RequestError as exc:
            raise HTTPException(502, "Cache node unavailable") from exc

        return Response(
            content=upstream.content,
            status_code=upstream.status_code,
            media_type=upstream.headers.get("content-type"),
        )

    return app

