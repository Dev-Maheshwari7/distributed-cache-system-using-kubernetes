from __future__ import annotations

import argparse
import asyncio
import logging
import math

import httpx
import uvicorn

from .controller import ScaleController
from .membership import PodWatch
from .node import create_app
from .scaling import ScalingPolicy


async def run_autoscaler(args) -> None:
    prometheus = args.prometheus_url or f"/api/v1/namespaces/{args.namespace}/services/prometheus:9090/proxy"
    policy = ScalingPolicy(
        minimum=args.min_nodes, maximum=args.max_nodes, out_window=args.out_window, in_window=args.in_window,
        out_cooldown=args.out_cooldown, in_cooldown=args.in_cooldown,
    )
    async with httpx.AsyncClient(base_url=args.api_url, trust_env=False) as client:
        watch = PodWatch(client, args.namespace)
        await ScaleController(watch, policy, prometheus, args.namespace).run(args.interval)


def main():
    parser = argparse.ArgumentParser(description="Distributed in-memory cache")
    roles = parser.add_subparsers(dest="role", required=True)
    node = roles.add_parser("node", help="Serve one cache shard")
    node.add_argument("--host", default="127.0.0.1")
    node.add_argument("--port", type=int, default=8000)

    defaults = ScalingPolicy()
    autoscaler = roles.add_parser("autoscaler", help="Scale the cache StatefulSet using Prometheus")
    autoscaler.add_argument("--api-url", default="http://127.0.0.1:8001")
    autoscaler.add_argument("--namespace", default="dcsk8")
    autoscaler.add_argument("--prometheus-url")
    autoscaler.add_argument("--min-nodes", type=int, default=defaults.minimum)
    autoscaler.add_argument("--max-nodes", type=int, default=defaults.maximum)
    autoscaler.add_argument("--interval", type=float, default=15)
    autoscaler.add_argument("--out-window", type=float, default=defaults.out_window)
    autoscaler.add_argument("--in-window", type=float, default=defaults.in_window)
    autoscaler.add_argument("--out-cooldown", type=float, default=defaults.out_cooldown)
    autoscaler.add_argument("--in-cooldown", type=float, default=defaults.in_cooldown)
    args = parser.parse_args()

    if args.role == "node":
        uvicorn.run(create_app(), host=args.host, port=args.port, limit_concurrency=128)
        return
    if not 1 <= args.min_nodes <= args.max_nodes:
        parser.error("Require 1 <= min-nodes <= max-nodes")
    delays = (args.interval, args.out_window, args.in_window, args.out_cooldown, args.in_cooldown)
    if args.interval == 0 or any(not math.isfinite(delay) or delay < 0 for delay in delays):
        parser.error("Require a positive interval and nonnegative finite windows and cooldowns")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(run_autoscaler(args))
    except KeyboardInterrupt:
        pass
