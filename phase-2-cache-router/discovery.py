import asyncio
import logging
import random
from pathlib import Path

import httpx
from aiohttp import ClientError
from kubernetes.aio import client, config, watch
from kubernetes.aio.client.exceptions import ApiException


def ready_origins(endpoint_slice):
    port = next((p.port for p in endpoint_slice.ports or [] if p.name == "http"), None)
    origins = {}
    if port is None:
        return origins
    for endpoint in endpoint_slice.endpoints or []:
        pod, state = endpoint.target_ref, endpoint.conditions
        if pod and pod.kind == "Pod" and state and state.ready and not state.terminating and endpoint.addresses:
            origins[pod.name] = httpx.URL(scheme="http", host=endpoint.addresses[0], port=port)
    return origins


async def watch_service(service, publish):
    config.load_incluster_config()
    namespace = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read_text().strip()
    params = {"namespace": namespace, "label_selector": f"kubernetes.io/service-name={service}"}
    version = None
    delay = 1
    slices = {}

    def publish_slices():
        publish({name: url for origins in slices.values() for name, url in origins.items()})

    async with client.ApiClient() as api:
        list_slices = client.DiscoveryV1Api(api).list_namespaced_endpoint_slice
        while True:
            try:
                if version is None:
                    snapshot = await list_slices(**params, _request_timeout=10)
                    slices = {s.metadata.name: ready_origins(s) for s in snapshot.items}
                    publish_slices()
                    version = snapshot.metadata.resource_version

                async with watch.Watch() as stream:
                    async for event in stream.stream(
                        list_slices, **params, resource_version=version,
                        allow_watch_bookmarks=True, timeout_seconds=30, _request_timeout=40,
                    ):
                        version = stream.resource_version
                        if event["type"] == "BOOKMARK":
                            continue
                        item = event["object"]
                        if event["type"] == "DELETED":
                            slices.pop(item.metadata.name, None)
                        else:
                            slices[item.metadata.name] = ready_origins(item)
                        publish_slices()
                        delay = 1
                delay = 1
            except (ApiException, ClientError, OSError, TimeoutError) as exc:
                if isinstance(exc, ApiException) and exc.status == 410:
                    version = None
                logging.getLogger(__name__).warning("Retrying EndpointSlice watch: %s", exc)
                await asyncio.sleep(random.uniform(delay / 2, delay))
                delay = min(30, delay * 2)
