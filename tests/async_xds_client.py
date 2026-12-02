"""A tiny asyncio RDS client for scale and stream-lifecycle tests.

Unlike :class:`tests.xds_client.XdsClient` (one OS thread per client), this
helper drives many streams as asyncio tasks on one event loop, so a hundred
proxies cost no hundred threads in the test process.

It also models the two awkward proxy behaviours the control plane must
survive:

* ``policy="silent"`` -- reads every response but never ACKs;
* ``pause_after_first=True`` -- reads the seed response and then stops
  iterating the response stream entirely, so the server's writes apply
  real HTTP/2 back-pressure and can block.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Callable, Literal

import grpc.aio
from envoy.config.core.v3 import base_pb2
from envoy.config.route.v3 import route_pb2
from envoy.service.discovery.v3 import discovery_pb2
from envoy.service.route.v3 import rds_pb2_grpc

ROUTE_NAME = "local_route"
TYPE_URL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"

Reply = Literal["ack", "nack", "silent"]


@dataclass
class AReceived:
    version: str
    nonce: str
    config: route_pb2.RouteConfiguration


class AsyncRdsClient:
    def __init__(
        self,
        target: str,
        node_id: str,
        *,
        policy: Reply | Callable[[AReceived], Reply] = "ack",
        pause_after_first: bool = False,
        channel: "grpc.aio.Channel | None" = None,
        channel_options: list[tuple[str, object]] | None = None,
    ) -> None:
        self.target = target
        self.node_id = node_id
        self.policy = policy
        self.pause_after_first = pause_after_first
        self._channel = channel
        self._owns_channel = channel is None
        self._channel_options = channel_options or []
        self.history: list[AReceived] = []
        self.replies_sent: list[tuple[str, Reply]] = []
        self.errors: list[str] = []
        self._requests: asyncio.Queue[discovery_pb2.DiscoveryRequest | None] = asyncio.Queue()
        self._first = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._call: object | None = None
        self.stopped = asyncio.Event()

    # ------------------------------------------------------------------ lifecycle

    async def start(self, timeout: float = 5.0) -> None:
        if self._channel is None:
            self._channel = grpc.aio.insecure_channel(
                self.target, options=self._channel_options
            )
        self._task = asyncio.create_task(
            self._run(), name=f"axds-{self.node_id}"
        )
        await asyncio.wait_for(self._first.wait(), timeout=timeout)

    async def stop(self) -> None:
        self.stopped.set()
        await self._requests.put(None)
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._owns_channel and self._channel is not None:
            await self._channel.close()

    async def wait_for_version(self, version: str, timeout: float = 8.0) -> AReceived | None:
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            for item in self.history:
                if item.version == version:
                    return item
            await asyncio.sleep(0.02)
        return None

    def versions_seen(self) -> list[str]:
        return [item.version for item in self.history]

    # ------------------------------------------------------------------- internals

    async def _request_iterator(self):
        yield discovery_pb2.DiscoveryRequest(
            node=base_pb2.Node(id=self.node_id),
            resource_names=[ROUTE_NAME],
            type_url=TYPE_URL,
        )
        while True:
            request = await self._requests.get()
            if request is None:
                return
            yield request

    def _decide(self, item: AReceived) -> Reply:
        if callable(self.policy):
            return self.policy(item)
        return self.policy

    async def _run(self) -> None:
        assert self._channel is not None
        stub = rds_pb2_grpc.RouteDiscoveryServiceStub(self._channel)
        try:
            call = stub.StreamRoutes(self._request_iterator())
            self._call = call
            seen = 0
            async for response in call:
                config = route_pb2.RouteConfiguration()
                for resource in response.resources:
                    resource.Unpack(config)
                item = AReceived(response.version_info, response.nonce, config)
                self.history.append(item)
                self._first.set()
                seen += 1

                if self.pause_after_first and seen >= 1:
                    # Stop consuming the response stream.  The task stays alive
                    # but no further __anext__ is called, so gRPC flow control
                    # eventually blocks the server's writes.  A stop() cancels
                    # this task.
                    while not self.stopped.is_set():
                        await asyncio.sleep(0.05)
                    return

                decision = self._decide(item)
                if decision == "silent" or self.stopped.is_set():
                    continue
                await self._requests.put(
                    self._build_request(self.node_id, item, nack=decision == "nack")
                )
                self.replies_sent.append((item.version, decision))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - teardown races
            self.errors.append(f"{type(exc).__name__}: {exc}")

    @staticmethod
    def _build_request(
        node_id: str, item: AReceived, *, nack: bool
    ) -> discovery_pb2.DiscoveryRequest:
        request = discovery_pb2.DiscoveryRequest(
            node=base_pb2.Node(id=node_id),
            resource_names=[ROUTE_NAME],
            type_url=TYPE_URL,
            version_info=item.version,
            response_nonce=item.nonce,
        )
        if nack:
            request.error_detail.message = "route rejected by synthetic async client"
        return request
