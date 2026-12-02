"""A tiny synthetic xDS client used by the tests and the slow-proxy demo.

It speaks the real v3 RDS gRPC protocol: it opens ``StreamRoutes``, sends an
opening ``DiscoveryRequest`` with a node id, and ACKs or NACKs each response.
Behaviour is deliberately controllable so tests can model a proxy that is
slow, silent, or reconnecting.
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass
from typing import Callable, Literal

import grpc
from envoy.config.core.v3 import base_pb2
from envoy.config.route.v3 import route_pb2
from envoy.service.discovery.v3 import discovery_pb2
from envoy.service.route.v3 import rds_pb2_grpc

ROUTE_NAME = "local_route"
TYPE_URL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"

Reply = Literal["ack", "nack", "silent"]


@dataclass
class Received:
    version: str
    nonce: str
    config: route_pb2.RouteConfiguration


class XdsClient:
    """One streaming RDS client with a controllable ACK policy.

    ``on_response`` decides the reply for each response: ``"ack"`` (default),
    ``"nack"`` (sends ``error_detail``), or ``"silent"`` (never replies, which
    is how a wedged proxy behaves).
    """

    def __init__(
        self,
        target: str,
        node_id: str,
        *,
        on_response: Callable[[Received], Reply] | None = None,
        ack_delay: float = 0.0,
    ) -> None:
        self.target = target
        self.node_id = node_id
        self.on_response = on_response or (lambda _r: "ack")
        self.ack_delay = ack_delay
        self.history: list[Received] = []
        self.replies_sent: list[tuple[str, Reply]] = []
        self.stopped = threading.Event()
        self._requests: "queue.Queue[discovery_pb2.DiscoveryRequest | None]" = queue.Queue()
        self._thread: threading.Thread | None = None
        self._channel: grpc.Channel | None = None
        self.last_error: str | None = None

    # ------------------------------------------------------------------ lifecycle

    def start(self, timeout: float = 5.0) -> None:
        """Open the stream and block until the first response is ACKed."""

        self._requests.put(
            discovery_pb2.DiscoveryRequest(
                node=base_pb2.Node(id=self.node_id),
                resource_names=[ROUTE_NAME],
                type_url=TYPE_URL,
            )
        )
        self._thread = threading.Thread(
            target=self._run, name=f"xds-{self.node_id}", daemon=True
        )
        self._thread.start()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.history:
            time.sleep(0.02)
        if not self.history:
            raise TimeoutError(f"no initial response for {self.node_id}")

    def stop(self) -> None:
        self.stopped.set()
        self._requests.put(None)  # wake the request iterator
        if self._channel is not None:
            self._channel.close()
        if self._thread is not None:
            self._thread.join(timeout=3)

    def wait_for_version(self, version: str, timeout: float = 5.0) -> Received | None:
        """Wait until ``version`` has been received (ACK may still be in flight)."""

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for item in self.history:
                if item.version == version:
                    return item
            time.sleep(0.02)
        return None

    def versions_seen(self) -> list[str]:
        return [item.version for item in self.history]

    # ------------------------------------------------------------------- internals

    def _request_iterator(self):
        while True:
            request = self._requests.get()
            if request is None:
                return
            yield request

    def _run(self) -> None:
        self._channel = grpc.insecure_channel(self.target)
        stub = rds_pb2_grpc.RouteDiscoveryServiceStub(self._channel)
        try:
            for response in stub.StreamRoutes(self._request_iterator()):
                if self.stopped.is_set():
                    return
                config = route_pb2.RouteConfiguration()
                for resource in response.resources:
                    resource.Unpack(config)
                item = Received(response.version_info, response.nonce, config)
                self.history.append(item)
                reply = self.on_response(item)
                if self.ack_delay:
                    time.sleep(self.ack_delay)
                if reply == "silent" or self.stopped.is_set():
                    continue
                self._requests.put(self._build_request(item, nack=reply == "nack"))
                self.replies_sent.append((item.version, reply))
        except Exception as exc:  # pragma: no cover - shutdown races
            self.last_error = str(exc)

    def _build_request(
        self, item: Received, *, nack: bool
    ) -> discovery_pb2.DiscoveryRequest:
        request = discovery_pb2.DiscoveryRequest(
            node=base_pb2.Node(id=self.node_id),
            resource_names=[ROUTE_NAME],
            type_url=TYPE_URL,
            version_info=item.version,
            response_nonce=item.nonce,
        )
        if nack:
            request.error_detail.message = (
                f"route rejected by synthetic proxy {self.node_id}"
            )
        return request
