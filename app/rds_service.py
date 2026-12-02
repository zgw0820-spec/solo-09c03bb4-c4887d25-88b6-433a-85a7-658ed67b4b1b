"""gRPC implementation of Envoy's v3 Route Discovery Service (streaming RDS)."""

from __future__ import annotations

import logging
import threading
from typing import Iterator

import grpc
from envoy.config.route.v3 import route_pb2
from envoy.service.discovery.v3 import discovery_pb2
from envoy.service.route.v3 import rds_pb2_grpc
from google.protobuf import any_pb2

from . import routes
from .state import RouteState

log = logging.getLogger(__name__)


def _node_to_dict(node) -> dict:
    return {
        "id": node.id,
        "cluster": node.cluster,
        "user_agent_name": node.user_agent_name,
        "user_agent_version": node.user_agent_version,
    }


class RouteDiscoveryService(rds_pb2_grpc.RouteDiscoveryServiceServicer):
    """Serves one ``local_route`` RouteConfiguration to every connected proxy.

    The resource name is fixed: the demo publishes a single route table, and
    each release is the full RouteConfiguration rather than a delta.
    """

    def __init__(self, state: RouteState) -> None:
        self._state = state

    # ------------------------------------------------------------------ streaming

    def StreamRoutes(  # noqa: N802 - gRPC method name
        self,
        request_iterator: Iterator[discovery_pb2.DiscoveryRequest],
        context: grpc.ServicerContext,
    ) -> Iterator[discovery_pb2.DiscoveryResponse]:
        proxy_id, node = self._read_first_request(request_iterator, context)
        if proxy_id is None:
            return
        conn_id = self._state.open_connection(proxy_id, node)
        mailbox = self._state.mailbox(conn_id)
        stop = threading.Event()

        # Requests (ACK/NACK/refresh) arrive on this same stream; drain them in
        # a helper so the main generator can also push responses.
        reader = threading.Thread(
            target=self._drain_requests,
            args=(request_iterator, proxy_id, conn_id, stop),
            name=f"rds-reader-{proxy_id}-{conn_id}",
            daemon=True,
        )
        reader.start()
        log.info("RDS stream opened proxy=%s conn=%s", proxy_id, conn_id)
        try:
            while context.is_active() and mailbox is not None:
                delivery = mailbox.get(timeout=0.5)
                if delivery is None:
                    if mailbox.closed or not context.is_active():
                        break
                    continue
                yield self._build_response(delivery.version, delivery.nonce, delivery.config)
        finally:
            stop.set()
            self._state.close_connection(proxy_id, conn_id)
            if mailbox is not None:
                mailbox.close()
            log.info("RDS stream closed proxy=%s conn=%s", proxy_id, conn_id)

    # ------------------------------------------------------------------- internals

    def _read_first_request(
        self,
        request_iterator: Iterator[discovery_pb2.DiscoveryRequest],
        context: grpc.ServicerContext,
    ) -> tuple[str | None, dict]:
        for request in request_iterator:
            if request.HasField("node") and request.node.id:
                return request.node.id, _node_to_dict(request.node)
            # Envoy always sends node on the first request; tolerate a missing
            # one by keying on the peer address so the demo still works.
            peer = context.peer()
            if peer:
                return f"unknown@{peer}", {}
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "no initial DiscoveryRequest")
        return None, {}

    def _drain_requests(
        self,
        request_iterator: Iterator[discovery_pb2.DiscoveryRequest],
        proxy_id: str,
        conn_id: int,
        stop: threading.Event,
    ) -> None:
        try:
            for request in request_iterator:
                if stop.is_set():
                    break
                self._handle_request(proxy_id, conn_id, request)
        except Exception:  # pragma: no cover - stream teardown races
            log.debug("RDS request reader ended", exc_info=True)

    def _handle_request(
        self,
        proxy_id: str,
        conn_id: int,
        request: discovery_pb2.DiscoveryRequest,
    ) -> None:
        # Only the configured resource matters.  Empty resource_names means
        # "everything of this type", which is also us.
        if request.resource_names and routes.ROUTE_CONFIG_NAME not in request.resource_names:
            return
        if not request.version_info and not request.response_nonce:
            # Envoy's opening request.
            return
        error = request.error_detail.message if request.HasField("error_detail") else None
        changed = self._state.record_receipt(
            proxy_id,
            conn_id,
            version=request.version_info or None,
            nonce=request.response_nonce or None,
            error=error,
        )
        if changed:
            log.info(
                "RDS receipt proxy=%s conn=%s version=%s result=%s",
                proxy_id,
                conn_id,
                request.version_info,
                "NACK" if error else "ACK",
            )
        else:
            log.info(
                "RDS receipt ignored proxy=%s conn=%s version=%s nonce=%s",
                proxy_id,
                conn_id,
                request.version_info,
                request.response_nonce,
            )

    @staticmethod
    def _build_response(
        version: str, nonce: str, config: route_pb2.RouteConfiguration
    ) -> discovery_pb2.DiscoveryResponse:
        packed: any_pb2.Any = routes.pack_route_config(config)
        return discovery_pb2.DiscoveryResponse(
            version_info=version,
            type_url=routes.TYPE_URL,
            nonce=nonce,
            resources=[packed],
        )
