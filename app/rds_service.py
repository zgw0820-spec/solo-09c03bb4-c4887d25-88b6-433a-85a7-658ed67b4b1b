"""gRPC implementation of Envoy's v3 Route Discovery Service (streaming RDS).

Concurrency model (the scale fix)
---------------------------------

The server is ``grpc.aio``: every ``StreamRoutes`` RPC is an asyncio task on
the single gRPC event loop (which ``app.server`` runs on one dedicated
daemon thread).  Each stream additionally gets one reader task.  There are
**no per-proxy Python threads and no per-stream gRPC worker threads**, so the
number of Python threads used by RDS stays constant when the number of online
proxies grows past the old ``GRPC_MAX_WORKERS`` pool size.

Isolation and reconnect semantics
----------------------------------

* Each stream owns a bounded :class:`~app.state.Mailbox`.  A proxy that stops
  reading only stalls its own writer at ``await context.write`` (gRPC/HTTP2
  back-pressure); the event loop keeps pumping every other stream, and
  publishing only does non-blocking mailbox enqueues plus short state
  bookkeeping.
* Receipts and cleanup are generation-guarded in :class:`~app.state.RouteState`
  by ``(proxy_id, connection_id, nonce)``.  A late receipt or a delayed
  close from a retired stream can never modify the state of the stream that
  now owns the proxy id.
* When a new stream opens for a proxy id that still has an old live stream,
  ``RouteState.open_connection`` retires the old connection synchronously and
  the service immediately cancels the old session's handler task.  The new
  stream is sent the current full table without waiting for the old RPC to
  exit -- even if the old writer is stuck in a send.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import threading

import grpc
from envoy.config.route.v3 import route_pb2
from envoy.service.discovery.v3 import discovery_pb2
from envoy.service.route.v3 import rds_pb2_grpc
from google.protobuf import any_pb2

from . import routes
from .state import Mailbox, RouteState

log = logging.getLogger(__name__)


def _node_to_dict(node) -> dict:
    return {
        "id": node.id,
        "cluster": node.cluster,
        "user_agent_name": node.user_agent_name,
        "user_agent_version": node.user_agent_version,
    }


class _StreamSession:
    """Bookkeeping and cancellation handles for one live RDS stream."""

    __slots__ = (
        "proxy_id",
        "conn_id",
        "context",
        "handler_task",
        "reader_task",
        "superseded",
        "closing",
    )

    def __init__(
        self,
        proxy_id: str,
        conn_id: int,
        context: "grpc.aio.ServicerContext[discovery_pb2.DiscoveryRequest, discovery_pb2.DiscoveryResponse]",
    ) -> None:
        self.proxy_id = proxy_id
        self.conn_id = conn_id
        self.context = context
        #: The task running ``RouteDiscoveryService.StreamRoutes`` (the writer
        #: pump).  Captured with ``asyncio.current_task()`` on the loop.
        self.handler_task: asyncio.Task | None = None
        self.reader_task: asyncio.Task | None = None
        #: Set when a newer stream took over the same proxy id.
        self.superseded = False
        #: Set while this stream is running its own cleanup.
        self.closing = False

    def supersede(self, reason: str) -> None:
        """Cancel this older stream immediately.

        Called from the replacement stream's coroutine on the same event loop,
        so ``Task.cancel`` is used directly.  Cancellation raises
        ``CancelledError`` at the current await -- including a ``context.write``
        stuck on flow control -- and drives the handler's ``finally`` cleanup.
        An explicit ``abort`` of the old RPC context is scheduled as well so
        the C-core call is torn down even if a send completion is pending in
        the C layer; the abort coroutine consumes the exception that ``abort``
        always raises.
        """

        if self.superseded:
            return
        self.superseded = True
        log.info(
            "RDS stream superseded proxy=%s conn=%s reason=%s",
            self.proxy_id,
            self.conn_id,
            reason,
        )
        task = self.handler_task
        if task is not None and not task.done():
            task.cancel()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover - always called on the loop
            return
        loop.create_task(self._abort_context())

    async def _abort_context(self) -> None:
        try:
            await self.context.abort(
                grpc.StatusCode.CANCELLED,
                "superseded by a newer stream for the same node id",
            )
        except BaseException:  # abort always raises; teardown races are benign
            log.debug(
                "supersede abort finished proxy=%s conn=%s",
                self.proxy_id,
                self.conn_id,
                exc_info=True,
            )


class RouteDiscoveryService(rds_pb2_grpc.RouteDiscoveryServiceServicer):
    """Serves one ``local_route`` RouteConfiguration to every connected proxy.

    The resource name is fixed: the demo publishes a single route table, and
    each release is the full RouteConfiguration rather than a delta.
    """

    def __init__(self, state: RouteState) -> None:
        self._state = state
        #: conn_id -> session.  Mutations happen on the aio event-loop thread;
        #: ``_registry_lock`` only lets test/observation code snapshot it from
        #: another thread.
        self._sessions: dict[int, _StreamSession] = {}
        self._registry_lock = threading.Lock()

    # ------------------------------------------------------------- observability

    def active_connection_ids(self) -> list[int]:
        """Snapshot of conn ids whose handler is currently registered."""

        with self._registry_lock:
            return list(self._sessions)

    def session_count(self) -> int:
        with self._registry_lock:
            return len(self._sessions)

    def has_session(self, conn_id: int) -> bool:
        with self._registry_lock:
            return conn_id in self._sessions

    def session_handler_done(self, conn_id: int) -> bool | None:
        """Whether the stream handler task has finished; ``None`` if unknown."""

        with self._registry_lock:
            session = self._sessions.get(conn_id)
        if session is None or session.handler_task is None:
            return None
        return session.handler_task.done()

    # ------------------------------------------------------------------ streaming

    async def StreamRoutes(  # noqa: N802 - gRPC method name
        self,
        request_iterator: "grpc.aio.RequestIterator[discovery_pb2.DiscoveryRequest]",
        context: "grpc.aio.ServicerContext[discovery_pb2.DiscoveryRequest, discovery_pb2.DiscoveryResponse]",
    ) -> None:
        # Responses are sent with ``await context.write`` inside
        # ``_pump_mailbox``; this coroutine runs the stream's lifetime and
        # returns when the stream is done/superseded.
        proxy_id, node = await self._read_first_request(request_iterator, context)
        if proxy_id is None:
            return

        previous_conn = self._current_connection_id(proxy_id)
        # open_connection() synchronously retires the previous generation in
        # the state machine (closes its mailbox, drops its pending receipts)
        # and offers the current full table to the new mailbox with force=True.
        conn_id = self._state.open_connection(proxy_id, node)
        mailbox = self._state.mailbox(conn_id)

        session = _StreamSession(proxy_id, conn_id, context)
        session.handler_task = asyncio.current_task()
        with self._registry_lock:
            self._sessions[conn_id] = session

        if previous_conn is not None and previous_conn != conn_id:
            # Do NOT wait for the old RPC to exit: cancel its task right away.
            # The new stream already has its current-table delivery queued.
            self._supersede_session(
                previous_conn,
                "replaced by a new stream for the same node id",
            )

        reader_task = asyncio.create_task(
            self._drain_requests(request_iterator, proxy_id, conn_id, session),
            name=f"rds-reader-{proxy_id}-{conn_id}",
        )
        session.reader_task = reader_task
        reader_task.add_done_callback(
            functools.partial(self._reader_done_callback, session)
        )

        log.info("RDS stream opened proxy=%s conn=%s", proxy_id, conn_id)
        try:
            await self._pump_mailbox(mailbox, context, session)
        except asyncio.CancelledError:
            log.info(
                "RDS stream cancelled proxy=%s conn=%s superseded=%s",
                proxy_id,
                conn_id,
                session.superseded,
            )
            raise
        except grpc.RpcError as exc:
            log.info(
                "RDS stream send failed proxy=%s conn=%s code=%s",
                proxy_id,
                conn_id,
                exc.code(),
            )
        except Exception:  # pragma: no cover - defensive top-level guard
            log.exception(
                "RDS stream loop error proxy=%s conn=%s", proxy_id, conn_id
            )
        finally:
            session.closing = True
            if reader_task is not None and not reader_task.done():
                reader_task.cancel()
            # The reader is a local task; never let its teardown race escape.
            await asyncio.gather(reader_task, return_exceptions=True)

            # Generation-guarded: a no-op when this conn was already replaced.
            self._state.close_connection(proxy_id, conn_id)
            if mailbox is not None:
                mailbox.close()
            with self._registry_lock:
                self._sessions.pop(conn_id, None)
            log.info("RDS stream closed proxy=%s conn=%s", proxy_id, conn_id)

    async def _pump_mailbox(
        self,
        mailbox: Mailbox | None,
        context: "grpc.aio.ServicerContext[discovery_pb2.DiscoveryRequest, discovery_pb2.DiscoveryResponse]",
        session: _StreamSession,
    ) -> None:
        """Write mailbox deliveries to the stream until it is gone.

        Each ``context.write`` is awaited, so a non-reading client applies
        back-pressure to this stream's pump only.
        """

        if mailbox is None:  # pragma: no cover - open_connection always creates it
            return
        while True:
            delivery = await mailbox.aget(timeout=0.25)
            if delivery is None:
                if mailbox.closed or context.cancelled() or context.done():
                    return
                continue
            if session.superseded or session.closing:
                return
            response = self._build_response(
                delivery.version, delivery.nonce, delivery.config
            )
            # If the client is slow/stalled this await blocks only this task;
            # supersede() cancels the handler task to break out of it.
            await context.write(response)

    # ------------------------------------------------------------------- internals

    def _current_connection_id(self, proxy_id: str) -> int | None:
        snapshot = self._state.proxy_snapshot(proxy_id)
        return snapshot["connection_id"] if snapshot is not None else None

    def _supersede_session(self, conn_id: int, reason: str) -> None:
        with self._registry_lock:
            session = self._sessions.get(conn_id)
        if session is not None:
            session.supersede(reason)

    def _reader_done_callback(
        self, session: _StreamSession, task: asyncio.Task
    ) -> None:
        """Unwind the writer when the request side of the stream ends."""

        if session.closing or session.superseded or task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            log.debug(
                "RDS request reader ended with error proxy=%s conn=%s",
                session.proxy_id,
                session.conn_id,
                exc_info=exc,
            )
        # The peer closed/cancelled the request stream (or the iterator
        # failed); cancel the writer so the handler's finally runs promptly
        # instead of waiting for the 250 ms liveness poll.
        handler = session.handler_task
        if handler is not None and not handler.done():
            handler.cancel()

    async def _read_first_request(
        self,
        request_iterator: "grpc.aio.RequestIterator[discovery_pb2.DiscoveryRequest]",
        context: "grpc.aio.ServicerContext[discovery_pb2.DiscoveryRequest, discovery_pb2.DiscoveryResponse]",
    ) -> tuple[str | None, dict]:
        async for request in request_iterator:
            if request.HasField("node") and request.node.id:
                return request.node.id, _node_to_dict(request.node)
            # Envoy always sends node on the first request; tolerate a missing
            # one by keying on the peer address so the demo still works.
            peer = context.peer()
            if peer:
                return f"unknown@{peer}", {}
        await context.abort(
            grpc.StatusCode.INVALID_ARGUMENT, "no initial DiscoveryRequest"
        )
        return None, {}  # pragma: no cover - abort always raises

    async def _drain_requests(
        self,
        request_iterator: "grpc.aio.RequestIterator[discovery_pb2.DiscoveryRequest]",
        proxy_id: str,
        conn_id: int,
        session: _StreamSession,
    ) -> None:
        try:
            async for request in request_iterator:
                if session.closing or session.superseded:
                    break
                self._handle_request(proxy_id, conn_id, request)
        except asyncio.CancelledError:
            raise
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
