"""Route-release state machine for an xDS RDS control plane.

The control plane keeps these facts per proxy (identified by ``node.id``):

* which version it last **confirmed** (ACKed) for ``local_route``,
* the most recent version it **rejected** (NACKed) and why,
* which responses are still awaiting a receipt (ACK or NACK).

Design points the on-call queries depend on:

* A NACK never advances ``confirmed_version``; the proxy keeps its previous ACK.
* Every response carries a unique nonce and receipts are matched by
  (live connection, nonce).  A receipt that arrives late on an old connection
  can never find its nonce in the live connection's pending set, so it cannot
  change the reported confirmed/rejected versions.
* A proxy has at most ``max_pending_per_proxy`` unreceipted versions.  When the
  cap is hit, the oldest pending response is superseded.  Releases keep flowing
  to *other* proxies because each stream has its own mailbox and the shared
  state lock is only held for bookkeeping.
* Every release is a complete ``RouteConfiguration``.  A proxy that reconnects
  is sent the current version immediately and can skip every intermediate
  version; a stale receipt from the dead stream is ignored.

All public methods are thread-safe.
"""

from __future__ import annotations

import asyncio
import itertools
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field

from envoy.config.route.v3 import route_pb2

from . import routes

CONFIRMED = "confirmed"
REJECTED = "rejected"


@dataclass(frozen=True)
class VersionRecord:
    version: str
    table: dict
    seq: int = 0
    # The parsed RouteConfiguration is built once per release and reused for
    # every proxy/stream instead of re-parsing the proto-JSON under the state
    # lock on every fan-out.
    config: route_pb2.RouteConfiguration | None = None


@dataclass
class PendingReceipt:
    version: str
    nonce: str
    connection_id: int
    sent_at: float
    version_seq: int = 0


@dataclass
class ProxyState:
    proxy_id: str
    node: dict = field(default_factory=dict)
    confirmed_version: str | None = None
    confirmed_version_seq: int = -1
    confirmed_at: float | None = None
    last_rejected_version: str | None = None
    last_rejected_reason: str | None = None
    last_rejected_at: float | None = None
    # Outstanding receipts in send order: nonce -> PendingReceipt.
    pending: "OrderedDict[str, PendingReceipt]" = field(default_factory=OrderedDict)
    connection_id: int | None = None
    connected_at: float | None = None
    disconnected_at: float | None = None
    sent_count: int = 0
    ack_count: int = 0
    nack_count: int = 0
    superseded_count: int = 0
    ignored_receipts: int = 0

    def snapshot(self) -> dict:
        pending = list(self.pending.values())
        return {
            "proxy_id": self.proxy_id,
            "node": self.node,
            "confirmed_version": self.confirmed_version,
            "confirmed_at": self.confirmed_at,
            "last_rejected_version": self.last_rejected_version,
            "last_rejected_reason": self.last_rejected_reason,
            "last_rejected_at": self.last_rejected_at,
            "pending_count": len(pending),
            "pending_versions": [p.version for p in pending],
            "connected": self.connection_id is not None,
            "connection_id": self.connection_id,
            "connected_at": self.connected_at,
            "disconnected_at": self.disconnected_at,
            "sent_count": self.sent_count,
            "ack_count": self.ack_count,
            "nack_count": self.nack_count,
            "superseded_count": self.superseded_count,
            "ignored_receipts": self.ignored_receipts,
        }


@dataclass(frozen=True)
class Delivery:
    """A response a stream should write out."""

    version: str
    nonce: str
    config: route_pb2.RouteConfiguration


class Mailbox:
    """A single stream's outbound queue, decoupled from every other stream.

    The queue is bounded: an xDS response is a *complete* configuration, so a
    newer response strictly supersedes an older undelivered one.  Dropping the
    oldest queued response keeps a slow reader from growing memory without
    bound, and the newest state always survives.

    The synchronous ``get``/``put`` API is used by the state-machine tests and
    by bookkeeping callers (HTTP/worker threads); the async ``aget`` API is
    used by the grpc.aio pump and is woken immediately across threads via
    :meth:`asyncio.Future` callbacks scheduled with ``call_soon_threadsafe``.
    """

    def __init__(self, maxsize: int) -> None:
        self._items: deque[Delivery] = deque()
        self._maxsize = maxsize
        self._cond = threading.Condition()
        self._closed = False
        # Async waiters belong to the single gRPC event-loop thread.  They are
        # only touched under ``_cond`` and resolved through the loop.
        self._async_waiters: set[asyncio.Future] = set()

    def put(self, item: Delivery) -> Delivery | None:
        """Enqueue ``item``; return the evicted oldest delivery, if any."""

        with self._cond:
            if self._closed:
                return item
            evicted = None
            if self._maxsize > 0 and len(self._items) >= self._maxsize:
                evicted = self._items.popleft()
            self._items.append(item)
            self._cond.notify()
            waiters = list(self._async_waiters)
            self._async_waiters.clear()
        _wake_async_waiters(waiters)
        return evicted

    def get(self, timeout: float) -> Delivery | None:
        with self._cond:
            if not self._items and not self._closed:
                self._cond.wait_for(lambda: self._items or self._closed, timeout)
            if self._items:
                return self._items.popleft()
            return None

    async def aget(self, timeout: float = 0.25) -> Delivery | None:
        """Wait for the next delivery without blocking the event loop.

        Returns ``None`` on timeout or when the mailbox is closed.  The caller
        re-checks stream/context liveness after a timeout.
        """

        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        while True:
            with self._cond:
                if self._items:
                    return self._items.popleft()
                if self._closed:
                    return None
                waiter: asyncio.Future[None] = loop.create_future()
                self._async_waiters.add(waiter)
            remaining = deadline - loop.time()
            if remaining <= 0:
                with self._cond:
                    self._async_waiters.discard(waiter)
                return None
            try:
                await asyncio.wait_for(waiter, timeout=remaining)
            except asyncio.TimeoutError:
                with self._cond:
                    self._async_waiters.discard(waiter)
                return None
            except asyncio.CancelledError:
                with self._cond:
                    self._async_waiters.discard(waiter)
                raise
            # Woken by put()/close(); loop back and take the item under lock.

    def close(self) -> bool:
        with self._cond:
            if self._closed:
                return False
            self._closed = True
            self._items.clear()
            self._cond.notify_all()
            waiters = list(self._async_waiters)
            self._async_waiters.clear()
        _wake_async_waiters(waiters)
        return True

    def remove(self, nonce: str) -> bool:
        """Drop an undelivered response by nonce. Returns ``True`` if removed."""

        with self._cond:
            for index, item in enumerate(self._items):
                if item.nonce == nonce:
                    del self._items[index]
                    return True
            return False

    @property
    def closed(self) -> bool:
        with self._cond:
            return self._closed


def _resolve_async_waiter(future: asyncio.Future[None]) -> None:
    if not future.done():
        future.set_result(None)


def _wake_async_waiters(waiters: list[asyncio.Future]) -> None:
    for future in waiters:
        if future.done():
            continue
        try:
            loop = future.get_loop()
        except RuntimeError:
            continue
        # put()/close() may run on an HTTP or test thread; only the loop may
        # resolve the future.
        loop.call_soon_threadsafe(_resolve_async_waiter, future)


class RouteState:
    """Version catalog plus per-proxy ACK/NACK accounting."""

    def __init__(self, max_pending_per_proxy: int = 2) -> None:
        if max_pending_per_proxy < 1:
            raise ValueError("max_pending_per_proxy must be >= 1")
        self._max_pending = max_pending_per_proxy
        self._lock = threading.RLock()
        self._versions: "OrderedDict[str, VersionRecord]" = OrderedDict()
        self._current_version: str | None = None
        self._proxies: dict[str, ProxyState] = {}
        self._mailboxes: dict[int, Mailbox] = {}
        self._conn_seq = itertools.count(1)
        self._version_seq = itertools.count(1)
        self._release_seq = itertools.count(1)
        self._nonce_seq = itertools.count(1)

    @property
    def max_pending_per_proxy(self) -> int:
        return self._max_pending

    # ---------------------------------------------------------------- publishing

    def publish(self, table: dict, version: str | None = None) -> VersionRecord:
        """Add a complete route table as a new version and push it to proxies.

        ``table`` is validated first so a malformed table is reported to the
        HTTP caller without creating a version.
        """

        config = routes.build_route_config(table)  # raises on invalid proto-JSON
        with self._lock:
            if version is None:
                version = f"v{next(self._version_seq)}"
            if version in self._versions:
                raise ValueError(f"version {version!r} already exists")
            record = VersionRecord(
                version=version,
                table=table,
                seq=next(self._release_seq),
                config=config,
            )
            self._versions[version] = record
            self._current_version = version
            for proxy in self._proxies.values():
                self._offer_locked(proxy, record)
            return record

    def current_version(self) -> str | None:
        with self._lock:
            return self._current_version

    def current_record(self) -> VersionRecord | None:
        with self._lock:
            return self._current_locked()

    def all_versions(self) -> list[dict]:
        with self._lock:
            return [
                {
                    "version": record.version,
                    "table": record.table,
                    "current": record.version == self._current_version,
                }
                for record in self._versions.values()
            ]

    # --------------------------------------------------------------- connections

    def open_connection(self, proxy_id: str, node: dict | None = None) -> int:
        """Register a stream for ``proxy_id`` and resend the current version.

        Any previous stream is retired: its mailbox is closed and its pending
        receipts are dropped, so nothing it sends later is trusted.
        """

        with self._lock:
            proxy = self._get_or_create_proxy_locked(proxy_id, node or {})
            old_conn = proxy.connection_id
            if old_conn is not None:
                self._retire_connection_locked(proxy, old_conn)
            conn_id = next(self._conn_seq)
            proxy.connection_id = conn_id
            proxy.connected_at = time.time()
            proxy.disconnected_at = None
            self._mailboxes[conn_id] = Mailbox(self._max_pending)
            self._offer_locked(proxy, self._current_locked(), force=True)
            return conn_id

    def close_connection(self, proxy_id: str, connection_id: int) -> None:
        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None or proxy.connection_id != connection_id:
                return
            self._retire_connection_locked(proxy, connection_id)

    def mailbox(self, connection_id: int) -> Mailbox | None:
        with self._lock:
            return self._mailboxes.get(connection_id)

    # ------------------------------------------------------------------- receipts

    def handle_ack(
        self,
        proxy_id: str,
        connection_id: int,
        version: str | None,
        nonce: str | None,
    ) -> bool:
        """Record an ACK. Returns ``True`` if it changed the proxy's state.

        The version is taken from the nonce we sent, not from the request, so
        a forged or stale ``version_info`` cannot poison the record.
        """

        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None:
                return False
            pending = self._match_receipt_locked(proxy, connection_id, nonce)
            if pending is None:
                self._note_ignored_locked(proxy, nonce)
                return False
            # Receipts are matched by nonce, so out-of-order delivery inside
            # one stream is possible.  Never let an older version overwrite a
            # newer confirmation.
            if pending.version_seq < proxy.confirmed_version_seq:
                proxy.ignored_receipts += 1
                proxy.pending.pop(pending.nonce, None)
                return False
            proxy.confirmed_version = pending.version
            proxy.confirmed_version_seq = pending.version_seq
            proxy.confirmed_at = time.time()
            proxy.ack_count += 1
            proxy.pending.pop(pending.nonce, None)
            return True

    def handle_nack(
        self,
        proxy_id: str,
        connection_id: int,
        version: str | None,
        nonce: str | None,
        reason: str | None,
    ) -> bool:
        """Record a NACK without touching ``confirmed_version``."""

        with self._lock:
            proxy = self._proxies.get(proxy_id)
            if proxy is None:
                return False
            pending = self._match_receipt_locked(proxy, connection_id, nonce)
            if pending is None:
                self._note_ignored_locked(proxy, nonce)
                return False
            proxy.last_rejected_version = pending.version
            proxy.last_rejected_reason = reason or "no detail supplied by proxy"
            proxy.last_rejected_at = time.time()
            proxy.nack_count += 1
            proxy.pending.pop(pending.nonce, None)
            return True

    def record_receipt(
        self,
        proxy_id: str,
        connection_id: int,
        *,
        version: str | None,
        nonce: str | None,
        error: str | None,
    ) -> bool:
        if error:
            return self.handle_nack(proxy_id, connection_id, version, nonce, error)
        return self.handle_ack(proxy_id, connection_id, version, nonce)

    # --------------------------------------------------------------- observability

    def proxy_snapshot(self, proxy_id: str) -> dict | None:
        with self._lock:
            proxy = self._proxies.get(proxy_id)
            return proxy.snapshot() if proxy else None

    def list_proxies(self) -> list[dict]:
        with self._lock:
            return [p.snapshot() for p in self._proxies.values()]

    # ------------------------------------------------------------------ internals

    def _get_or_create_proxy_locked(self, proxy_id: str, node: dict) -> ProxyState:
        proxy = self._proxies.get(proxy_id)
        if proxy is None:
            proxy = ProxyState(proxy_id=proxy_id)
            self._proxies[proxy_id] = proxy
        if node:
            proxy.node = node
        return proxy

    def _current_locked(self) -> VersionRecord | None:
        if self._current_version is None:
            return None
        return self._versions[self._current_version]

    def _retire_connection_locked(self, proxy: ProxyState, conn_id: int) -> None:
        mailbox = self._mailboxes.pop(conn_id, None)
        if mailbox is not None:
            mailbox.close()
        if proxy.connection_id == conn_id:
            proxy.connection_id = None
            proxy.disconnected_at = time.time()
        # Receipts that belonged to that stream can never be valid again.
        proxy.pending.clear()

    def _offer_locked(
        self,
        proxy: ProxyState,
        record: VersionRecord | None,
        force: bool = False,
    ) -> None:
        if record is None:
            return
        conn_id = proxy.connection_id
        if conn_id is None:
            return
        mailbox = self._mailboxes.get(conn_id)
        if mailbox is None:
            return
        if not force and proxy.confirmed_version == record.version:
            return
        nonce = f"{conn_id}-{next(self._nonce_seq)}"
        proxy.pending[nonce] = PendingReceipt(
            version=record.version,
            nonce=nonce,
            connection_id=conn_id,
            sent_at=time.time(),
            version_seq=record.seq,
        )
        proxy.sent_count += 1
        config = record.config
        if config is None:  # records created before the config cache existed
            config = routes.build_route_config(record.table)
        evicted = mailbox.put(
            Delivery(
                version=record.version,
                nonce=nonce,
                config=config,
            )
        )
        # The mailbox is capped; if it dropped an undelivered response, that
        # version can no longer be receipted.
        if evicted is not None:
            self._forget_pending_locked(proxy, evicted.nonce)
        # A proxy may sit on responses without ACKing them (e.g. a synthetic
        # client that never reads).  Cap the un-receipted set so memory stays
        # bounded; the newest versions are the ones that survive.
        while len(proxy.pending) > self._max_pending:
            oldest_nonce = next(iter(proxy.pending))
            self._forget_pending_locked(proxy, oldest_nonce)
            mailbox.remove(oldest_nonce)

    def _match_receipt_locked(
        self, proxy: ProxyState, connection_id: int, nonce: str | None
    ) -> PendingReceipt | None:
        if not nonce:
            return None
        if proxy.connection_id != connection_id:
            return None
        pending = proxy.pending.get(nonce)
        if pending is None or pending.connection_id != connection_id:
            return None
        return pending

    @staticmethod
    def _note_ignored_locked(proxy: ProxyState, nonce: str | None) -> None:
        # An empty nonce is Envoy's normal first request on a new stream, not a
        # stale receipt; don't count it as something we ignored.
        if nonce:
            proxy.ignored_receipts += 1

    @staticmethod
    def _forget_pending_locked(proxy: ProxyState, nonce: str) -> None:
        if proxy.pending.pop(nonce, None) is not None:
            proxy.superseded_count += 1
