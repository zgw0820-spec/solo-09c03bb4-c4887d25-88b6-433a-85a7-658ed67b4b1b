#!/usr/bin/env python3
"""Asyncio scale / isolation / same-id-switch driver for the RDS control plane.

One event loop drives hundreds of real v3 RDS gRPC streams, so the driver does
not create one OS thread per proxy (unlike scripts/demo.py's XdsClient).  It
is used for the delivery self-check and can run inside the optional
``stress`` Docker Compose profile::

    python scripts/stress_async.py --mode all --n 100 \\
        --http http://control-plane:8000 --grpc control-plane:18000

Modes:

* ``scale``  - N distinct proxies connect, releases are published over HTTP,
               every proxy must receive and confirm the newest version.
* ``slow``   - one paused/never-ACKing proxy plus a healthy fleet and a late
               newcomer; the slow peer must not block anyone.
* ``switch`` - same proxy id opens a second stream while the first is stuck
               on a large send; the new stream must get the current table and
               the old client must be torn down.

When ``--server-pid`` is given, the control plane process thread count
(``/proc/<pid>/status Threads``) is printed at each stage.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import urllib.request
from dataclasses import dataclass

import grpc.aio
from envoy.config.core.v3 import base_pb2
from envoy.config.route.v3 import route_pb2
from envoy.service.discovery.v3 import discovery_pb2
from envoy.service.route.v3 import rds_pb2_grpc

ROUTE_NAME = "local_route"
TYPE_URL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"


# --------------------------------------------------------------------------- HTTP

def http_json(method: str, url: str) -> dict:
    request = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.loads(response.read())


def server_threads(pid: int | None) -> int | None:
    if not pid:
        return None
    try:
        with open(f"/proc/{pid}/status", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("Threads:"):
                    return int(line.split()[1])
    except FileNotFoundError:
        return None
    return None


async def wait_confirmed(base: str, ids: set[str], version: str,
                         timeout: float = 30.0) -> tuple[int, dict]:
    deadline = time.monotonic() + timeout
    rows: dict[str, dict] = {}
    while time.monotonic() < deadline:
        data = await asyncio.to_thread(http_json, "GET", f"{base}/proxies")
        rows = {p["proxy_id"]: p for p in data["proxies"]}
        if all(rows.get(pid, {}).get("confirmed_version") == version for pid in ids):
            return len(ids), rows
        await asyncio.sleep(0.2)
    ok = sum(1 for pid in ids if rows.get(pid, {}).get("confirmed_version") == version)
    return ok, rows


# --------------------------------------------------------------------------- client

@dataclass
class Received:
    version: str
    nonce: str


class AsyncRds:
    def __init__(self, target: str, node_id: str, *, policy: str = "ack",
                 pause_after_first: bool = False, channel=None,
                 window_options: bool = False) -> None:
        self.target = target
        self.node_id = node_id
        self.policy = policy
        self.pause_after_first = pause_after_first
        self._channel = channel
        self._owns_channel = channel is None
        options = [
            ("grpc.http2.initial_stream_window_size", 1024),
            ("grpc.http2.initial_connection_window_size", 1024),
        ] if window_options else []
        self._options = options
        self.history: list[Received] = []
        self.errors: list[str] = []
        self._queue: asyncio.Queue = asyncio.Queue()
        self._first = asyncio.Event()
        self._task: asyncio.Task | None = None
        self.stopped = asyncio.Event()

    async def start(self, timeout: float = 10.0) -> None:
        if self._channel is None:
            self._channel = grpc.aio.insecure_channel(self.target, options=self._options)
        self._task = asyncio.create_task(self._run(), name=f"stress-{self.node_id}")
        await asyncio.wait_for(self._first.wait(), timeout=timeout)

    async def stop(self) -> None:
        self.stopped.set()
        await self._queue.put(None)
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._owns_channel and self._channel is not None:
            await self._channel.close()

    async def wait_version(self, version: str, timeout: float = 15.0) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            if any(item.version == version for item in self.history):
                return True
            await asyncio.sleep(0.02)
        return False

    async def _iter_requests(self):
        yield discovery_pb2.DiscoveryRequest(
            node=base_pb2.Node(id=self.node_id),
            resource_names=[ROUTE_NAME],
            type_url=TYPE_URL,
        )
        while True:
            request = await self._queue.get()
            if request is None:
                return
            yield request

    async def _run(self) -> None:
        stub = rds_pb2_grpc.RouteDiscoveryServiceStub(self._channel)  # type: ignore[arg-type]
        try:
            call = stub.StreamRoutes(self._iter_requests())
            seen = 0
            async for response in call:
                self.history.append(Received(response.version_info, response.nonce))
                self._first.set()
                seen += 1
                if self.pause_after_first and seen >= 1:
                    while not self.stopped.is_set():
                        await asyncio.sleep(0.05)
                    return
                if self.policy == "silent" or self.stopped.is_set():
                    continue
                request = discovery_pb2.DiscoveryRequest(
                    node=base_pb2.Node(id=self.node_id),
                    resource_names=[ROUTE_NAME],
                    type_url=TYPE_URL,
                    version_info=response.version_info,
                    response_nonce=response.nonce,
                )
                if self.policy == "nack":
                    request.error_detail.message = f"stress nack from {self.node_id}"
                await self._queue.put(request)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            self.errors.append(f"{type(exc).__name__}: {exc}")


def big_table_payload() -> dict:
    """A valid table with a ~2 MB direct-response body.

    Built inline so the script is self-contained and can run as
    ``python scripts/stress_async.py`` without the repo root on PYTHONPATH.
    """

    return {
        "name": ROUTE_NAME,
        "virtual_hosts": [
            {
                "name": "demo",
                "domains": ["*"],
                "response_headers_to_add": [
                    {"header": {"key": "x-route-version", "value": "big-1"}}
                ],
                "routes": [
                    {
                        "name": "api",
                        "match": {"prefix": "/api"},
                        "route": {"cluster": "demo_upstream", "prefix_rewrite": "/upstream"},
                    },
                    {
                        "name": "healthz",
                        "match": {"prefix": "/healthz"},
                        "direct_response": {
                            "status": 200,
                            "body": {"inline_string": "x" * 2_000_000},
                        },
                    },
                ],
            }
        ],
    }


def publish_raw(base: str, table: dict, version: str) -> None:
    req = urllib.request.Request(
        f"{base}/route-table",
        data=json.dumps({"table": table, "version": version}).encode(),
        method="POST",
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        resp.read()


# --------------------------------------------------------------------------- modes

async def mode_scale(args: argparse.Namespace) -> int:
    base, target, n, pid = args.http, args.grpc, args.n, args.server_pid
    prefix = args.prefix
    print(f"[scale] n={n} target={target} server_threads_idle={server_threads(pid)}")
    shared = grpc.aio.insecure_channel(target) if args.channels == "shared" else None
    clients = [
        AsyncRds(target, f"{prefix}-{i:04d}", channel=shared)
        for i in range(n)
    ]
    t0 = time.monotonic()
    results = await asyncio.gather(
        *(c.start() for c in clients), return_exceptions=True
    )
    connected = sum(1 for r in results if r is None)
    print(f"[scale] connected={connected}/{n} in {time.monotonic()-t0:.1f}s "
          f"server_threads={server_threads(pid)}")
    if connected != n:
        for i, r in enumerate(results):
            if isinstance(r, BaseException):
                print(f"[scale]   start failure {clients[i].node_id}: {r!r}")
        return 1

    await asyncio.sleep(0.5)
    newest = f"{args.release_prefix}3"
    for j in range(1, 4):
        await asyncio.to_thread(
            http_json, "POST", f"{base}/demo/publish?version={args.release_prefix}{j}"
        )
        await asyncio.sleep(0.3)

    saw = 0
    for client in clients:
        if await client.wait_version(newest, timeout=10):
            saw += 1
    ids = {c.node_id for c in clients}
    confirmed, _rows = await wait_confirmed(base, ids, newest, timeout=30)
    print(f"[scale] received newest on stream={saw}/{n} confirmed via HTTP={confirmed}/{n}")
    print(f"[scale] server_threads with {n} streams={server_threads(pid)}")

    if args.hold:
        await asyncio.sleep(args.hold)
        print(f"[scale] server_threads after hold={server_threads(pid)}")

    for client in clients:
        await client.stop()
    if shared is not None:
        await shared.close()
    await asyncio.sleep(1.0)
    print(f"[scale] server_threads after disconnect={server_threads(pid)}")

    ok = saw == n and confirmed == n
    print(f"[scale] RESULT={'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


async def mode_slow(args: argparse.Namespace) -> int:
    base, target = args.http, args.grpc
    slow = AsyncRds(target, f"{args.prefix}-slow", policy="silent",
                    pause_after_first=args.paused)
    await slow.start()
    healthy = [AsyncRds(target, f"{args.prefix}-h{i:03d}") for i in range(args.n)]
    for client in healthy:
        await client.start()
    print(f"[slow] slow(paused={args.paused}) + {len(healthy)} healthy up; "
          f"server_threads={server_threads(args.server_pid)}")

    newest = f"{args.release_prefix}s4"
    for j in range(1, 5):
        await asyncio.to_thread(
            http_json, "POST",
            f"{base}/demo/publish?version={args.release_prefix}s{j}",
        )
        await asyncio.sleep(0.2)

    for client in healthy:
        assert await client.wait_version(newest, timeout=10), client.node_id
    ids = {c.node_id for c in healthy}
    confirmed, rows = await wait_confirmed(base, ids, newest, timeout=25)
    slow_view = await asyncio.to_thread(
        http_json, "GET", f"{base}/proxies/{args.prefix}-slow/versions"
    )
    newcomer = AsyncRds(target, f"{args.prefix}-late")
    await newcomer.start()
    got_new = await newcomer.wait_version(newest, timeout=10)
    _new_ok, newcomer_rows = await wait_confirmed(
        base, {f"{args.prefix}-late"}, newest, timeout=15
    )
    print(f"[slow] healthy confirmed={confirmed}/{len(healthy)}; newcomer_got={got_new}; "
          f"slow pending={slow_view['pending_versions']}")
    ok = (
        confirmed == len(healthy)
        and got_new
        and len(slow_view["pending_versions"]) <= 2
        and newcomer_rows.get(f"{args.prefix}-late", {}).get("confirmed_version") == newest
    )
    await newcomer.stop()
    for client in healthy:
        await client.stop()
    await slow.stop()
    print(f"[slow] RESULT={'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


async def mode_switch(args: argparse.Namespace) -> int:
    base, target = args.http, args.grpc
    pid = args.server_pid
    # A long-lived server may already be past v0; the opening stream is always
    # sent the CURRENT version, so discover it first.
    current = (await asyncio.to_thread(http_json, "GET", f"{base}/route-table"))["version"]
    big_version = f"big-{int(time.time())}"
    old = AsyncRds(
        target, f"{args.prefix}-same", pause_after_first=True, window_options=True
    )
    await old.start()
    assert await old.wait_version(current), f"old stream never received {current}"
    old_view = await asyncio.to_thread(
        http_json, "GET", f"{base}/proxies/{args.prefix}-same"
    )
    old_conn = old_view["connection_id"]
    print(f"[switch] old stream conn={old_conn} parked after {current}; "
          f"server_threads={server_threads(pid)}")

    table = big_table_payload()
    await asyncio.to_thread(publish_raw, base, table, big_version)
    await asyncio.sleep(1.5)
    print(f"[switch] big release {big_version} pushed; old errors={old.errors} "
          f"server_threads={server_threads(pid)}")

    new = AsyncRds(target, f"{args.prefix}-same")
    t0 = time.monotonic()
    await new.start()
    got = await new.wait_version(big_version, timeout=15)
    elapsed = time.monotonic() - t0
    new_view = await asyncio.to_thread(
        http_json, "GET", f"{base}/proxies/{args.prefix}-same"
    )
    new_conn = new_view["connection_id"]
    print(f"[switch] new stream got {big_version} in {elapsed:.2f}s; conn={new_conn} "
          f"(old={old_conn}); confirmed={new_view['confirmed_version']}")

    ok = got and new_conn != old_conn
    # Give the new ACK time, then confirm the generation is stable.
    _confirmed, rows = await wait_confirmed(
        base, {f"{args.prefix}-same"}, big_version, timeout=15
    )
    view = rows[f"{args.prefix}-same"]
    ok = ok and view["confirmed_version"] == big_version and view["connection_id"] == new_conn
    print(f"[switch] final view confirmed={view['confirmed_version']} "
          f"conn={view['connection_id']} ignored={view['ignored_receipts']}")

    await new.stop()
    await old.stop()
    print(f"[switch] RESULT={'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


# --------------------------------------------------------------------------- main

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--http", default="http://127.0.0.1:8000")
    parser.add_argument("--grpc", default="127.0.0.1:18000")
    parser.add_argument("--server-pid", type=int, default=0)
    parser.add_argument("--n", type=int, default=100)
    parser.add_argument("--prefix", default="stress")
    parser.add_argument("--release-prefix", default="rel-")
    parser.add_argument("--channels", choices=["shared", "per"], default="per",
                        help="per: one gRPC channel per client (faithful to N Envoys)")
    parser.add_argument("--hold", type=float, default=0.0)
    parser.add_argument("--paused", action="store_true",
                        help="slow mode: fully stop reading (default is silent ACK policy)")
    parser.add_argument("--mode", choices=["scale", "slow", "switch", "all"],
                        default="all")
    args = parser.parse_args()
    if not args.server_pid:
        args.server_pid = int(os.environ.get("SERVER_PID", "0")) or None

    if args.mode == "scale":
        return asyncio.run(mode_scale(args))
    if args.mode == "slow":
        return asyncio.run(mode_slow(args))
    if args.mode == "switch":
        return asyncio.run(mode_switch(args))

    rc = 0
    for mode in (mode_scale, mode_slow, mode_switch):
        sub = argparse.Namespace(**vars(args))
        sub.mode = mode.__name__.removeprefix("mode_")
        try:
            rc |= asyncio.run(mode(sub))
        except Exception as exc:  # noqa: BLE001
            print(f"[{sub.mode}] HARNESS ERROR {type(exc).__name__}: {exc}")
            rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
