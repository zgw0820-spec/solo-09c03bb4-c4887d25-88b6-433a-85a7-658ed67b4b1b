"""Scale tests: more proxies than the old sync server's worker pool.

The pre-optimization server ran every stream inside a
``ThreadPoolExecutor(max_workers=GRPC_MAX_WORKERS=64)`` worker for the whole
stream lifetime plus one reader thread per proxy, so beyond 64 concurrent
proxies new streams could not be serviced and RDS thread count grew ~2N.

These tests drive 80+ real gRPC streams through the aio stack from one
asyncio client loop and assert every proxy is served and reaches the newest
release.  The process-level thread-count measurement is done by
``scripts/stress_async.py`` against a real ``python -m app.server`` subprocess
(see DELIVERY.md).
"""

from __future__ import annotations

import asyncio
import threading

import grpc.aio

from tests.async_xds_client import AsyncRdsClient

FLEET_SIZE = 80  # > the old default GRPC_MAX_WORKERS=64


def test_eighty_proxies_exceeding_old_worker_pool_all_connect_and_catch_up(stack):
    async def scenario() -> None:
        # One shared HTTP/2 channel multiplexes 80 streams; the server treats
        # each stream independently regardless of transport connection count.
        channel = grpc.aio.insecure_channel(stack.target)
        clients = [
            AsyncRdsClient(stack.target, f"fleet-{i:03d}", channel=channel)
            for i in range(FLEET_SIZE)
        ]
        try:
            results = await asyncio.gather(
                *(client.start() for client in clients),
                return_exceptions=True,
            )
            failures = [
                f"{clients[i].node_id}: {results[i]!r}"
                for i, result in enumerate(results)
                if isinstance(result, BaseException)
            ]
            assert not failures, failures[:5]

            for client in clients:
                assert client.history, client.node_id
                assert client.history[0].version == "v0"
            assert stack.servicer.session_count() == FLEET_SIZE

            # The aio server uses one loop thread for all streams; record the
            # process thread count while the fleet is live (client side runs
            # on this test's asyncio thread).
            threads_with_fleet = threading.active_count()

            for index in range(1, 4):
                stack.publish(f"fleet-r{index}")
                await asyncio.sleep(0.25)
            newest = "fleet-r3"

            # Every stream received the newest release on the wire.
            deadline = asyncio.get_running_loop().time() + 20
            while asyncio.get_running_loop().time() < deadline:
                if all(
                    any(item.version == newest for item in client.history)
                    for client in clients
                ):
                    break
                await asyncio.sleep(0.05)
            missing = [
                client.node_id
                for client in clients
                if not any(item.version == newest for item in client.history)
            ]
            assert not missing, f"clients missing {newest}: {missing[:5]}"

            # Every proxy ACKed through the state machine.
            deadline = asyncio.get_running_loop().time() + 15
            while asyncio.get_running_loop().time() < deadline:
                rows = {p["proxy_id"]: p for p in stack.state.list_proxies()}
                if all(
                    rows[f"fleet-{i:03d}"]["confirmed_version"] == newest
                    for i in range(FLEET_SIZE)
                ):
                    break
                await asyncio.sleep(0.05)
            rows = {p["proxy_id"]: p for p in stack.state.list_proxies()}
            unconfirmed = [
                pid
                for pid in (f"fleet-{i:03d}" for i in range(FLEET_SIZE))
                if rows.get(pid, {}).get("confirmed_version") != newest
            ]
            assert not unconfirmed, unconfirmed[:5]

            # No per-stream thread explosion on the server runtime: the
            # dedicated aio loop is a single thread and the test process only
            # adds the pytest/main and client-loop threads.  A generous bound
            # still catches a regression that spawns a thread per stream.
            assert threads_with_fleet < FLEET_SIZE, threads_with_fleet

            for client in clients:
                await client.stop()
            await channel.close()

            # Server registry drains as the streams cancel.
            deadline = asyncio.get_running_loop().time() + 5
            while asyncio.get_running_loop().time() < deadline:
                if stack.servicer.session_count() == 0:
                    break
                await asyncio.sleep(0.05)
            assert stack.servicer.session_count() == 0
        finally:
            for client in clients:
                if client._task is not None and not client._task.done():  # noqa: SLF001
                    client._task.cancel()  # noqa: SLF001
            await channel.close()

    asyncio.run(scenario())
