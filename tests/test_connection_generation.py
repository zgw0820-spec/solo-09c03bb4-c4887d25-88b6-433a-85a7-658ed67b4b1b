"""Same-proxy-id connection generations: new stream must not wait for the old.

These tests exercise the hardest lifecycle requirement: a proxy opens a new
RDS stream with the same node id while the previous stream is still alive --
including an old stream whose writer is blocked on a non-reading client.
The new stream must immediately receive the current full table, the old
server-side session must be cancelled and disappear, and receipts/cleanup
from the retired generation must not touch the new stream's state.
"""

from __future__ import annotations

import asyncio

import pytest

from app.routes import default_route_table
from tests.async_xds_client import AsyncRdsClient

SMALL_WINDOW_OPTIONS = [
    ("grpc.http2.initial_stream_window_size", 1024),
    ("grpc.http2.initial_connection_window_size", 1024),
]


def big_table(version_label: str, payload_bytes: int = 2_000_000) -> dict:
    """A table whose healthz body is large enough to exhaust flow-control."""

    table = default_route_table(version_label=version_label)
    table["virtual_hosts"][0]["routes"][1]["direct_response"]["body"] = {
        "inline_string": "x" * payload_bytes
    }
    return table


async def _wait_sessions(servicer, expected: set[int], timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if set(servicer.active_connection_ids()) == expected:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"sessions {servicer.active_connection_ids()} never became {sorted(expected)}"
    )


def test_same_id_switch_replaces_healthy_old_stream_without_wait(stack):
    async def scenario() -> None:
        old = AsyncRdsClient(stack.target, "edge-gen")
        await old.start()
        assert await old.wait_for_version("v0")
        old_conn = stack.state.proxy_snapshot("edge-gen")["connection_id"]
        assert stack.servicer.has_session(old_conn)

        # New connection for the same node id while the old one is healthy
        # and still reading/ACKing.
        new = AsyncRdsClient(stack.target, "edge-gen")
        await new.start()
        # The new stream is force-sent the current version (v0 here) without
        # any wait for the old RPC to exit.
        first = await new.wait_for_version("v0", timeout=5)
        assert first is not None and new.history[0].version == "v0"

        snap = stack.state.proxy_snapshot("edge-gen")
        new_conn = snap["connection_id"]
        assert new_conn != old_conn
        await _wait_sessions(stack.servicer, {new_conn})
        assert not stack.servicer.has_session(old_conn)

        # The old client observed its stream being torn down.
        await asyncio.sleep(0.3)
        assert old.errors or old._task is None or old._task.done()

        # A late ACK matched to the retired generation is rejected and cannot
        # move the new generation's state.
        stale = old.history[0]
        accepted = stack.state.handle_ack(
            "edge-gen", old_conn, stale.version, stale.nonce
        )
        assert accepted is False
        snap = stack.state.proxy_snapshot("edge-gen")
        assert snap["connection_id"] == new_conn
        assert snap["ignored_receipts"] >= 1

        # The new stream's receipt is the one that counts.
        await asyncio.sleep(0.3)
        snap = stack.state.proxy_snapshot("edge-gen")
        assert snap["confirmed_version"] == "v0"
        await new.stop()
        await old.stop()

    asyncio.run(scenario())


def test_same_id_switch_while_old_stream_is_stuck_sending(stack):
    async def scenario() -> None:
        # Old stream: read the seed, then stop consuming; tiny flow-control
        # windows make the next large write block quickly.
        old = AsyncRdsClient(
            stack.target,
            "stuck-gen",
            pause_after_first=True,
            channel_options=SMALL_WINDOW_OPTIONS,
        )
        await old.start()
        assert await old.wait_for_version("v0")
        old_conn = stack.state.proxy_snapshot("stuck-gen")["connection_id"]
        assert stack.servicer.has_session(old_conn)

        # A large current release: the old pump's write backs up and stays
        # pending (the client never reads the next message).
        stack.state.publish(big_table("big-1"), version="big-1")
        await asyncio.sleep(1.0)
        assert stack.servicer.has_session(old_conn)
        assert stack.servicer.session_handler_done(old_conn) is False

        # New stream for the same id must not queue behind the stuck old one.
        new = AsyncRdsClient(stack.target, "stuck-gen")
        await new.start()
        current = await new.wait_for_version("big-1", timeout=10)
        assert current is not None, "new stream did not receive current table"
        assert current.version == "big-1"

        snap = stack.state.proxy_snapshot("stuck-gen")
        new_conn = snap["connection_id"]
        assert new_conn != old_conn

        # The stuck old handler must be cancelled and its session removed.
        await _wait_sessions(stack.servicer, {new_conn}, timeout=5)
        assert not stack.servicer.has_session(old_conn)
        assert stack.servicer.session_handler_done(old_conn) is None  # registry entry gone

        # Give the new client's ACK time to land; it confirmed the big table.
        deadline = asyncio.get_running_loop().time() + 8
        while asyncio.get_running_loop().time() < deadline:
            snap = stack.state.proxy_snapshot("stuck-gen")
            if snap["confirmed_version"] == "big-1":
                break
            await asyncio.sleep(0.05)
        snap = stack.state.proxy_snapshot("stuck-gen")
        assert snap["confirmed_version"] == "big-1", snap

        # Late cleanup/receipt from the stuck old generation changes nothing.
        assert stack.state.close_connection("stuck-gen", old_conn) is None
        stale_nonce = f"{old_conn}-1"
        assert stack.state.handle_ack("stuck-gen", old_conn, "big-1", stale_nonce) is False
        snap = stack.state.proxy_snapshot("stuck-gen")
        assert snap["connection_id"] == new_conn
        assert snap["confirmed_version"] == "big-1"
        assert snap["last_rejected_version"] is None

        await new.stop()
        await old.stop()

    asyncio.run(scenario())


def test_new_proxy_gets_full_current_table_after_slow_peer_storm(stack):
    """A paused/never-reading proxy must not delay a freshly connecting proxy."""

    async def scenario() -> None:
        slow = AsyncRdsClient(stack.target, "slow-peer", policy="silent")
        await slow.start()
        assert await slow.wait_for_version("v0")

        healthy = [AsyncRdsClient(stack.target, f"healthy-{i}") for i in range(5)]
        for client in healthy:
            await client.start()
        for client in healthy:
            assert await client.wait_for_version("v0")

        for index in range(1, 5):
            stack.publish(f"iso-r{index}")
            await asyncio.sleep(0.15)

        newest = "iso-r4"
        for client in healthy:
            got = await client.wait_for_version(newest, timeout=8)
            assert got is not None

        deadline = asyncio.get_running_loop().time() + 10
        while asyncio.get_running_loop().time() < deadline:
            rows = {p["proxy_id"]: p for p in stack.state.list_proxies()}
            if all(
                rows[f"healthy-{i}"]["confirmed_version"] == newest
                for i in range(5)
            ):
                break
            await asyncio.sleep(0.05)
        rows = {p["proxy_id"]: p for p in stack.state.list_proxies()}
        assert all(rows[f"healthy-{i}"]["confirmed_version"] == newest for i in range(5))

        slow_snap = stack.state.proxy_snapshot("slow-peer")
        assert len(slow_snap["pending_versions"]) <= stack.state.max_pending_per_proxy

        # A brand-new proxy joins after the storm and gets the whole current
        # table in one hop.
        newcomer = AsyncRdsClient(stack.target, "newcomer-late")
        await newcomer.start()
        got = await newcomer.wait_for_version(newest, timeout=8)
        assert got is not None and newcomer.history[0].version == newest
        deadline = asyncio.get_running_loop().time() + 8
        while asyncio.get_running_loop().time() < deadline:
            if stack.state.proxy_snapshot("newcomer-late")["confirmed_version"] == newest:
                break
            await asyncio.sleep(0.05)
        assert stack.state.proxy_snapshot("newcomer-late")["confirmed_version"] == newest

        await newcomer.stop()
        for client in healthy:
            await client.stop()
        await slow.stop()

    asyncio.run(scenario())
