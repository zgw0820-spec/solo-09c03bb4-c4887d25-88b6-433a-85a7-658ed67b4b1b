"""End-to-end tests over the real v3 RDS gRPC stream."""

from __future__ import annotations

from tests.conftest import wait_until
from tests.xds_client import XdsClient


def test_ack_then_nack_keeps_confirmed_version(stack):
    def policy(item):
        if item.version == "bad1":
            return "nack"
        return "ack"

    client = XdsClient(stack.target, "edge-1", on_response=policy)
    client.start()
    assert client.wait_for_version("v0")

    stack.publish("bad1", broken=True)
    assert client.wait_for_version("bad1")

    snap = wait_until(
        lambda: (
            lambda s: s
            if s and s["last_rejected_version"] == "bad1" and not s["pending_versions"]
            else None
        )(stack.state.proxy_snapshot("edge-1"))
    )
    assert snap["confirmed_version"] == "v0"
    # The control plane surfaces the proxy's error_detail verbatim.  (With a
    # real Envoy this is e.g. "route: unknown cluster '...'"; see DEMO.md.)
    assert "route rejected by synthetic proxy edge-1" == snap["last_rejected_reason"]
    client.stop()


def test_slow_proxy_does_not_block_healthy_proxy(stack):
    slow = XdsClient(stack.target, "slow", on_response=lambda _r: "silent")
    fast = XdsClient(stack.target, "fast")
    slow.start()
    fast.start()
    assert fast.wait_for_version("v0")

    for index in range(1, 5):
        stack.publish(f"r{index}")

    assert fast.wait_for_version("r4")
    snap = wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "r4" else None
        )(stack.state.proxy_snapshot("fast"))
    )
    assert snap["confirmed_version"] == "r4"

    slow_snap = stack.state.proxy_snapshot("slow")
    assert len(slow_snap["pending_versions"]) == stack.state.max_pending_per_proxy
    # The silent proxy never ACKed anything, including the seed version.
    assert slow_snap["confirmed_version"] is None
    slow.stop()
    fast.stop()


def test_reconnecting_proxy_skips_to_current_version(stack):
    client = XdsClient(stack.target, "edge-1")
    client.start()
    assert client.wait_for_version("v0")
    first_conn = stack.state.proxy_snapshot("edge-1")["connection_id"]

    # Change nothing yet, then reconnect before any new release: the resend
    # carries the current version.
    client.stop()
    wait_until(lambda: stack.state.proxy_snapshot("edge-1")["connected"] is False)

    stack.publish("v1")
    stack.publish("v2")

    reconnected = XdsClient(stack.target, "edge-1")
    reconnected.start()
    assert reconnected.wait_for_version("v2")
    # Nothing in between was sent to it: catch-up happened in one hop.
    assert reconnected.history[0].version == "v2"
    snap = wait_until(
        lambda: (
            lambda s: s if s and s["confirmed_version"] == "v2" else None
        )(stack.state.proxy_snapshot("edge-1"))
    )
    assert snap["connection_id"] != first_conn
    reconnected.stop()


def test_late_receipt_from_old_connection_cannot_change_result(stack):
    client = XdsClient(stack.target, "edge-1")
    client.start()
    assert client.wait_for_version("v0")
    old_conn = stack.state.proxy_snapshot("edge-1")["connection_id"]

    stack.publish("bad1", broken=True)
    stale = client.wait_for_version("bad1")
    assert stale is not None

    # Reconnect before the old stream's NACK can be processed: stop the client
    # and open a fresh stream for the same node id.
    client.stop()
    wait_until(lambda: stack.state.proxy_snapshot("edge-1")["connected"] is False)

    fresh = XdsClient(stack.target, "edge-1")
    fresh.start()
    assert fresh.wait_for_version("bad1")  # current version resent on new stream
    wait_until(lambda: stack.state.proxy_snapshot("edge-1")["confirmed_version"] == "bad1")

    new_conn = stack.state.proxy_snapshot("edge-1")["connection_id"]
    assert new_conn != old_conn

    # A late NACK for the old stream's nonce must be rejected by the server.
    accepted = stack.state.handle_nack(
        "edge-1", old_conn, stale.version, stale.nonce, "late nack"
    )
    assert accepted is False
    snap = stack.state.proxy_snapshot("edge-1")
    assert snap["confirmed_version"] == "bad1"
    assert snap["last_rejected_version"] is None
    fresh.stop()


def test_publish_is_visible_to_every_connected_proxy(stack):
    clients = [XdsClient(stack.target, f"edge-{i}") for i in range(3)]
    for client in clients:
        client.start()
    stack.publish("v9")
    for client in clients:
        assert client.wait_for_version("v9"), client.node_id
    snap = wait_until(
        lambda: (
            lambda rows: rows
            if all(row["confirmed_version"] == "v9" for row in rows)
            else None
        )(stack.state.list_proxies())
    )
    assert len(snap) == 3
    for client in clients:
        client.stop()
