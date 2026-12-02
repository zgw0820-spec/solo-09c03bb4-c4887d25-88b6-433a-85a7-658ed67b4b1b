"""State-machine level tests: ACK, NACK, cap, reconnect and stale receipts."""

from __future__ import annotations

from app.routes import bad_route_table, default_route_table
from app.state import RouteState


def drain(mailbox):
    out = []
    while True:
        item = mailbox.get(0.01)
        if item is None:
            return out
        out.append(item)


def test_nack_keeps_previous_confirmed_version():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("edge-1", {"id": "edge-1"})
    mailbox = state.mailbox(conn)

    first = drain(mailbox)[0]
    assert state.handle_ack("edge-1", conn, first.version, first.nonce)

    state.publish(bad_route_table(version_label="v1"), "v1")
    rejected = drain(mailbox)[0]
    assert rejected.version == "v1"

    assert state.handle_nack("edge-1", conn, rejected.version, rejected.nonce, "unknown cluster")

    snap = state.proxy_snapshot("edge-1")
    assert snap["confirmed_version"] == "v0"
    assert snap["last_rejected_version"] == "v1"
    assert snap["last_rejected_reason"] == "unknown cluster"
    assert snap["pending_versions"] == []


def test_stale_receipt_on_old_connection_is_ignored():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    old_conn = state.open_connection("edge-1", {"id": "edge-1"})
    old_mail = state.mailbox(old_conn)
    first = drain(old_mail)[0]
    state.handle_ack("edge-1", old_conn, first.version, first.nonce)

    state.publish(bad_route_table(version_label="v1"), "v1")
    stale = drain(old_mail)[0]

    # Reconnect: a new stream is opened and the current version is resent.
    new_conn = state.open_connection("edge-1", {"id": "edge-1"})
    new_mail = state.mailbox(new_conn)
    resent = drain(new_mail)
    assert [d.version for d in resent] == ["v1"]

    # The old stream's NACK arrives late; it must not be recorded.
    assert not state.handle_nack("edge-1", old_conn, "v1", stale.nonce, "late nack")
    snap = state.proxy_snapshot("edge-1")
    assert snap["confirmed_version"] == "v0"
    assert snap["last_rejected_version"] is None
    assert snap["ignored_receipts"] == 1

    # The current stream's ACK is accepted and confirms v1.
    assert state.handle_ack("edge-1", new_conn, resent[0].version, resent[0].nonce)
    assert state.proxy_snapshot("edge-1")["confirmed_version"] == "v1"


def test_pending_versions_are_capped_and_catch_up_skips_intermediate():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("slow", {"id": "slow"})
    mailbox = state.mailbox(conn)
    drain(mailbox)  # v0 delivered but not ACKed

    for index in range(1, 6):
        state.publish(default_route_table(), f"v{index}")

    snap = state.proxy_snapshot("slow")
    assert len(snap["pending_versions"]) == 2
    assert snap["pending_versions"] == ["v4", "v5"]
    assert snap["superseded_count"] == 4

    delivered = drain(mailbox)
    assert [d.version for d in delivered] == ["v4", "v5"]
    # Acing the newest confirms the proxy caught up without seeing v1..v3.
    assert state.handle_ack("slow", conn, "v5", delivered[-1].nonce)
    assert state.proxy_snapshot("slow")["confirmed_version"] == "v5"


def test_one_silent_proxy_does_not_block_others():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    slow_conn = state.open_connection("slow", {"id": "slow"})
    fast_conn = state.open_connection("fast", {"id": "fast"})
    slow_mail = state.mailbox(slow_conn)
    fast_mail = state.mailbox(fast_conn)
    drain(slow_mail)
    fast_first = drain(fast_mail)[0]
    state.handle_ack("fast", fast_conn, fast_first.version, fast_first.nonce)

    state.publish(default_route_table(), "v1")
    fast_next = drain(fast_mail)[0]
    assert fast_next.version == "v1"
    assert state.handle_ack("fast", fast_conn, fast_next.version, fast_next.nonce)
    assert state.proxy_snapshot("fast")["confirmed_version"] == "v1"

    # The slow proxy still has its pending capped and its state unchanged.
    slow = state.proxy_snapshot("slow")
    assert slow["confirmed_version"] is None
    assert len(slow["pending_versions"]) <= 2


def test_duplicate_ack_is_ignored():
    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("edge-1", {"id": "edge-1"})
    first = drain(state.mailbox(conn))[0]
    assert state.handle_ack("edge-1", conn, first.version, first.nonce)
    assert not state.handle_ack("edge-1", conn, first.version, first.nonce)
    assert state.proxy_snapshot("edge-1")["ignored_receipts"] == 1


def test_disconnect_drops_pending_so_cap_does_not_leak():
    state = RouteState(max_pending_per_proxy=1)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("edge-1", {"id": "edge-1"})
    drain(state.mailbox(conn))
    state.close_connection("edge-1", conn)
    snap = state.proxy_snapshot("edge-1")
    assert snap["pending_versions"] == []
    assert snap["connected"] is False


def test_late_ack_for_superseded_version_never_regresses_confirmed():
    """A slow proxy can ACK a version we already superseded.

    That receipt proves nothing about the current table, so it must be ignored:
    otherwise ``confirmed_version`` would move backwards.
    """

    state = RouteState(max_pending_per_proxy=2)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("slow", {"id": "slow"})
    mailbox = state.mailbox(conn)
    drain(mailbox)

    for index in range(1, 4):
        state.publish(default_route_table(), f"v{index}")

    # v1 was superseded by the cap; simulate its late ACK arriving now.
    superseded_nonce = f"{conn}-1"  # first nonce after the seed response
    assert superseded_nonce not in state.proxy_snapshot("slow")["pending_versions"]
    assert not state.handle_ack("slow", conn, "v1", superseded_nonce)

    delivered = drain(mailbox)
    newest = delivered[-1]
    assert state.handle_ack("slow", conn, newest.version, newest.nonce)
    snap = state.proxy_snapshot("slow")
    assert snap["confirmed_version"] == "v3"
    assert snap["ignored_receipts"] == 1


def test_nack_for_superseded_version_is_not_recorded():
    state = RouteState(max_pending_per_proxy=1)
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("slow", {"id": "slow"})
    drain(state.mailbox(conn))

    state.publish(default_route_table(), "v1")
    state.publish(bad_route_table(version_label="bad2"), "bad2")
    # v1 was superseded and never delivered; a NACK for it is meaningless.
    assert not state.handle_nack("slow", conn, "v1", f"{conn}-1", "late nack")
    snap = state.proxy_snapshot("slow")
    assert snap["last_rejected_version"] is None
    assert snap["pending_versions"] == ["bad2"]
