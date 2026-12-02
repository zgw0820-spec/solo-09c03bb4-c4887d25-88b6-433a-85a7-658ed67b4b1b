"""HTTP surface tests: publishing validation and the on-call query shape."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.main import create_app
from app.routes import default_route_table
from app.state import RouteState


def make_client(max_pending: int = 2) -> tuple[TestClient, RouteState]:
    state = RouteState(max_pending_per_proxy=max_pending)
    return TestClient(create_app(state)), state


def test_publish_assigns_versions_and_exposes_current_table():
    client, _ = make_client()
    assert client.get("/route-table").status_code == 404
    first = client.post("/route-table", json={"table": default_route_table()})
    assert first.status_code == 200
    assert first.json()["version"] == "v1"
    current = client.get("/route-table").json()
    assert current["version"] == "v1"
    assert current["table"]["name"] == "local_route"


def test_publish_rejects_invalid_proto_json():
    client, state = make_client()
    bad = default_route_table()
    bad["virtual_hosts"][0]["no_such_field"] = True
    response = client.post("/route-table", json={"table": bad})
    assert response.status_code == 422
    assert "invalid RouteConfiguration" in response.json()["detail"]
    assert state.current_version() is None


def test_publish_rejects_wrong_route_config_name():
    client, _ = make_client()
    bad = default_route_table()
    bad["name"] = "some_other_route"
    response = client.post("/route-table", json={"table": bad})
    assert response.status_code == 422


def test_duplicate_version_is_a_conflict():
    client, _ = make_client()
    assert client.post("/route-table", json={"table": default_route_table(), "version": "v1"}).status_code == 200
    conflict = client.post("/route-table", json={"table": default_route_table(), "version": "v1"})
    assert conflict.status_code == 409


def test_version_label_is_written_into_response_header_rule():
    client, _ = make_client()
    response = client.post(
        "/route-table", json={"table": default_route_table(), "version": "rel-42"}
    )
    header_rule = response.json()["table"]["virtual_hosts"][0]["response_headers_to_add"][0]
    assert header_rule["header"]["value"] == "rel-42"


def test_proxy_endpoints_404_for_unknown_proxy():
    client, _ = make_client()
    assert client.get("/proxies/nope").status_code == 404
    assert client.get("/proxies/nope/versions").status_code == 404
    assert client.get("/proxies").json()["proxies"] == []


def test_proxy_versions_view_is_what_on_call_reads():
    client, state = make_client()
    state.publish(default_route_table(), "v0")
    conn = state.open_connection("edge-1", {"id": "edge-1"})
    mailbox = state.mailbox(conn)
    first = mailbox.get(0.1)
    state.handle_ack("edge-1", conn, first.version, first.nonce)
    state.publish(default_route_table(), "v1")
    second = mailbox.get(0.1)
    state.handle_nack("edge-1", conn, second.version, second.nonce, "boom")

    view = client.get("/proxies/edge-1/versions").json()
    assert view == {
        "proxy_id": "edge-1",
        "confirmed_version": "v0",
        "last_rejected_version": "v1",
        "last_rejected_reason": "boom",
        "pending_versions": [],
        "connected": True,
    }

    listing = client.get("/proxies").json()
    assert listing["max_pending_versions_per_proxy"] == 2
    assert listing["proxies"][0]["proxy_id"] == "edge-1"
