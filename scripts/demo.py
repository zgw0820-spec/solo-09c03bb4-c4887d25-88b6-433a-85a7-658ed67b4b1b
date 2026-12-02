"""Demo driver: exercises NACK, slow proxy and reconnect against a live stack.

Usage (stack already running, see DEMO.md):

    python3 -m scripts.demo --base-url http://127.0.0.1:8000

It uses the real RDS gRPC stream for the synthetic proxies, so everything it
asserts is what a real Envoy would experience.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

from tests.xds_client import XdsClient

# The real validation in the compose demo is done by Envoy itself.  The
# synthetic "healthy" client here mimics it: it NACKs a table that references a
# cluster it does not know about, which is exactly what Envoy does when
# validate_clusters is on.
KNOWN_CLUSTERS = {"demo_upstream"}


def validate_like_envoy(item) -> str:
    for vhost in item.config.virtual_hosts:
        for route in vhost.routes:
            cluster = route.route.cluster if route.HasField("route") else ""
            if cluster and cluster not in KNOWN_CLUSTERS:
                return "nack"
    return "ack"


def http_json(method: str, url: str, payload: dict | None = None) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def show(title: str, proxy: str, base: str) -> dict:
    view = http_json("GET", f"{base}/proxies/{proxy}/versions")
    print(f"\n[{title}] {proxy}")
    print(json.dumps(view, indent=2))
    return view


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--grpc-target", default="127.0.0.1:18000")
    parser.add_argument("--pause", type=float, default=1.0)
    args = parser.parse_args()
    base, target, pause = args.base_url, args.grpc_target, args.pause

    healthy = XdsClient(target, "demo-healthy", on_response=validate_like_envoy)
    slow = XdsClient(target, "demo-slow", on_response=lambda _r: "silent")
    healthy.start()
    slow.start()
    time.sleep(pause)

    print("== 1. publish a good release ==")
    good = http_json("POST", f"{base}/demo/publish?version=demo-1")
    print(good)
    healthy.wait_for_version("demo-1", timeout=5)
    time.sleep(pause)
    show("healthy after good release", "demo-healthy", base)

    print("\n== 2. publish a table Envoy will reject ==")
    bad = http_json("POST", f"{base}/demo/publish?version=demo-2-bad&broken=true")
    print(bad)
    healthy.wait_for_version("demo-2-bad", timeout=5)
    time.sleep(pause)
    view = show("healthy after NACK: confirmed stays demo-1", "demo-healthy", base)
    assert view["confirmed_version"] == "demo-1", view
    assert view["last_rejected_version"] == "demo-2-bad", view

    print("\n== 3. publish several releases while 'demo-slow' never ACKs ==")
    for index in range(3, 7):
        http_json("POST", f"{base}/demo/publish?version=demo-{index}")
    time.sleep(pause)
    healthy.wait_for_version("demo-6", timeout=5)
    time.sleep(pause)
    show("healthy caught up to newest", "demo-healthy", base)
    slow_view = show("slow: pending capped, not blocking anyone", "demo-slow", base)
    assert len(slow_view["pending_versions"]) <= 2, slow_view

    print("\n== 4. reconnect the slow proxy: it is resent the current version ==")
    slow.stop()
    time.sleep(pause)
    recovered = XdsClient(target, "demo-slow")
    recovered.start()
    time.sleep(pause)
    view = show("demo-slow after reconnect", "demo-slow", base)
    assert view["confirmed_version"] == "demo-6", view
    assert recovered.history[0].version == "demo-6", recovered.versions_seen()

    print("\n== 5. all proxies as on-call sees them ==")
    print(json.dumps(http_json("GET", f"{base}/proxies"), indent=2))

    healthy.stop()
    recovered.stop()
    print("\nall demo assertions passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
