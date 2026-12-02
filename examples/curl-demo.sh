#!/usr/bin/env bash
# One-pass NACK demo against a running stack (docker compose up).
set -euo pipefail
BASE=${BASE:-http://localhost:8000}

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }

say "before: current route + proxy view"
curl -s "$BASE/route-table" | python3 -c 'import json,sys; print("serving", json.load(sys.stdin)["version"])'
curl -s "$BASE/proxies/edge-proxy-1/versions" | python3 -m json.tool

say "publish a table Envoy will reject"
curl -s -X POST "$BASE/demo/publish?version=bad-release&broken=true"; echo
sleep 1.5
curl -s "$BASE/proxies/edge-proxy-1/versions" | python3 -m json.tool

say "publish a good release: proxy catches up to the newest version"
curl -s -X POST "$BASE/demo/publish?version=good-release"; echo
sleep 1.5
curl -s "$BASE/proxies/edge-proxy-1/versions" | python3 -m json.tool
