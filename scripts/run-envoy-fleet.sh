#!/usr/bin/env bash
# Start N real Envoy ingress proxies against one control plane without Docker.
#
# Mirrors the Compose setup (envoy/envoy.yaml) but rewrites, for each instance:
#   * node id      -> edge-envoy-<i>   (distinct proxy ids)
#   * admin port   -> 9900+i
#   * listener port-> 10000+i
#   * control-plane host/ports -> $CP_HOST:$CP_GRPC_PORT (RDS) and
#     $CP_HOST:$CP_HTTP_PORT (demo_upstream)
#
# The control plane must already be running (scripts/run-local.sh or
# `python -m app.server`).  Example:
#   CP_GRPC_PORT=18092 CP_HTTP_PORT=8092 ENVOY_BIN=/path/to/envoy \
#       bash scripts/run-envoy-fleet.sh 3
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENVOY_BIN="${ENVOY_BIN:-envoy}"
FLEET_N="${1:-${FLEET_N:-3}}"
CP_HOST="${CP_HOST:-127.0.0.1}"
CP_GRPC_PORT="${CP_GRPC_PORT:-18000}"
CP_HTTP_PORT="${CP_HTTP_PORT:-8000}"
LOG_DIR="${LOG_DIR:-$ROOT/.run/fleet}"
mkdir -p "$LOG_DIR"

PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

for ((i = 1; i <= FLEET_N; i++)); do
  ADMIN_PORT=$((9900 + i))
  LISTEN_PORT=$((10000 + i - 1))
  OUT="$LOG_DIR/envoy-$i.yaml"
  sed -e "s/id: edge-proxy-1/id: edge-envoy-$i/" \
      -e "s/port_value: 9901/port_value: $ADMIN_PORT/" \
      -e "s/port_value: 10000/port_value: $LISTEN_PORT/" \
      -e "s/address: control-plane,/address: $CP_HOST,/" \
      -e "s/port_value: 18000/port_value: $CP_GRPC_PORT/" \
      -e "s/port_value: 8000/port_value: $CP_HTTP_PORT/" \
      "$ROOT/envoy/envoy.yaml" >"$OUT"
  "$ENVOY_BIN" -c "$OUT" --log-level info --concurrency 1 --base-id "$i" \
      >"$LOG_DIR/envoy-$i.log" 2>&1 &
  PIDS+=("$!")
  echo "envoy $i: node=edge-envoy-$i ingress=:$LISTEN_PORT admin=:$ADMIN_PORT log=$LOG_DIR/envoy-$i.log"
done

echo "fleet of $FLEET_N Envoys against $CP_HOST (grpc=$CP_GRPC_PORT http=$CP_HTTP_PORT)"
echo "control-plane status: curl -s $CP_HTTP_PORT/proxies | jq '.proxies[].proxy_id'"
wait
