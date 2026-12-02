#!/usr/bin/env bash
# Run the control plane and a local Envoy without Docker, for environments
# where Docker Compose is unavailable. Mirrors docker-compose.yml: the only
# difference is that the compose service name "control-plane" is rewritten to
# 127.0.0.1 so the same envoy.yaml can be used locally.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENVOY_BIN="${ENVOY_BIN:-envoy}"
LOG_DIR="${LOG_DIR:-$ROOT/.run}"
mkdir -p "$LOG_DIR"

cleanup() {
  local code=$?
  [[ -n "${ENVOY_PID:-}" ]] && kill "$ENVOY_PID" 2>/dev/null || true
  [[ -n "${CP_PID:-}" ]] && kill "$CP_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  exit "$code"
}
trap cleanup INT TERM EXIT

sed 's/address: control-plane,/address: 127.0.0.1,/' \
  "$ROOT/envoy/envoy.yaml" >"$LOG_DIR/envoy.local.yaml"

cd "$ROOT"
python3 -m app.server >"$LOG_DIR/control-plane.log" 2>&1 &
CP_PID=$!

for _ in $(seq 1 50); do
  if python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=1)" 2>/dev/null; then
    break
  fi
  sleep 0.2
done

"$ENVOY_BIN" -c "$LOG_DIR/envoy.local.yaml" --log-level info \
  --base-id 0 >"$LOG_DIR/envoy.log" 2>&1 &
ENVOY_PID=$!

echo "control plane: http://127.0.0.1:8000  grpc 127.0.0.1:18000"
echo "envoy admin:   http://127.0.0.1:9901  ingress :10000"
echo "logs: $LOG_DIR"
wait
