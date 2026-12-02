# Route release control plane (Envoy v3 RDS over gRPC)

A small control plane that publishes **one route table** as complete
`envoy.config.route.v3.RouteConfiguration` objects over Envoy's v3 RDS gRPC
stream, and answers the on-call question:

> For a given ingress proxy, what version did it last confirm, what was the last
> version it rejected and why?

## What it does

* **HTTP** (`:8000`) — publish tables, list versions, query per-proxy state.
* **gRPC** (`:18000`) — `envoy.service.route.v3.RouteDiscoveryService/StreamRoutes`,
  served by **`grpc.aio` on one shared event-loop thread** (run on a dedicated
  `rds-aio-loop` thread by `app.server`). Every stream is an asyncio writer
  task plus one reader task; **RDS Python thread count stays flat as the number
  of online Envoys grows**. There is no per-stream gRPC worker thread and no
  `GRPC_MAX_WORKERS` ceiling on concurrent proxies (that setting is retained
  only for configuration compatibility with the old sync server).
* Every release is a *complete* RouteConfiguration, never a delta.
* A **NACK never changes the confirmed version**: the proxy keeps the version it
  last ACKed, and the rejected version + `error_detail` are recorded separately.
* Receipts are matched by **(live connection generation, nonce)**. A receipt
  that arrives late on an old connection — or for a version that was already
  superseded — is ignored, so it cannot regress the reported state.
* Per-proxy outstanding versions are capped
  (`MAX_PENDING_VERSIONS_PER_PROXY`, default 2). When the cap is hit the oldest
  outstanding response is superseded; newer releases keep flowing to every
  other proxy because each stream has its own bounded mailbox and a slow reader
  only back-pressures its own writer (`await context.write`).
* On reconnect the proxy is **immediately resent the current version** and skips
  every intermediate one.
* When the same proxy id opens a new stream while the old one is still alive —
  even if the old writer is stuck in a blocked send — the state machine retires
  the old generation synchronously and the service **cancels the old session's
  handler task immediately**. The new stream does not wait for the old RPC to
  exit; late receipts and cleanup from the retired generation are rejected by
  the connection-id guard and cannot change the new stream's state.
* A late ACK for an older version can never move `confirmed_version` backwards
  (monotonic release sequence guard).
* Each release's parsed `RouteConfiguration` is built once and reused for every
  fan-out instead of re-parsing proto-JSON under the state lock per proxy.

## Run with Docker Compose

```bash
docker compose up --build -d
# control plane: http://localhost:8000/docs
# envoy ingress: http://localhost:10000
# envoy admin:   http://localhost:9901
```

Envoy registers as node `edge-proxy-1` (see `envoy/envoy.yaml`) and fetches
`local_route` over gRPC RDS. The control plane seeds version `v0` on startup.

Optional 100-proxy self-check fleet (async clients inside a one-off container):

```bash
docker compose --profile stress up --build stress
STRESS_N=200 docker compose --profile stress up --build stress
```

The `stress` driver runs scale (N streams all ACK the newest release), slow
reader isolation (one paused proxy + N healthy + a late newcomer) and
same-id switch with a stuck old stream; it exits non-zero on any failure.

## Run locally without Docker

```bash
bash scripts/run-local.sh          # needs `envoy` on PATH (v1.35.0 tested)
```

The script rewrites the compose service name `control-plane` to `127.0.0.1` in a
temporary copy of `envoy/envoy.yaml`; nothing else differs.

To run N real Envoy instances with distinct node ids / ports against a local
control plane (the control plane must already be listening on 8000/18000, or
set the `CP_*` variables):

```bash
ENVOY_BIN=/path/to/envoy bash scripts/run-envoy-fleet.sh 3
# edge-envoy-1..3 -> ingress :10000..10002, admin :9901..9903
CP_GRPC_PORT=18092 CP_HTTP_PORT=8092 bash scripts/run-envoy-fleet.sh 3
```

## Demo requests

```bash
# what is being served right now
curl -s localhost:8000/route-table | jq .version

# per-proxy on-call view
curl -s localhost:8000/proxies/edge-proxy-1/versions | jq
# {
#   "proxy_id": "edge-proxy-1",
#   "confirmed_version": "v0",
#   "last_rejected_version": null,
#   "last_rejected_reason": null,
#   "pending_versions": [],
#   "connected": true
# }

# list every proxy with full counters
curl -s localhost:8000/proxies | jq .

# ask Envoy which route table it is actually using
curl -s "localhost:9901/config_dump" | jq \
  '.configs[] | select(.["@type"]|endswith("RoutesConfigDump")) |
   .dynamic_route_configs[0] | {name: .route_config.name, version_info}'

# a request through Envoy; the response carries the release label
curl -s -D- localhost:10000/healthz -o /dev/null | grep x-route-version

# publish a good release
curl -s -X POST 'localhost:8000/demo/publish?version=v1'

# publish a table Envoy will reject (unknown cluster + validate_clusters)
curl -s -X POST 'localhost:8000/demo/publish?version=v2-bad&broken=true'
sleep 1
curl -s localhost:8000/proxies/edge-proxy-1/versions | jq
# confirmed_version stays "v1"; last_rejected_version is "v2-bad" with
# "route: unknown cluster 'cluster-that-does-not-exist'"

# recover
curl -s -X POST 'localhost:8000/demo/publish?version=v3'
```

The same requests are collected in `examples/curl-demo.sh` and
`examples/requests.http`.

Run the scripted version (NACK, slow proxy, reconnect; uses real RDS streams):

```bash
python3 -m scripts.demo --base-url http://127.0.0.1:8000
```

Run the async scale / isolation / same-id-switch self-check against a live
control plane (no per-client threads; one event loop drives hundreds of
streams):

```bash
python3 scripts/stress_async.py --mode all --n 100 \
  --http http://127.0.0.1:8000 --grpc 127.0.0.1:18000
```

## Slow proxy, cap and catch-up

The cap is per proxy. With a proxy frozen or never reading and several releases
published, the proxy's `pending_versions` stays at the cap
(`superseded_count` grows), while a healthy proxy on the same control plane
reaches the newest version and brand-new proxies still connect and receive the
current full table. After thaw/reconnect the proxy is resent only the current
version and catches up in one hop.

## Thread model and scale numbers

Before the optimization the sync gRPC server ran each stream's generator for
its whole lifetime inside a `ThreadPoolExecutor(max_workers=GRPC_MAX_WORKERS)`
(64 by default) **and** spawned one `rds-reader-*` thread per stream: about
`17 + 2N` server threads and a hard ceiling of 64 concurrent streams. Measured
on this machine with the unchanged baseline code: 57 threads at 20 proxies,
97 at 40, 145 at 64; at 90 proxies only ~64 connected and the rest timed out.

After the `grpc.aio` rewrite (`scripts/stress_async.py` against
`python -m app.server`, server thread count from `/proc/<pid>/status`):

| scenario | result | CP threads |
| --- | --- | --- |
| idle | — | 18 |
| 100 async streams, all ACK newest | 100/100 connected + confirmed | **18** (during and after) |
| 1 paused reader + 100 healthy + late newcomer | all healthy + newcomer confirm newest; slow pending capped at 2 | 18 |
| same-id switch while old stream blocked on a 2 MB send (1 KB flow windows) | new stream got current in 0.01 s; old session removed ~5 ms after cancel | 18 |
| 3 real Envoy v1.35.0 instances (distinct node ids) | fetch/publish/NACK/recover all verified | 18 |

The repo test suite includes an 80-proxy (> 64) real-gRPC fleet test and the
stuck-old-stream same-id generation tests:

```bash
python3 -m pytest tests -q
# 24 passed
```

## Tests

```bash
python3 -m pytest tests -q
```

Covers the state machine (ACK/NACK, cap, supersede, stale and duplicate
receipts, monotonic confirmation), the real gRPC stream (multi-proxy fan-out,
slow proxy isolation, reconnect catch-up, late receipt from an old connection),
the HTTP API, and the new scale/generation cases (80-proxy fleet above the old
worker pool; same-id switch with a healthy or send-stuck old stream; paused
reader isolation with a late newcomer).

## Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/route-table` | current table + version |
| `POST` | `/route-table` | publish `{"table": {...}, "version": "..."}` |
| `GET` | `/versions` | all versions, current flagged |
| `GET` | `/proxies` | every proxy with confirmed/rejected/pending |
| `GET` | `/proxies/{id}` | full per-proxy state |
| `GET` | `/proxies/{id}/versions` | on-call view |
| `POST` | `/demo/publish?version=&broken=` | demo helper |
| `GET` | `/healthz`, `/upstream` | liveness; demo backend |
