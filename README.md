# Route release control plane (Envoy v3 RDS over gRPC)

A small control plane that publishes **one route table** as complete
`envoy.config.route.v3.RouteConfiguration` objects over Envoy's v3 RDS gRPC
stream, and answers the on-call question:

> For a given ingress proxy, what version did it last confirm, what was the last
> version it rejected and why?

## What it does

* **HTTP** (`:8000`) — publish tables, list versions, query per-proxy state.
* **gRPC** (`:18000`) — `envoy.service.route.v3.RouteDiscoveryService/StreamRoutes`.
* Every release is a *complete* RouteConfiguration, never a delta.
* A **NACK never changes the confirmed version**: the proxy keeps the version it
  last ACKed, and the rejected version + `error_detail` are recorded separately.
* Receipts are matched by **(live stream, nonce)**. A receipt that arrives late
  on an old connection — or for a version that was already superseded — is
  ignored, so it cannot regress the reported state.
* Per-proxy outstanding versions are capped
  (`MAX_PENDING_VERSIONS_PER_PROXY`, default 2). When the cap is hit the oldest
  outstanding response is superseded; newer releases keep flowing to every
  other proxy because each stream has its own mailbox.
* On reconnect the proxy is **immediately resent the current version** and skips
  every intermediate one.
* A late ACK for an older version can never move `confirmed_version` backwards
  (monotonic release sequence guard).

## Run with Docker Compose

```bash
docker compose up --build -d
# control plane: http://localhost:8000/docs
# envoy ingress: http://localhost:10000
# envoy admin:   http://localhost:9901
```

Envoy registers as node `edge-proxy-1` (see `envoy/envoy.yaml`) and fetches
`local_route` over gRPC RDS. The control plane seeds version `v0` on startup.

## Run locally without Docker

```bash
bash scripts/run-local.sh          # needs `envoy` on PATH (v1.35.0 tested)
```

The script rewrites the compose service name `control-plane` to `127.0.0.1` in a
temporary copy of `envoy/envoy.yaml`; nothing else differs.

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

# ask Envoy which route table it is actually using
curl -s "localhost:9901/config_dump?resource=dynamic_route_configs" | jq \
  '.configs[0].dynamic_route_configs[0].version_info'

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

Run the scripted version (NACK, slow proxy, reconnect; uses real RDS streams):

```bash
python3 -m scripts.demo --base-url http://127.0.0.1:8000
```

## Slow proxy, cap and catch-up

The cap is per proxy. With Envoy frozen (`kill -STOP <envoy-pid>`) and several
releases published, the proxy's `pending_versions` stays at the cap
(`superseded_count` grows), while a healthy proxy on the same control plane
reaches the newest version. After thaw/reconnect the proxy is resent only the
current version and catches up in one hop.

## Tests

```bash
python3 -m pytest tests -q
```

Covers the state machine (ACK/NACK, cap, supersede, stale and duplicate
receipts, monotonic confirmation) and the real gRPC stream (multi-proxy fan-out,
slow proxy isolation, reconnect catch-up, late receipt from an old connection).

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
