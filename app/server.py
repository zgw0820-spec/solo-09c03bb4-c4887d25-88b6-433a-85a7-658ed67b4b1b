"""Entrypoint: start the RDS gRPC server and the FastAPI app in one process."""

from __future__ import annotations

import logging
from concurrent import futures

import grpc
import uvicorn
from envoy.service.route.v3 import rds_pb2_grpc

from .main import create_app
from .rds_service import RouteDiscoveryService
from .settings import Settings
from .state import RouteState

log = logging.getLogger(__name__)


def build_grpc_server(state: RouteState, settings: Settings) -> grpc.Server:
    server = grpc.server(
        futures.ThreadPoolExecutor(
            max_workers=settings.grpc_max_workers,
            thread_name_prefix="rds",
        )
    )
    rds_pb2_grpc.add_RouteDiscoveryServiceServicer_to_server(
        RouteDiscoveryService(state), server
    )
    bound = server.add_insecure_port(f"{settings.grpc_host}:{settings.grpc_port}")
    if bound == 0:
        raise RuntimeError(
            f"could not bind gRPC listener on {settings.grpc_host}:{settings.grpc_port}"
        )
    return server


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings.from_env()
    state = RouteState(max_pending_per_proxy=settings.max_pending_versions_per_proxy)

    grpc_server = build_grpc_server(state, settings)
    grpc_server.start()
    log.info("RDS gRPC listening on %s:%s", settings.grpc_host, settings.grpc_port)

    # Seed one version so a freshly started Envoy has something to fetch.
    state.publish(_seed_table(), version="v0")

    app = create_app(state)
    log.info("HTTP listening on %s:%s", settings.http_host, settings.http_port)
    try:
        uvicorn.run(
            app,
            host=settings.http_host,
            port=settings.http_port,
            log_level="info",
        )
    finally:
        grpc_server.stop(grace=1).wait()
        log.info("RDS gRPC stopped")


def _seed_table() -> dict:
    from .routes import default_route_table

    return default_route_table()


if __name__ == "__main__":
    main()
