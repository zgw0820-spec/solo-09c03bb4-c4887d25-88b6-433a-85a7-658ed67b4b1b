"""Test fixtures: a real RDS gRPC server on a loopback port, plus helpers."""

from __future__ import annotations

import socket
from concurrent import futures

import grpc
import pytest
from envoy.service.route.v3 import rds_pb2_grpc

from app.main import create_app
from app.rds_service import RouteDiscoveryService
from app.routes import default_route_table
from app.state import RouteState


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Stack:
    def __init__(self, max_pending: int = 2) -> None:
        self.state = RouteState(max_pending_per_proxy=max_pending)
        self.state.publish(default_route_table(), version="v0")
        self.port = free_port()
        self.server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=16, thread_name_prefix="rds-test")
        )
        rds_pb2_grpc.add_RouteDiscoveryServiceServicer_to_server(
            RouteDiscoveryService(self.state), self.server
        )
        self.server.add_insecure_port(f"127.0.0.1:{self.port}")
        self.server.start()
        self.app = create_app(self.state)
        self.target = f"127.0.0.1:{self.port}"

    def publish(self, version: str | None = None, *, broken: bool = False) -> str:
        from app.routes import bad_route_table

        table = bad_route_table(version or "bad") if broken else default_route_table()
        return self.state.publish(table, version=version).version

    def stop(self) -> None:
        self.server.stop(grace=1).wait()


@pytest.fixture
def stack():
    instance = Stack()
    yield instance
    instance.stop()


def wait_until(predicate, timeout: float = 3.0, interval: float = 0.02):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")
