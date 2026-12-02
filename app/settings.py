"""Runtime configuration, all overridable from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:  # pragma: no cover - startup guard
        raise SystemExit(f"{name} must be an integer, got {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    http_host: str = "0.0.0.0"
    http_port: int = 8000
    grpc_host: str = "0.0.0.0"
    grpc_port: int = 18000
    # Retained for configuration compatibility (the old sync server sized its
    # ThreadPoolExecutor with this).  The RDS server is now grpc.aio: all
    # streams share one event-loop thread and no per-stream worker pool is
    # created, so this value no longer limits the number of proxies.
    grpc_max_workers: int = 64
    max_pending_versions_per_proxy: int = 2

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            http_host=os.getenv("HTTP_HOST", "0.0.0.0"),
            http_port=_int_env("HTTP_PORT", 8000),
            grpc_host=os.getenv("GRPC_HOST", "0.0.0.0"),
            grpc_port=_int_env("GRPC_PORT", 18000),
            grpc_max_workers=_int_env("GRPC_MAX_WORKERS", 64),
            max_pending_versions_per_proxy=_int_env(
                "MAX_PENDING_VERSIONS_PER_PROXY", 2
            ),
        )
