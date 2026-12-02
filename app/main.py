"""FastAPI HTTP surface: publish route tables and answer on-call queries."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import routes
from .state import RouteState

log = logging.getLogger(__name__)


class PublishRequest(BaseModel):
    table: dict[str, Any] = Field(
        ..., description="A complete envoy.config.route.v3.RouteConfiguration in proto-JSON"
    )
    version: str | None = Field(
        default=None,
        description="Optional explicit version label; auto-assigned when omitted",
    )


def create_app(state: RouteState) -> FastAPI:
    app = FastAPI(
        title="Route release control plane",
        description=(
            "Serves one full RouteConfiguration over Envoy v3 RDS and reports, "
            "per proxy, the last confirmed version, the last rejected version "
            "and why."
        ),
        version="0.1.0",
    )
    app.state.routes = state

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/upstream")
    def upstream() -> dict[str, str]:
        """Stand-in backend so demo requests through Envoy have somewhere to go."""

        return {"upstream": "control-plane", "served_by": "/upstream"}

    @app.get("/route-table")
    def route_table() -> dict[str, Any]:
        """The table currently being served (i.e. the newest release)."""

        record = state.current_record()
        if record is None:
            raise HTTPException(status_code=404, detail="no route table published yet")
        return {"version": record.version, "table": record.table}

    @app.post("/route-table")
    def publish(payload: PublishRequest) -> dict[str, Any]:
        """Publish a complete route table as a new version and fan it out."""

        table = payload.table
        version = payload.version
        if version:
            table = _retag(table, version)
        try:
            routes.build_route_config(table)
        except Exception as exc:
            raise HTTPException(
                status_code=422, detail=f"invalid RouteConfiguration: {exc}"
            ) from exc
        try:
            record = state.publish(table, version=version)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        log.info("published route version %s", record.version)
        return {"version": record.version, "table": record.table}

    @app.get("/versions")
    def versions() -> dict[str, Any]:
        return {
            "current_version": state.current_version(),
            "versions": state.all_versions(),
        }

    @app.get("/proxies")
    def proxies() -> dict[str, Any]:
        """Every proxy seen so far, latest state and outstanding receipts."""

        return {
            "max_pending_versions_per_proxy": state.max_pending_per_proxy,
            "proxies": state.list_proxies(),
        }

    @app.get("/proxies/{proxy_id}")
    def proxy(proxy_id: str) -> dict[str, Any]:
        snap = state.proxy_snapshot(proxy_id)
        if snap is None:
            raise HTTPException(status_code=404, detail=f"unknown proxy {proxy_id!r}")
        return snap

    @app.get("/proxies/{proxy_id}/versions")
    def proxy_versions(proxy_id: str) -> dict[str, Any]:
        """The on-call view: confirmed version, last rejection, pending work."""

        snap = state.proxy_snapshot(proxy_id)
        if snap is None:
            raise HTTPException(status_code=404, detail=f"unknown proxy {proxy_id!r}")
        return {
            "proxy_id": proxy_id,
            "confirmed_version": snap["confirmed_version"],
            "last_rejected_version": snap["last_rejected_version"],
            "last_rejected_reason": snap["last_rejected_reason"],
            "pending_versions": snap["pending_versions"],
            "connected": snap["connected"],
        }

    @app.post("/demo/publish")
    def demo_publish(
        version: str | None = None,
        broken: bool = False,
    ) -> dict[str, Any]:
        """Convenience helper used by the compose demo and the smoke script."""

        table = (
            routes.bad_route_table(version_label=version or "bad")
            if broken
            else routes.default_route_table(version_label=version or "v0")
        )
        try:
            record = state.publish(table, version=version)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"version": record.version, "broken": broken}

    return app


def _retag(table: dict[str, Any], version: str) -> dict[str, Any]:
    """Put the version label into a response header so it is visible via curl."""

    import copy

    table = copy.deepcopy(table)
    table["virtual_hosts"][0]["response_headers_to_add"] = [
        {"header": {"key": "x-route-version", "value": version}}
    ]
    return table
