"""The single route table served over RDS, plus helpers to build it as a proto.

Every release is a *complete* ``envoy.config.route.v3.RouteConfiguration``
(never a delta), so any proxy that catches up after skipping versions still
ends up with the whole table.
"""

from __future__ import annotations

from typing import Any

from envoy.config.route.v3 import route_pb2
from google.protobuf import any_pb2, json_format

ROUTE_CONFIG_NAME = "local_route"

TYPE_URL = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration"

# Cluster that exists in the Envoy bootstrap; the demo upstream is the FastAPI
# app itself (``/upstream``).
UPSTREAM_CLUSTER = "demo_upstream"

# A deliberately broken table used by the demo/tests to make Envoy NACK a
# release: the referenced cluster is not in the bootstrap, and RouteConfiguration
# validation is on by default.
BAD_CLUSTER_NAME = "cluster-that-does-not-exist"


def default_route_table(version_label: str = "v0") -> dict[str, Any]:
    """The route table all demo releases are derived from."""

    return {
        "name": ROUTE_CONFIG_NAME,
        "virtual_hosts": [
            {
                "name": "demo",
                "domains": ["*"],
                "response_headers_to_add": [
                    {
                        "header": {
                            "key": "x-route-version",
                            "value": version_label,
                        }
                    }
                ],
                "routes": [
                    {
                        "name": "api",
                        "match": {"prefix": "/api"},
                        "route": {
                            "cluster": UPSTREAM_CLUSTER,
                            "prefix_rewrite": "/upstream",
                        },
                    },
                    {
                        "name": "healthz",
                        "match": {"prefix": "/healthz"},
                        "direct_response": {
                            "status": 200,
                            "body": {"inline_string": "ok\n"},
                        },
                    },
                ],
            }
        ],
    }


def bad_route_table(version_label: str = "bad") -> dict[str, Any]:
    """A complete table that proto-validates but that Envoy will reject.

    ``validate_clusters`` is off by default in Envoy, so an unknown cluster is
    only rejected when we ask for it explicitly.  The NACK then carries
    ``route: unknown cluster '...'`` in its error detail.
    """

    table = default_route_table(version_label=version_label)
    table["validate_clusters"] = True
    table["virtual_hosts"][0]["routes"][0]["route"]["cluster"] = BAD_CLUSTER_NAME
    return table


def build_route_config(table: dict[str, Any]) -> route_pb2.RouteConfiguration:
    """Parse proto-JSON into a RouteConfiguration, rejecting unknown fields."""

    config = route_pb2.RouteConfiguration()
    json_format.ParseDict(table, config, ignore_unknown_fields=False)
    if config.name != ROUTE_CONFIG_NAME:
        raise ValueError(
            f"RouteConfiguration.name must be {ROUTE_CONFIG_NAME!r}, got {config.name!r}"
        )
    return config


def pack_route_config(config: route_pb2.RouteConfiguration) -> any_pb2.Any:
    packed = any_pb2.Any()
    packed.Pack(config)
    return packed

