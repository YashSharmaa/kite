"""Everything this package registers."""

from kite_kernel import Container

from . import added, api, approvals, authority, catalog, health, inbound, model, ports, readers, rights, service
from .feeds import api as feeds_api
from .feeds import documents, queries, sqlite, streams

__all__ = [
    "added",
    "api",
    "approvals",
    "authority",
    "catalog",
    "check",
    "documents",
    "feeds_api",
    "health",
    "inbound",
    "model",
    "ports",
    "queries",
    "readers",
    "rights",
    "service",
    "sqlite",
    "streams",
]


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says about this layer."""
    said = {
        rights.TableRights: (
            "federated queries are checked table by table, through views, before they run",
            "a federated query may read every table that it declares",
        ),
        rights.QuerySight: (
            "raw queries show each column, and each person's rows, as their purpose sees them",
            "raw queries show every column to every purpose",
        ),
    }
    bound = container.bindings.keys() | container.factories.keys()
    return [
        ("info", there) if port in bound else ("warning", f"no {port.__name__} is installed: {without}")
        for port, (there, without) in said.items()
    ]
