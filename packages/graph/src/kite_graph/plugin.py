"""Everything this package registers."""

from kite_identity.sight import Sight
from kite_kernel import Container

from . import api, behind, beliefs, events, ledger, loading, policies, projection, service, syncs, upkeep, worker
from .adapters import sqlite
from .ports import FactSight

_WITHOUT = {
    "SourceSight": "answers are not cut to the sources that the caller may read",
    "PeopleSight": "people are shown whatever the purpose of the call",
    "KindSight": "every kind of data is shown whatever the purpose of the call",
    "FactSight": "answers are not cut by policies on single facts",
}


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says about who sees what."""
    sight = Sight(container)
    missing = [*sight.missing(), *(() if sight.bound(FactSight) else (FactSight.__name__,))]
    return [("warning", f"no {port} is installed: {_WITHOUT[port]}") for port in missing]


__all__ = [
    "api", "behind", "beliefs", "check", "events", "ledger", "loading", "policies", "projection", "service", "sqlite",
    "syncs", "upkeep", "worker",
]  # fmt: skip
