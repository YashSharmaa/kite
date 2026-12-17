"""Everything this package registers. An adapter that is switched off is never imported. A port to another layer that
is switched off or not installed is served by its stand-in, which refuses."""

from importlib import import_module

from kite_kernel.switches import discover

from . import (
    adapters,
    api,
    approvals,
    calibration,
    causal,
    checks,
    model,
    people,
    relay,
    saga,
    service,
    subjects,
    systems,
    worker,
    world,
)

_loaded = discover(adapters)
for _port in ("process", "signals", "consent", "tags", "erasures", "names", "preview"):
    if f"{adapters.__name__}.{_port}" not in _loaded:
        import_module(f"{__package__}.closed.{_port}")

__all__ = [
    "adapters",
    "api",
    "approvals",
    "calibration",
    "causal",
    "checks",
    "model",
    "people",
    "relay",
    "saga",
    "service",
    "subjects",
    "systems",
    "worker",
    "world",
]
