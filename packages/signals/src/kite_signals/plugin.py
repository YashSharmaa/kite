"""Everything this package registers."""

from kite_kernel.switches import discover

from . import (
    adapters,
    api,
    contagion,
    crew,
    definitions,
    edges,
    erasure,
    expect,
    folds,
    journal,
    log,
    outside,
    plane,
    rounds,
    standard,
    subjects,
    who,
    worker,
)

discover(adapters)

__all__ = [
    "adapters",
    "api",
    "contagion",
    "crew",
    "definitions",
    "edges",
    "erasure",
    "expect",
    "folds",
    "journal",
    "log",
    "outside",
    "plane",
    "rounds",
    "standard",
    "subjects",
    "who",
    "worker",
]
