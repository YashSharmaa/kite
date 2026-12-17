"""Everything this package registers. An adapter that is switched off is never imported."""

from typing import get_args

from kite_kernel import REGISTRY, Container
from kite_kernel.switches import discover

from . import adapters, api, assembler, facts, parts, rank, recipes, rights, shelf, watches, worker
from .model import PartKind
from .ports import ContextPart

discover(adapters)


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says about contexts."""
    known = {c.cls.kind for c in REGISTRY.components.values() if ContextPart.__name__ in c.provides}  # ty: ignore[missing-attribute]
    missing = sorted({*get_args(PartKind.__value__)} - known)
    if not missing:
        return []
    return [("info", f"no layer provides {', '.join(missing)} for contexts; a page that asks for it says so")]


__all__ = [
    "api",
    "assembler",
    "check",
    "facts",
    "parts",
    "rank",
    "recipes",
    "rights",
    "shelf",
    "watches",
    "worker",
]
