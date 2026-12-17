"""A deterministic demo enterprise for slices, tests and tutorials."""

from .directory import directory
from .meaning import meaning
from .seed import Manifest, bindings, seed

__all__ = ["Manifest", "bindings", "directory", "meaning", "seed"]
