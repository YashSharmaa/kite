"""Everything this package registers: every format module present and switched on, then the capabilities, whose
examples name only those formats."""

from kite_kernel.switches import discover

import kite_transpile.formats

discover(kite_transpile.formats)

from . import api  # noqa: E402

__all__ = ["api"]
