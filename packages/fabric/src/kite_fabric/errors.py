"""What somebody who asks is told when a source or an engine fails: which, and of what kind. Engines quote values of
rows that the asker may not see, and the settings of a connection, so their own words go to the log alone, without
whatever could be a value."""

import logging
import re
from typing import Any

from kite_kernel import KiteError

log = logging.getLogger(__name__)
_VALUES = re.compile(
    r"""'(?:[^']|'')*'|"[^"]*"|`[^`]*`|=\s*\([^)]*\)|\([^)]*\)|\S+@\S+|\S*://\S+|\S*\d\S*""", re.DOTALL
)


def hushed(kind: type[KiteError], told: str, said: object, **detail: Any) -> KiteError:
    """The error to raise. `said` is the engine's own text."""
    log.warning("%s. In its own words: %s", told, without_values(str(said)))
    return kind(told, **detail)


def without_values(text: str) -> str:
    """The first line, with everything taken out that is quoted, in brackets, an address or has a digit."""
    return _VALUES.sub("…", text.strip().partition("\n")[0])[:300]
