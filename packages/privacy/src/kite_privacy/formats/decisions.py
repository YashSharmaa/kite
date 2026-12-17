from collections.abc import Iterable
from typing import Any

from kite_kernel import adapter

from kite_privacy.model import ANY
from kite_privacy.names import channel_of
from kite_privacy.ports import ConsentFormat, Parsed, Said

from .reading import KEPT_AS_NO, Notes, each, ident, rows_of, time_of

_CHOICES = ("given", "refused", "withdrawn", "ended", "unknown")


@adapter(ConsentFormat, "decisions", vendor="kite")
class PlainDecisions:
    """Rows that a recognition pack has read already: `person`, `code` as `product:word`, `choice`, and where they are
    known `channel` and `at`. The words of any product are found under its name in `codes`."""

    kin = ("adobe", "google", "tcf")

    def read(self, payload: Any, vendor: int | None) -> Parsed:
        return each(rows_of(payload, "decisions"), _row)


def _row(row: Any, notes: Notes) -> Iterable[Said]:
    choice, code = row["choice"], row["code"]
    if choice not in _CHOICES:
        notes[KEPT_AS_NO] += 1
        choice = "refused"
    if not isinstance(code, str):
        raise TypeError
    yield Said(ident(row, "person"), code, channel_of(row.get("channel") or ANY), choice, time_of(row.get("at"), notes))
