from collections.abc import Iterable
from typing import Any

from kite_kernel import adapter

from kite_privacy.model import ANY
from kite_privacy.ports import ConsentFormat, Parsed, Said

from .reading import KEPT_AS_NO, Notes, each, ident, rows_of, time_of, when


@adapter(ConsentFormat, "onetrust", vendor="OneTrust")
class OneTrustProfiles:
    """Rows of the Data Subjects API, version 4, or an export with its columns: one for each person and purpose."""

    kin = ("adobe", "google", "tcf")

    def read(self, payload: Any, vendor: int | None) -> Parsed:
        return each(rows_of(payload, "content"), _row)


def _row(row: Any, notes: Notes) -> Iterable[Said]:
    person, code, uri = ident(row, "identifier"), row["name"], f"onetrust:receipt/{row.get('lastReceiptId', '')}"
    if not person or not isinstance(code, str):
        raise ValueError

    def told(*names: str) -> Any:
        return next((found for name in names if (found := time_of(row.get(name), notes))), None)

    match row["status"]:
        case "ACTIVE":
            agreed = when(row.get("consentDate")) or when(row.get("lastTransactionDate"))
            yield Said(person, code, ANY, "given", agreed, when(row.get("expiryDate")), uri=uri)
        case "WITHDRAWN":
            left = told("withdrawalDate", "lastTransactionDate")
            yield Said(person, code, ANY, "withdrawn", left, told("reactivationDate"), uri=uri)
        case "EXPIRED" | "PENDING":  # there is no yes any more, however old the last transaction is
            yield Said(person, code, ANY, "ended", None, uri=uri)
        case status:
            if status != "NO_CONSENT":
                notes[KEPT_AS_NO] += 1
            yield Said(person, code, ANY, "refused", told("lastTransactionDate"), uri=uri)
