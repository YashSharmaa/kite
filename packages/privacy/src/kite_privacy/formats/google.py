from collections.abc import Iterable
from typing import Any

from kite_kernel import adapter

from kite_privacy.model import ANY, Choice
from kite_privacy.ports import ConsentFormat, Parsed, Said

from .reading import KEPT_AS_NO, Notes, each, ident, rows_of, time_of

_TYPES = {
    "analytics_storage", "ad_storage", "ad_user_data", "ad_personalization", "personalization_storage",
    "functionality_storage", "security_storage",
}  # fmt: skip
_ALSO = {"ads_storage": "ad_storage"}  # as the export of GA4 calls it
_CHOICES: dict[str, Choice] = {
    "granted": "given",
    "yes": "given",
    "denied": "refused",
    "no": "refused",
    "unset": "ended",  # a yes that was there before is not there any more
}


@adapter(ConsentFormat, "google", vendor="Google")
class GoogleConsentMode:
    """Consent types of Google's consent mode, or rows of the GA4 export with `privacy_info`. Each row may name its
    person as `user_id` or `user_pseudo_id`."""

    kin = ()

    def read(self, payload: Any, vendor: int | None) -> Parsed:
        return each(rows_of(payload), _state)


def _state(row: Any, notes: Notes) -> Iterable[Said]:
    person, at = ident(row, "user_id", "user_pseudo_id"), time_of(row.get("event_timestamp"), notes, utc=True)
    found = {_ALSO.get(name, name): value for name, value in (row.get("privacy_info") or row).items()}
    types = {name: value for name, value in found.items() if name in _TYPES and value is not None}
    if not types:
        raise ValueError
    for name, value in types.items():
        if (choice := _CHOICES.get(str(value).casefold())) is None:
            notes[KEPT_AS_NO] += 1
        yield Said(person, name, ANY, choice or "refused", at, uri=f"google:consent-mode/{name}")
