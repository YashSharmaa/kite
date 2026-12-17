from collections.abc import Iterable, Mapping
from typing import Any

from kite_kernel import adapter

from kite_privacy.model import ANY
from kite_privacy.ports import ConsentFormat, Parsed, Said

from .reading import Notes, each, ident, mark, rows_of, time_of

_COLUMN = "context_consent_category_preferences_"


@adapter(ConsentFormat, "segment", vendor="Twilio Segment")
class SegmentCategories:
    """Events with `context.consent.categoryPreferences`, or rows of a warehouse that have a column for each category.
    Customers choose the categories, so a purpose has to list them under `codes.segment`."""

    kin = ("adobe", "google", "tcf")

    def read(self, payload: Any, vendor: int | None) -> Parsed:
        return each(rows_of(payload), _event)


def _event(event: Any, notes: Notes) -> Iterable[Said]:
    person = ident(event, "userId", "user_id", "anonymousId", "anonymous_id")
    at, uri = time_of(event.get("timestamp"), notes), f"segment:{event.get('messageId') or event.get('id') or ''}"
    if not (categories := _categories(event)):
        raise ValueError
    for category, value in categories.items():
        if (agreed := mark(value, notes, of_a_no=False)) is not None:
            yield Said(person, category, ANY, "given" if agreed else "refused", at, uri=uri)


def _categories(event: Mapping[str, Any]) -> Mapping[str, Any]:
    if "context" in event:
        return event["context"]["consent"]["categoryPreferences"]
    return {name.removeprefix(_COLUMN): value for name, value in event.items() if name.startswith(_COLUMN)}
