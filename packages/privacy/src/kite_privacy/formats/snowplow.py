from collections.abc import Iterable
from typing import Any

from kite_kernel import adapter

from kite_privacy.model import ANY, Choice
from kite_privacy.ports import REST, ConsentFormat, Parsed, Said

from .reading import KEPT_AS_NO, Notes, each, ident, rows_of, time_of

# What each event says about the scopes it lists, and about every other one.
_EVENTS: dict[str, tuple[Choice, Choice]] = {
    "allow_all": ("given", "unknown"),
    "allow_selected": ("given", "refused"),
    "deny_all": ("refused", "refused"),
    "withdrawn": ("withdrawn", "withdrawn"),
    "pending": ("ended", "ended"),
    "implicit_consent": ("unknown", "unknown"),  # nobody was asked
    "expired": ("ended", "ended"),
}


@adapter(ConsentFormat, "snowplow", vendor="Snowplow")
class SnowplowPreferences:
    """Events `consent_preferences`, version 1, with the columns of a warehouse or the names of the schema. Customers
    choose the scopes, so a purpose has to list them under `codes.snowplow`. Times are UTC."""

    kin = ("adobe", "google", "tcf")

    def read(self, payload: Any, vendor: int | None) -> Parsed:
        return each(rows_of(payload), _event)


def _event(event: Any, notes: Notes) -> Iterable[Said]:
    kind, basis = _field(event, "event_type", "eventType"), _field(event, "basis_for_processing", "basisForProcessing")
    if kind not in _EVENTS:
        notes[KEPT_AS_NO] += 1
    listed, others = _EVENTS.get(kind, ("refused", "refused"))
    if basis != "consent" and listed == "given":
        notes["it rests on another ground, which is no choice of the person"] += 1
        return
    scopes = _field(event, "consent_scopes", "consentScopes") or ()
    if isinstance(scopes, str) or not all(isinstance(s, str) for s in scopes):
        if listed == "given":
            raise TypeError
        scopes = ()
    person = ident(event, "user_id", "domain_userid")
    at, uri = time_of(event.get("derived_tstamp"), notes, utc=True), f"snowplow:{event.get('event_id', '')}"
    for scope in scopes:
        yield Said(person, scope, ANY, listed, at, uri=uri)
    yield Said(person, REST, ANY, others, at, uri=uri)


def _field(event: Any, column: str, name: str) -> Any:
    return event[column] if column in event else event[name]
