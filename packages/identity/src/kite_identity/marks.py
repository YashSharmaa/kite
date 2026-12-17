"""Marks on the fields of questions and answers. `Lens.cut` and the enforcement point act on them."""

from typing import Any, NamedTuple

from pydantic import Field

# On a field of a question: whom it is about. The enforcement point asks for them before anything runs.
PERSON: Any = Field(json_schema_extra={"x-person": True})
# On a field of an answer that holds record keys or golden ids. `cut` takes out what the caller may not see:
EACH: Any = Field(json_schema_extra={"x-about": "each"})  # of several, those; with the last one, also what holds them
ALL: Any = Field(json_schema_extra={"x-about": "all"})  # whatever holds it, as soon as one of them is hidden


class Says(NamedTuple):
    """One thing that a part of an answer says. A model gives them in `says()`, so that `cut` can judge them."""

    about: str
    property: str
    text: str | None = None
    other: str | None = None
    classes: str | None = None
