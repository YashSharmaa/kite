"""The people and teams of the demo enterprise, as its identity provider provisions them: a SCIM 2.0 list response
(RFC 7644 3.4.2) whose group members name users by their externalId."""

import json
from importlib.resources import files
from typing import Any


def directory() -> dict[str, Any]:
    return json.loads(files(__package__).joinpath("directory.json").read_text())
