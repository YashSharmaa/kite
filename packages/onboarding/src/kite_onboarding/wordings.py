"""Small pieces of sentences and of SQL that several modules write alike."""

import re
from collections.abc import Iterable


def plural(type: str) -> str:
    spoken = "".join(f" {c.lower()}" if c.isupper() and n else c.lower() for n, c in enumerate(type)).replace("_", " ")
    if spoken == "person":
        return "People"
    ending = "ies" if re.search(r"[^aeiou]y$", spoken) else "es" if re.search(r"(s|x|ch|sh)$", spoken) else "s"
    return f"{spoken[:1].upper()}{spoken[1:-1] if ending == 'ies' else spoken[1:]}{ending}"


def article(thing: str) -> str:
    spoken = re.sub(r"(?<=[a-z])(?=[A-Z])|_", " ", thing).lower()
    return f"{'an' if spoken[:1] in 'aeiou' else 'a'} {spoken}"


def listed(values: Iterable[str]) -> str:
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)
