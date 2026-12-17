"""How things read: names in words, quotations on one line, and ids by a short name."""

import json
import re
from collections.abc import Callable
from datetime import datetime

CHARS_PER_TOKEN = 4  # as the graph counts them, so that an answer does not depend on a model
MARK = 6  # letters of the mark that fences carry
# What holds no instruction and cannot pass for another line may stand without a fence. Only ASCII: a script that is
# written without spaces puts a whole sentence into one word.
_BARE = re.compile(
    r"[^\W_]{1,24}"  # one word
    r"|[\d.:+/%-]{1,24}|\d{4}-\d\d-\d\d[ T][\d:.+]{5,21}"  # a number, a day, a time
    r"|(?=\S*\d)[\w./-]{1,16}"  # a short code
    r"|[a-z]+(?:_[a-z0-9]+)?_[0-9a-f]{32}",  # an id that Kite made
    re.ASCII,
)
_HUMP = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[a-z])(?=\d)|[_\-.]+")


def words(name: str) -> str:
    """`https://example.com/ns#lateFee` reads "late fee"."""
    last = re.split(r"[#/]", name.rstrip("#/"))[-1]
    return _HUMP.sub(" ", last).strip().lower() or name


def plain(text: str, most: int | None = None) -> str:
    """One line whatever it holds. Everything invisible is written out; letters of any script stay readable."""
    if most is not None and len(text) > most:
        text = f"{text[:most]}..."
    return "".join(c if c.isprintable() else json.dumps(c)[1:-1] for c in text)


def fence(text: str, mark: str) -> str:
    return text if _BARE.fullmatch(text) else f"<<{mark} {text} {mark}>>"


def tokens(text: str) -> int:
    return -(-(len(text) + 1) // CHARS_PER_TOKEN)


def day(at: datetime) -> str:
    return f"{at:%Y-%m-%d}"


def minute(at: datetime) -> str:
    return f"{at:%Y-%m-%d %H:%M} UTC"


type Named = Callable[[str], str]  # the short name of an id
