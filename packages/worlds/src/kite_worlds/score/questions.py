"""Questions in the words of the truth, turned into SQL over the sources and SQL over the truth."""

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from decimal import Decimal
from functools import cache
from importlib.resources import files
from typing import Any

import yaml

from kite_worlds.estate import Column, Source, Table, estate, quote
from kite_worlds.naming import STYLES, code_values

SLOT = re.compile(r"\{(\w+)(?::([\w.]+)([=<])?([\w.]+)?)?\}")


@cache
def load() -> dict[str, dict[str, Any]]:
    return yaml.safe_load(files("kite_worlds.score").joinpath("questions.yaml").read_text())


def ask(question: Mapping[str, Any]) -> tuple[str, list[dict[str, Any]]]:
    """SQL for the platform and the tables it reads."""
    tables = {alias: _table(name) for alias, name in question["tables"].items()}
    reads = [{"source": s.name, "namespace": list(t.namespace), "name": t.name} for s, t in tables.values()]
    return _filled(question["ask"], tables), reads


def true(question: Mapping[str, Any]) -> str:
    return _filled(question["truth"], {alias: _table(name) for alias, name in question["tables"].items()})


def rows(found: Iterable[Sequence[Any]]) -> list[tuple[str, ...]]:
    """Rows as text, since JSON, DuckDB and Arrow write the same number in different ways."""
    return [tuple(map(_text, row)) for row in found]


def _text(value: Any) -> str:
    if isinstance(value, Decimal | float | int) and not isinstance(value, bool):
        return f"{float(value):.2f}"
    if isinstance(value, datetime | date):
        return value.isoformat()[:10]
    try:
        return f"{float(value):.2f}"
    except TypeError, ValueError:
        return str(value)


def _table(name: str) -> tuple[Source, Table]:
    source, _, table = name.partition(".")
    owner = next(s for s in estate() if s.name == source)
    return owner, next(t for t in owner.tables if t.name == table)


def _filled(sql: str, tables: Mapping[str, tuple[Source, Table]]) -> str:
    def slot(match: re.Match[str]) -> str:
        alias, meaning, how, value = match.groups()
        source, table = tables[alias]
        if not meaning:
            return ".".join(map(quote, (source.name, *table.namespace, table.name))) + f" AS {alias}"
        column: Column = next(c for c in table.columns if c.meaning == meaning)
        if not how:
            return f"{alias}.{quote(column.name)}"
        values = code_values(column.codes or "", STYLES[source.style])
        if how == "=":
            return f"'{values[value]}'"
        return f"CASE {value} {' '.join(f"WHEN '{k}' THEN '{v}'" for k, v in values.items())} END"

    return SLOT.sub(slot, sql)
