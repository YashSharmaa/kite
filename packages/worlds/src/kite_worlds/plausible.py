"""The first questions of a professional: does this look like a real health group? Each answer has a band, and where one
exists, a public figure with its source."""

from dataclasses import dataclass

import duckdb

from .naming import vocabulary


@dataclass(frozen=True)
class Marginal:
    name: str
    value: float
    low: float
    high: float
    public: str
    source: str

    @property
    def plausible(self) -> bool:
        return self.low <= self.value <= self.high


def marginals(con: duckdb.DuckDBPyConnection) -> list[Marginal]:
    out = []
    for name, spec in vocabulary("marginals").items():
        ((value,),) = con.execute(spec["sql"]).fetchall()
        (low, high), about = spec["about"]["band"], spec["about"]
        out.append(Marginal(name, float(value), low, high, str(about["public"]), about["source"]))
    return out
