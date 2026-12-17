import hashlib
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING

from kite_kernel import ArrowStream, Invalid, adapter, component
from pydantic import TypeAdapter

from kite_identity.model import Match, MatchModel, Record
from kite_identity.ports import Beyond, Likely, MatchKernel, Resolved, Ruling, Settled, Tally

if TYPE_CHECKING:
    from kite_kernels import MatchEngine

_RECORDS = TypeAdapter(tuple[Record, ...])
_MATCHES = TypeAdapter(tuple[Match, ...])
_COMPILED = 64


@component(provides=(MatchKernel,))
@adapter(MatchKernel, "rust", vendor="kite")
class RustMatchKernel:
    """The `kite_kernels` extension. It releases the GIL, so calls from several threads run side by side."""

    def __init__(self) -> None:
        self._engines: dict[int, tuple[MatchModel, MatchEngine, str]] = {}

    def digest(self, model: MatchModel) -> str:
        return self._engine(model)[1]

    def block(self, model: MatchModel, records: Sequence[Record]) -> ArrowStream:
        return self._engine(model)[0].block(_json(records))

    def tally(self, model: MatchModel, records: Sequence[Record]) -> Sequence[Tally]:
        return [Tally(*found) for found in self._engine(model)[0].tally(_json(records))]

    def have_one_name(
        self, model: MatchModel, records: Sequence[Record], groups: Sequence[Sequence[int]]
    ) -> Sequence[bool]:
        return self._engine(model)[0].have_one_name(_json(records), groups)

    def compare(
        self, model: MatchModel, records: Sequence[Record], pairs: Sequence[tuple[int, int]], floor: float
    ) -> Sequence[Likely]:
        return [Likely(*found) for found in self._engine(model)[0].compare(_json(records), pairs, floor)]

    def score(self, model: MatchModel, pairs: Sequence[tuple[Record, Record]]) -> Sequence[Match]:
        records = {id(record): record for pair in pairs for record in pair}
        at = {key: position for position, key in enumerate(records)}
        positions = [(at[id(left)], at[id(right)]) for left, right in pairs]
        return _MATCHES.validate_json(self._engine(model)[0].score(_json(records.values()), positions, 0.0))

    def settle(
        self,
        model: MatchModel,
        records: Sequence[Record],
        edges: Sequence[tuple[int, int, bool]],
        rulings: Sequence[Ruling],
    ) -> Settled:
        return Settled(*self._engine(model)[0].settle(_json(records), edges, rulings))

    def load(self, model: MatchModel, records: ArrowStream, largest: int, beyond: Beyond | None = None) -> Resolved:
        if beyond is None:
            return self._engine(model)[0].load(records, largest)
        common, absent = list(beyond.common), list(beyond.absent.items())
        return self._engine(model)[0].load(records, largest, stored=beyond.stored, common=common, absent=absent)

    def estimate(self, model: MatchModel, records: Sequence[Record]) -> MatchModel:
        return MatchModel.model_validate_json(self._engine(model)[0].estimate(_json(records)))

    def _engine(self, model: MatchModel) -> tuple[MatchEngine, str]:
        if known := self._engines.get(id(model)):
            return known[1:]
        from kite_kernels import MATCH_ENGINE_VERSION, MatchEngine

        text = model.model_dump_json()
        digest = "sha256:" + hashlib.sha256(f"{MATCH_ENGINE_VERSION}\n{text}".encode()).hexdigest()
        try:
            engine = MatchEngine(text, digest)
        except ValueError as e:
            raise Invalid(f"the match model for {model.entity_type} cannot be used: {e}") from e
        if len(self._engines) >= _COMPILED:
            self._engines.clear()
        self._engines[id(model)] = (model, engine, digest)  # holding the model keeps its id from being used again
        return engine, digest


def _json(records: Iterable[Record]) -> bytes:
    return _RECORDS.dump_json(tuple(records))
