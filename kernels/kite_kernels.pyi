from collections.abc import Mapping, Sequence
from types import CapsuleType
from typing import Literal, Protocol, final

__all__ = [
    "MATCH_ENGINE_VERSION",
    "GraphSnapshot",
    "LoadedRecords",
    "MatchEngine",
    "Neighborhood",
    "PageRank",
    "SignalEngine",
    "SignalEntities",
    "SteinerTree",
    "Subgraph",
    "Table",
    "cel_decide",
    "cel_evaluate",
    "cel_reads",
    "convert_ocel",
    "forecast_series",
    "signal_trace",
    "simulate_action",
    "spread",
]

type _Direction = Literal["out", "in", "both"]

class _ArrowStream(Protocol):
    def __arrow_c_stream__(self, requested_schema: CapsuleType | None = None) -> CapsuleType: ...

@final
class Table:
    """Arrow table. Pass it to `pyarrow.table`, `polars.DataFrame` or any other PyCapsule consumer."""

    @property
    def column_names(self) -> list[str]: ...
    def __len__(self) -> int: ...
    def __arrow_c_schema__(self) -> CapsuleType: ...
    def __arrow_c_stream__(self, requested_schema: CapsuleType | None = None) -> CapsuleType: ...

@final
class Neighborhood:
    """`nodes` has `id` and `hops`, in breadth-first order."""

    @property
    def nodes(self) -> Table: ...
    @property
    def edges(self) -> Table: ...
    @property
    def truncated(self) -> bool: ...
    @property
    def missing_seeds(self) -> list[str]: ...

@final
class PageRank:
    """`nodes` has `id` and `score`, highest first. `residual` is the total error of the scores."""

    @property
    def nodes(self) -> Table: ...
    @property
    def residual(self) -> float: ...
    @property
    def edges_scanned(self) -> int: ...
    @property
    def missing_seeds(self) -> list[str]: ...

@final
class SteinerTree:
    """`nodes` has `id`. `components` is more than one when the seeds could not all be joined."""

    @property
    def nodes(self) -> Table: ...
    @property
    def edges(self) -> Table: ...
    @property
    def components(self) -> int: ...
    @property
    def settled(self) -> int: ...
    @property
    def missing_seeds(self) -> list[str]: ...

@final
class Subgraph:
    """`nodes` has `id` and `score`, highest first. `dropped_seeds` exist but did not fit in the budget."""

    @property
    def nodes(self) -> Table: ...
    @property
    def edges(self) -> Table: ...
    @property
    def tokens(self) -> int: ...
    @property
    def components(self) -> int: ...
    @property
    def dropped_seeds(self) -> list[str]: ...
    @property
    def residual(self) -> float: ...
    @property
    def edges_scanned(self) -> int: ...
    @property
    def settled(self) -> int: ...
    @property
    def missing_seeds(self) -> list[str]: ...

@final
class GraphSnapshot:
    """Immutable bi-temporal graph, safe to query from many threads.

    Edge columns: `src`, `dst`, and optionally `rel`, `weight`, and all or none of `valid_from`, `valid_to`,
    `tx_from`, `tx_to`. Node columns: `id` and optionally `tokens`.

    Edge tables in results have `src`, `dst`, `rel`, `weight` and `row`, the row of the edge in the input table.
    Seeds the snapshot does not contain are returned in `missing_seeds`. `valid_at` and `tx_at` are UTC microseconds.
    Invalid input raises `ValueError`.
    """

    def __new__(cls, edges: _ArrowStream, nodes: _ArrowStream | None = None) -> GraphSnapshot: ...
    @property
    def node_count(self) -> int: ...
    @property
    def edge_count(self) -> int: ...
    def k_hop(
        self,
        seeds: Sequence[str],
        hops: int,
        *,
        max_nodes: int,
        direction: _Direction = "both",
        relations: Sequence[str] | None = None,
        valid_at: int | None = None,
        tx_at: int | None = None,
        min_weight: float = 0.0,
        max_degree: int | None = None,
    ) -> Neighborhood: ...
    def pagerank(
        self,
        seeds: Mapping[str, float],
        *,
        alpha: float = ...,
        epsilon: float = ...,
        direction: _Direction = "both",
        relations: Sequence[str] | None = None,
        valid_at: int | None = None,
        tx_at: int | None = None,
        min_weight: float = 0.0,
        max_degree: int | None = None,
    ) -> PageRank: ...
    def steiner_tree(
        self,
        seeds: Sequence[str],
        *,
        max_settled: int,
        hop: float = ...,
        hub_penalty: float = ...,
        relations: Sequence[str] | None = None,
        valid_at: int | None = None,
        tx_at: int | None = None,
        min_weight: float = 0.0,
        max_degree: int | None = None,
    ) -> SteinerTree:
        """Edges are followed both ways, so there is no `direction`.

        `max_settled` bounds the search: a seed that cannot be joined otherwise scans its whole component.
        """

    def context(
        self,
        seeds: Mapping[str, float],
        *,
        token_budget: int,
        node_tokens: int,
        edge_tokens: int,
        max_settled: int,
        alpha: float = ...,
        epsilon: float = ...,
        hop: float = ...,
        hub_penalty: float = ...,
        direction: _Direction = "both",
        relations: Sequence[str] | None = None,
        valid_at: int | None = None,
        tx_at: int | None = None,
        min_weight: float = 0.0,
        max_degree: int | None = None,
    ) -> Subgraph:
        """`node_tokens` is the cost of a node whose `tokens` the node table did not give."""

MATCH_ENGINE_VERSION: str
"""Goes up when the same model can give another answer."""

@final
class LoadedRecords:
    """What a table of records came to. Records are named by their position in it, an entity by its first record."""

    def entities(self) -> Table:
        """`entity` of each record, `confidence` in the entity where the record is its first, and the `component` of all
        that a record is connected with through matches."""

    def links(self) -> Table:
        """`low`, `high`, `probability` and `refused` of what holds the entities together."""

    def questions(self) -> Table:
        """The same columns, for the most likely pair between any two entities that may be one."""

    def keys(self) -> Table:
        """`keys`: the blocking keys of each record, as sorted little-endian numbers of 64 bits."""

    def blocks(self, start: int, end: int) -> Table:
        """`key` and `record` of those that found a place, sorted, for a range of `slots`."""

    @property
    def slots(self) -> int: ...
    @property
    def missed(self) -> list[int]:
        """Records left alone because the blocks they belong to were full."""

    @property
    def crowds(self) -> list[tuple[str, str, int]]:
        """Rule, value and number of records turned away, of each block that was full."""

    @property
    def unasked(self) -> list[tuple[int, int]]:
        """Records that resemble too many entities to ask about each, with how many were left out."""

    def common(self) -> Table:
        """`record` and `feature`, as its place in the model, of each value that says nothing."""

    @property
    def crowned(self) -> list[tuple[int, int, int, int]]:
        """Values that turned out to be common: key, feature, the first record that holds it, and how many do."""

    def values(self) -> Table:
        """`key`, `record` and `feature`, sorted: what else a record is found by, without being compared for it."""

    def sought(self) -> list[tuple[int, int]]:
        """The keys that lead to other records that matter, each with the number of records its block takes."""

@final
class MatchEngine:
    """Entity matching for one model. Records and matches cross as JSON bytes, pairs as positions in `records`."""

    def __new__(cls, model: str, digest: str) -> MatchEngine: ...
    def block(self, records: bytes) -> _ArrowStream: ...
    def compare(
        self, records: bytes, pairs: Sequence[tuple[int, int]], floor: float
    ) -> list[tuple[int, int, float, bool]]:
        """Left, right, probability, and whether only a person may join them."""

    def score(self, records: bytes, pairs: Sequence[tuple[int, int]], floor: float) -> bytes: ...
    def settle(
        self,
        records: bytes,
        edges: Sequence[tuple[int, int, bool]],
        rulings: Sequence[tuple[bool, Sequence[int], Sequence[int]]],
    ) -> tuple[list[tuple[list[int], float]], list[tuple[int, int]], list[tuple[int, int]], list[tuple[int, int]]]:
        """Clusters with their confidence, then links to remember, links that broke, and questions."""

    def tally(self, records: bytes) -> list[tuple[int | None, list[tuple[str, int, bool]]]]:
        """For each record its full name as a number, and for each feature whose value may be common its name, the key
        it is counted under, and whether only one source counts there."""

    def have_one_name(self, records: bytes, groups: Sequence[Sequence[int]]) -> list[bool]:
        """For each group of positions, whether the full names there can be of one person, however they are written."""

    def load(
        self,
        records: _ArrowStream,
        largest: int,
        *,
        stored: int = 0,
        common: Sequence[int] | None = None,
        absent: Sequence[tuple[int, int]] | None = None,
    ) -> LoadedRecords:
        """Resolves a whole table in order of arrival: text columns `source`, `id` and `kind` and one for each feature.
        When there are other records than these, the first ones are `stored` already, `common` are the keys of common
        values, and `absent` says for keys of blocks how many more records these have."""

    def estimate(self, records: bytes) -> str: ...

def convert_ocel(data: bytes, from_format: str, to_format: str) -> bytes: ...

type _Id = tuple[str, str | None]  # a node, or the two ends of an edge

@final
class SignalEntities:
    """Which golden entity each record belonged to after every change of the crosswalk, of everybody or of those that
    were asked about. Safe to use from many threads.

    `seq` says which change to look back to."""

    def __new__(cls) -> SignalEntities: ...
    def learn(self, changes: _ArrowStream, *, asked: Sequence[str] | None = None, upto: int | None = None) -> int:
        """Takes `record`, `entity` and `seq`, each record's oldest first: the crosswalk from where the rows before
        ended. With `asked`, they are all changes of the records that are among these ids or ever were in one of them;
        rows may come again, and those after `seq` are left out. `upto` moves `seq` on.
        Returns by how much `size` grew."""

    def unknown(self, ids: Sequence[str]) -> list[str]:
        """Those that were not asked about yet. Until then, one that is no known record stands for itself."""

    @property
    def seq(self) -> int: ...
    @property
    def size(self) -> int:
        """How many changes are remembered, and ids that are no records."""

    def touched(self, after: int, upto: int) -> list[str]:
        """Every id that means something else after these changes."""

    def entity(self, key: str, seq: int) -> str: ...
    def keys(self, id: str, seq: int) -> list[str]:
        """Every record of the entities meant by a record key or golden id, and the entities themselves."""

    def kin(self, ids: Sequence[str], seq: int) -> list[str]:
        """The entities meant by these ids, and every other one that their records ever were in."""

@final
class SignalEngine:
    """Keyed state of one signal; `program` is JSON. One call at a time.

    Event columns: `id`, `type`, `time`, `taken`, `partition`, `data` (JSON) and `trace`. Result columns: `subject`,
    `object`, `at`, `change` ("fired", "eased", "cleared" or null), `level`, `score`, `features`, `inputs`, `events`,
    `evidence`, `evidence_at`, `causes`, `parts`, `part_objects` and `combined`. Times given as numbers are UTC
    milliseconds. No event can make a step fail; a program that cannot run raises `ValueError`."""

    def __new__(cls, program: str, state: bytes | None = None) -> SignalEngine: ...
    def step(
        self,
        events: Sequence[_ArrowStream],
        entities: SignalEntities,
        *,
        partitions: Sequence[int],
        complete: Sequence[tuple[int, int]] = (),
        all: bool = False,
    ) -> Table:
        """Takes events in the order of their partitions. `partitions` are all there are; nothing from before its time
        is still on its way on a `complete` one. Returns the changes, or with `all` every evaluation."""

    def names(self, entities: SignalEntities | None = None, seq: int = 0) -> list[str]:
        """Every key and entity that is followed; with `entities`, of those only that changed since `identify`."""

    def unmet(self, events: Sequence[_ArrowStream]) -> list[str]:
        """The ids of keys in these events that are not followed yet."""

    def closes(self, *, partitions: Sequence[int], complete: Sequence[tuple[int, int]]) -> bool:
        """Whether knowing this would close an evaluation."""

    def identify(self, entities: SignalEntities, seq: int) -> list[tuple[_Id, _Id | None]]:
        """Follows the crosswalk. Returns entities that became another one, or went up into one that was there."""

    def raised(self) -> list[tuple[_Id, int, int]]:
        """Entities that are raised, with the moment and the level they were last raised to."""

    def take_over(self, raised: Sequence[tuple[_Id, int, int]], grown: int) -> list[_Id]:
        """What an earlier engine told others. Returns the entities that this one has never met."""

    def current(
        self, entities: SignalEntities, seq: int, node: str | None = None, *, level: int = 0, explain: bool = False
    ) -> Table:
        """Readings of golden entities; those with several keys are read over the events of all of them."""

    def save(self) -> bytes: ...
    @property
    def late(self) -> int: ...
    @property
    def dropped(self) -> int: ...
    @property
    def evaluated(self) -> int | None:
        """The last evaluation that is done."""

    @property
    def slowest(self) -> tuple[int, int] | None:
        """The partition that everything waits for, and the time it has reached."""

    @property
    def keys(self) -> int:
        """How many are followed."""

def forecast_series(
    history: _ArrowStream, step: Literal["hour", "day", "week", "month"], horizon: int, quantiles: Sequence[float]
) -> Table:
    """Quantiles of the next steps of regular series, as `series`, `step`, `quantile` and `value`. The history has
    `series`, `at` and `value`; steps it leaves out are unknown. A series that is too short is missing in the answer."""

def signal_trace(event: str) -> str:
    """The trace id of the causal chain that a signal began. It is told from other traces without asking anybody."""

def spread(edges: _ArrowStream, origins: Sequence[str], *, hops: int, attenuation: float, floor: float) -> Table:
    """`origin`, `node`, `gain`, `hops` and `path` of everything reached. Edges have `src`, `dst` and `weight`."""

def simulate_action(scenario: bytes) -> bytes:
    """Scenario and report as JSON."""

def cel_decide(source: str, bindings: bytes) -> tuple[bool, str | None]: ...
def cel_evaluate(source: str, bindings: bytes) -> bytes: ...
def cel_reads(source: str) -> list[list[str]]: ...
def seal_values(rows: _ArrowStream, keys: bytes, prefix: str) -> Table:
    """Columns `owner` (uint32: which of the keys, or null), `record`, `value`. AES-256-SIV; gives `value`."""

def open_values(rows: _ArrowStream, keys: bytes) -> Table:
    """The same columns, with what was sealed less its prefix. ValueError when a value was changed or is another's."""

def seal_bytes(rows: _ArrowStream, keys: bytes) -> Table:
    """As `seal_values`, for a `value` of any bytes, which gives bytes."""

def open_bytes(rows: _ArrowStream, keys: bytes) -> Table: ...
def leaves(rows: _ArrowStream) -> Table:
    """`leaf`: SHA-256 of a zero byte and, for each column in the order of the names that is not null in the row, name
    and cell. Text and bytes come after their length in four bytes, numbers and microseconds are eight bytes, all
    big-endian; a truth is one byte; a list is its length and its cells, each after a byte that says if it is there."""

class Trees:
    """RFC 9162 trees that grow leaf by leaf, many at a time; each takes as many hashes as its count has binary
    digits."""

    def grow(self, rows: _ArrowStream) -> None:
        """Columns `tree` (int64: which one) and `leaf`."""

    def roots(self) -> list[tuple[int, int, str]]:
        """Tree, count and root of each."""

def tree_keys(tree: bytes, nodes: bytes, names: bytes, under: Sequence[int]) -> bytes:
    """The key of 64 bytes of each name of 32, below the node that `under` gives for it. `nodes`: 25 bytes each, a level
    and the node. kite_privacy.keytree says what they are."""

def tree_siblings(tree: bytes, nodes: bytes, paths: bytes) -> bytes:
    """For each path of 12 bytes the siblings on the way to it from its node, 24 bytes each, downwards."""

def row_texts(rows: _ArrowStream, raw: Sequence[str], *, named: bool) -> Table:
    """`text`: each row of text columns as JSON, with their names or as a list. Columns in `raw` are JSON already."""

def row_hashes(rows: _ArrowStream, raw: Sequence[str]) -> Table:
    """`leaf`: the hash of each row, as JSON with names, as a leaf of an RFC 9162 tree."""

def merkle_root(rows: _ArrowStream) -> str: ...
def digests(rows: _ArrowStream) -> Table:
    """`digest`, the SHA-256 of each `text` in hexadecimal."""
