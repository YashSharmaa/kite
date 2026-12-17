"""Cedar validation, authorization and type-aware partial evaluation (cedar-policy 4.16.0).

Entity ids are `(type, id)` pairs and documents are JSON text. Every call that Cedar rejects raises
`PolicyError`."""

from collections.abc import Callable, Mapping, Sequence
from typing import Literal, final

__all__ = ["Decision", "Diagnostic", "Engine", "Partial", "PolicyError", "validate"]

type Uid = tuple[str, str]
type PartialUid = tuple[str, str | None]
type Request = tuple[Uid, Uid, Uid, str]
"""Principal, action, resource and the context as a JSON object."""
type SchemaSource = tuple[Literal["cedar", "json"], str]

class PolicyError(ValueError):
    """A schema, policy, entity document or request that Cedar rejects."""

@final
class Diagnostic:
    """One finding from parsing or strict validation."""

    @property
    def severity(self) -> Literal["error", "warning"]: ...
    @property
    def policy_id(self) -> str | None: ...
    @property
    def message(self) -> str: ...

@final
class Decision:
    """A concrete answer. `reasons` are the determining policy ids; `errors` are policies skipped on error."""

    @property
    def allowed(self) -> bool: ...
    @property
    def reasons(self) -> list[str]: ...
    @property
    def errors(self) -> list[str]: ...

@final
class Partial:
    """Partial evaluation result. Without a decision, the request is allowed exactly when a satisfied or
    residual permit holds and no residual forbid holds. Residuals are Cedar JSON policies by policy id."""

    @property
    def decision(self) -> Literal["allow", "deny"] | None: ...
    @property
    def reasons(self) -> list[str]: ...
    @property
    def satisfied_permits(self) -> list[str]: ...
    @property
    def residual_permits(self) -> dict[str, str]: ...
    @property
    def residual_forbids(self) -> dict[str, str]: ...
    def reauthorize(self, requests: Sequence[Request], entities: str) -> list[Decision]:
        """Finish the evaluation for concrete requests. Cedar checks that they agree with the partial input."""

def validate(schemas: Sequence[SchemaSource], policies: Mapping[str, str]) -> list[Diagnostic]:
    """Every parse and strict-validation finding for a bundle, without building an engine."""

@final
class Engine:
    """A strictly validated policy bundle. Immutable and safe to share between threads.

    A policy's id is `<source>/<@id annotation>`, or `<source>/policy<N>` when it has no annotation."""

    def __new__(cls, schemas: Sequence[SchemaSource], policies: Mapping[str, str]) -> Engine: ...
    @property
    def policy_ids(self) -> list[str]: ...
    @property
    def warnings(self) -> list[Diagnostic]: ...
    @property
    def schema_json(self) -> str:
        """The merged schema in Cedar's JSON format with every type reference resolved."""

    def is_authorized(self, request: Request, entities: str) -> Decision: ...
    def is_authorized_many(self, requests: Sequence[Request], entities: str) -> list[Decision]: ...
    def is_authorized_batched(self, request: Request, loader: Callable[[list[Uid]], str], max_iters: int = 8) -> bool:
        """Decide while fetching entities on demand. `loader` returns Cedar entities JSON holding the
        requested entities and all their ancestors; an entity it leaves out does not exist."""

    def partial_evaluate(
        self, principal: PartialUid, action: Uid, resource: PartialUid, context: str | None, entities: str
    ) -> Partial:
        """A `None` id or context is unknown. In `entities`, a missing attrs, parents or tags key is unknown."""

    def query_principal(
        self, principal_type: str, action: Uid, resource: Uid, context: str, entities: str
    ) -> list[Uid]: ...
    def query_resource(
        self, principal: Uid, action: Uid, resource_type: str, context: str, entities: str
    ) -> list[Uid]: ...
    def query_action(
        self, principal: PartialUid, resource: PartialUid, context: str | None, entities: str
    ) -> list[tuple[Uid, bool | None]]:
        """Actions not certain to be denied: `True` is allowed for certain, `None` depends on the unknowns."""
