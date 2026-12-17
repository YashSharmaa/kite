from typing import Any, Literal, Protocol

from kite_kernel import Model, RequestContext, Resource, port

from .model import Check


class CheckResult(Model):
    name: str
    status: Literal["pass", "fail", "unknown"]
    detail: str = ""
    value: float | None = None
    owners: tuple[str, ...] = ()  # who can make a failed check pass; the use case's owners when no probe knows


@port("Evaluates the readiness checks of the kinds it knows; each layer contributes its own.", multi=True)
class ReadinessProbe(Protocol):
    kinds: tuple[str, ...]

    async def check(self, check: Check, usecase: Resource[Any], ctx: RequestContext) -> CheckResult:
        """`usecase` is the whole resource: its spec is a UseCase, its metadata carries sign-offs."""
        ...
