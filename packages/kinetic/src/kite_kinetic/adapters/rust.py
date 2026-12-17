import json
from collections.abc import Mapping, Sequence
from typing import Any

from kite_kernel import Invalid, adapter, component

from kite_kinetic.ports import KineticKernel


@component(provides=(KineticKernel,))
@adapter(KineticKernel, "rust", vendor="kite")
class RustKineticKernel:
    """The `kite_kernels` extension. It releases the GIL and uses every core for a simulation."""

    def simulate(self, scenario: Mapping[str, Any]) -> dict[str, Any]:
        from kite_kernels import simulate_action

        try:
            return json.loads(simulate_action(json.dumps(scenario).encode()))
        except ValueError as e:
            raise Invalid(f"this cannot be simulated: {e}") from e

    def decide(self, guard: str, bindings: Mapping[str, Any]) -> tuple[bool, str | None]:
        from kite_kernels import cel_decide

        return cel_decide(guard, json.dumps(bindings).encode())

    def evaluate(self, expression: str, bindings: Mapping[str, Any]) -> Any:
        from kite_kernels import cel_evaluate

        try:
            return json.loads(cel_evaluate(expression, json.dumps(bindings).encode()))
        except ValueError as e:
            raise Invalid(f"{expression}: {e}") from e

    def reads(self, expression: str) -> Sequence[Sequence[str]]:
        from kite_kernels import cel_reads

        try:
            return cel_reads(expression)
        except ValueError as e:
            raise Invalid(f"{expression}: {e}") from e
