"""Actions as one OpenAPI 3.1 document, as `kite_kinetic.to_openapi` writes it: an operation each, with what an approver
wants to know as extensions."""

from collections.abc import Iterator, Sequence
from typing import Any

from kite_kernel import Resource, adapter
from kite_kinetic import to_openapi

from kite_transpile.common import Lossy, write_json
from kite_transpile.ports import Transpiler
from kite_transpile.projected import Made, ProjectedFormat


@adapter(Transpiler, "openapi", vendor="OpenAPI Initiative")
class OpenApi(ProjectedFormat):
    name = "openapi"
    kinds = ("ActionType",)

    def make(self, resources: Sequence[Resource[Any]], lossy: Lossy) -> Iterator[Made]:
        yield Made("actions.openapi.json", write_json(to_openapi(resources)), resources)
