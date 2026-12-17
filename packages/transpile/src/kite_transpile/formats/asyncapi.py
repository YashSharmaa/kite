"""The events that signals publish, as one AsyncAPI 3.1 document (released 31 January 2026), as
`kite_signals.to_asyncapi` writes it."""

from collections.abc import Iterator, Sequence
from typing import Any

from kite_kernel import Config, Resource, adapter
from kite_signals import SignalsConfig, to_asyncapi

from kite_transpile.common import Lossy, write_json
from kite_transpile.ports import Transpiler
from kite_transpile.projected import Made, ProjectedFormat


@adapter(Transpiler, "asyncapi", vendor="AsyncAPI Initiative")
class AsyncApi(ProjectedFormat):
    name = "asyncapi"
    kinds = ("SignalDefinition",)

    def __init__(self, config: Config) -> None:
        super().__init__(config)
        self.signals = config.section(SignalsConfig)

    def make(self, resources: Sequence[Resource[Any]], lossy: Lossy) -> Iterator[Made]:
        for r in resources:
            lossy.add(r, "says what is published and not when: how the score is made stays beside it")
        yield Made("signals.asyncapi.json", write_json(to_asyncapi(resources, self.signals)), resources)
