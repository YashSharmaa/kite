"""Signals as programs for Spark Structured Streaming 4.1 and later, as `kite_signals.to_spark` writes them. A signal
that Spark would raise at other times than Kite gets no program, and the reason is told."""

from collections.abc import Iterator, Sequence
from typing import Any

from kite_kernel import Config, Invalid, Resource, adapter
from kite_signals import SignalsConfig, to_spark

from kite_transpile.common import Lossy
from kite_transpile.ports import Transpiler
from kite_transpile.projected import Made, ProjectedFormat, slot


@adapter(Transpiler, "spark-structured-streaming", vendor="Apache Spark")
class SparkStreaming(ProjectedFormat):
    name = "spark-structured-streaming"
    kinds = ("SignalDefinition",)

    def __init__(self, config: Config) -> None:
        super().__init__(config)
        self.signals = config.section(SignalsConfig)

    def make(self, resources: Sequence[Resource[Any]], lossy: Lossy) -> Iterator[Made]:
        for r in resources:
            try:
                yield Made(slot(r, ".py"), to_spark(r, self.signals), (r,))
            except Invalid as e:
                for reason in e.detail.get("reasons") or [e.message]:
                    lossy.add(r, f"has no program, since {reason}")
            else:
                lossy.add(r, "what depends on what was told before (loops, cascades, the breaker) runs in Kite")
                lossy.add(
                    r,
                    "Spark has one watermark for all partitions, so events of a partition that lags behind count from"
                    " the next evaluation that is still open",
                )
