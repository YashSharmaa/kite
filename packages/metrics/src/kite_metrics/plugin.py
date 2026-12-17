"""Everything this package registers. An adapter that is switched off is never imported."""

from kite_kernel import Config, Container
from kite_kernel.switches import discover

from . import adapters, checks, compare, compiler, disclosure, fairness, feed, model, numbers, people, ports, probes

discover(adapters)


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says about how many people one answer may count. Sizes are not read: a model's people live
    in the sources it federates, which the table store does not hold, and their rows are not people."""
    most = container.resolve(Config).section(compiler.MetricsConfig).people_rows
    return [
        (
            "info",
            f"[metrics] people_rows = {most:_} lets a totals question cover {most:_} person-periods; a model whose"
            " people dataset holds more is answered only for fewer periods, and an exact answer about more than"
            f" {most * 100 // 99:_} people is refused until it is raised",
        )
    ]


__all__ = [
    "adapters",
    "check",
    "checks",
    "compare",
    "compiler",
    "disclosure",
    "fairness",
    "feed",
    "model",
    "numbers",
    "people",
    "ports",
    "probes",
]
