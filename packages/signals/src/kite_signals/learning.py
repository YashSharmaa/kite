from collections.abc import Iterable, Mapping

from .model import Weight

_NOISE = 0.25  # variance of a verdict around the score it judges: a coin toss at worst
_MOVES = 0.01  # a smaller change is not worth a review


def recalibrate(
    weights: Mapping[str, Weight], judged: Iterable[tuple[Mapping[str, float | None], bool]]
) -> dict[str, float]:
    """The weights most probable after the verdicts on raised signals, given as features and whether each was right.

    Bayesian linear regression of the verdict on the features. The reviewed weights are the prior, each bound two
    deviations away or nearer, and no weight leaves its bounds. The same verdicts in any order or grouping give the
    same answer. Returns the weights that moved noticeably."""
    free = {
        name: weight.bounds for name, weight in weights.items() if weight.bounds and weight.bounds[0] < weight.bounds[1]
    }
    found = {name: weight.value for name, weight in weights.items()}
    seen = [({name: features.get(name) or 0.0 for name in weights}, float(right)) for features, right in judged]
    for _ in range(1000):
        moved = 0.0
        for name, (low, high) in free.items():
            precision = _NOISE * (4 / (high - low)) ** 2
            pull = precision * weights[name].value
            for features, right in seen:
                others = sum(found[other] * x for other, x in features.items() if other != name)
                pull += features[name] * (right - others)
                precision += features[name] ** 2
            value = min(high, max(low, pull / precision))
            moved, found[name] = max(moved, abs(value - found[name])), value
        if moved < 1e-9:
            break
    return {name: round(found[name], 4) for name in free if abs(found[name] - weights[name].value) >= _MOVES}
