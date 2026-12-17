"""Every capability documents itself: a description, and examples that validate against its input model. The in-app
docs run those examples against the demo company, so an example that does not even validate is a broken page."""

import pytest
from kite_kernel import REGISTRY
from kite_runtime.bootstrap import load_plugins

load_plugins()
# Packages whose capabilities are held to the rule today; the rest join as their owners fill examples.
ENFORCED = ("usecases", "transpile", "governance", "semantic", "docs", "metrics", "decisions", "improve")


@pytest.mark.parametrize("name", sorted(n for n in REGISTRY.capabilities if n.split(".")[0] in ENFORCED))
def test_capability_has_a_description_and_valid_examples(name: str) -> None:
    cap = REGISTRY.capabilities[name]
    assert cap.description.strip(), f"{name} has no description"
    assert cap.examples, f"{name} has no example"
    for example in cap.examples:
        cap.input.model_validate(example)
