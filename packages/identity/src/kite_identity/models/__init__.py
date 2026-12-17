"""Match models to start with. An active MatchModel for the same entity type in the IR store takes their place."""

from functools import cache
from pathlib import Path

import yaml
from kite_kernel import Resource

from kite_identity.model import MatchModel


def starter(entity_type: str) -> MatchModel | None:
    """Found by the last part of the class URI: `https://example.com/onto#Person` uses the model for `Person`."""
    name = entity_type.replace("#", "/").rsplit("/", 1)[-1]
    model = _starters().get(name.lower())
    return model and model.model_copy(update={"entity_type": entity_type})


@cache
def _starters() -> dict[str, MatchModel]:
    documents = [yaml.safe_load(path.read_text()) for path in Path(__file__).parent.glob("*.yaml")]
    return {model.entity_type.lower(): model for model in (Resource.parse(document).spec for document in documents)}
