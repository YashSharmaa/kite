"""L7 context graph: decision traces, precedents and outcomes. An adapter that is switched off or whose layer is not
installed is never imported."""

from kite_kernel.switches import discover

from . import adapters, api
from .extract import DecisionExtractor, Extraction
from .memory import DecisionMemory, Precedent, Precedents, Situation
from .model import (
    ERASED,
    WITHHELD,
    DecisionsConfig,
    DecisionTrace,
    Erasure,
    ErasureProof,
    GroundedSpan,
    Outcome,
    Thread,
    Utterance,
)
from .personal import DecisionStore
from .stakes import DecisionStakes  # provides kite_identity.worth.Stakes once every provider is switched on together

discover(adapters)

__all__ = [
    "ERASED",
    "WITHHELD",
    "DecisionExtractor",
    "DecisionMemory",
    "DecisionStakes",
    "DecisionStore",
    "DecisionTrace",
    "DecisionsConfig",
    "Erasure",
    "ErasureProof",
    "Extraction",
    "GroundedSpan",
    "Outcome",
    "Precedent",
    "Precedents",
    "Situation",
    "Thread",
    "Utterance",
    "adapters",
    "api",
]
