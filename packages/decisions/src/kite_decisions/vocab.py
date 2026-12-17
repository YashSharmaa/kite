"""The decision vocabulary as knowledge-graph predicates: decisions live in the bi-temporal graph like any fact."""

NS = "kite:decision/"
CONCERNS = NS + "concerns"
AWAITS = NS + "awaits"  # a concern of a decision recorded before it begins, from when it was recorded until it begins
QUESTION = NS + "question"
CHOSEN = NS + "chosen"
STATUS = NS + "status"
CITES = NS + "cites"
EXCEPTS = NS + "excepts"
DECIDED_BY = NS + "decidedBy"
SUPERSEDES = NS + "supersedes"
SUPERSEDED_BY = NS + "supersededBy"  # stated on the older decision, one claim per decision that supersedes it
OUTCOME = NS + "outcome"
DOCUMENT = NS + "document"
ABOUT = NS + "about"  # a person, from the decision's start onwards, so an erasure finds every decision about them
SOURCE = "kite.decisions"


def node(decision_id: str) -> str:
    return f"decision:{decision_id}"
