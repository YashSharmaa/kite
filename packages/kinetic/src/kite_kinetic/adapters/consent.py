from kite_kernel import RequestContext, adapter, component
from kite_privacy import Ask, PrivacyDecision

from kite_kinetic.model import Contact, Ruling
from kite_kinetic.ports import ConsentCheck


@component(uses=(PrivacyDecision,), provides=(ConsentCheck,))
@adapter(ConsentCheck, "privacy", vendor="kite")
class PrivacyCheck:
    """Asks the privacy layer. Only a plain yes will do: an action cannot mask what it does."""

    def __init__(self, decisions: PrivacyDecision) -> None:
        self._decisions = decisions

    async def ask(self, contact: Contact, ctx: RequestContext) -> Ruling:
        given = contact.model_dump(exclude_none=True)
        decided = await self._decisions.decide(Ask.model_validate(given), ctx)
        return Ruling(allowed=decided.outcome == "allow", reasons=(decided.ruling.reason,), rule=decided.ruling.rule)
