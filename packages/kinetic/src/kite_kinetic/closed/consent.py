from kite_kernel import RequestContext, adapter, component

from kite_kinetic.model import Contact, Ruling
from kite_kinetic.ports import ConsentCheck


@component(provides=(ConsentCheck,))
@adapter(ConsentCheck, "closed", vendor="kite")
class NoConsent:
    """Refuses every action that uses the data of people."""

    async def ask(self, contact: Contact, ctx: RequestContext) -> Ruling:
        return Ruling(allowed=False, reasons=("nothing is connected that knows their consent",))
