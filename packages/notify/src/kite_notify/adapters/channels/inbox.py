from kite_kernel import RequestContext, adapter

from kite_notify.adapters.web import Service
from kite_notify.ports import Channel, Mail, Sent, Verified


@adapter(Channel, "inbox")
class Inbox(Service):
    """Inside Kite. The letter itself is what people open there, so it has arrived as soon as it is kept."""

    verified: Verified = "live"
    repeats = "safe"

    async def send(self, mail: Mail, ctx: RequestContext) -> Sent:
        return Sent(status="delivered")

    async def find(self, mail: Mail, ctx: RequestContext) -> Sent | None:
        return Sent(status="delivered")

    async def status(self, ref: str, ctx: RequestContext) -> Sent:
        return Sent(ref=ref, status="delivered")
