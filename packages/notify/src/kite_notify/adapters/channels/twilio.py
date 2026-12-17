from typing import Literal
from urllib.parse import quote

from kite_kernel import Model, RequestContext, adapter

from kite_notify.adapters.web import Service
from kite_notify.ports import Channel, Mail, Sent, Verified

_STATUS: dict[str, Literal["accepted", "delivered", "failed"]] = {
    "delivered": "delivered",
    "read": "delivered",
    "failed": "failed",
    "undelivered": "failed",
    "canceled": "failed",
}


class TwilioOptions(Model):
    account: str
    messaging_service: str
    base_url: str = "https://api.twilio.com"


@adapter(Channel, "twilio", vendor="Twilio")
class Twilio(Service):
    """Text messages. The API takes no key of ours; a message is found again by its recipient and its text, which holds
    a link made for this letter alone."""

    verified: Verified = "syntax"
    repeats: Literal["safe", "findable", "unsafe"] = "findable"

    def _how(self) -> tuple[str, dict[str, tuple[str, str]]]:
        options = self.settings(TwilioOptions)
        account = quote(options.account, safe="")
        sign_in = (
            (self.secret("key"), self.secret("key_secret")) if self.has("key") else (account, self.secret("token"))
        )
        return f"{options.base_url}/2010-04-01/Accounts/{account}/Messages", {"auth": sign_in}

    async def send(self, mail: Mail, ctx: RequestContext) -> Sent:
        url, how = self._how()
        service = self.settings(TwilioOptions).messaging_service
        form = {"To": mail.to, "MessagingServiceSid": service, "Body": mail.short}
        said = await self.answer("POST", f"{url}.json", "a text message", data=form, **how)
        return Sent(ref=said.get("sid"))

    async def find(self, mail: Mail, ctx: RequestContext) -> Sent | None:
        url, how = self._how()
        said = await self.answer("GET", f"{url}.json", "the list of messages", params={"To": mail.to}, **how)
        same = [m for m in said.get("messages", ()) if mail.trace in m.get("body", "")]
        return Sent(ref=same[0]["sid"]) if same else None

    async def status(self, ref: str, ctx: RequestContext) -> Sent:
        url, how = self._how()
        said = await self.answer("GET", f"{url}/{quote(ref, safe='')}.json", "the status of a message", **how)
        return Sent(ref=ref, status=_STATUS.get(said.get("status", ""), "accepted"))
