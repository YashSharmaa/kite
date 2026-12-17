import asyncio
from typing import Literal

import apprise
from kite_kernel import ConfigError, Model, RequestContext, Unavailable, adapter

from kite_notify.adapters.web import Service
from kite_notify.ports import Channel, Mail, Sent, Verified


class AppriseOptions(Model):
    placeholder: str = "{to}"  # where the address goes in the secret `url`


@adapter(Channel, "apprise", vendor="Apprise")
class Apprise(Service):
    """The long tail of services, each named by an Apprise URL that holds its secrets. It says only whether the service
    took the message, so one whose fate is unknown is not sent again."""

    verified: Verified = "emulator"
    repeats: Literal["safe", "findable", "unsafe"] = "unsafe"

    async def send(self, mail: Mail, ctx: RequestContext) -> Sent:
        place = self.settings(AppriseOptions).placeholder
        target = apprise.Apprise()
        if not target.add(self.secret("url").replace(place, apprise.NotifyBase.quote(mail.to, safe=""))):
            raise ConfigError(f"{self.name}: this is not a URL of a service that Apprise knows")
        form = apprise.NotifyFormat.TEXT
        if not await asyncio.to_thread(lambda: target.notify(mail.text, title=mail.subject, body_format=form)):
            raise Unavailable(f"{self.name} did not take the message", outcome="unknown")
        return Sent()

    async def find(self, mail: Mail, ctx: RequestContext) -> Sent | None:
        return None

    async def status(self, ref: str, ctx: RequestContext) -> Sent:
        return Sent(ref=ref, status="unknown")
