"""SAML 2.0 sign-in for identity providers that need it: `<PATH>/<provider>/metadata` (Kite's service provider
metadata), `<PATH>/<provider>/login` (to the provider) and `<PATH>/<provider>/acs` (where the provider posts its
signed assertion). A valid assertion becomes a short-lived signed session cookie that the Authenticator reads; the
application proves its callers itself, so it is mounted outside sign-in."""

from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any, Protocol

from kite_kernel import port

PATH = "/saml"


@port("SAML 2.0 service provider: metadata, login and assertion consumer, as one ASGI application.", key="saml")
class SamlSignIn(Protocol):
    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None: ...
