"""SCIM 2.0 provisioning (RFC 7643, RFC 7644): the customer's identity provider creates, updates and removes Kite's
people and groups. It proves its callers itself (one bearer token per tenant, from a secret reference), so it is
mounted outside sign-in, under PATH."""

from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any, Protocol

from kite_kernel import port

PATH = "/scim"  # the protocol's own /v2 follows


@port("SCIM 2.0 provisioning of the Directory, as one ASGI application that authenticates its callers.", key="scim")
class Provisioning(Protocol):
    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None: ...
