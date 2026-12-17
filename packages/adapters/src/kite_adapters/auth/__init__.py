"""Sign-in adapters: a development identity here; enterprise sign-in in `oidc` (OpenID Connect for any provider,
Entra ID first, SAML sessions, the emergency account), `saml`, `scim` and the in-memory `directory`. Agent delegation
follows RFC 8693 (`act` names the agent, `sub` the person) and Entra's agent token claims."""

from collections.abc import Mapping

from kite_kernel import Config, KiteConfig, Principal, RequestContext, Unauthenticated, adapter
from kite_kernel.ports import Authenticator


@adapter(Authenticator, "dev", vendor="kite")
class DevAuthenticator:
    """Local development only: identity comes from x-kite-* headers. Refuses to run in prod."""

    def __init__(self, config: Config) -> None:
        kite = config.section(KiteConfig)
        if kite.env == "prod":
            raise Unauthenticated('the dev authenticator is disabled in prod; set [adapters].auth = "oidc"')
        self.tenant = kite.default_tenant

    async def authenticate(self, headers: Mapping[str, str]) -> RequestContext:
        roles = tuple(r for r in headers.get("x-kite-roles", "steward").split(",") if r)
        return RequestContext(
            tenant=headers.get("x-kite-tenant", self.tenant),
            principal=Principal(id=headers.get("x-kite-principal", "dev"), kind="human", roles=roles),
            purpose=headers.get("x-kite-purpose"),
            traceparent=headers.get("traceparent"),
        )
