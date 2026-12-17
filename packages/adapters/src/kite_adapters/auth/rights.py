"""What sign-in holds in caches ends when governance says that the directory changed on any copy, where governance is
installed; without it each cache keeps what it read for its own time. Facts and consent change nothing sign-in holds."""

from typing import TYPE_CHECKING

from kite_kernel import Container, NotFound, RequestContext

if TYPE_CHECKING:
    from kite_governance.ports import RightsChanges


class Rights:
    def __init__(self, container: Container) -> None:
        self._container = container
        self._port: RightsChanges | None = None
        self._looked = False

    def generation(self) -> int:
        """Of every tenant: a token or a member's groups are cached before the tenant they land in is known."""
        return port.generation(of="directory") if (port := self._found()) else 0

    async def changed(self, ctx: RequestContext, why: str) -> None:
        if port := self._found():
            await port.changed(ctx, why)

    def _found(self) -> RightsChanges | None:
        if not self._looked:
            self._looked = True
            try:
                from kite_governance.ports import RightsChanges
            except ModuleNotFoundError as e:
                if not (e.name or "").startswith("kite_governance"):
                    raise
                return None
            try:
                self._port = self._container.resolve(RightsChanges)
            except NotFound:
                return None
        return self._port
