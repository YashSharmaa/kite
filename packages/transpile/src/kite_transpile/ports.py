"""One port per interchange format. A format exports IR resources to files and imports files back to resources;
for everything the format can express, and everything that travels beside it, import(export(x)) == x."""

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from kite_kernel import Model, RequestContext, Resource, port


class Bundle(Model):
    """Files of one format: relative path -> text. What a customer commits, uploads or hands to a vendor tool."""

    format: str
    files: Mapping[str, str]
    lossy: tuple[str, ...] = ()  # what the target cannot say, one line per resource and aspect: lost there
    beside: tuple[str, ...] = ()  # what travels along for Kite alone: other tools do not see it, the way back has it


@port("Exports IR to, and imports IR from, one interchange format.", multi=True)
class Transpiler(Protocol):
    name: str  # "ossie", "owl", "shacl", "skos", "dbt-metricflow", "snowflake-semantic-view", ...
    kinds: tuple[str, ...]  # IR kinds it reads and writes

    def export(self, resources: Sequence[Resource[Any]], ctx: RequestContext) -> Bundle: ...
    def import_(self, bundle: Bundle, ctx: RequestContext) -> list[Resource[Any]]: ...
