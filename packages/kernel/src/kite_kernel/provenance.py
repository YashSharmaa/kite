"""Provenance: every fact and every IR artifact can name the exact evidence that produced it."""

from typing import Literal

from pydantic import Field

from .context import RequestContext
from .model import Model
from .temporal import UtcDatetime


class Actor(Model):
    kind: Literal["human", "agent", "system"]
    id: str
    prompt: str | None = None  # "<prompt id>@<version>" when a model produced the artifact
    model: str | None = None
    on_behalf_of: str | None = None  # the person an agent or service acted for (RequestContext.principal.on_behalf_of)

    @classmethod
    def of(cls, ctx: RequestContext) -> Actor:
        """Who acted in a request: a service as the system, with the person an agent or service acted for."""
        p = ctx.principal
        return cls(kind="system" if p.kind == "service" else p.kind, id=p.id, on_behalf_of=p.on_behalf_of)


class SourceRef(Model):
    system: str  # connector or source id, e.g. "slack", "snowflake.query_history"
    uri: str  # exact locator: thread, query id, document clause, commit
    digest: str | None = None  # sha256 of the evidence content
    observed_at: UtcDatetime | None = None
    excerpt: str | None = None


class Provenance(Model):
    method: Literal["authored", "induced", "derived", "imported"]
    by: Actor
    at: UtcDatetime
    sources: tuple[SourceRef, ...] = ()
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
