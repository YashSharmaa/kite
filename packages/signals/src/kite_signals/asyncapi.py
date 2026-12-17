from collections.abc import Sequence
from typing import Any

from kite_kernel import CloudEvent, Resource

from .model import Halted, Raised, Signal, SignalDefinition, SignalsConfig
from .program import signal_name
from .state import CLEARED, FIRED, HALTED


def to_asyncapi(resources: Sequence[Resource[SignalDefinition]], config: SignalsConfig | None = None) -> dict[str, Any]:
    """An AsyncAPI 3.1 document of the events that these signals publish."""
    topic = (config or SignalsConfig()).topic
    data = {FIRED: Raised, CLEARED: Signal, HALTED: Halted}
    envelope = CloudEvent.model_json_schema(ref_template="#/components/schemas/{model}")
    messages, schemas = {}, {}
    for kind, model in data.items():
        schema = model.model_json_schema(mode="serialization", ref_template="#/components/schemas/{model}")
        schemas |= schema.pop("$defs", {}) | {model.__name__: schema}
        name = kind.rpartition(".")[2]
        told = {"type": {"const": kind}, "data": {"$ref": f"#/components/schemas/{model.__name__}"}}
        payload = envelope | {"properties": envelope["properties"] | told}
        messages[name] = {"name": kind, "contentType": "application/cloudevents+json", "payload": payload}
    return {
        "asyncapi": "3.1.0",
        "info": {"title": "Kite signals", "version": "1.0.0"},
        "channels": {"signals": {"address": topic, "messages": messages}},
        "operations": {
            signal_name(r): {
                "action": "send",
                "channel": {"$ref": "#/channels/signals"},
                "title": r.metadata.title or r.metadata.name,
                **({"description": r.metadata.description} if r.metadata.description else {}),
            }
            for r in resources
        },
        "components": {"schemas": schemas},
    }
