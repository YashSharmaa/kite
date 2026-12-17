from datetime import date
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, create_model

from .model import Parameter


def _whole(value: Any) -> Any:
    """Expressions count in 64 bits. A longer number would be written rounded."""
    if type(value) is int and not -(2**63) <= value < 2**63:
        raise ValueError("this is too large to be exact")
    return value


def _exact(value: Any) -> Any:
    if type(value) is int and int(float(_whole(value))) != value:
        raise ValueError("this has more digits than can be exact")
    return value


_TYPES: dict[str, type] = {
    "string": str,
    "integer": int,
    "number": float,
    "boolean": bool,
    "date": date,
    "entity": str,
}
_HELD = {"integer": BeforeValidator(_whole), "number": BeforeValidator(_exact)}


def parameters_model(name: str, parameters: dict[str, Parameter]) -> type[BaseModel]:
    """Validates the parameters of one action type, and describes them as JSON Schema."""
    fields: dict[str, Any] = {}
    for key, parameter in parameters.items():
        kind: Any = Literal.__getitem__(parameter.one_of) if parameter.one_of else _TYPES[parameter.type]
        limits: dict[str, Any] = {"ge": parameter.minimum, "le": parameter.maximum, "pattern": parameter.pattern}
        about = Field(description=parameter.description, **{k: v for k, v in limits.items() if v is not None})
        checked: Any = Annotated[kind, about]
        if held := _HELD.get(parameter.type):
            checked = Annotated[checked, held]
        fields[key] = (checked, ...) if parameter.required else (checked | None, None)
    config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    return create_model(name, __config__=config, **fields)
