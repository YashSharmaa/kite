from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, Literal, Protocol, Self

from pydantic import BaseModel, model_validator

from kite_kernel.context import RequestContext
from kite_kernel.data import ArrowStream
from kite_kernel.model import Model
from kite_kernel.registry import port


class ToolCall(Model):
    id: str
    name: str
    input: Mapping[str, Any]


class ChatMessage(Model):
    """One turn. An assistant turn carries the tool calls it made; a tool turn answers one of them by id."""

    role: Literal["system", "user", "assistant", "tool"]
    content: str
    name: str | None = None
    tool_call_id: str | None = None
    tool_calls: tuple[ToolCall, ...] = ()

    @model_validator(mode="after")
    def _turn(self) -> Self:
        if self.tool_calls and self.role != "assistant":
            raise ValueError("only an assistant turn makes tool calls")
        if (self.role == "tool") != (self.tool_call_id is not None):
            raise ValueError("a tool turn, and only a tool turn, answers a tool_call_id")
        return self


class ToolSpec(Model):
    name: str
    description: str
    input_schema: Mapping[str, Any]


class Usage(Model):
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0


class Completion[T: BaseModel](Model):
    text: str = ""
    parsed: T | None = None  # set when an output model was requested
    tool_calls: tuple[ToolCall, ...] = ()
    model: str
    provider: str | None = None  # the configured provider that served it, for provenance of what was sent where
    stop_reason: str | None = None
    usage: Usage = Usage()


@port(
    "Chat model. `model` is a config alias (reasoning, fast, deep...), never a vendor id; `options` are\n"
    "provider-neutral knobs (effort, temperature, top_p, seed, stop) merged over the alias params; an unknown or\n"
    "unsupported knob is refused, never dropped; structured output is native.",
    key="llm",
)
class LLM(Protocol):
    provider: str

    async def complete[T: BaseModel](
        self,
        messages: Sequence[ChatMessage],
        ctx: RequestContext,
        *,
        model: str | None = None,
        output: type[T] | None = None,
        tools: Sequence[ToolSpec] = (),
        max_tokens: int | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> Completion[T]: ...

    def stream(
        self,
        messages: Sequence[ChatMessage],
        ctx: RequestContext,
        *,
        model: str | None = None,
        max_tokens: int | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[str]: ...


@port("Text embeddings as one FixedSizeList<float32, dim> Arrow column.", key="embedder")
class Embedder(Protocol):
    model: str
    dim: int

    async def embed(self, texts: Sequence[str], ctx: RequestContext) -> ArrowStream: ...
