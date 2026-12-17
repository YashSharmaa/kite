"""One real call through the shipped OpenAI route, run only on request (KITE_LIVE_OPENAI=1): cheapest model, tiny
token cap, structured output. The key comes from the environment and is never printed."""

import os

import pytest
from kite_kernel import Model, RequestContext
from kite_kernel.ports import ChatMessage

pytestmark = pytest.mark.skipif(
    os.environ.get("KITE_LIVE_OPENAI") != "1", reason="live model call: set KITE_LIVE_OPENAI=1"
)


class Capital(Model):
    city: str


async def test_the_openai_switch_serves_a_real_structured_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    from kite_kernel.ports import LLM
    from kite_runtime import bootstrap

    monkeypatch.setenv("KITE__LLM__PROVIDERS__OPENAI__ENABLED", "true")
    router = bootstrap(telemetry=False).resolve(LLM)  # exactly as the served platform wires it
    out = await router.complete(
        [ChatMessage(role="user", content="Capital of France? One word.")],
        RequestContext.system("demo", "live"),
        model="fast",
        output=Capital,
        max_tokens=400,
        options={"effort": "low"},
    )
    assert out.parsed is not None and out.parsed.city.lower() == "paris"
    assert out.provider == "openai" and out.model.startswith("gpt-5.4-nano") and 0 < out.usage.output_tokens <= 400
