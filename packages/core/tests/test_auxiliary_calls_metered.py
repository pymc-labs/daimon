"""Side calls (titles, participation verdicts) run on any provider and are always metered."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest
from anthropic import AsyncAnthropic
from daimon.core import auxiliary_calls, auxiliary_models, pricing
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.auxiliary_calls import AuxiliaryUnavailable
from daimon.core.auxiliary_models import AUXILIARY_MODELS
from daimon.core.pricing import MODEL_PRICING, ModelRates, side_call_rates
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.thread_classifier import classify
from daimon.core.thread_naming import THREAD_NAMING_MODEL, suggest_thread_name
from daimon.core.thread_participation import SILENCE_ON_ERROR
from daimon.core.turn.runtimes import provider_completions
from mux.contracts.completions import CompletionResult, CompletionUsage
from mux.contracts.ids import Provider, Scope
from mux.errors import ProviderError
from structlog.testing import capture_logs

KEYLESS = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
KEYED = AsyncAnthropic(api_key="test-key")


class _Fake:
    def __init__(self, text: str = "Weekly report", error: ProviderError | None = None) -> None:
        self.text, self.error = text, error
        self.models: list[str] = []

    async def complete(
        self,
        scope: Scope,
        model: str,
        system: str,
        prompt: str,
        max_tokens: int,
        effort: str | None = None,
    ) -> CompletionResult:
        self.models.append(model)
        if self.error is not None:
            raise self.error
        return CompletionResult(
            text=self.text, usage=CompletionUsage(input_tokens=11, output_tokens=4)
        )


@pytest.fixture
def registered(monkeypatch: pytest.MonkeyPatch) -> dict[Provider, _Fake]:
    fakes: dict[Provider, _Fake] = {"openai": _Fake(), "gemini": _Fake()}
    monkeypatch.setattr(
        auxiliary_calls,
        "_completions",
        lambda provider: (lambda _project: fakes[provider]) if provider in fakes else None,
    )
    return fakes


def test_every_auxiliary_model_is_priced() -> None:
    """Each side-call model has a rate, and only Anthropic's comes from the tool table."""
    for provider, model in AUXILIARY_MODELS.items():
        rates = side_call_rates(model)
        assert rates.input > 0 and rates.output > 0, f"{provider} side-call model is unpriced"
        in_table = model in MODEL_PRICING
        assert in_table == (provider == "anthropic"), f"{model} is priced from a sourced row"


def test_anthropic_keeps_the_model_titles_always_ran_on() -> None:
    assert THREAD_NAMING_MODEL == "claude-haiku-5-5", "production side calls are unchanged"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_naming_works_without_an_anthropic_key(
    registered: dict[Provider, _Fake], provider: Provider
) -> None:
    suggestion = await suggest_thread_name(
        KEYLESS, message_text="plan the weekly report", max_input_chars=2000, provider=provider
    )
    assert suggestion.name == "Weekly report", "the title comes from the provider's driver"
    assert (suggestion.provider, suggestion.model_id) == (provider, AUXILIARY_MODELS[provider]), (
        "the call is metered against the model it ran on"
    )
    assert registered[provider].models == [AUXILIARY_MODELS[provider]], "that driver was called"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_classifier_fails_closed_on_a_driver_error_without_a_key(
    registered: dict[Provider, _Fake], provider: Provider
) -> None:
    registered[provider].error = ProviderError("overloaded", retryable=True)
    outcome = await classify(
        KEYLESS,
        model="claude-haiku-5-5",
        bot_display_name="Bot",
        recent=[],
        candidates=[],
        provider=provider,
    )
    assert outcome.verdict == SILENCE_ON_ERROR, "an outage means silence"
    assert outcome.usage is None, "a failed call has nothing to meter"


async def test_naming_without_an_admitted_provider_uses_the_first_keyed(
    registered: dict[Provider, _Fake],
) -> None:
    """Callers that run before admission get the key registry's first provider."""
    suggestion = await suggest_thread_name(
        KEYLESS, message_text="plan the weekly report", max_input_chars=2000
    )
    first = next(iter(DEFAULT_KEY_ENV))
    assert suggestion.provider == first, f"expected {first}, got {suggestion.provider}"


_RESPONSE = {
    "id": "resp_1",
    "object": "response",
    "created_at": 1,
    "status": "completed",
    "model": AUXILIARY_MODELS["openai"],
    "parallel_tool_calls": True,
    "tool_choice": "auto",
    "tools": [],
    "output": [
        {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": "Weekly report", "annotations": []}],
        }
    ],
    "usage": {
        "input_tokens": 20,
        "output_tokens": 4,
        "total_tokens": 24,
        "input_tokens_details": {"cached_tokens": 0},
        "output_tokens_details": {"reasoning_tokens": 0},
    },
}


@pytest.mark.parametrize("named", [None, "proj_new"], ids=["unset", "named"])
async def test_an_openai_side_call_names_the_deployments_project(
    monkeypatch: pytest.MonkeyPatch, named: str | None
) -> None:
    """A side call on the deployment key names its project like every other call, so a
    key from another project is refused; unset, it names none, as before."""
    import httpx

    from .turn.test_openai_runtime_transport import clients_for

    seen: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=_RESPONSE)

    clients_for(monkeypatch, answer)
    monkeypatch.setenv(DEFAULT_KEY_ENV["openai"], "offline")
    suggestion = await suggest_thread_name(
        KEYLESS,
        message_text="plan the weekly report",
        max_input_chars=2000,
        provider="openai",
        openai_project=named,
    )
    assert suggestion.provider == "openai", "the side call ran on OpenAI's real driver"
    assert [request.headers.get("OpenAI-Project") for request in seen] == [named], (
        "the call names the deployment's project only when one is set"
    )


@pytest.mark.parametrize("provider", ["openai", "gemini"])
def test_side_calls_are_reachable_only_with_a_key(
    monkeypatch: pytest.MonkeyPatch, provider: Provider
) -> None:
    """Each provider's completions are reachable while its deployment key is set."""
    for keyed in (False, True):
        if keyed:
            monkeypatch.setenv(DEFAULT_KEY_ENV[provider], "test-key")
        else:
            monkeypatch.delenv(DEFAULT_KEY_ENV[provider], raising=False)
        reachable = provider_completions(provider) is not None
        assert reachable == keyed, f"{provider} side calls reachable={reachable}, key={keyed}"


async def test_classifier_fails_closed_when_no_provider_is_reachable() -> None:
    outcome = await classify(
        KEYLESS, model="m", bot_display_name="Bot", recent=[], candidates=[], provider="openai"
    )
    assert outcome.verdict == SILENCE_ON_ERROR, "no driver registered means silence"


def test_no_core_module_calls_a_provider_completion_directly() -> None:
    root = Path(__file__).resolve().parents[1] / "daimon"
    offenders = [
        f"{path.name}:{node.lineno}"
        for path in root.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Attribute)
        and node.attr in {"generate_content"}
        or isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "create"
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "messages"
    ]
    assert not offenders, f"side calls go through the completions port: {offenders}"


def _unpriced(unpriced: str) -> object:
    def rates(model: str, prompt_tokens: int = 0) -> ModelRates:
        if model == unpriced:
            raise KeyError(model)
        return side_call_rates(model, prompt_tokens)

    return rates


async def test_naming_skips_a_provider_whose_side_call_price_expired(
    registered: dict[Provider, _Fake], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(auxiliary_models, "side_call_rates", _unpriced(AUXILIARY_MODELS["openai"]))
    suggestion = await suggest_thread_name(
        KEYLESS, message_text="plan the weekly report", max_input_chars=2000, provider="openai"
    )
    assert suggestion.provider == "gemini", "an unpriced side call falls back to a priced one"
    assert registered["openai"].models == [], "the unpriced model is never called"
    del registered["gemini"]
    with pytest.raises(AuxiliaryUnavailable):
        await suggest_thread_name(
            KEYLESS, message_text="plan the weekly report", max_input_chars=2000, provider="openai"
        )


def test_an_expired_side_call_price_warns_at_import(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pricing, "side_call_rates", _unpriced(AUXILIARY_MODELS["gemini"]))
    try:
        with capture_logs() as logs:
            importlib.reload(auxiliary_models)
    finally:
        monkeypatch.undo()
        importlib.reload(auxiliary_models)
    assert [entry["model"] for entry in logs if entry["event"] == "auxiliary_model.unpriced"] == [
        AUXILIARY_MODELS["gemini"]
    ], "the process starts and names the unpriced model"


def test_side_call_over_the_priced_limit_keeps_long_context_rates() -> None:
    astra = side_call_rates("gpt-6-astra", 300_000)
    assert (astra.input, astra.output) == (20.0, 75.0), "sourced multipliers apply"
    luna = side_call_rates("gpt-6-luna", 300_000)
    assert (luna.input, luna.output) == (0.2, 0.75), "Luna's sourced multipliers apply"
