"""Small side calls on whichever provider the install can reach.

Anthropic whenever a key exists, so production behaves as before. Otherwise the
admitted provider, through a registered completions driver. A self-hosted thread's
call runs on its tenant's own harness, never on Anthropic.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import anthropic_configured, require_anthropic_allowed
from daimon.core.auxiliary_models import AUXILIARY_MODELS, side_call_priced
from daimon.core.errors import DaimonError
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from mux.contracts.completions import CompletionEffort, Completions, CompletionUsage
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.errors import UnsupportedCapability
from mux.contracts.ids import Provider, Scope
from mux.drivers.anthropic import AnthropicCompletions
from mux.profiles import PERSISTENT_WORKSPACE

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import SelfhostedSideCalls

type AuxiliaryPurpose = Literal[
    "thread_naming",
    "classifier",
    "owner_notice",
    "github_answer",
    "github_review",
    "eval_simulator",
    "eval_judge",
    "eval_cli",
]
#: Builds a provider's side-call driver on its deployment key. The argument is the
#: project the deployment names for that key (`DAIMON_CHANNEL_OPENAI_PROJECT`), or
#: None for the key's own default.
type CompletionsFactory = Callable[[str | None], Completions]


class AuxiliaryUnavailable(DaimonError):
    """No provider can serve a side call on this install."""


def _completions(provider: Provider) -> CompletionsFactory | None:
    from daimon.core.turn.runtimes import provider_completions

    return provider_completions(provider)


@dataclass(frozen=True)
class AuxiliaryCompletion:
    text: str
    usage: CompletionUsage
    refused: bool
    provider: Provider
    model_id: str
    """What the call ran on, for metering."""


def auxiliary_provider(anthropic: AsyncAnthropic, admitted: Provider | None) -> Provider:
    """Anthropic when keyed, else the admitted provider, else the first reachable one.

    "First" follows the deployment key registry, the order keyless records default to.
    A provider whose side-call model has no price today is skipped.
    """
    if anthropic_configured(anthropic):
        return DEFAULT_BACKEND
    for provider in (admitted, *DEFAULT_KEY_ENV):
        if provider is not None and _completions(provider) and side_call_priced(provider):
            return provider
    raise AuxiliaryUnavailable("No provider is available for this call.")


async def auxiliary_complete(
    anthropic: AsyncAnthropic,
    *,
    provider: Provider | None,
    purpose: AuxiliaryPurpose,
    system: str,
    prompt: str,
    max_tokens: int,
    effort: CompletionEffort | None = None,
    anthropic_model: str | None = None,
    openai_project: str | None = None,
    selfhosted: SelfhostedSideCalls | None = None,
) -> AuxiliaryCompletion:
    """One side call. Metering is the caller's (`usage_recording.record_auxiliary_usage`).

    `openai_project` is the deployment's (`TurnDeps.openai_project`): an OpenAI side
    call names it, as every other call on that key does. A `selfhosted` provider runs on
    `selfhosted` (`selfhosted_models.open_side_calls`) or not at all; it sends no effort
    (per-model effort is the turn's), and an answer with no text counts as refused.
    """
    scope = Scope.legacy_host_authorized(call_site=f"auxiliary_calls:{purpose}")
    if provider == "selfhosted":
        if selfhosted is None:
            raise AuxiliaryUnavailable("This self-hosted agent has no side-call model.")
        model = selfhosted.price.model
        try:
            done = await selfhosted.completions.complete(scope, model, system, prompt, max_tokens)
        except UnsupportedCapability:
            raise AuxiliaryUnavailable("This harness serves no side calls.") from None
        refused = done.refused or not done.text.strip()
        return AuxiliaryCompletion(done.text, done.usage, refused, provider, model)
    require_anthropic_allowed()
    chosen = auxiliary_provider(anthropic, provider)
    model = (anthropic_model if chosen == DEFAULT_BACKEND else None) or AUXILIARY_MODELS[chosen]
    factory = _completions(chosen) if chosen != DEFAULT_BACKEND else None
    project = openai_project if chosen == PERSISTENT_WORKSPACE.provider else None
    driver = factory(project) if factory is not None else AnthropicCompletions(anthropic)
    result = await driver.complete(scope, model, system, prompt, max_tokens, effort)
    return AuxiliaryCompletion(result.text, result.usage, result.refused, chosen, model)
