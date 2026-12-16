"""The judge's model client: one side call per request, through the same drivers the
install's other side calls use."""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Final, cast

from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import anthropic_configured, require_anthropic_allowed
from daimon.core.evals.format import ModelChoice
from daimon.core.evals.scoring.judges import Completion, JudgeClient
from daimon.core.mux_backend import resource_scope
from daimon.core.turn.runtimes import provider_completions
from daimon.core.usage_recording import record_auxiliary_usage
from mux.contracts.completions import CompletionEffort, Completions
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import PROVIDERS, Provider
from mux.drivers.anthropic import AnthropicCompletions
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_EFFORT: Final[dict[str, CompletionEffort]] = {
    "low": "low", "medium": "medium", "high": "high", "xhigh": "high", "max": "high",
}  # fmt: skip


class JudgeUnavailable(Exception):
    """No provider with a key can serve this judge model."""


class MuxJudgeClient:
    def __init__(self, anthropic: AsyncAnthropic | None) -> None:
        self._anthropic = anthropic

    def _driver(self, model: ModelChoice) -> Completions:
        backend = model.backend or DEFAULT_BACKEND
        if backend == DEFAULT_BACKEND:
            if self._anthropic is None or not anthropic_configured(self._anthropic):
                raise JudgeUnavailable(f"No Anthropic key for judge model {model.model}.")
            require_anthropic_allowed()
            return AnthropicCompletions(self._anthropic)
        factory = next((provider_completions(p) for p in PROVIDERS if p == backend), None)
        if factory is None:
            raise JudgeUnavailable(f"No {backend} key for judge model {model.model}.")
        return factory(None)

    async def complete(
        self, model: ModelChoice, system: str, prompt: str, max_tokens: int, *, tenant_id: str
    ) -> Completion:
        driver = self._driver(model)
        scope = resource_scope(tenant_id=tenant_id, authorization_id="evals-judge")
        effort = None if model.effort is None else _EFFORT.get(model.effort)
        done = await driver.complete(scope, model.model, system, prompt, max_tokens, effort)
        usage = done.usage
        return Completion(
            text=done.text, input_tokens=usage.input_tokens, output_tokens=usage.output_tokens,
            cache_read_tokens=usage.cache_read_input_tokens, refused=done.refused,
        )  # fmt: skip


class MeteredJudgeClient:
    """Records each judge call to the workspace, under the person who started judging, at the
    deployment's markup. `user_id` None is the operator path, which bills no person."""

    def __init__(
        self,
        inner: JudgeClient,
        sessions: async_sessionmaker[AsyncSession],
        *,
        tenant_id: uuid.UUID,
        user_id: str | None,
        markup: Decimal,
    ) -> None:
        self._inner = inner
        self._sessions = sessions
        self._tenant_id = tenant_id
        self._user_id = user_id
        self._markup = markup

    async def complete(
        self, model: ModelChoice, system: str, prompt: str, max_tokens: int, *, tenant_id: str
    ) -> Completion:
        done = await self._inner.complete(model, system, prompt, max_tokens, tenant_id=tenant_id)
        backend = model.backend or DEFAULT_BACKEND
        await record_auxiliary_usage(
            purpose="eval_judge",
            provider=cast(Provider, backend),  # the inner client served it, so it is a provider
            sessionmaker=self._sessions,
            tenant_id=self._tenant_id,
            platform_user_id=self._user_id,
            model_id=model.model,
            input_tokens=done.input_tokens,
            output_tokens=done.output_tokens,
            cache_read_input_tokens=done.cache_read_tokens,
            markup=self._markup,
        )
        return done
