"""Organic thread participation, shared shell: the gates every unmentioned burst passes.

Each adapter that follows threads gathers its own inputs (the thread and
channel ids, the burst, the window before it) and hands them here; the
feature read, the hourly ledger, the balance, cap and channel budget gates,
the metered classifier call and the ledger write are the same on every
platform. The decisions themselves are pure (`daimon.core.thread_participation`).

`resolve` is the hot path: every unmentioned message pays for it, so it is one
indexed read. `should_respond` runs once per quiet burst, for followed threads only.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Final, Protocol

import structlog
from anthropic import AsyncAnthropic
from daimon.core.channel_backend import answering_agent, effective_thread_backend
from daimon.core.config import Settings, ThreadParticipationSettings
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, place_feature
from daimon.core.model_hosts import agent_host_rule
from daimon.core.rule_views import is_thread_turn_refused
from daimon.core.scope import DeploymentDefault
from daimon.core.selfhosted_models import SelfhostedSideCalls, open_side_calls
from daimon.core.spend_gate import SpendBlock, SpendRequest, spend_gate_in_new_session
from daimon.core.stores.thread_participation import (
    count_auto_responses_since,
    record_auto_response,
)
from daimon.core.thread_classifier import ClassifierOutcome, classify
from daimon.core.thread_participation import (
    ClassifierMessage,
    ParticipationSnapshot,
    Skip,
    decide_post_classifier,
    decide_pre_classifier,
)
from daimon.core.usage_recording import record_auxiliary_usage
from mux.contracts.ids import Provider
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

RATE_LIMIT_WINDOW = timedelta(hours=1)
# A quiet-timer batch keeps only this many newest messages (the classifier
# window is the same size), and stops restarting its timer once it has waited
# this many quiet periods, so a thread that never goes quiet is still judged on
# a bounded delay with a bounded prompt.
BATCH_MAX_MESSAGES: Final[int] = 10
BATCH_MAX_QUIET_PERIODS: Final[int] = 6


_SKIPS: dict[SpendBlock, str] = {
    "balance_depleted": "over_balance",
    "cap_exceeded": "over_cap",
    "budget_exceeded": "over_channel_budget",
    "allowance_exhausted": "allowance_exhausted",
}


class Classify(Protocol):
    """`daimon.core.thread_classifier.classify`'s signature, so a caller can supply its own."""

    async def __call__(
        self,
        anthropic: AsyncAnthropic,
        *,
        model: str,
        bot_display_name: str,
        recent: list[ClassifierMessage],
        candidates: list[ClassifierMessage],
        openai_project: str | None = None,
        provider: Provider | None = None,
        selfhosted: SelfhostedSideCalls | None = None,
    ) -> ClassifierOutcome: ...


class ParticipationGates:
    """One platform's participation gates over the shared store, billing and classifier."""

    def __init__(
        self,
        *,
        platform: str,
        settings: ThreadParticipationSettings,
        sessionmaker: async_sessionmaker[AsyncSession],
        anthropic: AsyncAnthropic,
        bot_display_name: str,
        markup: Decimal,
        deployment_default: DeploymentDefault | None = None,
        deployment: Settings | None = None,
    ) -> None:
        """`deployment` is the settings the `participation` feature resolves with; None
        reads the registry default for its deployment tier."""
        self._platform = platform
        self._settings = settings
        self._sessionmaker = sessionmaker
        self._anthropic = anthropic
        self._bot_display_name = bot_display_name
        self._markup = markup
        self._deployment_default = deployment_default
        self._deployment = deployment

    async def resolve(
        self, *, tenant_id: uuid.UUID, channel_id: str, thread_id: str
    ) -> ResolvedFeature:
        """The `participation` feature at this thread, in one read; a failed read is Off."""
        place = FeaturePlace.of(tenant_id, self._platform, channel_id, thread_id)
        return await place_feature(self._sessionmaker, self._deployment, place, "participation")

    async def should_respond(
        self,
        *,
        tenant_id: uuid.UUID,
        channel_id: str,
        thread_id: str,
        caller_id: str,
        event_role_ids: tuple[str, ...] | None = None,
        candidates: Sequence[ClassifierMessage],
        recent: Callable[[], Awaitable[list[ClassifierMessage]]],
        resolved: ResolvedFeature,
        classify: Classify = classify,
    ) -> bool:
        """Run the gates and, if they pass, the classifier. Logs every skip with its reason.

        The spend gate (balance, cap, channel budget, allowance) runs before the classifier, on
        `caller_id`, the person the turn would run as, and with a deployment
        default so do the pin and isolation ones: a tenant that could not
        be admitted must not pay for the question of whether to admit it. The
        call that does run is metered to the tenant like any other model spend.
        `recent` is read only once every gate has passed. A self-hosted thread is judged on
        its tenant's harness and never reaches Anthropic; without one it stays mention-only.
        """
        agent = await answering_agent(
            self._sessionmaker,
            tenant_id=tenant_id,
            platform=self._platform,
            channel_id=channel_id,
            thread_id=thread_id,
            default=self._deployment_default or DeploymentDefault(),
            caller_id=caller_id,
            event_role_ids=event_role_ids,
        )
        async with self._sessionmaker() as session:
            backend = await effective_thread_backend(
                session,
                tenant_id=tenant_id,
                platform=self._platform,
                channel_id=channel_id,
                thread_id=thread_id,
                caller_id=caller_id,
                agent_id=agent.agent_id if agent is not None else None,
                daimon_record=agent is not None and agent.daimon_record,
            )
            selfhosted = backend == "selfhosted"
            held = agent is not None and (
                await agent_host_rule(session, tenant_id, agent.agent_id) is not None
            )
            in_window = await count_auto_responses_since(
                session,
                tenant_id=tenant_id,
                platform=self._platform,
                thread_id=thread_id,
                since=datetime.now(UTC) - RATE_LIMIT_WINDOW,
            )
        pre = decide_pre_classifier(
            ParticipationSnapshot(
                on=resolved.on,
                auto_responses_in_window=in_window,
                max_per_window=self._settings.max_per_hour,
            )
        )
        if isinstance(pre, Skip):
            log.info(
                "thread_participation.skipped",
                reason=pre.reason.value,
                thread_id=thread_id,
                tier=resolved.tier,
            )
            return False
        block = await spend_gate_in_new_session(
            self._sessionmaker,
            request=SpendRequest(
                tenant_id=tenant_id,
                platform_user_id=caller_id,
                platform=self._platform,
                channel_id=channel_id,
                # The agent that would answer is not resolved yet, so only an
                # allowance for every agent is read here; admission applies the rest.
                agent_id=None,
            ),
            markup=self._markup,
        )
        if block is not None:
            log.info("thread_participation.skipped", reason=_SKIPS[block], thread_id=thread_id)
            return False
        if self._deployment_default is not None and await is_thread_turn_refused(
            self._sessionmaker,
            None if selfhosted else self._anthropic,
            tenant_id=tenant_id,
            platform=self._platform,
            channel_id=channel_id,
            thread_id=thread_id,
            default=self._deployment_default,
            caller_id=caller_id,
            event_role_ids=event_role_ids,
        ):
            log.info("thread_participation.skipped", reason="agent_refused", thread_id=thread_id)
            return False
        if held and not selfhosted:
            log.info("thread_participation.skipped", reason="hosts", thread_id=thread_id)
            return False
        provider = backend if selfhosted else None
        async with open_side_calls(
            self._sessionmaker,
            tenant_id,
            provider,
            agent_id=agent.agent_id if agent is not None else None,
            settings=self._deployment,
        ) as side_calls:
            if selfhosted and side_calls is None:
                log.info("thread_participation.skipped", reason="selfhosted", thread_id=thread_id)
                return False
            outcome = await classify(
                self._anthropic,
                model=self._settings.classifier_model,
                bot_display_name=self._bot_display_name,
                recent=await recent(),
                candidates=list(candidates),
                openai_project=(
                    self._deployment.channel_openai_project
                    if self._deployment is not None
                    else None
                ),
                provider=provider,
                selfhosted=side_calls,
            )
        if outcome.usage is not None:
            # No agent_id: the answering agent is resolved only at admission, after this call.
            await record_auxiliary_usage(
                purpose="classifier",
                provider=outcome.provider,
                sessionmaker=self._sessionmaker,
                tenant_id=tenant_id,
                platform_user_id=caller_id,
                model_id=outcome.model_id or self._settings.classifier_model,
                input_tokens=outcome.usage.input_tokens,
                output_tokens=outcome.usage.output_tokens,
                cache_read_input_tokens=outcome.usage.cache_read_input_tokens,
                cache_write_input_tokens=outcome.usage.cache_write_input_tokens,
                event_id=outcome.usage.request_id,
                selfhosted=side_calls if outcome.provider == "selfhosted" else None,
                reported_cost_usd=outcome.usage.cost_usd,
                markup=self._markup,
                channel_id=channel_id,
            )
        verdict = outcome.verdict
        post = decide_post_classifier(verdict)
        skipped = isinstance(post, Skip)
        log.info(
            "thread_participation.skipped" if skipped else "thread_participation.triggered",
            reason=post.reason.value if isinstance(post, Skip) else None,
            classifier_reason=verdict.reason,
            thread_id=thread_id,
            tier=resolved.tier,
        )
        return not skipped

    async def record(self, *, tenant_id: uuid.UUID, thread_id: str, message_id: str) -> None:
        """One ledger row per admitted unprompted turn, for the hourly backstop."""
        async with self._sessionmaker() as session, session.begin():
            await record_auto_response(
                session,
                tenant_id=tenant_id,
                platform=self._platform,
                thread_id=thread_id,
                message_id=message_id,
            )
