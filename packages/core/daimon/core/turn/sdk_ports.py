"""The turn ports whose signatures name Anthropic SDK types.

Three ports take an SDK client or return an SDK object: agent and environment
resolution, session creation and the model call. Each method repeats the
signature of the function it stands over, unchanged, so the rules for new
signatures (at most six parameters, no SDK type, typed ids) wait for the change
that retypes them to Daimon types and moves them into `ports.py`. They are kept
apart, with their fakes in `daimon.testing.turn.sdk_fakes`, so that the SDK types
of the turn's seam sit in these two files only.

As in `ports.py`, `TurnDeps` always carries one of each, and each default looks
the old name up in the turn module that calls it, at each call, so a string patch
of that name still intercepts, and the block at the end of the file holds each
looked-up name to its port for the type checker.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from daimon.core.turn.ports import admission_names, late, prepare_names, run_names

if TYPE_CHECKING:
    import asyncio
    import uuid
    from collections.abc import Awaitable, Callable, Collection, Sequence
    from contextlib import AbstractAsyncContextManager
    from datetime import datetime

    import httpx
    from anthropic import AsyncAnthropic
    from anthropic.types.beta import (
        BetaEnvironment,
        BetaManagedAgentsAgent,
        BetaManagedAgentsSession,
        BetaManagedAgentsSystemContentBlockParam,
    )
    from anthropic.types.beta.session_create_params import Resource
    from cryptography.fernet import MultiFernet
    from daimon.core.config import GithubAppSettings, McpSettings
    from daimon.core.context_provider import ContextHook
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.github_app_session import AppSessionAccess
    from daimon.core.ma_resolver import ResolverCache
    from daimon.core.mcp_identity import DmRoutineRelay
    from daimon.core.media.video import MediaBlockParam
    from daimon.core.mux_backend import TurnBackendRequest
    from daimon.core.session_snapshot import MaSkill
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.lifecycle import TurnLifecycle
    from daimon.core.turn.posture import BillingPosture, ExemptReason, ToolConfirmation
    from daimon.core.turn.provider_actions import ProviderActionApproval
    from daimon.core.turn.state import TurnState
    from daimon.core.turn_hold import TurnHold
    from mux.contracts.ids import ResourceRef, Scope
    from mux.contracts.ports import ManagedAgents
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "AgentResolution",
    "ModelCall",
    "SessionCreation",
    "late_agent_resolution",
    "late_model_call",
    "late_session_creation",
]


class AgentResolution(Protocol):
    """`ma_resolver.resolve_agent` and `resolve_environment`, as admission calls them.

    Each returns the provider's id for the agent or environment a Daimon tag names.
    """

    async def resolve_agent(
        self,
        client: AsyncAnthropic,
        *,
        tenant_id: uuid.UUID,
        daimon_tag: str,
        apply_callable: Callable[[], Awaitable[object]],
        cache: ResolverCache,
        cached_id: str | None = ...,
    ) -> str: ...

    async def resolve_environment(
        self,
        client: AsyncAnthropic,
        *,
        tenant_id: uuid.UUID,
        daimon_tag: str,
        apply_callable: Callable[[], Awaitable[object]],
        cache: ResolverCache,
        cached_id: str | None = ...,
    ) -> str: ...


class SessionCreation(Protocol):
    """`sessions.create_session`, as `prepare` calls it for a fresh session."""

    async def __call__(
        self,
        anthropic: AsyncAnthropic,
        *,
        agent: BetaManagedAgentsAgent,
        environment: BetaEnvironment,
        mcp_settings: McpSettings | None = ...,
        account_id: uuid.UUID | None = ...,
        tenant_id: uuid.UUID | None = ...,
        agent_uuid: uuid.UUID | None = ...,
        session_factory: async_sessionmaker[AsyncSession] | None = ...,
        fernet: MultiFernet | None = ...,
        github_fallback_pat: str | None = ...,
        github_app_id: str | None = ...,
        github_app_private_key: str | None = ...,
        agent_github_app: GithubAppSettings | None = ...,
        requester_is_headless: bool = ...,
        hide_personal_for: uuid.UUID | None = ...,
        app_session_unmapped: bool = ...,
        http_client: httpx.AsyncClient | None = ...,
        extra_resources: Sequence[Resource] = ...,
        billing_exempt: ExemptReason | None = ...,
        agent_chat: bool = ...,
        relay_chat_grant: bool = ...,
        memory_read_only: bool = ...,
        personal_memory: bool = ...,
        tool_safety: ToolSafetyPolicy,
        asks_before_publishing: bool = ...,
        legacy_memory_servers: tuple[str, ...] = ...,
        confirmed_tools: frozenset[str] = ...,
        daimon_rule_tools: frozenset[str] = ...,
        toolset: SessionToolset = ...,
        slack_turn_context_id: uuid.UUID | None = ...,
        hold: TurnHold | None = ...,
        memory_hold: TurnHold | None = ...,
        private_dm_id: str | None = ...,
        budget_channel_id: str | None = ...,
        origin_channel_id: str | None = ...,
        origin_thread_id: str | None = ...,
        origin_seal_ids: Collection[str] = ...,
        credential_seal_ids: Collection[str] = ...,
        before_create: Callable[[], Awaitable[None]] | None = ...,
        on_app_access: Callable[[AppSessionAccess], None] | None = ...,
        channel_skills: Sequence[MaSkill] = ...,
        model_override: str | None = ...,
        model_effort: str | None = ...,
        system_override: str | None = ...,
        relay_session_key: uuid.UUID | None = ...,
        relay_routine_id: uuid.UUID | None = ...,
        relay_owner: str | None = ...,
        relay_destination: str | None = ...,
        relay_execution: uuid.UUID | None = ...,
        relay_dm_routine: DmRoutineRelay | None = ...,
        relay_dm_channel: str | None = ...,
        github_mcp_router: bool = ...,
        identity: SessionIdentity = ...,
        workflow_run_id: uuid.UUID | None = ...,
        workflow_step_id: uuid.UUID | None = ...,
    ) -> BetaManagedAgentsSession: ...


class ModelCall(Protocol):
    """`driver.run_turn`, as `run` calls it for an attempt and for its recovery.

    It sends the message, reports the turn to `lifecycle` as it runs, and returns
    the turn's final state.
    """

    async def __call__(
        self,
        *,
        anthropic: AsyncAnthropic,
        session_id: str,
        user_message: str,
        resume_existing: bool = ...,
        lifecycle: TurnLifecycle,
        cancel: asyncio.Event,
        render_interval_s: float = ...,
        interrupt_timeout_s: float = ...,
        stream_read_timeout_s: float | None = ...,
        now: Callable[[], datetime] = ...,
        billing: BillingPosture,
        tool_confirmation: ToolConfirmation = ...,
        image_blocks: Sequence[MediaBlockParam] | None = ...,
        system_blocks: Sequence[BetaManagedAgentsSystemContentBlockParam] = ...,
        context_hook: ContextHook | None = ...,
        deadline: datetime | None = ...,
        before_send: Callable[[], Awaitable[None]] | None = ...,
        send_guard: Callable[[], AbstractAsyncContextManager[None]] | None = ...,
        backend: ManagedAgents | None = ...,
        scope: Scope | None = ...,
        session_ref: ResourceRef | None = ...,
        profile: str | None = ...,
        backend_request: TurnBackendRequest | None = ...,
        provider_actions: ProviderActionApproval | None = ...,
    ) -> TurnState: ...


class _LateAgentResolution:
    """The default `AgentResolution`: admission's two names, looked up at each call."""

    resolve_agent = staticmethod(late(lambda: admission_names().resolve_agent))
    resolve_environment = staticmethod(late(lambda: admission_names().resolve_environment))


def late_agent_resolution() -> AgentResolution:
    """The default `AgentResolution`."""
    return _LateAgentResolution()


def late_session_creation() -> SessionCreation:
    """The default `SessionCreation`: `prepare.create_session`, looked up at each call."""
    return late(lambda: prepare_names().create_session)


def late_model_call() -> ModelCall:
    """The default `ModelCall`: `run.run_turn`, looked up at each call."""
    return late(lambda: run_names().run_turn)


if TYPE_CHECKING:
    # The names the defaults look up, held to their ports by the type checker.
    from daimon.core.turn import admission as _admission
    from daimon.core.turn import prepare as _prepare
    from daimon.core.turn import run as _run

    class _AdmissionAgentResolution:
        resolve_agent = staticmethod(_admission.resolve_agent)
        resolve_environment = staticmethod(_admission.resolve_environment)

    _AGENT_RESOLUTION: AgentResolution = _AdmissionAgentResolution()
    _SESSION_CREATION: SessionCreation = _prepare.create_session
    _MODEL_CALL: ModelCall = _run.run_turn
