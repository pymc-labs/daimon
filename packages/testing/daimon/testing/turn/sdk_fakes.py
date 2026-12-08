"""Fakes for the turn ports whose signatures name Anthropic SDK types.

Each fake repeats the signature of the port it stands for (`daimon.core.turn.sdk_ports`)
exactly, so a test passes it where the turn calls the port: agent and environment
resolution, session creation (55 parameters) and the model call (24). A wide
signature is not cut down to a request object here: it changes when the port is
retyped to Daimon types.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Collection, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import UTC, datetime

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
from daimon.core.features.model_input import DEFAULT_TOOLSET, SessionToolset
from daimon.core.features.session_identity import DEFAULT_IDENTITY, SessionIdentity
from daimon.core.github_app_session import AppSessionAccess
from daimon.core.ma_resolver import ResolverCache
from daimon.core.mcp_identity import DmRoutineRelay
from daimon.core.media.video import MediaBlockParam
from daimon.core.mux_backend import TurnBackendRequest
from daimon.core.session_snapshot import MaSkill
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.posture import BillingPosture, ExemptReason, RequireApproval, ToolConfirmation
from daimon.core.turn.provider_actions import ProviderActionApproval
from daimon.core.turn.sdk_ports import AgentResolution, ModelCall, SessionCreation
from daimon.core.turn.state import TurnState
from daimon.core.turn_hold import TurnHold
from daimon.testing.turn.fakes import Call, records
from mux.contracts.ids import ResourceRef, Scope
from mux.contracts.ports import ManagedAgents
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["FakeAgentResolution", "FakeModelCall", "FakeSessionCreation"]

#: `driver.run_turn`'s default posture for a blocked tool call.
_REQUIRE_APPROVAL: ToolConfirmation = RequireApproval()


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, eq=False)
class FakeAgentResolution(AgentResolution):
    """An `AgentResolution` that resolves every agent tag to `agent_id`, every
    environment tag to `environment_id`."""

    agent_id: str
    environment_id: str
    agent_calls: list[Call] = field(default_factory=list[Call])
    environment_calls: list[Call] = field(default_factory=list[Call])

    async def resolve_agent(
        self,
        client: AsyncAnthropic,
        *,
        tenant_id: uuid.UUID,
        daimon_tag: str,
        apply_callable: Callable[[], Awaitable[object]],
        cache: ResolverCache,
        cached_id: str | None = None,
    ) -> str:
        kwargs = {
            "tenant_id": tenant_id,
            "daimon_tag": daimon_tag,
            "apply_callable": apply_callable,
            "cache": cache,
            "cached_id": cached_id,
        }
        self.agent_calls.append(Call(args=(client,), kwargs=kwargs))
        return self.agent_id

    async def resolve_environment(
        self,
        client: AsyncAnthropic,
        *,
        tenant_id: uuid.UUID,
        daimon_tag: str,
        apply_callable: Callable[[], Awaitable[object]],
        cache: ResolverCache,
        cached_id: str | None = None,
    ) -> str:
        kwargs = {
            "tenant_id": tenant_id,
            "daimon_tag": daimon_tag,
            "apply_callable": apply_callable,
            "cache": cache,
            "cached_id": cached_id,
        }
        self.environment_calls.append(Call(args=(client,), kwargs=kwargs))
        return self.environment_id


@dataclass(frozen=True, eq=False)
class FakeSessionCreation(SessionCreation):
    """A `SessionCreation` that returns `session` and creates nothing."""

    session: BetaManagedAgentsSession
    calls: list[Call] = field(default_factory=list[Call])

    @records
    async def __call__(
        self,
        anthropic: AsyncAnthropic,
        *,
        agent: BetaManagedAgentsAgent,
        environment: BetaEnvironment,
        mcp_settings: McpSettings | None = None,
        account_id: uuid.UUID | None = None,
        tenant_id: uuid.UUID | None = None,
        agent_uuid: uuid.UUID | None = None,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        fernet: MultiFernet | None = None,
        github_fallback_pat: str | None = None,
        github_app_id: str | None = None,
        github_app_private_key: str | None = None,
        agent_github_app: GithubAppSettings | None = None,
        requester_is_headless: bool = False,
        hide_personal_for: uuid.UUID | None = None,
        app_session_unmapped: bool = False,
        http_client: httpx.AsyncClient | None = None,
        extra_resources: Sequence[Resource] = (),
        billing_exempt: ExemptReason | None = None,
        agent_chat: bool = False,
        relay_chat_grant: bool = False,
        memory_read_only: bool = False,
        personal_memory: bool = False,
        tool_safety: ToolSafetyPolicy,
        asks_before_publishing: bool = False,
        legacy_memory_servers: tuple[str, ...] = (),
        confirmed_tools: frozenset[str] = frozenset(),
        daimon_rule_tools: frozenset[str] = frozenset(),
        toolset: SessionToolset = DEFAULT_TOOLSET,
        slack_turn_context_id: uuid.UUID | None = None,
        hold: TurnHold | None = None,
        memory_hold: TurnHold | None = None,
        private_dm_id: str | None = None,
        budget_channel_id: str | None = None,
        origin_channel_id: str | None = None,
        origin_thread_id: str | None = None,
        origin_seal_ids: Collection[str] = (),
        credential_seal_ids: Collection[str] = (),
        before_create: Callable[[], Awaitable[None]] | None = None,
        on_app_access: Callable[[AppSessionAccess], None] | None = None,
        channel_skills: Sequence[MaSkill] = (),
        model_override: str | None = None,
        model_effort: str | None = None,
        system_override: str | None = None,
        relay_session_key: uuid.UUID | None = None,
        relay_routine_id: uuid.UUID | None = None,
        relay_owner: str | None = None,
        relay_destination: str | None = None,
        relay_execution: uuid.UUID | None = None,
        relay_dm_routine: DmRoutineRelay | None = None,
        relay_dm_channel: str | None = None,
        github_mcp_router: bool = False,
        identity: SessionIdentity = DEFAULT_IDENTITY,
        workflow_run_id: uuid.UUID | None = None,
        workflow_step_id: uuid.UUID | None = None,
    ) -> BetaManagedAgentsSession:
        return self.session


@dataclass(frozen=True, eq=False)
class FakeModelCall(ModelCall):
    """A `ModelCall` whose turn ends with `state`, and calls no model.

    It ends the turn as the driver does: `lifecycle.on_terminal_success(state)`,
    or `on_terminal_failure` when `state` carries an error; then returns `state`.
    """

    state: TurnState
    calls: list[Call] = field(default_factory=list[Call])

    @records
    async def __call__(
        self,
        *,
        anthropic: AsyncAnthropic,
        session_id: str,
        user_message: str,
        resume_existing: bool = False,
        lifecycle: TurnLifecycle,
        cancel: asyncio.Event,
        render_interval_s: float = 0.05,
        interrupt_timeout_s: float = 120.0,
        stream_read_timeout_s: float | None = None,
        now: Callable[[], datetime] = _utc_now,
        billing: BillingPosture,
        tool_confirmation: ToolConfirmation = _REQUIRE_APPROVAL,
        image_blocks: Sequence[MediaBlockParam] | None = None,
        system_blocks: Sequence[BetaManagedAgentsSystemContentBlockParam] = (),
        context_hook: ContextHook | None = None,
        deadline: datetime | None = None,
        before_send: Callable[[], Awaitable[None]] | None = None,
        send_guard: Callable[[], AbstractAsyncContextManager[None]] | None = None,
        backend: ManagedAgents | None = None,
        scope: Scope | None = None,
        session_ref: ResourceRef | None = None,
        profile: str | None = None,
        backend_request: TurnBackendRequest | None = None,
        provider_actions: ProviderActionApproval | None = None,
    ) -> TurnState:
        if self.state.error is None:
            await lifecycle.on_terminal_success(self.state)
        else:
            await lifecycle.on_terminal_failure(self.state, self.state.error)
        return self.state
