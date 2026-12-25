"""A self-hosted agent the CLI reaches, for the tests of `daimon sessions create` and `run`."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.cli import agent_chat
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core import agent_chat_turns as chats
from daimon.core.agent_chat_turns import AgentChats, DriveRequest
from daimon.core.errors import TurnError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.scope import ResolvedConfig, TenantScopeRef
from daimon.core.stores import agent_backends
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.turn.admission import Admission
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.state import TurnState
from daimon.testing.ma_models import ma_agent, ma_agent_payload, ma_environment
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

AGENT_ID = "ag_helper"


class World:
    """What the scripted agent was asked, and how its next turn ends."""

    def __init__(self) -> None:
        self.admitted: list[dict[str, Any]] = []
        self.requests: list[DriveRequest] = []
        self.deny: AdmissionDenied | None = None
        self.outcome: str | None = None  # None ends well; "error" ends in one; "raise" raises
        self.hold = False  # wait for a stop
        self.stopped = asyncio.Event()


async def build_world(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    rt_for: Callable[[AsyncAnthropic], CliRuntime],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[World, CliRuntime, uuid.UUID, uuid.UUID]:
    """The state, the runtime, the CLI's tenant (already seeded) and the operator's account.
    The agent `helper` is on a self-hosted harness, and the tenant is set up to use it."""
    tenant_id = derive_tenant_uuid(platform="cli", workspace_id="local")
    router = MARouter()
    agents = [ma_agent_payload(id=AGENT_ID, name="helper", tenant_id=tenant_id)]
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(agents))
    rt = rt_for(build_fake_anthropic(router.dispatch))
    principal = await get_or_create_cli_principal(
        db_session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
    )
    await set_fields(
        db_session,
        scope=TenantScopeRef(tenant_id=tenant_id),
        tenant_id=tenant_id,
        agent_name="helper",
        environment_name="default",
    )
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT_ID),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="helper",
        preview_digest="d",
    )
    await db_session.commit()
    state = World()
    channel = ChannelRef(tenant_id="t", platform="cli", channel_id="c")
    config = BackendConfig.model_validate(
        {"backend": "selfhosted", "profile": "selfhosted.loop", "model": "m"}
    )
    admission = Admission(
        account_id=principal.account_id,
        agent=ma_agent(id=AGENT_ID, tenant_id=tenant_id, name="helper"),
        environment=ma_environment(),
        config=ResolvedConfig(agent_name="helper", environment_name="default"),
        backend_revision=ConfigRevision.create(channel, 1, resolve_default(config)),
        backend_revision_origin="agent",
    )

    async def admit(deps: Any, **kwargs: Any) -> Admission:
        state.admitted.append(kwargs)
        if state.deny is not None:
            raise state.deny
        return admission

    class Costs:
        def turn_debit(self, totals: Any, *, markup: Any, show: Any) -> None:
            return None

    async def drive(deps: TurnDeps, request: DriveRequest) -> TurnState:
        state.requests.append(request)
        await request.on_session("session-1")
        if state.hold:
            await request.cancel.wait()
            state.stopped.set()
        if state.outcome == "raise":
            raise RuntimeError("the gateway is down")
        if state.outcome == "error":
            error = TurnError(kind="upstream", message="boom")
            failed = TurnState(error=error)
            await request.lifecycle.on_terminal_failure(failed, error)
            return failed
        await request.lifecycle.on_terminal_success(TurnState())
        return TurnState()

    deps = SimpleNamespace(
        sessionmaker=db_session_factory, markup=Decimal(1), state_store=None, openai_project=None
    )
    engine = AgentChats(cast(TurnDeps, deps), drive=drive)
    monkeypatch.setattr(chats, "admit", admit)
    monkeypatch.setattr(chats, "LATE_TURN_COSTS", Costs())
    monkeypatch.setattr(agent_chat, "agent_chats", lambda _rt: engine)
    return state, rt, tenant_id, principal.account_id
