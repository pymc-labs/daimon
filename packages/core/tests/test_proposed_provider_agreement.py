"""A proposed provider read agrees with the same rows after the switch is stored."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core.channel_backend import (
    channel_ref,
    thread_follow,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_switch_rules import provider_dm_binding_enabled
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.thread_models import set_thread_model
from daimon.core.thread_models import thread_backend
from daimon.core.turn.admission import Admission
from daimon.core.turn.prepare import owner_dm_binding_enabled
from daimon.core.workflows.preflight import Place, provider_refusals, step_provider
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.config import ConfigRevision, ResolvedBackend
from mux.contracts.ids import ChannelRef, Provider
from mux.profiles import MANAGED_AGENTS
from sqlalchemy.ext.asyncio import AsyncSession


async def _answer(call: Any) -> Any:
    try:
        return await call
    except Exception as error:
        return type(error), str(error)


@pytest.mark.parametrize("provider", ["anthropic", "gemini", "openai", "selfhosted"])
@pytest.mark.parametrize("signing", [False, True])
async def test_proposed_owner_dm_binding_equals_live_rule_after_switch(
    db_session: AsyncSession, provider: Provider, signing: bool
) -> None:
    """The switch check asks the same provider-and-feature rule as DM admission."""
    from daimon.core.config import Settings

    tenant = await make_tenant(db_session)
    agent = ma_agent(id="agent_binding", tenant_id=tenant.id)
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=1,
        backend="anthropic",
        profile=MANAGED_AGENTS.profile_id,
        model=None,
        digest="old",
        previous_local=None,
        agent_name=agent.name,
        preview_digest="old",
    )
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "features": {"provider_dm_signing": "on" if signing else "off"},
        }
    )
    proposed = provider_dm_binding_enabled(provider, settings)

    profile, model = {
        "anthropic": (MANAGED_AGENTS.profile_id, None),
        "gemini": ("gemini.inline_reuse", "gemini-3.8-flash"),
        "openai": ("openai.conversation_only", "gpt-6-luna"),
        "selfhosted": ("selfhosted.loop", "local-model"),
    }[provider]
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=2,
        backend=provider,
        profile=profile,
        model=model,
        digest="switched",
        previous_local=1,
        agent_name=agent.name,
        preview_digest="switched",
    )
    switched = await agent_backends.current(db_session, tenant.id, agent_id)
    assert switched is not None and switched.backend is not None and switched.profile is not None
    admission = Admission(
        account_id=uuid.uuid4(),
        agent=agent,
        environment=ma_environment(),
        config=ResolvedConfig(agent_name=agent.name, environment_name="default"),
    )
    revision = ConfigRevision.create(
        ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="dm:fire"),
        2,
        ResolvedBackend(backend=switched.backend, profile=switched.profile, model=switched.model),
    )
    live = owner_dm_binding_enabled(
        replace(admission, backend_revision=revision, backend_revision_origin="agent"), settings
    )
    assert proposed is live


@pytest.mark.parametrize("case", ["spelling", "recreated_agent"])
async def test_workflow_read_sees_the_proposed_revision_row(
    db_session: AsyncSession, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core.config import Settings
    from daimon.core.stores.agent_backends import revision_view, save_revision
    from daimon.core.workflows.spec import AgentNode

    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "test")
    tenant = await make_tenant(db_session)
    name = "data-analyst" if case == "spelling" else "Data Analyst"
    agent_name = "Data Analyst"
    agent_id = uuid.uuid4()
    if case == "recreated_agent":
        await agent_backends.put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=uuid.uuid4(),
            local=1,
            backend="openai",
            model="gpt-6-luna",
            profile="openai.persistent_workspace",
            agent_name=agent_name,
            digest="old",
            previous_local=None,
            preview_digest="old",
        )
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "Check",
            "start": "step",
            "nodes": {
                "step": {"kind": "agent", "agent": name, "instructions": "check", "next": "end"},
                "end": {"kind": "finish"},
            },
        }
    )
    workflow = SimpleNamespace(
        id=uuid.uuid4(),
        tenant_id=tenant.id,
        name="Check",
        home_channel_id="home",
        made_in=None,
        converted_from=None,
        updated_at=datetime.now(UTC),
    )
    place = cast(
        Place, SimpleNamespace(tenant_id=tenant.id, spec=spec, workflow=workflow, mode="test")
    )
    settings = Settings.model_validate(
        {"database": {"url": "postgresql+asyncpg://example.invalid/example"}}
    )
    row = AgentBackendRevision(
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=1,
        backend="gemini" if case == "spelling" else "anthropic",
        model="gemini-3.8-flash" if case == "spelling" else None,
        profile="gemini.inline_reuse" if case == "spelling" else MANAGED_AGENTS.profile_id,
        agent_name=agent_name,
        digest="proposed",
        previous_local=None,
        preview_digest="proposed",
        created_at=datetime.now(UTC),
    )

    async def reads(session: AsyncSession) -> tuple[Any, Any]:
        return (
            await _answer(
                step_provider(
                    session, settings, place, cast(AgentNode, spec.nodes["step"]), "discord"
                )
            ),
            await _answer(provider_refusals(session, settings, place, "discord")),
        )

    async with revision_view(db_session, row):
        proposed = await reads(db_session)
    await save_revision(db_session, row)
    assert proposed == await reads(db_session)
    assert proposed[0] == ("anthropic" if case == "spelling" else "openai")


async def test_effort_only_retained_thread_sees_the_proposed_revision_row(
    db_session: AsyncSession,
) -> None:
    from daimon.core.stores.agent_backends import revision_view, save_revision

    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    old = await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=1,
        backend="openai",
        model="gpt-6-luna",
        profile="openai.persistent_workspace",
        effort="low",
        agent_name="Helper",
        digest="old",
        previous_local=None,
        preview_digest="old",
    )
    await set_thread_model(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread",
        effort="high",
        agent_id=tenant.id,
    )
    channel = channel_ref(tenant.id, "discord", "parent")
    picked = await thread_backend(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        conversation_id="thread",
        agent_id=agent_id,
        daimon_record=False,
    )
    assert picked is not None and picked.consent is not None
    await mux_state.put_config_revision(
        db_session,
        ConfigRevision.create(
            channel,
            1,
            ResolvedBackend(
                backend="openai", profile="openai.persistent_workspace", model="gpt-6-luna"
            ),
        ),
        origin="thread",
        agent_revision=picked.consent,
        thread_id="thread",
    )
    row = old.model_copy(
        update={
            "local": 2,
            "effort": "high",
            "digest": "new",
            "preview_digest": "new",
            "previous_local": 1,
            "created_at": datetime.now(UTC),
        }
    )

    async def read(session: AsyncSession) -> Any:
        thread = await thread_backend(
            session,
            tenant_id=tenant.id,
            platform="discord",
            conversation_id="thread",
            agent_id=agent_id,
            daimon_record=False,
        )
        return await thread_follow(
            session,
            tenant_id=tenant.id,
            channel=channel,
            agent_id=agent_id,
            bound_provider="openai",
            bound_model="gpt-6-luna",
            shared=False,
            providers=("anthropic", "openai", "gemini"),
            thread=thread,
            retained_local=1,
        )

    async with revision_view(db_session, row):
        proposed = await read(db_session)
    await save_revision(db_session, row)
    assert proposed == await read(db_session)
    assert proposed is not None and proposed.kind == "moved"
