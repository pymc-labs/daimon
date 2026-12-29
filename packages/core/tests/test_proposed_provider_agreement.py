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
    effective_thread_backend,
    thread_follow,
)
from daimon.core.continuity.timers import provider_at_fire
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_switch_rules import provider_dm_binding_enabled
from daimon.core.routine_provider import place_provider, routine_fire_provider
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.thread_models import put_thread_consent, set_thread_model
from daimon.core.thread_models import thread_backend
from daimon.core.turn.admission import Admission
from daimon.core.turn.prepare import owner_dm_binding_enabled
from daimon.core.workflows.preflight import Place, provider_refusals, step_provider
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_platform_principal, make_routine, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.config import ConfigRevision, ResolvedBackend
from mux.contracts.ids import ChannelRef, Provider, ThreadRef
from mux.contracts.resources import ProviderBinding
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


@pytest.mark.parametrize(
    ("state", "proposal"),
    [
        ("explicit_available", "gemini"),
        ("explicit_effort", "gemini"),
        ("explicit_unavailable", "openai"),
        ("effort_only", "gemini"),
        ("kept", "gemini"),
        ("plain", "gemini"),
        ("unconfigured", "gemini"),
        ("invalid_model", "gemini"),
    ],
)
async def test_proposed_reads_equal_switched_rows(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, state: str, proposal: Provider
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "test")
    if state == "unconfigured" or state == "explicit_unavailable":
        monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    else:
        monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "test")
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="owner", tenant=tenant
    )
    row = await make_routine(db_session, tenant=tenant, created_by_user_id="owner")
    row = row.model_copy(
        update={"destination_kind": "thread", "destination_id": "thread", "channel_id": "parent"}
    )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=row.agent_id)
    proposal_model = "gemini-missing" if state == "invalid_model" else None
    old = await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=1,
        backend="openai",
        model="gpt-6-luna",
        profile="openai.persistent_workspace",
        digest="old",
        previous_local=None,
        agent_name=row.agent_name,
        preview_digest="old",
    )
    if state.startswith("explicit"):
        choice = "openai" if state in ("explicit_available", "explicit_effort") else "gemini"
        model = "gpt-6-luna" if choice == "openai" else "gemini-3.8-flash"
        await set_thread_model(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            provider=choice,
            model=model,
            effort="high" if state == "explicit_effort" else None,
        )
        consent = (
            old
            if choice == "openai"
            else AgentBackendRevision(
                tenant_id=tenant.id,
                agent_id=agent_id,
                local=1,
                backend=choice,
                model=model,
                profile="gemini.inline_reuse",
                digest="choice",
                previous_local=None,
                agent_name=row.agent_name,
                preview_digest="choice",
                created_at=datetime.now(UTC),
            )
        )
        await put_thread_consent(
            db_session, platform="discord", thread_id="thread", revision=consent
        )
    elif state == "effort_only":
        await set_thread_model(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread",
            effort="high",
        )
    if state in ("kept", "explicit_unavailable", "effort_only", "unconfigured", "invalid_model"):
        channel = channel_ref(tenant.id, "discord", "parent")
        await mux_state.put_binding(
            db_session,
            ProviderBinding(
                id=f"binding-{tenant.id}",
                thread=ThreadRef(channel=channel, thread_id="thread"),
                provider="anthropic",
                profile=MANAGED_AGENTS.profile_id,
                native_refs={"session": "session"},
                generation=1,
                config_revision=0,
                legacy_account_id=str(principal.account_id),
            ),
            expected_generation=0,
        )

    async def reads(provider: Provider | None) -> tuple[Any, ...]:
        picked = await thread_backend(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            conversation_id="thread",
            agent_id=agent_id,
            daimon_record=False,
        )
        if state == "effort_only" and provider is not None:
            assert picked is not None and not picked.explicit_choice
        return (
            await _answer(
                thread_follow(
                    db_session,
                    tenant_id=tenant.id,
                    channel=channel_ref(tenant.id, "discord", "parent"),
                    agent_id=agent_id,
                    bound_provider="anthropic",
                    bound_model=None,
                    shared=False,
                    providers=("anthropic", "openai")
                    if state in ("unconfigured", "explicit_unavailable")
                    else ("anthropic", "openai", "gemini"),
                    thread=picked,
                    agent_provider=provider,
                    agent_model=proposal_model if provider is not None else None,
                )
            ),
            await _answer(
                effective_thread_backend(
                    db_session,
                    tenant_id=tenant.id,
                    platform="discord",
                    channel_id="parent",
                    thread_id="thread",
                    caller_id="owner",
                    agent_id=agent_id,
                    agent_provider=provider,
                    agent_model=proposal_model if provider is not None else None,
                )
            ),
            await _answer(
                provider_at_fire(
                    db_session,
                    tenant_id=tenant.id,
                    platform="discord",
                    channel_id="parent",
                    thread_id="thread",
                    caller_id="owner",
                    target_ma_agent_id=row.agent_id,
                    agent_provider=provider,
                    agent_model=proposal_model if provider is not None else None,
                )
            ),
            await _answer(
                place_provider(db_session, row, platform="discord", agent_provider=provider)
            ),
            await _answer(
                routine_fire_provider(db_session, row, platform="discord", agent_provider=provider)
            ),
        )

    proposed = await reads(proposal)
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        local=2,
        backend=proposal,
        model=proposal_model or ("gpt-6-luna" if proposal == "openai" else "gemini-3.8-flash"),
        profile="openai.persistent_workspace" if proposal == "openai" else "gemini.inline_reuse",
        digest="switched",
        previous_local=1,
        agent_name=row.agent_name,
        preview_digest="switched",
    )
    assert proposed == await reads(None)


@pytest.mark.parametrize(
    "name,key",
    [
        ("Data Analyst", "data-analyst"),
        ("data-analyst", "Data Analyst"),
        ("Data Analyst", "Data Analyst"),
        ("data-analyst", "data-analyst"),
    ],
)
async def test_proposed_workflow_lane_equals_switched_lane(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, name: str, key: str
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "test")
    tenant = await make_tenant(db_session)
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
    node = spec.nodes["step"]

    async def reads(proposal: dict[str, Provider] | None) -> tuple[Any, Any]:
        from daimon.core.config import Settings
        from daimon.core.workflows.spec import AgentNode

        settings = cast(Settings, None)
        return (
            await _answer(
                step_provider(
                    db_session,
                    settings,
                    place,
                    cast(AgentNode, node),
                    "discord",
                    agent_providers=proposal,
                )
            ),
            await _answer(
                provider_refusals(
                    db_session,
                    settings,
                    place,
                    "discord",
                    agent_providers=proposal,
                )
            ),
        )

    proposed = await reads({key: "gemini"})
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_data_analyst"),
        local=1,
        backend="gemini",
        model="gemini-3.8-flash",
        profile="gemini.inline_reuse",
        digest="new",
        previous_local=None,
        agent_name=key,
        preview_digest="new",
    )
    assert proposed == await reads(None)
