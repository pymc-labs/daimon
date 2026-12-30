"""A routine's fire is routed from the place admission admits it."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from daimon.core.channel_backend import clear_channel_backend, set_channel_backend
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.provider_routine import require_routine_sandbox, routine_sandbox_profile
from daimon.core.routine_provider import (
    place_provider,
    place_resolution,
    routine_fire_provider,
    routine_fire_resolution,
)
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.agent_backends import revision_view, save_revision
from daimon.core.stores.domain import AgentBackendRevision
from daimon.testing.factories import make_platform_principal, make_routine, make_tenant
from mux.contracts.config import DEFAULT_BACKEND, BackendConfig
from mux.contracts.errors import InvalidConfig
from mux.contracts.ids import ChannelRef, Provider, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles import MANAGED_AGENTS
from sqlalchemy.ext.asyncio import AsyncSession


async def test_a_thread_that_kept_claude_keeps_its_routine_on_claude(
    db_session: AsyncSession,
) -> None:
    """Admission keeps the thread's Claude binding, so the agent's OpenAI preference
    must not route the fire elsewhere: it would be refused on every fire."""
    tenant = await make_tenant(db_session)
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="owner", tenant=tenant
    )
    row = await make_routine(db_session, tenant=tenant, created_by_user_id="owner")
    row = row.model_copy(
        update={"destination_kind": "thread", "destination_id": "thread", "channel_id": "parent"}
    )
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=row.agent_id),
        local=1,
        backend="openai",
        model="gpt-5.5",
        profile="openai.persistent_workspace",
        digest="openai",
        previous_local=None,
        agent_name=row.agent_name,
        preview_digest="openai",
    )
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="parent")
    await mux_state.put_binding(
        db_session,
        ProviderBinding(
            id=f"binding-{tenant.id}",
            thread=ThreadRef(channel=channel, thread_id="thread"),
            provider=DEFAULT_BACKEND,
            profile=MANAGED_AGENTS.profile_id,
            native_refs={"session": "sesn-1"},
            generation=1,
            config_revision=0,
            legacy_account_id=str(principal.account_id),
        ),
        expected_generation=0,
    )
    provider = await place_provider(db_session, row, platform="discord")
    assert provider == DEFAULT_BACKEND, f"the thread's kept Claude wins: {provider}"
    kept = await place_resolution(db_session, row, platform="discord")
    assert kept.provider == provider and kept.revision is None
    assert await routine_fire_provider(db_session, row, platform="discord") == "anthropic"


@pytest.mark.parametrize("kind,private", [("dm", False), ("channel", True)])
@pytest.mark.parametrize(
    "provider,profile,model",
    [
        ("anthropic", MANAGED_AGENTS.profile_id, None),
        ("gemini", "gemini.inline_reuse", "gemini-3.8-flash"),
        ("openai", "openai.persistent_workspace", "gpt-6-luna"),
        ("selfhosted", "selfhosted.loop", "local-model"),
    ],
)
async def test_dm_fire_uses_the_agent_when_its_budget_room_is_pinned(
    db_session: AsyncSession,
    kind: str,
    private: bool,
    provider: Provider,
    profile: str,
    model: str | None,
) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant)
    row = row.model_copy(
        update={
            "destination_kind": kind,
            "destination_id": "owner" if kind == "dm" else "budget",
            "channel_id": "budget",
            "private": private,
        }
    )
    await set_channel_backend(
        db_session,
        ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="budget"),
        BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-6-luna"),
    )
    assert await place_provider(db_session, row, platform="discord") == "openai"
    channel_choice = await place_resolution(db_session, row, platform="discord")
    assert channel_choice.provider == "openai"
    assert channel_choice.revision is not None
    assert routine_sandbox_profile(channel_choice.revision) == "openai.persistent_workspace"
    proposed_row = AgentBackendRevision(
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=row.agent_id),
        local=1,
        backend=provider,
        model=model,
        profile=profile,
        digest="switched",
        previous_local=None,
        agent_name=row.agent_name,
        preview_digest="switched",
        created_at=datetime.now(UTC),
    )
    async with revision_view(db_session, proposed_row):
        proposed = await routine_fire_provider(db_session, row, platform="discord")
    await save_revision(db_session, proposed_row)
    assert proposed == await routine_fire_provider(db_session, row, platform="discord") == provider
    dm_choice = await routine_fire_resolution(db_session, row, platform="discord")
    assert dm_choice.provider == provider
    assert dm_choice.revision is not None
    assert routine_sandbox_profile(dm_choice.revision) == profile
    assert await place_provider(db_session, row, platform="discord") == "openai"
    await clear_channel_backend(
        db_session, ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="budget")
    )
    cleared_choice = await place_resolution(db_session, row, platform="discord")
    assert cleared_choice.provider == provider
    assert cleared_choice.revision is not None
    assert routine_sandbox_profile(cleared_choice.revision) == profile


@pytest.mark.parametrize(
    "backend,profile,expected",
    [
        ("openai", None, "openai.persistent_workspace"),
        (None, None, "anthropic.managed_agents"),
        ("openai", "", ""),
        (None, "", ""),
    ],
)
def test_sandbox_profile_keeps_saved_values_and_falls_back_only_for_none(
    backend: Provider | None, profile: str | None, expected: str
) -> None:
    revision = AgentBackendRevision(
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        local=1,
        backend=backend,
        profile=profile,
        digest="saved",
        previous_local=None,
        agent_name="agent",
        preview_digest="saved",
        created_at=datetime.now(UTC),
    )
    assert routine_sandbox_profile(revision) == expected
    if profile == "":
        with pytest.raises(InvalidConfig, match="unknown profile"):
            require_routine_sandbox(routine_sandbox_profile(revision), opted_in=False)


async def test_old_agent_id_uses_name_when_only_new_id_has_a_revision(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant, agent_id="old", agent_name="Agent One")
    row = row.model_copy(update={"destination_kind": "dm", "destination_id": "owner"})
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="new"),
        local=1,
        backend="openai",
        model="gpt-5.5",
        profile="openai.persistent_workspace",
        digest="new",
        previous_local=None,
        agent_name="Agent One",
        preview_digest="new",
    )
    assert await routine_fire_provider(db_session, row, platform="discord") == "openai"
    assert (await routine_fire_resolution(db_session, row, platform="discord")).revision is None


async def test_no_saved_revision_uses_default_provider(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    row = await make_routine(db_session, tenant=tenant)
    assert await routine_fire_provider(db_session, row, platform="discord") == "anthropic"
    resolution = await routine_fire_resolution(db_session, row, platform="discord")
    assert resolution.provider == "anthropic"
    assert resolution.revision is None
