"""Executable record: a self-hosted reply answered by any agent gets what the setup's own gets.

Every reply runs on the setup's harness record; the binding's configuration revision names the
agent answering (`selfhosted_answering`). The kinds: the setup's own record, another `sh_agent_`
record, a Daimon-owned record of another provider (`dm_agent_`) and a Managed Agents agent, each
answering by its own choice of backend. Skills load from the answering agent's own record;
approvals and watches reach only its own conversation; long jobs run on the harness record and
stay the answering agent's; memory follows its own backend. A Managed Agents agent has no record
here, so a pin named for it is refused, never loaded from another record: its custom skills are
declared drops when it moves.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest
from daimon.adapters.mcp.tools._conversation_calls import journal_calls
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.long_jobs_selfhosted import AGENT_KEY, MODEL_KEY, harness_agent
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_view import runs_selfhosted
from daimon.core.skills.ingest import bundle_from_files
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.watches import live_conversation
from daimon.core.turn.selfhosted_deployment import pins_holder
from daimon.core.turn.selfhosted_tools import load_turn_skill_bundles
from daimon.testing.factories import make_account, make_tenant
from fastmcp.exceptions import ToolError
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ModelRef, Scope, SkillRef, ThreadRef
from mux.contracts.resources import AgentSpec, ProviderBinding
from mux.errors import ScopeViolation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SETUP = "sh_agent_setup"
KINDS = [SETUP, "sh_agent_2", "dm_agent_3", "agent_4"]
CONFIG = BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")


async def _conversation(db: AsyncSession, answering: str) -> tuple[Any, UUID]:
    """A thread on the harness answered by `answering`; its tenant and caller."""
    tenant = await make_tenant(db)
    account = await make_account(db, tenant=tenant)
    channel = channel_ref(tenant.id, "discord", "channel")
    if answering == SETUP:  # The channel's pin runs the setup's own agent.
        revision = await set_channel_backend(db, channel, CONFIG)
    else:  # Any other agent answers by its own choice of backend.
        own = await _prefers_selfhosted(db, tenant.id, answering)
        revision = await mux_state.put_config_revision(
            db,
            ConfigRevision.create(channel, 1, resolve_default(CONFIG)),
            origin="agent",
            agent_revision=own,
        )
    binding = ProviderBinding(
        id="binding",
        thread=ThreadRef(channel=channel, thread_id="thread"),
        provider="selfhosted",
        profile="selfhosted.loop",
        native_refs={"agent": SETUP, "session": "sh_session_1"},
        generation=1,
        config_revision=revision.local,
        legacy_account_id=str(account.id),
    )
    await mux_state.put_binding(db, binding, expected_generation=0)
    return tenant, account.id


async def _prefers_selfhosted(db: AsyncSession, tenant_id: UUID, ma_agent_id: str) -> Any:
    return await agent_backends.put_revision(
        db,
        tenant_id=tenant_id,
        agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id),
        local=1,
        backend="selfhosted",
        digest="own",
        previous_local=None,
        agent_name="answering",
        preview_digest="preview",
        model="gpt-6-luna",
        profile="selfhosted.loop",
    )


@pytest.mark.parametrize("answering", KINDS)
async def test_approvals_watches_and_jobs_are_the_answering_agents_own(
    db_session_factory: async_sessionmaker[AsyncSession], answering: str
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant, account_id = await _conversation(db, answering)
        stranger = (await make_account(db, tenant=tenant)).id
    tenant_id = tenant.id
    other = next(kind for kind in KINDS if kind != answering)

    def origin(responder: str) -> Any:
        return SimpleNamespace(
            platform="discord",
            parent_channel_id="channel",
            session_thread_id="thread",
            responder_ma_agent_id=responder,
        )

    def auth(account: UUID) -> Any:
        return SimpleNamespace(tenant_id=tenant_id, account_id=account, slack_turn_context_id=None)

    runtime = cast(Any, SimpleNamespace(session_factory=db_session_factory))
    calls = await journal_calls(runtime, auth(account_id), origin(answering))
    assert calls is not None and calls.session_id == "sh_session_1" and calls.agent_id == SETUP
    with pytest.raises(ToolError, match="The conversation's agent changed. Try again there."):
        await journal_calls(runtime, auth(account_id), origin(other))
    assert await journal_calls(runtime, auth(stranger), origin(answering)) is None

    async def watch(agent_id: str, account: UUID) -> Any:
        async with db_session_factory() as db:
            return await live_conversation(
                db,
                tenant_id=tenant_id,
                platform="discord",
                channel_id="channel",
                thread_id="thread",
                account_id=account,
                agent_id=agent_id,
            )

    live = await watch(answering, account_id)
    assert live is not None and (live.session_id, live.agent_id, live.selfhosted) == (
        "sh_session_1",
        answering,
        True,
    )
    assert (await watch(other, account_id)).agent_id is None, "another agent's conversation"
    assert await watch(answering, stranger) is None, "another account's thread"
    job: Any = SimpleNamespace(
        agent_id=answering, source_metadata={MODEL_KEY: "gpt-6-luna", AGENT_KEY: SETUP}
    )
    assert harness_agent(job) == SETUP


@pytest.mark.parametrize("answering", KINDS)
async def test_memory_follows_the_answering_agents_own_backend(
    db_session_factory: async_sessionmaker[AsyncSession], answering: str
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        if answering != SETUP:
            await _prefers_selfhosted(db, tenant.id, answering)
    async with db_session_factory() as db:
        for place in ({}, {"platform": "discord", "channel_id": "unpinned"}):
            assert await runs_selfhosted(db, tenant_id=tenant.id, ma_agent_id=answering, **place)
        assert not await runs_selfhosted(db, tenant_id=tenant.id, ma_agent_id="agent_elsewhere")


def _scope(tenant_id: UUID, account_id: UUID) -> Scope:
    return Scope(
        tenant_id=str(tenant_id),
        account_id=str(account_id),
        principal_id="caller",
        authorization_id="test",
    )


@pytest.mark.parametrize("answering", ["sh_agent_", "dm_agent_"])
async def test_a_reply_loads_only_the_answering_records_own_pins(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path, answering: str
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        outsider = await make_account(db, tenant=await make_tenant(db))
    scope = _scope(tenant.id, account.id)
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant.id)
    )
    agents = SelfHostedAgents(db_session_factory)

    async def record(name: str, provider: Any) -> Any:
        pin = SkillRef(id=name, version="v1")
        bundle = bundle_from_files(
            {"SKILL.md": f"---\nname: {name}\ndescription: Notes.\n---\n{name}".encode()}
        )
        await catalog.put_skill(
            scope, skill_id=name, version="v1", agent_name=name, display_title=name, bundle=bundle
        )
        spec = AgentSpec(name=name, model=ModelRef(provider=provider, id="gpt-6-luna"))
        created = await agents.create(scope, spec.model_copy(update={"skills": (pin,)}), key=name)
        return created, pin, bundle

    setup, setup_pin, _ = await record("setup", "selfhosted")
    own, own_pin, own_bundle = await record(
        "own", "selfhosted" if answering == "sh_agent_" else "openai"
    )
    assert own.ref.id.startswith(answering)
    # The harness serves the answering agent's spec on the setup's record.
    served = (await agents.retrieve(scope, setup.ref)).model_copy(update={"spec": own.spec})
    holder = pins_holder(served, own.ref.id, own.revision.local)
    loaded = await load_turn_skill_bundles(
        tmp_path, (own_pin,), scope=scope, catalog=catalog, agent=holder
    )
    assert loaded == {("own", "v1"): own_bundle}
    assert await catalog.get_agent_skill(scope, served, own_pin) is None, "not the setup's pin"
    forged = holder.model_copy(update={"spec": setup.spec})
    assert await catalog.get_agent_skill(scope, forged, setup_pin) is None, "another record's"
    with pytest.raises(ScopeViolation):
        await catalog.get_agent_skill(_scope(outsider.tenant_id, outsider.id), holder, own_pin)
    with pytest.raises(ScopeViolation):  # A Managed Agents agent has no record here.
        await catalog.get_agent_skill(scope, pins_holder(served, "agent_4", 1), own_pin)
