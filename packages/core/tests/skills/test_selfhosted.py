"""Skills of a self-hosted agent: stored in Daimon's catalog, bounded like a turn, tenant-bound."""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core._models import Tenant
from daimon.core.agent_editing import AgentEditError
from daimon.core.agent_skill_files import concrete_version, download_files
from daimon.core.channel_skills import choose_channel_skill
from daimon.core.mux_backend import resource_scope
from daimon.core.skills import selfhosted
from daimon.core.skills.add import add_agent_skill
from daimon.core.skills.ingest import SkillBundle, SkillIngestError, bundle_from_files
from daimon.core.skills.selfhosted import add_selfhosted_skill
from daimon.core.stores.domain import ChannelSkillRow
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import Agent, AgentSpec
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Factory = async_sessionmaker[AsyncSession]


def bundle(name: str = "notes", body: str = "Take notes.") -> SkillBundle:
    return bundle_from_files(
        {"SKILL.md": f"---\nname: {name}\ndescription: Notes.\n---\n{body}".encode()}
    )


def compressible(name: str, size: int) -> SkillBundle:
    """A bundle that holds `size` decoded bytes and a few hundred bytes zipped."""
    manifest = bundle(name).preview.total_bytes
    return bundle_from_files(
        {
            "SKILL.md": f"---\nname: {name}\ndescription: Notes.\n---\nTake notes.".encode(),
            "data.bin": b"0" * (size - manifest),
        }
    )


async def allow(_agent: Agent) -> None:
    return None


async def world(factory: Factory, pins: tuple[SkillRef, ...] = ()):
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    agent = await SelfHostedAgents(factory).create(
        scope,
        AgentSpec(
            name="helper",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=pins,
        ),
        key="create",
    )
    return tenant.id, account.id, scope, agent


async def add(factory: Factory, tenant, agent, account, content, **kw):
    return await add_selfhosted_skill(
        factory,
        tenant_id=tenant,
        agent_id=agent.ref.id,
        account_id=account,
        bundle=content,
        recheck=allow,
        **kw,
    )


async def pins(factory: Factory, scope, agent) -> tuple[SkillRef, ...]:
    current = await SelfHostedAgents(factory).retrieve(scope, agent.ref)
    return current.spec.skills or ()


async def test_a_skill_is_stored_pinned_and_versioned(db_session_factory: Factory) -> None:
    tenant, account, scope, agent = await world(db_session_factory)

    first = await add(db_session_factory, tenant, agent, account, bundle())
    again = await add(db_session_factory, tenant, agent, account, bundle())
    second = await add(db_session_factory, tenant, agent, account, bundle(body="Take more notes."))

    assert (first.action, first.version) == ("created", "1")
    assert again.action == "unchanged"
    assert (second.action, second.version, second.skill_id) == ("updated", "2", first.skill_id)
    assert first.skill_id.startswith(selfhosted.SKILL_ID_PREFIX)
    assert await pins(db_session_factory, scope, agent) == (
        SkillRef(id=first.skill_id, version="2"),
    )
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    stored = await catalog.get_skill(scope, first.skill_id, "2")
    assert stored is not None and stored.bundle == bundle(body="Take more notes.")


async def test_a_skill_stays_inside_its_tenant(db_session_factory: Factory) -> None:
    tenant, account, scope, agent = await world(db_session_factory)
    added = await add(db_session_factory, tenant, agent, account, bundle())
    other, other_account, other_scope, _ = await world(db_session_factory)

    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(other)
    )
    assert await catalog.get_skill(other_scope, added.skill_id, "1") is None
    assert await catalog.list_skills(other_scope) == ()
    home = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    assert await home.get_skill(other_scope, added.skill_id, "1") is None
    with pytest.raises(ProviderError):
        await add(db_session_factory, other, agent, other_account, bundle("other"))


async def test_the_turns_size_caps_apply_when_the_skill_is_written(
    db_session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, account, scope, agent = await world(db_session_factory)
    size = bundle("one").preview.total_bytes

    monkeypatch.setattr(selfhosted, "SKILL_MAX_BYTES", size - 1)
    with pytest.raises(SkillIngestError, match="at most"):
        await add(db_session_factory, tenant, agent, account, bundle("one"))
    assert await pins(db_session_factory, scope, agent) == ()

    monkeypatch.setattr(selfhosted, "SKILL_MAX_BYTES", size)
    monkeypatch.setattr(selfhosted, "TURN_SKILLS_MAX_BYTES", size * 2 - 1)
    await add(db_session_factory, tenant, agent, account, bundle("one"))
    with pytest.raises(SkillIngestError, match="together"):
        await add(db_session_factory, tenant, agent, account, bundle("two"))
    assert len(await pins(db_session_factory, scope, agent)) == 1


async def test_refusals_change_nothing(db_session_factory: Factory) -> None:
    seeded = SkillRef(id="notes")
    tenant, account, scope, agent = await world(db_session_factory, (seeded,))

    with pytest.raises(SkillIngestError, match="loads as"):
        await add(db_session_factory, tenant, agent, account, bundle("notes"))
    with pytest.raises(SkillIngestError, match="account"):
        await add(db_session_factory, tenant, agent, None, bundle("other"))

    async def deny(_agent: Agent) -> None:
        raise SkillIngestError("refused")

    with pytest.raises(SkillIngestError, match="refused"):
        await add_selfhosted_skill(
            db_session_factory,
            tenant_id=tenant,
            agent_id=agent.ref.id,
            account_id=account,
            bundle=bundle("other"),
            recheck=deny,
        )
    assert await pins(db_session_factory, scope, agent) == (seeded,)


async def test_attach_false_stores_without_pinning(db_session_factory: Factory) -> None:
    tenant, account, scope, agent = await world(db_session_factory)

    added = await add(db_session_factory, tenant, agent, account, bundle(), attach=False)

    assert not added.newly_attached
    assert await pins(db_session_factory, scope, agent) == ()


async def test_the_editor_reads_a_stored_skill_of_its_own_account(
    db_session_factory: Factory,
) -> None:
    tenant, account, scope, agent = await world(db_session_factory)
    added = await add(db_session_factory, tenant, agent, account, bundle())
    deps: Any = SimpleNamespace(client=None, session_factory=db_session_factory)
    actor: Any = SimpleNamespace(scope=lambda: scope)
    async with db_session_factory() as db, db.begin():
        peer = await make_account(db, tenant=await db.get(Tenant, tenant))
    colleague: Any = SimpleNamespace(
        scope=lambda: resource_scope(tenant_id=str(tenant), account_id=str(peer.id))
    )

    assert (
        await concrete_version(deps, actor=actor, skill_id=added.skill_id, version="latest") == "1"
    )
    files = await download_files(deps, actor=actor, skill_id=added.skill_id, version="1")
    assert b"Take notes." in files["SKILL.md"]
    with pytest.raises(AgentEditError, match="can't be read"):
        await download_files(deps, actor=colleague, skill_id=added.skill_id, version="1")


async def test_every_surface_reaches_the_catalog_through_add_agent_skill(
    db_session_factory: Factory,
) -> None:
    tenant, account, scope, agent = await world(db_session_factory)

    class NoAnthropic:
        def __getattribute__(self, name: str) -> object:
            raise AssertionError(f"Anthropic.{name} was used")

    async def recheck(_facts: object) -> None:
        return None

    result = await add_agent_skill(
        NoAnthropic(),  # type: ignore[arg-type]
        db_session_factory,
        tenant_id=tenant,
        agent=ma_agent(id=agent.ref.id, name="helper"),
        agent_name="helper",
        bundle=bundle(),
        origin="test",
        added_by_account_id=account,
        recheck=recheck,  # type: ignore[arg-type]
    )

    assert result.action == "created"
    assert (await pins(db_session_factory, scope, agent))[0].id == result.skill_id


async def test_a_channel_adds_a_stored_skill_within_the_caps(
    db_session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, account, scope, agent = await world(db_session_factory)
    other = await add(db_session_factory, tenant, agent, account, bundle("other"), attach=False)
    stranger, stranger_account, _, stranger_agent = await world(db_session_factory)
    await add(db_session_factory, stranger, stranger_agent, stranger_account, bundle("theirs"))
    running = ma_agent(id=agent.ref.id, name="helper")

    async def choose(skill: str, current: tuple[ChannelSkillRow, ...] = ()):
        async with db_session_factory() as db:
            return await choose_channel_skill(
                db,
                None,  # type: ignore[arg-type]
                tenant_id=tenant,
                channel_id="C1",
                skill=skill,
                agent=running,
                current=current,
                platform="slack",
                platform_skills={},
            )

    choice = await choose("helper/other")
    assert not isinstance(choice, str)
    assert (choice.skill_id, choice.version, choice.name) == (other.skill_id, "1", "other")
    assert await choose("helper/theirs") == "not_found"
    monkeypatch.setattr(selfhosted, "SKILL_MAX_BYTES", bundle("other").preview.total_bytes - 1)
    assert await choose("helper/other") == "too_large"


async def test_channel_add_counts_decoded_bytes_not_zipped_ones(
    db_session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant, account, scope, agent = await world(db_session_factory)
    held = await add(db_session_factory, tenant, agent, account, compressible("held", 300_000))
    await add(
        db_session_factory, tenant, agent, account, compressible("big", 600_000), attach=False
    )
    more = await add(
        db_session_factory, tenant, agent, account, compressible("more", 300_000), attach=False
    )
    await add(
        db_session_factory, tenant, agent, account, compressible("next", 300_000), attach=False
    )
    running = ma_agent(
        id=agent.ref.id,
        name="helper",
        skills=[{"type": "custom", "skill_id": held.skill_id, "version": held.version}],
    )
    channel = ChannelSkillRow(
        tenant_id=tenant,
        platform="slack",
        channel_id="C1",
        skill_id=more.skill_id,
        version=more.version,
        name="more",
        owner_agent_name=None,
        added_by_account_id=None,
        added_at=dt.datetime(2026, 10, 20, tzinfo=dt.UTC),
    )

    async def choose(skill: str, current: tuple[ChannelSkillRow, ...] = ()):
        async with db_session_factory() as db:
            return await choose_channel_skill(
                db,
                None,  # type: ignore[arg-type]
                tenant_id=tenant,
                channel_id="C1",
                skill=skill,
                agent=running,
                current=current,
                platform="slack",
                platform_skills={},
            )

    monkeypatch.setattr(selfhosted, "SKILL_MAX_BYTES", 500_000)
    monkeypatch.setattr(selfhosted, "TURN_SKILLS_MAX_BYTES", 800_000)
    assert await choose("helper/big") == "too_large"
    assert not isinstance(await choose("helper/next"), str)
    assert await choose("helper/next", (channel,)) == "too_large"
