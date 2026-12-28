"""Skills of a self-hosted agent: stored in Daimon's catalog, bounded like a turn, tenant-bound."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core import mux_compat
from daimon.core._models import Tenant
from daimon.core.agent_editing import AgentEditError
from daimon.core.agent_skill_files import concrete_version, download_files
from daimon.core.channel_skills import ChannelSkillChoice, choose_channel_skill
from daimon.core.defaults.skills import resolve_custom_skill_titles
from daimon.core.mux_backend import resource_scope
from daimon.core.skills import selfhosted
from daimon.core.skills.add import add_agent_skill
from daimon.core.skills.ingest import (
    SkillBundle,
    SkillIngestError,
    bundle_from_files,
    bundle_from_stored,
)
from daimon.core.skills.selfhosted import (
    add_library_skill,
    add_library_version,
    add_selfhosted_skill,
)
from daimon.core.stores.domain import ChannelSkillRow
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.turn import session_skills
from daimon.core.turn.selfhosted_tools import load_turn_skill_bundles
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import Agent, AgentPatch, AgentSpec
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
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


async def world(factory: Factory, pins: tuple[SkillRef, ...] = (), *, provider: str = "selfhosted"):
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    agent = await SelfHostedAgents(factory).create(
        scope,
        AgentSpec(
            name="helper",
            model=ModelRef(provider=provider, id="gpt-6-luna"),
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


@pytest.mark.parametrize("provider", ["selfhosted", "openai", "gemini"])
async def test_every_record_agent_takes_a_skill_with_no_anthropic_call(
    db_session_factory: Factory, provider: str
) -> None:
    tenant, account, scope, agent = await world(db_session_factory, provider=provider)

    async def recheck(_facts: object) -> None:
        return None

    added = await add_agent_skill(
        build_fake_anthropic(MARouter().dispatch),
        db_session_factory,
        tenant_id=tenant,
        agent=ma_agent(id=agent.ref.id, name="helper"),
        agent_name="helper",
        bundle=bundle(),
        origin="pasted",
        added_by_account_id=account,
        recheck=recheck,
    )

    assert added.newly_attached
    pin = SkillRef(id=added.skill_id, version="1")
    assert await pins(db_session_factory, scope, agent) == (pin,)
    record = await SelfHostedAgents(db_session_factory).retrieve(scope, agent.ref)
    archive = await session_skills.source_skill_archive(
        db_session_factory,
        build_fake_anthropic(MARouter().dispatch),
        scope=scope,
        record=record,
        skill_id=pin.id,
        version="1",
    )
    assert bundle_from_stored(archive).preview.name == "notes", "its turn reads the same bytes"


@pytest.mark.parametrize("provider", ["selfhosted", "openai"])
async def test_a_catalog_skill_attached_without_a_version_gets_its_newest(
    db_session_factory: Factory, provider: str
) -> None:
    """As importing a repository to the library and an agent does with no Anthropic key."""
    tenant, _, scope, agent = await world(db_session_factory, provider=provider)
    created = await add_library_skill(db_session_factory, scope, bundle())
    await add_library_version(db_session_factory, scope, created.id, bundle(body="Changed."))

    await mux_compat.update_agent(
        None,
        agent.ref.id,
        version=1,
        payload={"skills": [{"type": "custom", "skill_id": created.id}]},
        scope=scope,
        records=db_session_factory,
    )

    pinned = await pins(db_session_factory, scope, agent)
    assert [(pin.id, pin.version) for pin in pinned] == [(created.id, "2")], (
        "a turn loads only a concrete version"
    )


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
                settings=None,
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
                settings=None,
            )

    monkeypatch.setattr(selfhosted, "SKILL_MAX_BYTES", 500_000)
    monkeypatch.setattr(selfhosted, "TURN_SKILLS_MAX_BYTES", 800_000)
    assert await choose("helper/big") == "too_large"
    assert not isinstance(await choose("helper/next"), str)
    assert await choose("helper/next", (channel,)) == "too_large"


async def test_another_persons_agent_pins_a_library_skill_and_loads_it(
    db_session_factory: Factory, tmp_path: Path
) -> None:
    """A library version is the team's: any person's agent and channel take it, and turns load it."""
    tenant, _, writer, helper = await world(db_session_factory)
    async with db_session_factory() as db, db.begin():
        person = await make_account(db, tenant=await db.get_one(Tenant, tenant))
    scope = resource_scope(tenant_id=str(tenant), account_id=str(person.id))
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    stored = await catalog.put_library_skill(writer, skill_id="skill_lib", bundle=bundle("library"))
    pin = SkillRef(id="skill_lib", version=stored.version, source="custom")

    agent = await SelfHostedAgents(db_session_factory).update(
        scope, helper.ref, AgentPatch(skills=(pin,)), expected=helper.revision, key="pin"
    )
    loaded = await load_turn_skill_bundles(
        tmp_path, (pin,), scope=scope, catalog=catalog, agent=agent
    )
    async with db_session_factory() as db:
        choice = await choose_channel_skill(
            db,
            None,  # type: ignore[arg-type]
            tenant_id=tenant,
            channel_id="C1",
            skill="library",
            agent=ma_agent(id=agent.ref.id, name="helper"),
            current=(),
            platform="slack",
            platform_skills={},
            settings=None,
        )

    assert loaded == {("skill_lib", "1"): bundle("library")}, "the turn loads the library bundle"
    assert isinstance(choice, ChannelSkillChoice) and choice.owner_agent_name is None, (
        f"a channel adds it as a library skill with no owning agent: {choice}"
    )


async def test_pinning_an_anthropic_library_skill_copies_it_once(
    db_session_factory: Factory, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Pinned at `latest` on two agents, the version a Claude agent gets is copied once."""
    tenant, _, scope, helper = await world(db_session_factory)
    downloads: list[tuple[str, str]] = []

    async def latest(_client: object, _scope: object, ref: SkillRef) -> str:
        assert ref.source == "custom", ref
        return "7"

    async def download(_client: object, *, skill_id: str, version: str, scope: object) -> bytes:
        downloads.append((skill_id, version))
        return bundle("library").zip_bytes

    monkeypatch.setattr(session_skills, "latest_version", latest)
    monkeypatch.setattr(selfhosted, "download_skill_version", download)
    client = build_fake_anthropic(MARouter().dispatch)
    wanted = {"type": "custom", "skill_id": "skill_lib", "version": "latest"}

    await mux_compat.update_agent(
        client,
        helper.ref.id,
        version=helper.revision.local,
        payload={"skills": [wanted]},
        scope=scope,
        records=db_session_factory,
    )
    other = await mux_compat.create_owned_agent(
        client,
        AgentSpec(
            name="other",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=(SkillRef(id="skill_lib", source="custom"),),
        ),
        scope=scope,
        records=db_session_factory,
    )

    pin = SkillRef(id="skill_lib", version="7", source="custom")
    assert downloads == [("skill_lib", "7")], f"one download for both pins: {downloads}"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    for agent_id in (helper.ref.id, other.id):
        record = await SelfHostedAgents(db_session_factory).retrieve(
            scope, SelfHostedAgents(db_session_factory).record_ref(scope, agent_id)
        )
        assert record.spec.skills == (pin,), f"pinned at the concrete version: {record.spec}"
        loaded = await load_turn_skill_bundles(
            tmp_path, (pin,), scope=scope, catalog=catalog, agent=record
        )
        assert loaded == {("skill_lib", "7"): bundle("library")}, "its turn loads the copy"


async def test_a_record_agents_skills_are_named_from_the_catalog(
    db_session_factory: Factory,
) -> None:
    tenant, account, _scope, agent = await world(db_session_factory)
    added = await add(db_session_factory, tenant, agent, account, bundle())
    held = ma_agent(skills=[{"type": "custom", "skill_id": added.skill_id, "version": "1"}])
    router = MARouter()

    titles, truncated = await resolve_custom_skill_titles(
        build_fake_anthropic(router.dispatch),
        agents=[held],
        tenant_id=tenant,
        sessions=db_session_factory,
    )

    assert titles == {added.skill_id: "helper/notes"}
    assert truncated is False
