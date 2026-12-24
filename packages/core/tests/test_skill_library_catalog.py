"""The skill library's writes on Daimon's catalog: save, restore, fork, delete and GitHub import."""

from __future__ import annotations

import uuid

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import skill_library, skill_library_files
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject, Surface
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT, tenant_scoped_display_title
from daimon.core.defaults.owned import owned_scope
from daimon.core.mux_backend import resource_scope
from daimon.core.skills.attachments import delete_skill_unless_attached
from daimon.core.skills.ingest import SkillBundle, bundle_from_files
from daimon.core.skills.selfhosted import catalog_of
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.archives import make_tarball
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import Agent, AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Factory = async_sessionmaker[AsyncSession]
KEYLESS = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
SKILL = "sh_skill_lib"


def notes(body: str = "Write them down.") -> SkillBundle:
    return bundle_from_files(
        {"SKILL.md": f"---\nname: notes\ndescription: Take notes.\n---\n{body}".encode()}
    )


class World:
    def __init__(self, factory: Factory, tenant: uuid.UUID, account: uuid.UUID) -> None:
        self.factory = factory
        self.tenant = tenant
        self.account = account
        self.scope = resource_scope(tenant_id=str(tenant), account_id=str(account))
        self.records = SelfHostedAgents(factory)
        self.deps = AgentEditDeps(
            door_names=frozenset(), client=KEYLESS, session_factory=factory, public_url=None
        )
        self.actor = AgentActor(
            tenant_id=tenant,
            account_id=account,
            subject=Subject(is_admin=True, platform_user_id=str(account)),
            surface=Surface.WEB,
        )

    async def stored(self, skill_id: str = SKILL) -> list[str]:
        held = await catalog_of(self.factory, self.tenant).library_versions(self.scope, skill_id)
        return [v.version for v in held]

    async def agent(self, *pins: SkillRef) -> Agent:
        spec = AgentSpec(
            name="helper",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=pins,
            metadata={MA_METADATA_KEY_ACCOUNT: str(self.account)},
        )
        return await self.records.create(self.scope, spec, key="create")


async def world(factory: Factory) -> World:
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    w = World(factory, tenant.id, account.id)
    await catalog_of(factory, tenant.id).put_library_skill(w.scope, skill_id=SKILL, bundle=notes())
    return w


async def test_a_catalog_skill_is_saved_restored_and_forked(db_session_factory: Factory) -> None:
    w = await world(db_session_factory)
    edited: dict[str, str | None] = {
        "SKILL.md": "---\nname: notes\ndescription: Take notes.\n---\nDated."
    }

    saved = await skill_library_files.save_library_files(
        w.deps, actor=w.actor, skill_id=SKILL, files=edited, expected_version="1"
    )
    assert saved.version == "2"
    with pytest.raises(AgentEditError) as stale:
        await skill_library_files.save_library_files(
            w.deps, actor=w.actor, skill_id=SKILL, files=edited, expected_version="1"
        )
    assert stale.value.kind == "stale"

    restored = await skill_library_files.restore_library_version(
        w.deps, actor=w.actor, skill_id=SKILL, version="1"
    )
    assert restored.version == "3"
    again = await skill_library_files.read_library_files(w.deps, actor=w.actor, skill_id=SKILL)
    assert again.version == "3" and "Dated" not in (again.files[0].content or "")
    listed = await skill_library.skill_versions(w.deps, actor=w.actor, skill_id=SKILL)
    assert [v.version for v in listed] == ["3", "2", "1"]

    copy = await skill_library_files.fork_library_skill(
        w.deps, actor=w.actor, skill_id=SKILL, name="notes-copy"
    )
    assert copy.id.startswith("sh_skill_") and copy.id != SKILL
    assert await w.stored(copy.id) == ["1"]


async def test_a_catalog_skill_is_deleted_unless_a_self_hosted_agent_pins_it(
    db_session_factory: Factory,
) -> None:
    w = await world(db_session_factory)
    agent = await w.agent(SkillRef(id=SKILL, version="1"))

    with pytest.raises(AgentEditError, match="helper") as refused:
        await skill_library.delete_library_skill(w.deps, actor=w.actor, skill_id=SKILL)
    assert refused.value.kind == "conflict" and await w.stored() == ["1"]

    async with db_session_factory() as session, session.begin():
        gone = await delete_skill_unless_attached(
            KEYLESS,
            session,
            skill_id=SKILL,
            detach=True,
            scope=w.scope,
            records=db_session_factory,
        )
    assert gone.deleted and [a.name for a in gone.attachments.agents] == ["helper"]
    assert await w.stored() == []
    assert (await w.records.retrieve(w.scope, agent.ref)).spec.skills == ()


async def test_a_detach_writes_an_agent_no_one_owns_as_the_operator(
    db_session_factory: Factory,
) -> None:
    """A record `selfhosted init` or a convert made has no owner; the detach still reaches it."""
    w = await world(db_session_factory)
    owned = await w.agent(SkillRef(id=SKILL, version="1"))
    operator = owned_scope(w.tenant, None)
    seeded = await w.records.create(
        operator,
        AgentSpec(
            name="seeded",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            skills=(SkillRef(id=SKILL, version="1"),),
        ),
        key="seed",
    )

    async with db_session_factory() as session, session.begin():
        gone = await delete_skill_unless_attached(
            KEYLESS, session, skill_id=SKILL, detach=True, scope=w.scope, records=db_session_factory
        )

    assert gone.deleted and sorted(a.name for a in gone.attachments.agents) == ["helper", "seeded"]
    for agent in (owned, seeded):
        assert (await w.records.retrieve(operator, agent.ref)).spec.skills == (), agent.spec.name


async def test_a_catalog_skill_nobody_pins_is_deleted_with_an_agents_own(
    db_session_factory: Factory,
) -> None:
    w = await world(db_session_factory)
    await catalog_of(db_session_factory, w.tenant).put_skill(
        w.scope,
        skill_id="sh_skill_own",
        version="1",
        agent_name="helper",
        display_title=tenant_scoped_display_title(
            tenant_id=w.tenant, name="notes", agent_name="helper"
        ),
        bundle=notes(),
    )
    for skill_id in (SKILL, "sh_skill_own"):
        await skill_library.delete_library_skill(w.deps, actor=w.actor, skill_id=skill_id)
    assert await w.stored() == []
    assert await catalog_of(db_session_factory, w.tenant).list_skills(w.scope) == ()


async def test_a_github_import_stores_into_the_catalog_with_no_key(
    db_session_factory: Factory,
) -> None:
    w = await world(db_session_factory)

    async def import_repo(body: str) -> list[skill_library.SyncedSkill]:
        tarball = make_tarball(
            {
                "r-main/deploy/SKILL.md": (
                    f"---\nname: deploy\ndescription: Ships.\n---\n{body}".encode()
                )
            },
            mtime=1_700_000_000,
        )
        http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=tarball))
        )
        return await skill_library.sync_from_github(
            w.deps,
            http,
            actor=w.actor,
            url="https://github.com/o/r",
            branch="main",
            path="",
            max_tarball_bytes=1_000_000,
            max_tarball_decompressed_bytes=1_000_000,
        )

    assert [(s.name, s.action) for s in await import_repo("Ship it.")] == [("deploy", "created")]
    assert [(s.name, s.action) for s in await import_repo("Ship it twice.")] == [
        ("deploy", "updated")
    ]
    listed = {
        s.name: s for s in await skill_library.list_library(w.deps, actor=w.actor, descriptions={})
    }
    assert listed["deploy"].version == "2" and listed["deploy"].id.startswith("sh_skill_")
