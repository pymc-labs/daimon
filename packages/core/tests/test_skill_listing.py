"""The skill library lists and reads the skills Daimon keeps for self-hosted agents."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, datetime

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import agent_github, skill_library, skill_library_files
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.authz import Subject, Surface
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_listing import find_library_row, library_rows
from daimon.core.skill_sync.orchestrator import sync_agent_skills
from daimon.core.skills.ingest import SkillBundle, bundle_from_files
from daimon.core.skills.selfhosted import catalog_of
from daimon.core.specs import SkillRepo
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.archives import make_tarball
from daimon.testing.builders import skill_listed
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef, Revision, SkillRef
from mux.contracts.resources import Agent, AgentPatch, AgentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Factory = async_sessionmaker[AsyncSession]
KEYLESS = AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)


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
        self.catalog = catalog_of(factory, tenant)
        self.actor = AgentActor(
            tenant_id=tenant,
            account_id=account,
            subject=Subject(is_admin=True, platform_user_id=str(account)),
            surface=Surface.WEB,
        )

    def deps(self, client: AsyncAnthropic = KEYLESS) -> AgentEditDeps:
        return AgentEditDeps(
            door_names=frozenset(), client=client, session_factory=self.factory, public_url=None
        )

    async def agent(self) -> Agent:
        spec = AgentSpec(name="helper", model=ModelRef(provider="selfhosted", id="gpt-6-luna"))
        return await self.records.create(self.scope, spec, key="create")

    async def pin(self, agent: Agent, *pins: SkillRef) -> None:
        await self.records.update(
            self.scope,
            agent.ref,
            AgentPatch(skills=pins),
            expected=Revision(local=agent.revision.local),
            key="pin",
        )


async def world(factory: Factory) -> World:
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    return World(factory, tenant.id, account.id)


async def test_a_keyless_install_lists_and_reads_its_library_and_agent_skills(
    db_session_factory: Factory,
) -> None:
    w = await world(db_session_factory)
    agent = await w.agent()
    for body in ("Write them down.", "Write them down, dated."):
        await w.catalog.put_library_skill(w.scope, skill_id="sh_skill_lib", bundle=notes(body))
    await w.pin(agent, SkillRef(id="sh_skill_lib", version="2"))

    listed = await skill_library.list_library(w.deps(), actor=w.actor, descriptions={})
    (skill,) = listed
    assert (skill.name, skill.source, skill.version) == ("notes", "custom", "2")
    assert [(use.kind, use.name, use.version) for use in skill.used_by] == [
        ("agent", "helper", "2")
    ]
    assert datetime.fromisoformat(skill.created_at) <= datetime.fromisoformat(skill.updated_at)

    detail = await skill_library.get_library_skill(
        w.deps(), actor=w.actor, skill_id="sh_skill_lib", descriptions={}
    )
    assert detail.description == "Take notes."
    files = await skill_library_files.read_library_files(
        w.deps(), actor=w.actor, skill_id="sh_skill_lib"
    )
    assert files.version == "2" and files.files[0].path == "SKILL.md"
    older = await skill_library_files.read_library_files(
        w.deps(), actor=w.actor, skill_id="sh_skill_lib", version="1"
    )
    assert older.files[0].content is not None and "dated" not in older.files[0].content
    versions = await skill_library.skill_versions(w.deps(), actor=w.actor, skill_id="sh_skill_lib")
    assert [v.version for v in versions] == ["2", "1"]
    assert all(v.created_at for v in versions)

    found = await find_library_row(
        KEYLESS,
        db_session_factory,
        tenant_id=w.tenant,
        display_title=f"{str(w.tenant)[:8]}-notes",
    )
    assert found is not None and found.id == "sh_skill_lib"


@pytest.mark.parametrize("guard", [nullcontext, without_anthropic], ids=["claude", "selfhosted"])
async def test_a_keyed_install_lists_anthropic_skills_and_keeps_its_row_over_a_copy(
    db_session_factory: Factory, guard: Callable[[], AbstractContextManager[object]]
) -> None:
    """A self-hosted reply on a keyed install reads the library a Claude reply reads."""
    w = await world(db_session_factory)
    title = f"{str(w.tenant)[:8]}-notes"
    await w.catalog.put_library_skill(w.scope, skill_id="sk_1", bundle=notes(), version="1")
    await w.catalog.put_library_skill(w.scope, skill_id="sh_skill_own", bundle=notes("Own."))
    router = MARouter()
    router.add(
        "GET",
        r"/v1/skills$",
        lambda _r, _m: list_response(
            [
                skill_listed(
                    id="sk_1",
                    display_title=title,
                    latest_version="3",
                    created_at="2026-04-21T00:00:00Z",
                    updated_at="2026-04-22T00:00:00Z",
                ).model_dump(mode="json")
            ]
        ),
    )

    with guard():
        rows, truncated = await library_rows(
            build_fake_anthropic(router.dispatch), db_session_factory, tenant_id=w.tenant
        )

    assert not truncated
    assert {(r.id, r.latest_version) for r in rows} == {("sk_1", "3"), ("sh_skill_own", "1")}


async def test_the_github_panel_shows_a_self_hosted_agents_repo_and_library_skills(
    db_session_factory: Factory,
) -> None:
    w = await world(db_session_factory)
    agent = await w.agent()
    await w.catalog.put_library_skill(w.scope, skill_id="sh_skill_lib", bundle=notes())
    tarball = make_tarball(
        {"r-main/deploy/SKILL.md": b"---\nname: deploy\ndescription: Ships.\n---\nShip it."}
    )
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=tarball))
    )
    with without_anthropic():
        report = await sync_agent_skills(
            principal_id=uuid.uuid4(),
            tenant_id=w.tenant,
            agent_name="helper",
            target_ma_agent_id=agent.ref.id,
            account_id=w.account,
            repos=[SkillRepo(url="https://github.com/o/r", branch="main", split=True)],
            sessionmaker=db_session_factory,
            fernet=make_fernet(),
            http_client=http,
            anthropic_client=KEYLESS,
        )
    assert report.synced == 1
    current = await w.records.retrieve(w.scope, agent.ref)
    await w.pin(current, *(current.spec.skills or ()), SkillRef(id="sh_skill_lib", version="1"))

    panel = await agent_github.get_panel(
        w.deps(), actor=w.actor, ma_agent_id=agent.ref.id, configured=False
    )

    by_title = {s.title: s for s in panel.skills}
    assert by_title["deploy"].origin == "repo"
    assert (by_title["deploy"].repo, by_title["deploy"].branch) == ("o/r", "main")
    library = by_title["notes"]
    assert (library.origin, library.version) == ("library", "1")
    assert library.updated_at is not None and library.updated_at.tzinfo is not None
    assert library.updated_at <= datetime.now(UTC)
