"""GitHub skills of a self-hosted agent: kept in Daimon's catalog, pinned on its record, no provider."""

from __future__ import annotations

import uuid
from pathlib import Path

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_sync.orchestrator import SyncReport, sync_agent_skills
from daimon.core.skills.ingest import bundle_from_files
from daimon.core.skills.selfhosted import is_selfhosted_skill
from daimon.core.specs import SkillRepo
from daimon.core.stores.agent_rekey import rekey_agent
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.user_skills import list_user_skills_for_agent, upsert_user_skill
from daimon.core.turn.selfhosted_tools import load_turn_skill_bundles
from daimon.testing.archives import make_tarball
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import AgentPatch, AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Factory = async_sessionmaker[AsyncSession]
REPO = SkillRepo(url="https://github.com/o/r", branch="main", split=True)


def skill_file(name: str, body: str = "Do it.") -> bytes:
    return f"---\nname: {name}\ndescription: Does {name}.\n---\n{body}".encode()


def repo_tarball(**skills: str) -> bytes:
    return make_tarball(
        {f"r-main/{name}/SKILL.md": skill_file(name, body) for name, body in skills.items()}
    )


async def sync(
    factory: Factory,
    tarball: bytes,
    *,
    tenant: uuid.UUID,
    account: uuid.UUID | None,
    agent_name: str = "helper",
    record_id: str | None = None,
) -> SyncReport:
    """One sync with no Anthropic key: any call to Anthropic fails the test."""
    http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=tarball))
    )
    with without_anthropic():
        return await sync_agent_skills(
            principal_id=uuid.uuid4(),
            tenant_id=tenant,
            agent_name=agent_name,
            target_ma_agent_id=record_id,
            account_id=account,
            repos=[REPO],
            sessionmaker=factory,
            fernet=make_fernet(),
            http_client=http,
            anthropic_client=AsyncAnthropic(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER),
        )


async def world(factory: Factory, provider: str = "selfhosted"):
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    scope = resource_scope(tenant_id=str(tenant.id), account_id=str(account.id))
    records = SelfHostedAgents(factory)
    agent = await records.create(
        scope,
        AgentSpec(name="helper", model=ModelRef(provider=provider, id="gpt-6-luna")),
        key="create",
    )
    return tenant.id, account.id, scope, records, agent


@pytest.mark.parametrize("provider", ["selfhosted", "openai"])
async def test_repo_skills_are_stored_pinned_versioned_and_unpinned(
    db_session_factory: Factory, tmp_path: Path, provider: str
) -> None:
    """With no Anthropic key, by name or by id, a sync pins the repo's skills and follows it."""
    tenant, account, scope, records, agent = await world(db_session_factory, provider)

    first = await sync(
        db_session_factory, repo_tarball(a="one", b="two"), tenant=tenant, account=account
    )
    pinned = (await records.retrieve(scope, agent.ref)).spec.skills or ()
    assert (first.synced, first.failed_uploads, first.attach_failures) == (2, [], [])
    assert [(pin.version, is_selfhosted_skill(pin.id)) for pin in pinned] == [("1", True)] * 2

    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    loaded = await load_turn_skill_bundles(
        tmp_path,
        pinned,
        scope=scope,
        catalog=catalog,
        agent=await records.retrieve(scope, agent.ref),
    )
    assert sorted(bundle.preview.name for bundle in loaded.values()) == ["a", "b"]

    # A later sync by id, with no person given, writes as the account the skills already name.
    again = await sync(
        db_session_factory,
        repo_tarball(a="one", b="two"),
        tenant=tenant,
        account=None,
        record_id=agent.ref.id,
    )
    assert (again.synced, again.updated) == (0, 0), "unchanged skills write nothing"

    changed = await sync(
        db_session_factory,
        repo_tarball(a="one, changed"),
        tenant=tenant,
        account=None,
        record_id=agent.ref.id,
    )
    current = (await records.retrieve(scope, agent.ref)).spec.skills or ()
    async with db_session_factory() as db:
        rows = await list_user_skills_for_agent(
            db,
            tenant_id=tenant,
            principal_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id=agent.ref.id),
            agent_name="helper",
        )
    assert (changed.updated, changed.deleted) == (1, 1)
    assert current == (SkillRef(id=pinned[0].id, version="2"),), "a is at version 2, b is unpinned"
    held = {row.skill_id for row in await catalog.list_skills(scope)}
    assert held == {current[0].id}, "b's versions go with it, as no other agent holds them"
    assert [(row.name, row.anthropic_latest_version, row.added_by_account_id) for row in rows] == [
        ("a", "2", account)
    ]


async def test_a_sync_needs_a_person_to_write_the_first_skills_as(
    db_session_factory: Factory,
) -> None:
    tenant, _, _, _, _ = await world(db_session_factory)

    with pytest.raises(DaimonError, match="person's account"):
        await sync(db_session_factory, repo_tarball(a="one"), tenant=tenant, account=None)


@pytest.mark.parametrize("name", ["a", "my_notes"], ids=["plain", "underscore"])
@pytest.mark.parametrize("library", [False, True], ids=["person", "library"])
async def test_a_resync_after_a_convert_updates_the_skills_the_convert_copied(
    db_session_factory: Factory, library: bool, name: str
) -> None:
    """The Claude agent's ledger follows it to the record, naming the copy's owner as writer,
    so another person's resync versions the copied skill instead of refusing its name. A
    team library copy (a convert with no person) gets its next version in the library."""
    tenant, account, scope, records, agent = await world(db_session_factory)
    async with db_session_factory() as db, db.begin():
        other = await make_account(db, tenant=await get_tenant(db, tenant))
        await upsert_user_skill(
            db,
            tenant_id=tenant,
            principal_id=derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_ma1"),
            agent_name="helper",
            name=name,
            source_repo_url=REPO.url,
            source_repo_branch="main",
            source_path="",
            content_hash="claude",
            anthropic_id="skill_a",
            anthropic_latest_version="1",
        )
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    bundle = bundle_from_files({"SKILL.md": skill_file(name)}, stored=True)
    if library:
        await catalog.put_library_skill(scope, skill_id="skill_a", bundle=bundle, version="1")
    else:
        await catalog.put_skill(
            scope,
            skill_id="skill_a",
            version="1",
            agent_name="helper",
            display_title=name,
            bundle=bundle,
        )
    pin = SkillRef(id="skill_a", version="1", source="custom")
    await records.update(
        scope, agent.ref, AgentPatch(skills=(pin,)), expected=agent.revision, key="pin"
    )
    async with db_session_factory() as db, db.begin():
        await rekey_agent(db, tenant_id=tenant, old_id="agent_ma1", new_id=agent.ref.id)

    report = await sync(
        db_session_factory,
        repo_tarball(**{name: "changed"}),
        tenant=tenant,
        account=other.id,
        record_id=agent.ref.id,
    )

    pinned = (await records.retrieve(scope, agent.ref)).spec.skills
    assert (report.updated, report.failed_uploads) == (1, []), f"versioned: {report}"
    assert pinned == (SkillRef(id="skill_a", version="2"),), f"the same skill: {pinned}"
    read = catalog.get_library_skill if library else catalog.get_skill
    assert await read(scope, "skill_a", "2") is not None, "kept where the copy is"
