"""A server skill reaches a self-hosted agent: stored in Daimon's catalog, pinned, repinned."""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER, without_anthropic
from daimon.core.authz import Subject, Surface
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
from daimon.core.mcp_skills.install import ServerSkill
from daimon.core.mcp_skills.manifest import SkillEntry, parse_entry
from daimon.core.mux_backend import resource_scope
from daimon.core.server_skills.anthropic import ManagedAgentsTarget
from daimon.core.server_skills.follows import agent_follows, apply_held_update
from daimon.core.server_skills.gate import manifest_digest
from daimon.core.server_skills.mirror import add_server_skill
from daimon.core.server_skills.node import skill_sync_deps
from daimon.core.server_skills.selfhosted import SelfHostedTarget
from daimon.core.server_skills.sync import SyncDeps, TargetError, check_mirror
from daimon.core.skills.ingest import bundle_from_files
from daimon.core.stores import server_skills as store
from daimon.core.stores.domain import ServerSkillRow
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.testing.factories import make_account, make_held_update, make_tenant
from daimon.testing.mcp_skills import SkillsServer, skill_md
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Factory = async_sessionmaker[AsyncSession]
NOW = datetime(2026, 1, 1, tzinfo=UTC)
NAME = "notes"


def keyless() -> tuple[AsyncAnthropic, list[str]]:
    """A client with the placeholder key that records, and refuses, every request."""
    seen: list[str] = []

    def refuse(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(401, json={"error": {"type": "authentication_error"}})

    client = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(refuse)),
    )
    return client, seen


@asynccontextmanager
async def _unlocked() -> AsyncIterator[None]:
    yield


class Upstream:
    def __init__(self) -> None:
        self.server = SkillsServer(skills={NAME: {"SKILL.md": skill_md(NAME)}})

    def served(self) -> ServerSkill:
        raw = self.server.entries()[0]
        entry = parse_entry(raw)
        assert entry is not None
        return ServerSkill(entry=entry, files=dict(self.server.skills[NAME]))

    async def entry(self, mirror: ServerSkillRow) -> SkillEntry | None:
        return self.served().entry

    async def fetch(self, mirror: ServerSkillRow) -> ServerSkill:
        return self.served()


async def _team(factory: Factory) -> tuple[uuid.UUID, AgentActor]:
    async with factory() as db, db.begin():
        tenant = await make_tenant(db)
        editor = await make_account(db, tenant=tenant)
    actor = AgentActor(
        tenant_id=tenant.id,
        account_id=editor.id,
        subject=Subject(is_admin=True),
        surface=Surface.WEB,
    )
    return tenant.id, actor


async def _agent(
    factory: Factory, actor: AgentActor, name: str, pin: SkillRef, provider: str = "selfhosted"
) -> str:
    created = await SelfHostedAgents(factory).create(
        actor.scope(),
        AgentSpec(
            name=name,
            model=ModelRef(provider=provider, id="gpt-6-luna"),
            skills=(pin,),
            metadata={MA_METADATA_KEY_ACCOUNT: str(actor.account_id)},
        ),
        key=f"create-{name}",
    )
    return created.ref.id


async def _pins(factory: Factory, actor: AgentActor, agent_id: str) -> tuple[SkillRef, ...]:
    store_ = SelfHostedAgents(factory)
    agent = await store_.retrieve(actor.scope(), store_.record_ref(actor.scope(), agent_id))
    return agent.spec.skills or ()


async def test_a_server_skill_without_an_anthropic_key_reaches_a_self_hosted_agent(
    db_session_factory: Factory,
) -> None:
    """Added, pinned and updated with no Anthropic key: v2 is stored and the follower moves."""
    client, requests = keyless()
    tenant, actor = await _team(db_session_factory)
    deps = AgentEditDeps(
        door_names=frozenset(), client=client, session_factory=db_session_factory, public_url=None
    )
    upstream = Upstream()

    with without_anthropic():
        ref = await add_server_skill(
            deps, actor=actor, server="data", fetched=upstream.served(), now=NOW
        )
        assert (ref.id.startswith("sh_skill_"), ref.version) == (True, "1")
        async with db_session_factory() as session:
            mirror = await store.find_mirror(
                session, tenant_id=tenant, server="data", uri=upstream.served().entry.uri
            )
            assert mirror is not None
            held = await store.list_deployments(session, mirror.id)
        assert {k: v.version for k, v in held.items()} == {"selfhosted": "1"}, (
            "the keyless mirror has only the catalog's copy"
        )
        again = await add_server_skill(
            deps, actor=actor, server="data", fetched=upstream.served(), now=NOW
        )
        assert again == ref, "adding it again returns the same skill"

        follows = await _agent(
            db_session_factory, actor, "follows", SkillRef(id=ref.id, version="1", source="custom")
        )
        pins = await _agent(
            db_session_factory, actor, "pins", SkillRef(id=ref.id, version="1", source="custom")
        )
        async with db_session_factory.begin() as session:
            await store.set_follow(
                session, tenant_id=tenant, agent_id=pins, skill_id=ref.id, follow=False, now=NOW
            )

        upstream.server.skills[NAME]["guide.md"] = b"More.\n"
        sync = skill_sync_deps(
            node=SimpleNamespace(server=SimpleNamespace(name="data")),  # pyright: ignore[reportArgumentType]
            exchange=SimpleNamespace(sessionmaker=db_session_factory),  # pyright: ignore[reportArgumentType]
            shared=None,
            edit=deps,
            now=lambda: NOW,
        )
        assert [t.provider for t in sync.targets] == ["selfhosted"], (
            "no Claude target without a key"
        )
        sync = SyncDeps(
            server="data",
            sessionmaker=db_session_factory,
            upstream=lambda _mirror: upstream,
            targets=sync.targets,
            lock=lambda _mirror: _unlocked(),
            now=sync.now,
        )
        assert await check_mirror(sync, mirror.id) == "updated"
        assert await check_mirror(sync, mirror.id) == "unchanged", "a second check stores nothing"

    assert requests == [], "no request reached Anthropic"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    versions = await catalog.library_versions(actor.scope(), ref.id)
    assert [v.version for v in versions] == ["1", "2"]
    assert "guide.md" in versions[-1].bundle.preview.model_dump_json(), "v2 holds the new file"
    assert [p.version for p in await _pins(db_session_factory, actor, follows)] == ["2"]
    assert [p.version for p in await _pins(db_session_factory, actor, pins)] == ["1"], (
        "an agent that keeps its version stays"
    )


async def _mirror(factory: Factory, tenant: uuid.UUID, skill_id: str) -> Any:
    files = {"SKILL.md": skill_md(NAME)}
    manifest = {p: hashlib.sha256(b).hexdigest() for p, b in files.items()}
    async with factory.begin() as session:
        return await store.create_mirror(
            session,
            tenant_id=tenant,
            server="data",
            uri=SkillsServer.uri(NAME),
            name=NAME,
            skill_id=skill_id,
            version_label=None,
            digest=manifest_digest(manifest),
            manifest=manifest,
            allowed_tools=None,
            added_by_account_id=None,
            now=NOW,
        )


async def test_a_claude_library_skill_is_stored_at_the_version_claude_agents_get(
    db_session_factory: Factory,
) -> None:
    """With a key the catalog copy shares the Claude version, and waits until it exists."""
    tenant, actor = await _team(db_session_factory)
    mirror = await _mirror(db_session_factory, tenant, "skill_1")
    target = SelfHostedTarget(db_session_factory, SimpleNamespace())  # pyright: ignore[reportArgumentType]
    bundle = bundle_from_files({"SKILL.md": skill_md(NAME)})

    with pytest.raises(TargetError):
        await target.publish(mirror, bundle)

    async with db_session_factory.begin() as session:
        await store.put_deployment(
            session,
            mirror_id=mirror.id,
            tenant_id=tenant,
            provider="managed_agents",
            digest=mirror.digest,
            version="1759",
            now=NOW,
        )
    assert await target.publish(mirror, bundle) == "1759"
    assert await target.publish(mirror, bundle) == "1759", "the same version is not stored twice"
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    stored = await catalog.get_library_skill(actor.scope(), "skill_1", "1759")
    assert stored is not None and stored.bundle == bundle


async def test_claude_does_not_serve_a_skill_daimon_keeps_itself() -> None:
    mine: Any = SimpleNamespace(skill_id="sh_skill_1")
    theirs: Any = SimpleNamespace(skill_id="skill_1")
    claude = ManagedAgentsTarget(client=None)  # pyright: ignore[reportArgumentType]
    assert (claude.serves(mine), claude.serves(theirs)) == (False, True)


@pytest.mark.parametrize("provider", ["selfhosted", "openai"])
async def test_following_moves_a_self_hosted_agent_by_its_own_provider(
    db_session_factory: Factory, provider: str
) -> None:
    """The editor's follow state and an applied update read the catalog deployment, for any
    record Daimon keeps: the catalog target is the one that lists them."""
    client, requests = keyless()
    tenant, actor = await _team(db_session_factory)
    deps = AgentEditDeps(
        door_names=frozenset(), client=client, session_factory=db_session_factory, public_url=None
    )
    mirror = await _mirror(db_session_factory, tenant, "sh_skill_1")
    catalog = PostgresNeutralCatalog(
        db_session_factory, provider="selfhosted", account_scope_id=str(tenant)
    )
    scope = resource_scope(tenant_id=str(tenant))
    for version, body in (("1", "Do notes.\n"), ("2", "Do more notes.\n")):
        files = {"SKILL.md": skill_md(NAME).replace(b"Do notes.\n", body.encode())}
        await catalog.put_library_skill(
            scope, skill_id="sh_skill_1", bundle=bundle_from_files(files), version=version
        )
    agent_id = await _agent(
        db_session_factory,
        actor,
        "held",
        SkillRef(id="sh_skill_1", version="1", source="custom"),
        provider=provider,
    )
    async with db_session_factory.begin() as session:
        await store.put_deployment(
            session,
            mirror_id=mirror.id,
            tenant_id=tenant,
            provider="selfhosted",
            digest=mirror.digest,
            version="2",
            now=NOW,
        )
        await make_held_update(
            session,
            tenant_id=tenant,
            agent_id=agent_id,
            skill_id="sh_skill_1",
            digest=mirror.digest,
        )

    seen = await agent_follows(deps, actor=actor, agent_id=agent_id)
    assert seen["sh_skill_1"].version == "2", "the version agents can be pinned to is the catalog's"
    await apply_held_update(deps, actor=actor, agent_id=agent_id, skill_id="sh_skill_1")
    assert [p.version for p in await _pins(db_session_factory, actor, agent_id)] == ["2"]
    assert requests == []
    attached = await SelfHostedTarget(db_session_factory, client).attached(mirror)
    assert [a.agent_id for a in attached] == [agent_id], "one target lists the record"
