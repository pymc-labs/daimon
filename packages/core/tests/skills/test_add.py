"""add_agent_skill against a fake MA transport and a real ledger."""

from __future__ import annotations

import ast
import asyncio
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import httpx
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.skills import VersionCreateResponse
from daimon.core.agent_ownership import add_agent_co_owner, record_agent_creator
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_CONVERTED_FROM,
    MA_METADATA_KEY_READER_OF,
    MA_METADATA_KEY_READER_SOURCE,
    MA_METADATA_KEY_TENANT,
    build_metadata,
    is_reader_variant_of,
    tenant_scoped_display_title,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.neutral_resources import _NeutralSkillAddHost
from daimon.core.skill_zip import MAX_UNCOMPRESSED_BYTES
from daimon.core.skills.add import (
    AgentRecheck,
    _AnthropicSkillAddHost,
    add_agent_skill,
    fetch_attachment,
    fetch_repo_skill,
    fetch_teams_attachment,
    read_local_skill,
    repo_origin,
)
from daimon.core.skills.ingest import SkillIngestError, bundle_from_markdown
from daimon.core.skills.write_lock import skill_write_lock
from daimon.core.stores.neutral_catalog import AgentRevision
from daimon.core.stores.user_skills import load_user_skill, upsert_user_skill
from daimon.testing.archives import make_tarball
from daimon.testing.builders import skill_listed
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef, ResourceRef, Revision, SkillRef
from mux.contracts.resources import Agent, AgentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_TS = "2026-04-21T00:00:00Z"
_TOOLSET = {
    "type": "agent_toolset_20260401",
    "configs": [],
    "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
}


def _md(body: str = "Write them down.") -> str:
    return f"---\nname: notes\ndescription: Take meeting notes.\n---\n{body}\n"


def _skill(skill_id: str, title: str) -> dict[str, Any]:
    return skill_listed(
        id=skill_id, display_title=title, created_at=_TS, updated_at=_TS
    ).model_dump(mode="json")


@dataclass
class _FakeMA:
    agent: BetaManagedAgentsAgent
    skills: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    others: list[BetaManagedAgentsAgent] = field(default_factory=list[BetaManagedAgentsAgent])
    created_titles: list[str] = field(default_factory=list[str])
    versions: list[str] = field(default_factory=list[str])
    updates: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    # An other agent's version 1, when it differs from the agent now (None: unreadable).
    born: dict[str, BetaManagedAgentsAgent | None] = field(
        default_factory=dict[str, BetaManagedAgentsAgent | None]
    )

    def router(self) -> MARouter:
        router = MARouter()
        router.add("GET", r"/v1/skills", lambda _r, _m: list_response(self.skills))
        router.add("POST", r"/v1/skills", self._create)
        router.add("POST", r"/v1/skills/(?P<id>[^/]+)/versions", self._version)
        router.add("GET", rf"/v1/agents/{self.agent.id}", self._agent)
        router.add(
            "GET",
            r"/v1/agents",
            lambda _r, _m: list_response(
                [a.model_dump(mode="json") for a in (self.agent, *self.others)]
            ),
        )
        router.add("GET", r"/v1/agents/(?P<id>[^/]+)", self._other)
        router.add("POST", rf"/v1/agents/{self.agent.id}", self._update)
        return router

    def _other(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        found = next(a for a in self.others if a.id == match["id"])
        if request.url.params.get("version") == "1" and found.id in self.born:
            first = self.born[found.id]
            if first is None:
                error = {"type": "not_found_error", "message": "no such version"}
                return httpx.Response(404, json={"type": "error", "error": error})
            found = first
        return httpx.Response(200, json=found.model_dump(mode="json"))

    def _create(self, request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        found = re.search(rb'name="display_title"\r\n\r\n([^\r]+)', request.content)
        assert found is not None, "skills.create must send a display_title"
        title = found.group(1).decode()
        self.created_titles.append(title)
        created = _skill(f"sk_{len(self.skills)}", title)
        self.skills.append(created)
        return httpx.Response(200, json=created)

    def _version(self, _r: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.versions.append(match["id"])
        return httpx.Response(
            200,
            json=VersionCreateResponse(
                id="ver_2",
                skill_id=match["id"],
                version="2",
                type="skill_version",
                name="SKILL.zip",
                directory="/",
                description="",
                created_at=_TS,
            ).model_dump(mode="json"),
        )

    def _agent(self, _r: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=self.agent.model_dump(mode="json"))

    def _update(self, request: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        body = json.loads(request.content)
        self.updates.append(body)
        return httpx.Response(200, json=self.agent.model_dump(mode="json"))


async def _add(
    fake: _FakeMA,
    factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    text: str | None = None,
    added_by: uuid.UUID | None = None,
    recheck: AgentRecheck | None = None,
    attach: bool = True,
    agent_name: str = "agent",
):
    async def allow(_fresh: BetaManagedAgentsAgent) -> None:
        return None

    return await add_agent_skill(
        build_fake_anthropic(fake.router().dispatch),
        factory,
        tenant_id=tenant_id,
        agent=fake.agent,
        agent_name=agent_name,
        bundle=bundle_from_markdown(text or _md()),
        origin="pasted",
        added_by_account_id=added_by,
        recheck=recheck or allow,
        attach=attach,
    )


async def test_new_skill_is_uploaded_agent_scoped_recorded_and_attached(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id))

    result = await _add(fake, db_session_factory, tenant.id, added_by=account.id)

    assert (result.action, result.newly_attached) == ("created", True)
    assert fake.created_titles == [
        tenant_scoped_display_title(tenant_id=tenant.id, name="notes", agent_name="agent")
    ], "an added skill is always agent-scoped, never the shared library"
    (update,) = fake.updates
    assert update["skills"] == [{"type": "custom", "skill_id": result.skill_id}]
    assert _TOOLSET["type"] in {tool["type"] for tool in update["tools"]}, (
        "a skill needs the base toolset, so attaching adds it"
    )
    row = await load_user_skill(
        db_session,
        tenant_id=tenant.id,
        principal_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1"),
        agent_name="agent",
        name="notes",
    )
    assert row is not None
    assert (row.source, row.origin, row.added_by_account_id) == ("upload", "pasted", account.id)
    assert row.source_repo_url == "", "no repo owns it, so no repo sync deletes it"


async def test_a_skill_added_without_attaching_leaves_the_agent_alone(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id))

    result = await _add(fake, db_session_factory, tenant.id, attach=False)

    assert result.action == "created" and fake.created_titles, "the skill is still published"
    assert fake.updates == [], "the caller pins it in a draft; the agent changes on apply"


async def test_re_adding_pushes_a_version_only_when_the_content_changed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, tools=[_TOOLSET]))
    first = await _add(fake, db_session_factory, tenant.id)
    fake.agent = ma_agent(
        id="ag_1",
        name="agent",
        tenant_id=tenant.id,
        tools=[_TOOLSET],
        skills=[{"type": "custom", "skill_id": first.skill_id, "version": "1"}],
    )

    same = await _add(fake, db_session_factory, tenant.id)
    changed = await _add(fake, db_session_factory, tenant.id, text=_md("Write them twice."))

    assert (same.action, same.newly_attached) == ("unchanged", False)
    assert (changed.action, changed.skill_id) == ("updated", first.skill_id)
    assert fake.versions == [first.skill_id], "only the changed content is pushed"
    assert len(fake.created_titles) == 1, "re-adding never duplicates the skill"
    assert "tools" not in fake.updates[0], "an agent with the base toolset keeps its tools"


async def test_re_adding_a_deleted_skill_uploads_a_new_one_instead_of_its_old_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A completed delete forgets the upload, so identical content never re-pins the gone id."""
    from daimon.core.skills.attachments import delete_skill_unless_attached

    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, tools=[_TOOLSET]))
    first = await _add(fake, db_session_factory, tenant.id)
    fake.agent = ma_agent(
        id="ag_1",
        name="agent",
        tenant_id=tenant.id,
        tools=[_TOOLSET],
        skills=[{"type": "custom", "skill_id": first.skill_id, "version": "1"}],
    )
    router = fake.router()
    router.add("GET", r"/v1/skills/[^/]+/versions", lambda _r, _m: list_response([]))

    def delete(_r: httpx.Request, match: re.Match[str]) -> httpx.Response:
        fake.skills = [skill for skill in fake.skills if skill["id"] != match["id"]]
        fake.agent = ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, tools=[_TOOLSET])
        return httpx.Response(200, json={"id": match["id"], "type": "skill_deleted"})

    router.add("DELETE", r"/v1/skills/(?P<id>[^/]+)", delete)
    async with db_session_factory() as session, session.begin():
        outcome = await delete_skill_unless_attached(
            build_fake_anthropic(router.dispatch), session, skill_id=first.skill_id, detach=True
        )
    assert outcome.deleted

    again = await _add(fake, db_session_factory, tenant.id)

    assert again.action == "created" and len(fake.created_titles) == 2, (
        "a new skill, not the old id"
    )
    assert fake.updates[-1]["skills"] == [{"type": "custom", "skill_id": again.skill_id}]


async def test_a_skill_from_the_agents_skill_repo_is_not_replaced(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id))
    await upsert_user_skill(
        db_session,
        tenant_id=tenant.id,
        principal_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1"),
        agent_name="agent",
        name="notes",
        source_repo_url="https://github.com/o/r",
        source_repo_branch="main",
        source_path="notes",
        content_hash="h",
        anthropic_id="sk_repo",
        anthropic_latest_version="1",
    )

    with pytest.raises(SkillIngestError, match="comes from the skill repo"):
        await _add(fake, db_session_factory, tenant.id)
    assert fake.created_titles == [] and fake.updates == []


async def test_a_shared_skill_of_the_same_name_is_never_shadowed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    shared = tenant_scoped_display_title(tenant_id=tenant.id, name="notes", agent_name=None)
    fake = _FakeMA(
        agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id),
        skills=[_skill("sk_shared", shared)],
    )

    with pytest.raises(SkillIngestError, match="shared or built-in"):
        await _add(fake, db_session_factory, tenant.id)
    assert fake.created_titles == [] and fake.versions == [], "the shared skill is untouched"


async def test_an_agent_at_the_skill_cap_is_refused_before_uploading(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    full = [
        {"type": "custom", "skill_id": f"sk_{i}", "version": "1"} for i in range(AGENT_SKILL_CAP)
    ]
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, skills=full))

    with pytest.raises(SkillIngestError, match="Remove one first"):
        await _add(fake, db_session_factory, tenant.id)
    assert fake.created_titles == []


async def test_a_recheck_on_the_fresh_agent_refuses_before_the_upload_and_the_attach(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """A pin or a share added after the caller's check still stops the write."""
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id))
    seen: list[str] = []

    async def refuse(fresh: BetaManagedAgentsAgent) -> None:
        seen.append(fresh.id)
        raise SkillIngestError("pinned since")

    with pytest.raises(SkillIngestError, match="pinned since"):
        await _add(fake, db_session_factory, tenant.id, recheck=refuse)
    assert seen == ["ag_1"] and fake.created_titles == [], "refused before uploading"

    async def refuse_second(fresh: BetaManagedAgentsAgent) -> None:
        seen.append(fresh.id)
        if len(seen) > 2:
            raise SkillIngestError("shared since")

    with pytest.raises(SkillIngestError, match="shared since"):
        await _add(fake, db_session_factory, tenant.id, recheck=refuse_second)
    assert fake.updates == [], "refused at the attach, on the agent as it is then"


async def test_an_agent_skill_write_uses_the_agent_id_for_its_lock(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as session:
        tenant = await make_tenant(session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="display-name", tenant_id=tenant.id))
    passed_lock = asyncio.Event()

    async def recheck(_fresh: BetaManagedAgentsAgent) -> None:
        passed_lock.set()

    async with skill_write_lock(
        factory, tenant_id=tenant.id, skill_id=f"agent:{fake.agent.id}/notes"
    ):
        writer = asyncio.create_task(
            _add(fake, factory, tenant.id, agent_name="recorded-name", recheck=recheck)
        )
        with suppress(TimeoutError):
            await asyncio.wait_for(passed_lock.wait(), 0.2)
        passed_before_release = passed_lock.is_set()
    result = await writer
    assert not passed_before_release, "another name for the same agent must not bypass its lock"
    assert passed_lock.is_set() and result.action == "created"


async def test_an_agent_that_attaches_the_skill_during_the_add_stops_the_new_version(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The sharing check runs after the fresh read, right before the version push."""
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id))
    first = await _add(fake, db_session_factory, tenant.id)
    held = [{"type": "custom", "skill_id": first.skill_id, "version": "1"}]
    fake.agent = ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, skills=held)

    async def attach_elsewhere(fresh: BetaManagedAgentsAgent) -> None:
        fake.others = [ma_agent(id="ag_2", name="other", tenant_id=tenant.id, skills=held)]

    with pytest.raises(SkillIngestError, match="also attached to another agent"):
        await _add(
            fake, db_session_factory, tenant.id, text=_md("A new body."), recheck=attach_elsewhere
        )
    assert fake.versions == [], "no version reaches the other agent"


async def _repo_skill(files: dict[str, bytes], path: str):
    tarball = make_tarball(files)
    transport = httpx.MockTransport(lambda _r: httpx.Response(200, content=tarball))
    async with httpx.AsyncClient(transport=transport) as http:
        return await fetch_repo_skill(
            http,
            url="https://github.com/o/r",
            branch="main",
            path=path,
            token=None,
            max_tarball_bytes=10_000_000,
            max_tarball_decompressed_bytes=10_000_000,
        )


async def test_a_repo_folder_or_the_repos_only_skill_is_read() -> None:
    files = {
        "r-main/README.md": b"repo",
        "r-main/skills/notes/SKILL.md": _md().encode(),
        "r-main/skills/notes/tool.py": b"print(1)\n",
    }
    for path in ("skills/notes", ""):
        preview = (await _repo_skill(files, path)).preview
        assert (preview.files, preview.scripts) == (["SKILL.md", "tool.py"], ["tool.py"])


async def test_a_repo_path_that_escapes_or_holds_two_skills_is_refused() -> None:
    files = {
        "r-main/a/SKILL.md": _md().encode(),
        "r-main/b/SKILL.md": _md().encode(),
    }
    with pytest.raises(SkillIngestError, match="holds 2 skills"):
        await _repo_skill(files, "")
    with pytest.raises(SkillIngestError, match="not a folder"):
        await _repo_skill(files, "../..")


async def test_an_attachment_is_fetched_without_following_redirects() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"location": "http://169.254.169.254/"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        with pytest.raises(httpx.HTTPStatusError):
            await fetch_attachment(http, "https://cdn.discordapp.com/a/b/s.zip")


_SHAREPOINT = "https://contoso.sharepoint.com/personal/a/_layouts/15/download.aspx?UniqueId=1"


async def _teams_fetch(url: str, routes: dict[str, httpx.Response]) -> tuple[list[str], object]:
    """GETs made and the result (or the error) of fetching `url` through `routes`."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        assert "authorization" not in request.headers, "the link authorises itself"
        return routes.get(str(request.url), httpx.Response(404))

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        try:
            return seen, await fetch_teams_attachment(http, url)
        except SkillIngestError as exc:
            return seen, exc


async def test_a_teams_file_downloads_from_sharepoint_named_by_its_disposition() -> None:
    disposition = {"content-disposition": "attachment; filename*=UTF-8''notes%20v2.md"}
    graph = "https://graph.microsoft.com/v1.0/drives/d/items/i/content"
    routes = {
        graph: httpx.Response(302, headers={"location": _SHAREPOINT}),
        _SHAREPOINT: httpx.Response(200, headers=disposition, content=_md().encode()),
    }

    seen, fetched = await _teams_fetch(graph, routes)

    assert fetched == (_md().encode(), "notes v2.md")
    assert seen == [graph, _SHAREPOINT], "a Graph link may hand over to SharePoint"


@pytest.mark.parametrize(
    "url",
    [
        "http://contoso.sharepoint.com/sites/a/skill.zip",
        "https://contoso.sharepoint.com.evil.example/skill.zip",
        "https://files.example/skill.zip",
    ],
)
async def test_a_teams_file_comes_only_over_https_from_sharepoint_or_graph(url: str) -> None:
    seen, refused = await _teams_fetch(url, {})

    assert isinstance(refused, SkillIngestError) and "not a Teams file host" in str(refused)
    assert seen == [], "nothing is requested"


async def test_a_teams_download_never_follows_a_redirect_off_those_hosts() -> None:
    evil = "https://evil.example/skill.zip"
    routes = {_SHAREPOINT: httpx.Response(302, headers={"location": evil})}

    seen, refused = await _teams_fetch(_SHAREPOINT, routes)

    assert isinstance(refused, SkillIngestError) and "evil.example" in str(refused)
    assert seen == [_SHAREPOINT]


async def test_a_teams_file_of_the_wrong_kind_or_size_is_refused() -> None:
    iso = {"content-disposition": 'attachment; filename="disk.iso"'}
    big = MAX_UNCOMPRESSED_BYTES + 1
    zip_url = "https://contoso.sharepoint.com/sites/a/Shared%20Documents/skill.zip"

    _, wrong = await _teams_fetch(_SHAREPOINT, {_SHAREPOINT: httpx.Response(200, headers=iso)})
    _, huge = await _teams_fetch(zip_url, {zip_url: httpx.Response(200, content=b"0" * big)})

    assert isinstance(wrong, SkillIngestError) and "upload a SKILL.md or a .zip" in str(wrong)
    assert isinstance(huge, SkillIngestError) and "at most" in str(huge), "named by its path"


async def test_a_skill_a_fork_shares_is_never_given_a_new_version(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, tools=[_TOOLSET]))
    first = await _add(fake, db_session_factory, tenant.id)
    held = [{"type": "custom", "skill_id": first.skill_id, "version": "1"}]
    fake.agent = ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, skills=held)
    fake.others = [ma_agent(id="ag_2", name="agent-fork", tenant_id=tenant.id, skills=held)]

    with pytest.raises(SkillIngestError, match="also attached to another agent") as refused:
        await _add(fake, db_session_factory, tenant.id, text=_md("Write them twice."))
    assert fake.versions == [], "the fork's copy is untouched"
    assert "agent-fork" not in str(refused.value), "the other agent may be hidden from the caller"


def _stamp(source: str | None = None, *, marked: bool = True) -> dict[str, str]:
    """A reader variant's stamps: the reader mark, naming `source` (None: no source stamp)."""
    stamp = {MA_METADATA_KEY_READER_OF: "src-hash"} if marked else {}
    if source is not None:
        stamp[MA_METADATA_KEY_READER_SOURCE] = source
    return stamp


async def test_the_agents_own_reader_variant_gets_the_new_version_with_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A published report's reader carries its source's skills, so it never blocks an update.

    Both agents carry the metadata a forked agent and its reader have in production.
    """
    tenant = await make_tenant(db_session)
    fake = _FakeMA(agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id, tools=[_TOOLSET]))
    first = await _add(fake, db_session_factory, tenant.id)
    held = [{"type": "custom", "skill_id": first.skill_id, "version": "latest"}]
    account = str(uuid.UUID(int=5))
    fake.agent = ma_agent(
        id="ag_1",
        name="agent",
        tools=[_TOOLSET],
        skills=held,
        metadata={
            "daimon_account": account,
            "daimon_forked_from": "ag_0",
            "daimon_forked_in": '["discord","123","456"]',
            "daimon_name": "agent",
            "daimon_spec_hash": "a1b2c3d4e5f60718",
            "daimon_tenant": str(tenant.id),
        },
    )
    fake.others = [
        ma_agent(
            id="ag_2",
            name="agent-reader",
            version=3,
            skills=held,
            metadata={
                "daimon_account": account,
                "daimon_isolated": "true",
                "daimon_name": "agent-reader",
                "daimon_reader_of": "a1b2c3d4e5f60718",
                "daimon_reader_source": "agent",
                "daimon_spec_hash": "0f1e2d3c4b5a6978",
                "daimon_tenant": str(tenant.id),
            },
        )
    ]

    changed = await _add(fake, db_session_factory, tenant.id, text=_md("Write them twice."))

    assert (changed.action, fake.versions) == ("updated", [first.skill_id])


# One rule, every host: each `SkillAddHost.refuse_shared` decides through
# `refuse_shared_skill`. The other agents holding the agent's skill, and what a new
# version meets on Managed Agents (None: it goes through).
type _Owner = Literal["owner", "co-owner"] | None
# Its version 1: as the agent is now, without the stamps, made by a conversion back to
# Claude that copied a record's stamps, or not readable.
type _Born = Literal["as now", "unstamped", "converted", "unreadable"]


@dataclass(frozen=True)
class _Holder:
    name: str
    stamp: dict[str, str]
    owner: _Owner = None
    born: _Born = "as now"


type _Holders = list[_Holder]
_TENANT = uuid.UUID("00000000-0000-0000-0000-00000000c0de")
_SHARED = "also attached to another agent"
_PUBLISH = "Publish one of its reports again"
_HOLDERS: dict[str, tuple[_Holders, str | None]] = {
    "its own reader, born one, now at a later version": (
        [_Holder("agent-reader", _stamp("agent"))],
        None,
    ),
    "its own reader from before the source stamp": (
        [_Holder("agent-reader", _stamp())],
        _PUBLISH,
    ),
    "a person's agent an older publish adopted": (
        [_Holder("agent-reader", _stamp("agent"), "owner", "unstamped")],
        _SHARED,
    ),
    "an adopted agent nobody owns": (
        [_Holder("agent-reader", _stamp("agent"), None, "unstamped")],
        _SHARED,
    ),
    "an adopted agent from before the source stamp": (
        [_Holder("agent-reader", _stamp(), None, "unstamped")],
        _SHARED,
    ),
    "a stamped agent an interrupted conversion made, its owner not moved yet": (
        [_Holder("agent-reader", _stamp("agent"), None, "converted")],
        _SHARED,
    ),
    "a reader given a co-owner": ([_Holder("agent-reader", _stamp("agent"), "co-owner")], _SHARED),
    "a reader whose first version can't be read": (
        [_Holder("agent-reader", _stamp("agent"), None, "unreadable")],
        _SHARED,
    ),
    "another agent": ([_Holder("other", {})], _SHARED),
    "another agent's reader variant": ([_Holder("other-reader", _stamp("other"))], _SHARED),
    "a look-alike name with no reader mark": (
        [_Holder("agent-reader", _stamp("agent", marked=False))],
        _SHARED,
    ),
    "a reader stamp naming another source": (
        [_Holder("agent-reader", _stamp("other"))],
        _PUBLISH,
    ),
    "a reader stamp under another name": ([_Holder("notes", _stamp("agent"))], _SHARED),
    "its own reader beside another agent": (
        [_Holder("agent-reader", _stamp("agent")), _Holder("other", {})],
        _SHARED,
    ),
}


async def _allow(_agent: object) -> None:
    return None


async def _own(
    sessions: async_sessionmaker[AsyncSession], account: uuid.UUID, agent_id: str, owner: _Owner
) -> None:
    key = derive_agent_uuid(tenant_id=_TENANT, ma_agent_id=agent_id)
    if owner == "owner":
        await record_agent_creator(sessions, tenant_id=_TENANT, agent_id=key, account_id=account)
    elif owner == "co-owner":
        await add_agent_co_owner(
            sessions, tenant_id=_TENANT, agent_id=key, account_id=account, by_account_id=None
        )


async def _anthropic_refuse_shared(
    holders: _Holders, sessions: async_sessionmaker[AsyncSession], account: uuid.UUID
) -> None:
    held = [{"type": "custom", "skill_id": "sk_notes", "version": "latest"}]
    agent = ma_agent(id="ag_1", name="agent", tenant_id=_TENANT, skills=held)
    fake = _FakeMA(agent=agent)
    for n, holder in enumerate(holders, start=2):
        other = ma_agent(
            id=f"ag_{n}",
            name=holder.name,
            tenant_id=_TENANT,
            metadata=holder.stamp,
            skills=held,
            version=4,
        )
        fake.others.append(other)
        if holder.born != "as now":
            converted = holder.stamp | {MA_METADATA_KEY_CONVERTED_FROM: "dm_agent_1"}
            fake.born[other.id] = {
                "unstamped": ma_agent(id=other.id, name=holder.name, tenant_id=_TENANT, version=1),
                "converted": ma_agent(
                    id=other.id,
                    name=holder.name,
                    tenant_id=_TENANT,
                    metadata=converted,
                    version=1,
                ),
                "unreadable": None,
            }[holder.born]
        await _own(sessions, account, other.id, holder.owner)
    host = _AnthropicSkillAddHost(
        build_fake_anthropic(fake.router().dispatch),
        sessions,
        tenant_id=_TENANT,
        agent_id=agent.id,
        agent_name="agent",
        origin="pasted",
        added_by_account_id=None,
        recheck=_allow,
    )
    await host.refuse_shared(agent, "notes", "sk_notes")


def _catalog_agent(name: str, stamp: dict[str, str]) -> AgentRevision:
    spec = AgentSpec(
        name=name,
        model=ModelRef(provider="openai", id="gpt-6-luna"),
        skills=(SkillRef(id="sk_notes", version="1"),),
        metadata={**build_metadata(tenant_id=_TENANT, name=name), **stamp},
    )
    ref = ResourceRef(
        id=f"native-{name}",
        kind="agent",
        provider="openai",
        account_scope_id="project",
        tenant_id=str(_TENANT),
        account_id=str(uuid.UUID(int=1)),
    )
    created = datetime(2026, 10, 10, tzinfo=UTC)
    agent = Agent(ref=ref, revision=Revision(local=0), created_at=created, spec=spec)
    return AgentRevision(catalog_id=name, local_revision=1, agent=agent, principal_id="caller")


@dataclass
class _Catalog:
    """The neutral host as `refuse_shared` reads it: the active agents in its scope."""

    rows: tuple[AgentRevision, ...]

    async def agents(self) -> tuple[AgentRevision, ...]:
        return self.rows


async def _neutral_refuse_shared(
    holders: _Holders, _sessions: async_sessionmaker[AsyncSession], _account: uuid.UUID
) -> None:
    source = _catalog_agent("agent", {})
    rows = [_catalog_agent(holder.name, holder.stamp) for holder in holders]
    host = _NeutralSkillAddHost(_Catalog((source, *rows)), "agent", "agent", _allow)
    await host.refuse_shared(source.agent, "notes", "sk_notes")


_HOSTS: dict[
    str,
    Callable[[_Holders, async_sessionmaker[AsyncSession], uuid.UUID], Awaitable[None]],
] = {
    "_AnthropicSkillAddHost": _anthropic_refuse_shared,
    "_NeutralSkillAddHost": _neutral_refuse_shared,
}
# Report readers are made on Managed Agents only, so on another host every holder refuses.
_MAKES_READERS = {"_AnthropicSkillAddHost": True, "_NeutralSkillAddHost": False}


def test_every_skill_add_host_runs_the_shared_skill_table() -> None:
    """Found by the AST: each class defining `refuse_shared`, the protocol aside."""
    packages = Path(__file__).resolve().parents[3]
    found: set[str] = set()
    for root in (packages / "core" / "daimon", *packages.glob("adapters/*/daimon")):
        for path in root.rglob("*.py"):
            text = path.read_text()
            if "def refuse_shared(" not in text:
                continue
            found |= {
                node.name
                for node in ast.walk(ast.parse(text))
                if isinstance(node, ast.ClassDef)
                and "Protocol" not in {ast.unparse(base).split("[")[0] for base in node.bases}
                and any(
                    isinstance(item, ast.AsyncFunctionDef) and item.name == "refuse_shared"
                    for item in node.body
                )
            }
    assert found == set(_HOSTS) == set(_MAKES_READERS), "add the new host to _HOSTS"


@pytest.mark.parametrize("case", list(_HOLDERS))
@pytest.mark.parametrize("host", list(_HOSTS))
async def test_every_host_refuses_a_shared_skill_except_for_its_own_reader(
    host: str, case: str, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    async with db_session_factory() as session, session.begin():
        account = await make_account(session, tenant=await make_tenant(session, id=_TENANT))
    holders, refusal = _HOLDERS[case]
    if not _MAKES_READERS[host]:
        refusal = _SHARED
    if refusal is None:
        await _HOSTS[host](holders, db_session_factory, account.id)
        return
    with pytest.raises(SkillIngestError, match=refusal) as refused:
        await _HOSTS[host](holders, db_session_factory, account.id)
    assert "agent-reader" not in str(refused.value), "no name the person never gave"


def test_a_reader_stamped_in_another_tenant_is_not_the_agents_reader() -> None:
    source = build_metadata(tenant_id=_TENANT, name="agent")
    reader = {**build_metadata(tenant_id=_TENANT, name="agent-reader"), **_stamp("agent")}
    elsewhere = {**reader, MA_METADATA_KEY_TENANT: str(uuid.UUID(int=2))}

    assert is_reader_variant_of(reader, source_name="agent", source_metadata=source)
    assert not is_reader_variant_of(elsewhere, source_name="agent", source_metadata=source)


async def test_an_earlier_upload_is_adopted_only_when_no_other_agent_holds_it(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="notes", agent_name="agent")
    held = [{"type": "custom", "skill_id": "sk_old", "version": "1"}]
    fake = _FakeMA(
        agent=ma_agent(id="ag_1", name="agent", tenant_id=tenant.id),
        skills=[_skill("sk_old", title)],
        others=[ma_agent(id="ag_2", name="other", tenant_id=tenant.id, skills=held)],
    )
    with pytest.raises(SkillIngestError, match="also attached to another agent"):
        await _add(fake, db_session_factory, tenant.id)

    fake.others = []
    adopted = await _add(fake, db_session_factory, tenant.id)
    assert (adopted.action, adopted.skill_id, fake.versions) == ("updated", "sk_old", ["sk_old"])


async def test_a_builtin_skill_titled_under_its_old_name_is_versioned_not_refused(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="notes", agent_name="daimon")
    held = [{"type": "custom", "skill_id": "sk_old", "version": "1"}]
    fake = _FakeMA(
        agent=ma_agent(id="ag_1", name="default", tenant_id=tenant.id, skills=held),
        skills=[_skill("sk_old", title)],
    )
    added = await _add(fake, db_session_factory, tenant.id, agent_name="default")
    assert (added.action, added.skill_id) == ("updated", "sk_old"), "the renamed agent's own skill"


async def test_a_skill_already_loading_under_that_name_is_refused_before_uploading(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    inherited = tenant_scoped_display_title(tenant_id=tenant.id, name="notes", agent_name="parent")
    fake = _FakeMA(
        agent=ma_agent(
            id="ag_1",
            name="agent",
            tenant_id=tenant.id,
            skills=[{"type": "custom", "skill_id": "sk_parent", "version": "1"}],
        ),
        skills=[_skill("sk_parent", inherited)],
    )
    with pytest.raises(
        SkillIngestError, match="already has a skill that loads as 'notes'"
    ) as refused:
        await _add(fake, db_session_factory, tenant.id)
    assert fake.created_titles == [] and fake.updates == []
    assert "parent" not in str(refused.value), "its title names another agent, which stays unnamed"


async def _fetch_with(handler: Any, *, path: str = "") -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        await fetch_repo_skill(
            http,
            url="https://github.com/o/r",
            branch="main",
            path=path,
            token=None,
            max_tarball_bytes=10_000_000,
            max_tarball_decompressed_bytes=10_000_000,
        )


async def test_repo_fetch_failures_are_refusals() -> None:
    def garbage(_r: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"not a tarball")

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)

    with pytest.raises(SkillIngestError, match="can't be read"):
        await _fetch_with(garbage)
    with pytest.raises(SkillIngestError, match="Could not reach GitHub"):
        await _fetch_with(unreachable)
    with pytest.raises(SkillIngestError, match="NUL"):
        await _fetch_with(garbage, path="skills\x00/notes")


def test_a_repo_origin_keeps_no_credentials_or_query() -> None:
    url = "https://user:ghp_secret@github.com/o/r.git?token=abc#frag"
    assert repo_origin(url, path="/skills/notes/", branch="main") == "o/r/skills/notes@main"
    assert repo_origin("https://github.com/o/r", path="", branch="dev") == "o/r@dev"


async def test_read_local_skill_takes_a_folder_or_a_skill_md(tmp_path: Path) -> None:
    """A folder and its SKILL.md read as the same skill; a missing path is refused."""
    folder = tmp_path / "notes"
    folder.mkdir()
    (folder / "SKILL.md").write_text(_md())
    from_folder = await read_local_skill(folder)
    from_file = await read_local_skill(folder / "SKILL.md")
    assert from_folder.preview.name == from_file.preview.name == "notes", "both read the skill"
    with pytest.raises(SkillIngestError, match="not a file or folder"):
        await read_local_skill(tmp_path / "missing")
