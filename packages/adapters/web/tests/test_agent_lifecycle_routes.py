"""`/api/agents/{id}/archive` and `/copy`: only an admin retires or copies an agent."""

from __future__ import annotations

import re
from typing import Any

import httpx
import pytest
from daimon.adapters.web import agent_lifecycle as web_lifecycle
from daimon.core.agent_ownership import owns_agent
from daimon.core.authz import Subject
from daimon.core.defaults.metadata import MA_METADATA_KEY_CHANNEL_COPY
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.platform_names import ChannelSighting
from daimon.core.stores import agent_owners, agent_tool_rules, web_audit
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.testing.room_spaces import save_space_agents, save_unreadable_policy
from mux.testing.drivers.anthropic.ma import json_body
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .agent_support import OWN, Agents, agent_client, agent_people, make_admin, sign_in_token


def _archiving(agents: Agents, agent_id: str = "ag_w", *, refuse: bool = False) -> list[str]:
    archived: list[str] = []

    def archive(_req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        archived.append(agent_id)
        if refuse:
            return httpx.Response(400, json={"error": {"message": "archive refused"}})
        return httpx.Response(
            200,
            json={
                **agents.agent.model_dump(mode="json"),
                "id": agent_id,
                "archived_at": "2030-01-15T12:00:00Z",
            },
        )

    agents.router.add("POST", rf"/v1/agents/{agent_id}/archive$", archive)
    return archived


def _copying(agents: Agents) -> list[dict[str, Any]]:
    created: list[dict[str, Any]] = []

    def create(req: httpx.Request, _m: re.Match[str]) -> httpx.Response:
        body = json_body(req)
        created.append(body)
        made = {**agents.agent.model_dump(mode="json"), **body, "id": "ag_copy", "version": 1}
        return httpx.Response(200, json=made)

    agents.router.add("POST", r"/v1/agents$", create)
    agents.router.add(
        "GET", r"/v1/agents/ag_copy$", lambda _r, _m: httpx.Response(200, json=created[-1])
    )
    return created


# What a report's publish refuses to adopt: a member's agent holding the name of a
# reader, which an older publish may have stamped as one. The refusal names archiving
# as the way out, since a rename skips a stamped agent.
_ADOPTED = {"daimon_reader_of": "h1", "daimon_reader_source": "src", "daimon_isolated": "true"}


@pytest.mark.parametrize(
    "stamps", [{}, _ADOPTED], ids=["an agent", "one an older publish adopted as a reader"]
)
async def test_an_admin_archives_an_agent(
    stamps: dict[str, str],
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    agents, owner, other = await agent_people(db_session)
    agents.agent = agents.agent.model_copy(update={"metadata": {**agents.agent.metadata, **stamps}})
    await make_admin(db_session_factory, other)
    archived = _archiving(agents)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        res = await client.post("/api/agents/ag_w/archive", headers=OWN)
    assert res.status_code == 204, res.text
    assert archived == ["ag_w"], "the agent is archived in Managed Agents"
    async with db_session_factory() as session:
        rows = await web_audit.list_recent(session, tenant_id=owner.tenant_id)
    assert [(r.action, r.target) for r in rows] == [("Archived agent", "helper")]


async def test_archiving_an_agent_a_space_may_use_says_what_to_do_first(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    agents, owner, other = await agent_people(db_session)
    await make_admin(db_session_factory, other)
    await save_space_agents(db_session, tenant_id=owner.tenant_id, agents={"Acme": "helper"})
    await db_session.commit()
    archived = _archiving(agents)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        res = await client.post("/api/agents/ag_w/archive", headers=OWN)
    assert (res.status_code, res.json()["detail"]) == (
        409,
        "This agent can't be archived yet. It answers for the Space 'Acme'. Change the Space's "
        "agent first. Whoever runs Daimon can do that.",
    )
    assert archived == []
    async with db_session_factory() as session:
        assert await web_audit.list_recent(session, tenant_id=owner.tenant_id) == []


@pytest.mark.parametrize(
    ("readable", "status", "said"),
    [
        (
            True,
            422,
            "This agent can't be archived yet. It answers for the Space 'Acme'. Change "
            "the Space's agent first. Whoever runs Daimon can do that.",
        ),
        (False, 503, "The access settings could not be read. Try again later."),
    ],
    ids=["a Space names it", "unreadable settings"],
)
async def test_retiring_a_channel_copy_a_space_may_use_says_what_to_do_first(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    readable: bool,
    status: int,
    said: str,
) -> None:
    agents, owner, other = await agent_people(db_session)
    agents.agent = agents.agent.model_copy(
        update={"metadata": {**agents.agent.metadata, MA_METADATA_KEY_CHANNEL_COPY: "c1"}}
    )
    await make_admin(db_session_factory, other)
    await upsert_channel_names(
        db_session,
        tenant_id=owner.tenant_id,
        platform="discord",
        names={"c1": ChannelSighting("general")},
    )
    if readable:
        await save_space_agents(db_session, tenant_id=owner.tenant_id, agents={"Acme": "helper"})
    else:
        await save_unreadable_policy(db_session, tenant_id=owner.tenant_id)
    await db_session.commit()
    archived = _archiving(agents)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        res = await client.post(
            "/api/channels/c1/channel-copy/retire",
            json={"name": "helper", "agent_id": "ag_w"},
            headers=OWN,
        )
    assert (res.status_code, res.json()["detail"]) == (status, said)
    assert archived == []


async def test_an_owner_who_is_not_an_admin_cannot_archive_or_copy(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session)
    archived = _archiving(agents)
    created = _copying(agents)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        gone = await client.post("/api/agents/ag_w/archive", headers=OWN)
        copy = await client.post("/api/agents/ag_w/copy", json={"name": "twin"}, headers=OWN)
    assert (gone.status_code, copy.status_code) == (403, 403)
    assert archived == [] and created == [], "nothing was changed"


async def test_a_managed_agent_is_not_archived(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    agents.agent = agents.agent.model_copy(
        update={"metadata": {**agents.agent.metadata, "daimon_managed": "true"}}
    )
    await make_admin(db_session_factory, other)
    archived = _archiving(agents)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        res = await client.post("/api/agents/ag_w/archive", headers=OWN)
    assert res.status_code == 403 and archived == []


async def test_an_admin_copies_an_agent_and_owns_the_copy(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    await make_admin(db_session_factory, other)
    created = _copying(agents)
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        res = await client.post("/api/agents/ag_w/copy", json={"name": "twin"}, headers=OWN)
    from daimon.core.agent_guidance import without_credential_guidance

    assert res.status_code == 200, res.text
    assert res.json() == {"id": "ag_copy", "name": "twin"}
    assert [c["name"] for c in created] == ["twin"] and (
        without_credential_guidance(created[0]["system"]) == "Be brief."
    )
    async with db_session_factory() as session:
        rows = await web_audit.list_recent(session, tenant_id=owner.tenant_id)
        owned = await owns_agent(
            session, tenant_id=owner.tenant_id, ma_agent_id="ag_copy", account_id=other.account_id
        )
    assert [(r.action, r.target) for r in rows] == [("Copied agent", "twin")]
    assert owned, "the admin who made the copy owns it"


@pytest.mark.parametrize("archive_fails", [False, True], ids=["removed", "copy-remains"])
async def test_failed_copy_audit_rolls_back_tool_rules_and_owner(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
    archive_fails: bool,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session:
        agents, owner, admin = await agent_people(session)
    await make_admin(sessions, admin)
    created = _copying(agents)
    archived = _archiving(agents, "ag_copy", refuse=archive_fails)
    tenant_id = owner.tenant_id
    copy_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_copy")
    async with sessions.begin() as session:
        await agent_tool_rules.set_rule(
            session,
            tenant_id=tenant_id,
            agent_id="ag_w",
            agent_name="helper",
            tool_key="crm/export",
            server_url="https://crm.example.com/mcp",
            rule="deny",
            set_by="admin",
            actor=Subject(is_admin=True, platform_user_id="admin"),
        )

    async def fail_audit(session: AsyncSession, name: str) -> None:
        assert name == "twin"
        assert await agent_owners.owner_of(session, tenant_id, copy_uuid) == admin.account_id
        rules = await agent_tool_rules.list_rules(session, tenant_id=tenant_id, agent_id="ag_copy")
        assert [rule.tool_key for rule in rules] == ["crm/export"]
        raise RuntimeError("audit write failed")

    monkeypatch.setattr(web_lifecycle, "recorded", lambda *_args: fail_audit)
    token = await sign_in_token(sessions, admin)
    async with agent_client(agents, tenant_id, sessions, token) as client:
        if archive_fails:
            response = await client.post(
                "/api/agents/ag_w/copy", json={"name": "twin"}, headers=OWN
            )
            assert response.status_code == 503
            message = response.json()["detail"]
            assert "Ask an admin to archive twin." in message
            assert "Nothing was" not in message
        else:
            with pytest.raises(RuntimeError, match="audit write failed"):
                await client.post("/api/agents/ag_w/copy", json={"name": "twin"}, headers=OWN)

    assert [body["name"] for body in created] == ["twin"]
    assert archived == ["ag_copy"]
    async with sessions() as session:
        assert await agent_owners.owner_of(session, tenant_id, copy_uuid) is None
        assert not await agent_tool_rules.list_rules(
            session, tenant_id=tenant_id, agent_id="ag_copy"
        )
