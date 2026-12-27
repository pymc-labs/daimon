"""`/api/agents/{id}/tool-rules`: an admin's agent-wide rules, with routine scope."""

from __future__ import annotations

import pytest
from daimon.core import web_roles_rules
from daimon.core.config import Settings
from daimon.core.stores import connections as connection_store
from daimon.core.stores import web_audit
from daimon.core.stores.connections import Level, create_connection
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN, agent_client, agent_people, make_admin, sign_in_token

_SERVERS = [{"type": "url", "name": "notes", "url": "https://notes.example.com/mcp"}]


def _settings(on: bool) -> Settings:
    db = {"url": "postgresql+asyncpg://u:p@h/db"}
    safety = {"enabled": on, "agent_rules": on}
    return Settings(_env_file=None, database=db, tool_safety=safety)  # pyright: ignore[reportCallIssue, reportArgumentType]


async def test_an_admin_sets_a_rule_for_chat_and_routines_and_clears_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session, mcp_servers=_SERVERS)
    await make_admin(db_session_factory, owner)
    token = await sign_in_token(db_session_factory, owner)
    body = {
        "tool": "notes/write",
        "rule": "ask",
        "scope": "chat_and_routines",
        "expected_revision": 0,
    }
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings(True)
    ) as client:
        made = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
        listed = await client.get("/api/agents/ag_w/tool-rules")
        stale = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
        cleared = await client.put(
            "/api/agents/ag_w/tool-rules",
            json={**body, "rule": None, "expected_revision": 1},
            headers=OWN,
        )
        after = await client.get("/api/agents/ag_w/tool-rules")
        bad = await client.put(
            "/api/agents/ag_w/tool-rules", json={**body, "tool": "other/write"}, headers=OWN
        )
    assert made.status_code == 200, made.text
    assert listed.json() == {
        "active": True,
        "connection_urls": [],
        "choices": [],
        "rules": [
            {
                "tool": "notes/write",
                "rule": "ask",
                "scope": "chat_and_routines",
                "revision": 1,
                "active": True,
            }
        ],
    }
    assert stale.status_code == 409, "a rule read before another change is refused"
    assert cleared.status_code == 200 and after.json()["rules"][0]["rule"] is None
    assert bad.status_code == 422, "a connection the agent lacks is refused"
    async with db_session_factory() as session:
        actions = [
            r.action for r in await web_audit.list_recent(session, tenant_id=owner.tenant_id)
        ]
    assert actions.count("Changed tool rule") == 2, "each change is in the audit trail"


async def test_members_cannot_read_or_change_rules_and_off_means_no_changes(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, _other = await agent_people(db_session, mcp_servers=_SERVERS)
    body = {"tool": "notes/write", "rule": "deny", "scope": "chat", "expected_revision": 0}
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings(True)
    ) as client:
        read = await client.get("/api/agents/ag_w/tool-rules")
        write = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
    assert read.status_code == 403 and write.status_code == 403, "the owner is not an admin"
    await make_admin(db_session_factory, owner)
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        off = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
        state = await client.get("/api/agents/ag_w/tool-rules")
    assert off.status_code == 422 and state.json()["active"] is False


async def test_a_connections_rules_are_kept_and_listed_with_tool_safety_off(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Claim 6: with the switches off only the rules for a connection's address can be kept."""
    plain = {"type": "url", "name": "plain", "url": "https://plain.example.com/mcp"}
    agents, owner, _other = await agent_people(db_session, mcp_servers=[*_SERVERS, plain])
    await make_admin(db_session_factory, owner)
    async with db_session_factory.begin() as session:
        await create_connection(
            session, tenant_id=owner.tenant_id, key="notes", name="Notes", sign_in="none",
            url=_SERVERS[0]["url"], signed_server=None, added_by=owner.account_id,
        )  # fmt: skip
        made_one = await connection_store.get_connection_by_key(
            session, tenant_id=owner.tenant_id, key="notes"
        )
        assert made_one is not None
        await connection_store.note_tools(
            session, tenant_id=owner.tenant_id, connection_id=made_one.id,
            listed=[
                connection_store.ToolNote("read", "read", {}),
                connection_store.ToolNote("write", "change", {}),
                connection_store.ToolNote("wipe", "change", {}),
                connection_store.ToolNote("review", "change", {}),
            ],
        )  # fmt: skip
        levels: dict[str, Level] = {"read": "full", "write": "ask", "wipe": "none"}
        for name, level in levels.items():
            await connection_store.set_level(
                session, tenant_id=owner.tenant_id, connection_id=made_one.id, name=name,
                level=level,
            )  # fmt: skip
    token = await sign_in_token(db_session_factory, owner)
    body = {"tool": "notes/write", "rule": "deny", "scope": "chat", "expected_revision": 0}
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        made = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
        every = await client.put(
            "/api/agents/ag_w/tool-rules", json={**body, "tool": "notes/*"}, headers=OWN
        )
        other = await client.put(
            "/api/agents/ag_w/tool-rules", json={**body, "tool": "plain/write"}, headers=OWN
        )
        listed = await client.get("/api/agents/ag_w/tool-rules")
        cleared = await client.put(
            "/api/agents/ag_w/tool-rules", json={**body, "rule": None, "expected_revision": 1},
            headers=OWN,
        )  # fmt: skip
    assert made.status_code == 200 and every.status_code == 200, (made.text, every.text)
    assert other.status_code == 422, "a server that is no connection is still refused"
    assert other.json()["detail"] == "Tool rules are off on this install."
    seen = listed.json()
    assert seen["active"] is False and seen["connection_urls"] == [_SERVERS[0]["url"]]
    assert seen["choices"] == [
        {"tool": "notes/read", "label": "Notes / read"},
        {"tool": "notes/review", "label": "Notes / review"},
        {"tool": "notes/write", "label": "Notes / write"},
    ], (
        "a rule is offered for what may run, at its default or an admin's level, by the connection's name"
    )
    assert [(r["tool"], r["active"]) for r in seen["rules"]] == [
        ("notes/*", True), ("notes/write", True),
    ]  # fmt: skip
    assert cleared.status_code == 200, "and the rule is cleared the same way"


async def test_a_rule_write_needs_the_edit_capability(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agents, owner, _other = await agent_people(db_session, mcp_servers=_SERVERS)
    await make_admin(db_session_factory, owner)
    by_role = web_roles_rules._BY_ROLE  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setitem(by_role, "owner", by_role["owner"] - {"agents.edit"})
    body = {"tool": "notes/write", "rule": "deny", "scope": "chat", "expected_revision": 0}
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(
        agents, owner.tenant_id, db_session_factory, token, settings=_settings(True)
    ) as client:
        read = await client.get("/api/agents/ag_w/tool-rules")
        write = await client.put("/api/agents/ag_w/tool-rules", json=body, headers=OWN)
    assert read.status_code == 200, "the view capability reads"
    assert write.status_code == 403, "a write needs the edit capability"
