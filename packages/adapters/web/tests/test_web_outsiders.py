"""A person from outside the team (a Discord member with no internal role while
`audience_hold` is on) on the web: they chat, and set nothing up."""

from __future__ import annotations

import ast
import datetime as dt
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

import daimon.adapters.web
import httpx
import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token
from daimon.core.member_reloads import MemberState
from daimon.core.stores import agent_owners
from daimon.core.stores import web_people as people_store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role, WebPersonRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import (
    replace_members,
    unlist_member,
    upsert_member,
)
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.factories import (
    make_ledger_entry,
    make_tenant,
    make_web_person,
    mark_principal_foreign,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience, link_discord_member
from daimon.testing.room_spaces import save_unreadable_policy
from daimon.testing.turn_router import turn_events
from mux.testing.drivers.anthropic.ma import (
    build_fake_anthropic,
    json_body,
    list_response,
    send_events_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent_from
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN
from .conftest import (
    WebClientFactory,
    chat_settings,
    discord_settings,
    fake_discord,
    fake_slack,
    sign_in,
)
from .test_agents_routes import _Creatable  # pyright: ignore[reportPrivateUsage]
from .test_me import NOW, _two_workspace_session  # pyright: ignore[reportPrivateUsage]

Factory = async_sessionmaker[AsyncSession]

GUEST_ROLE = "9002"
USER = "4100"
GUILD = "4200"


@dataclass
class Signed:
    """Someone signed in with Discord, who already owns the agent `ag_w`."""

    client: httpx.AsyncClient
    agents: _Creatable
    person: WebPersonRow


_MCP = {"public_url": "https://mcp.example.com/mcp", "jwt_secret": "x" * 40}


@asynccontextmanager
async def signed_in(
    web_client: WebClientFactory,
    factory: Factory,
    *,
    roles: tuple[str, ...] | None,
    hold: bool = True,
    internal_role_ids: tuple[str, ...] = (INTERNAL_ROLE,),
    server_admin: bool = False,
) -> AsyncIterator[Signed]:
    """Sign in through Discord's own redirect as a member with `roles` (None: the stored
    member list does not say)."""
    async with factory.begin() as db:
        tenant = await make_tenant(db, platform="discord", workspace_id=GUILD)
        if hold:
            await hold_audience(db, tenant.id, internal_role_ids=internal_role_ids)
        await upsert_member(
            db,
            tenant_id=tenant.id,
            platform_user_id=USER,
            is_admin=server_admin,
            now=datetime.now(UTC),
            role_ids=roles,
        )
    agents = _Creatable(
        ma_agent(
            id="ag_w",
            name="helper",
            tenant_id=tenant.id,
            metadata={"daimon_account": str(uuid.uuid4())},  # an admin made it
            system="Be brief.",
            version=3,
        )
    )
    async with web_client(
        sessionmaker=factory,
        provider=fake_discord({"id": USER, "username": "sam"}, [(GUILD, "Acme")]),
        settings=discord_settings(mcp=_MCP),
        anthropic=build_fake_anthropic(agents.router.dispatch),
    ) as client:
        landed = await sign_in(client)
        assert landed.headers["location"] == "/chat", landed.text
        async with factory.begin() as db:
            person_id = (await db.execute(text("SELECT id FROM web_people"))).scalar_one()
            person = await people_store.get_person(db, tenant_id=tenant.id, person_id=person_id)
            assert person is not None and person.kind == "member"
            await agent_owners.set_owner(
                db,
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_w"),
                owner_account_id=person.account_id,
                source="admin_assigned",
            )
        yield Signed(client, agents, person)


async def _set_up(client: httpx.AsyncClient) -> dict[str, int]:
    """Create an agent, change the owned one, and take a coding key and a key for it."""
    config: dict[str, Any] = {
        "name": "helper",
        "purpose": "",
        "avatar": "",
        "model": {
            "id": "claude-sonnet-4-6",
            "backend": "anthropic",
            "speed": "standard",
            "effort": None,
        },
        "system": "Be thorough.",
        "skills": [],
        "tools": [],
        "mcp_servers": [],
        "places": None,
    }
    answers = {
        "create": await client.post("/api/agents", json={"name": "scout"}, headers=OWN),
        "edit": await client.patch(
            "/api/agents/ag_w/draft", json={"base_version": 3, "config": config}, headers=OWN
        ),
        "key": await client.put(
            "/api/agents/ag_w/keys/SERVICE_API_KEY", json={"value": "v-123"}, headers=OWN
        ),
        "coding key": await client.post("/api/agents/ag_w/coding-keys", headers=OWN),
    }
    return {name: answer.status_code for name, answer in answers.items()}


_ALL_DONE = {"create": 200, "edit": 200, "key": 200, "coding key": 200}
_ALL_REFUSED = {"create": 403, "edit": 403, "key": 403, "coding key": 403}


@pytest.mark.parametrize(
    ("roles", "hold", "server_admin", "expected", "made"),
    [
        pytest.param((GUEST_ROLE,), True, False, _ALL_REFUSED, None, id="outside"),
        pytest.param((), True, False, _ALL_REFUSED, None, id="outside-with-no-role"),
        pytest.param(None, True, False, _ALL_REFUSED, None, id="roles-not-known"),
        pytest.param((INTERNAL_ROLE,), True, False, _ALL_DONE, "scout", id="team"),
        pytest.param((GUEST_ROLE,), True, True, _ALL_DONE, "scout", id="admin-with-a-guest-role"),
        pytest.param((GUEST_ROLE,), False, False, _ALL_DONE, "scout", id="hold-off"),
    ],
)
async def test_only_the_team_sets_agents_up(
    web_client: WebClientFactory,
    db_session_factory: Factory,
    roles: tuple[str, ...] | None,
    hold: bool,
    server_admin: bool,
    expected: dict[str, int],
    made: str | None,
) -> None:
    async with signed_in(
        web_client, db_session_factory, roles=roles, hold=hold, server_admin=server_admin
    ) as person:
        answers = await _set_up(person.client)
    assert answers == expected
    assert (person.agents.made.name if person.agents.made else None) == made


TEAM = [
    "agents.create", "agents.edit", "agents.view", "artifacts.view", "channels.view", "chat.use",
    "connections.use", "credits.view_own", "evals.use", "files.attach", "routines.manage",
    "routines.view", "workflows.run", "workflows.view",
]  # fmt: skip
OUTSIDE = ["artifacts.view", "chat.use", "credits.view_own", "files.attach"]
TEAM_ONLY = "Only this workspace's team can do this. Ask an admin."
NOT_KNOWN = (
    "I couldn't check your Discord roles.\n"
    "Reload the page. If this keeps happening, ask an admin to check the member list."
)


@pytest.mark.parametrize(
    ("roles", "internal_role_ids", "capabilities", "note", "refusal"),
    [
        pytest.param((INTERNAL_ROLE,), (INTERNAL_ROLE,), TEAM, None, None, id="team"),
        pytest.param((GUEST_ROLE,), (INTERNAL_ROLE,), OUTSIDE, None, TEAM_ONLY, id="outside"),
        pytest.param(None, (INTERNAL_ROLE,), OUTSIDE, NOT_KNOWN, NOT_KNOWN, id="roles-not-known"),
        pytest.param(None, (), OUTSIDE, None, TEAM_ONLY, id="not-known-and-no-internal-roles"),
    ],
)
async def test_what_a_person_may_use_and_what_a_refusal_says(
    web_client: WebClientFactory,
    db_session_factory: Factory,
    roles: tuple[str, ...] | None,
    internal_role_ids: tuple[str, ...],
    capabilities: list[str],
    note: str | None,
    refusal: str | None,
) -> None:
    async with signed_in(
        web_client, db_session_factory, roles=roles, internal_role_ids=internal_role_ids
    ) as person:
        me = (await person.client.get("/api/me")).json()
        agents = await person.client.get("/api/agents")
    assert (me["role"], me["capabilities"]) == ("member", capabilities)
    assert me.get("access_note") == note
    assert agents.status_code == (200 if refusal is None else 403)
    assert refusal is None or agents.json() == {"detail": refusal}


ADMIN = [
    "agents.create", "agents.edit", "agents.view", "artifacts.manage", "artifacts.view",
    "audit.view", "channels.manage", "channels.view", "chat.use", "connections.use",
    "credits.manage", "credits.view_own", "evals.use", "files.attach",
    "integrations.manage", "integrations.view", "people.manage", "routines.manage",
    "routines.view", "workflows.manage", "workflows.run", "workflows.view", "workspace.manage",
]  # fmt: skip
ADMIN_MODULES = [
    "chat", "agents", "channels", "routines", "workflows", "artifacts", "evals", "credits",
    "integrations", "admin",
]  # fmt: skip


@pytest.mark.parametrize("list_loaded", [False, True], ids=["list-not-loaded", "list-loaded"])
async def test_an_admin_missing_from_the_member_list_stands_by_their_account(
    web_client: WebClientFactory, db_session_factory: Factory, list_loaded: bool
) -> None:
    """Daimon's own admin, with others on the server's list and no row for them. While the
    list is not loaded in full it says nothing of them; once it is, they have left."""
    async with signed_in(web_client, db_session_factory, roles=None) as person:
        tenant_id, now = person.person.tenant_id, datetime.now(UTC)
        async with db_session_factory.begin() as db:
            await set_role(db, person.person.account_id, Role.ADMIN)
            await unlist_member(db, tenant_id=tenant_id, platform_user_id=USER)
            other = MemberState(is_admin=False, role_ids=(INTERNAL_ROLE,))
            if list_loaded:
                await replace_members(
                    db, tenant_id=tenant_id, members={"4101": other}, workspace_name="Acme", now=now
                )
            else:
                await upsert_member(
                    db,
                    tenant_id=tenant_id,
                    platform_user_id="4101",
                    is_admin=False,
                    now=now,
                    role_ids=other.role_ids,
                )
        answer = await person.client.get("/api/me")
        set_up = await _set_up(person.client)
    if list_loaded:
        gone = {"detail": "You're no longer in this workspace."}
        assert (answer.status_code, answer.json(), set_up) == (403, gone, _ALL_REFUSED)
        return
    me = answer.json()
    assert (me["role"], me["capabilities"], me["modules"]) == ("admin", ADMIN, ADMIN_MODULES)
    assert "access_note" not in me
    assert set_up == _ALL_DONE


OWN_PROFILE = {
    "name": "Test Person", "agents": [], "memory": [], "connections": [], "sign_ins": [],
    "chat_accounts": [{"platform": "discord", "name": None}], "keys": [],
}  # fmt: skip


@pytest.mark.parametrize("admin", [False, True], ids=["member", "admin"])
async def test_access_settings_nobody_can_read_close_set_up_and_nothing_else(
    web_client: WebClientFactory, db_session_factory: Factory, admin: bool
) -> None:
    async with db_session_factory.begin() as db:
        here, healthy = await make_web_person(db), await make_web_person(db)
        await hold_audience(db, here.tenant_id)
        await link_discord_member(
            db, tenant_id=here.tenant_id, account_id=here.account_id, internal=True
        )
        await save_unreadable_policy(db, tenant_id=here.tenant_id)
        if admin:
            await set_role(db, here.account_id, Role.ADMIN)
    token = await _two_workspace_session(db_session_factory, here, healthy)
    async with web_client(sessionmaker=db_session_factory, now=lambda: NOW) as client:
        client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
        me = await client.get("/api/me")
        profile = await client.get("/api/profile")
        created = await client.post("/api/agents", json={"name": "scout"}, headers=OWN)
        switched = await client.post(
            "/api/workspaces/switch", json={"id": str(healthy.tenant_id)}, headers=OWN
        )
        there = (await client.get("/api/me")).json()
    assert me.status_code == 200, me.text
    assert (profile.status_code, profile.json()) == (200, OWN_PROFILE), profile.text
    shown = (me.json()["role"], me.json()["capabilities"], me.json().get("access_note"))
    if admin:
        assert shown == ("admin", ADMIN, None) and created.status_code != 403
    else:
        assert shown == ("member", OUTSIDE, NOT_KNOWN)
        assert (created.status_code, created.json()) == (403, {"detail": NOT_KNOWN})
    assert switched.status_code == 200, switched.text
    assert (there["workspace"]["id"], there["capabilities"]) == (str(healthy.tenant_id), TEAM)


async def test_a_person_gets_their_pages_back_once_their_roles_are_known(
    web_client: WebClientFactory, db_session_factory: Factory
) -> None:
    async with signed_in(web_client, db_session_factory, roles=None) as person:
        before = await person.client.get("/api/agents")
        async with db_session_factory.begin() as db:
            await upsert_member(
                db,
                tenant_id=person.person.tenant_id,
                platform_user_id=USER,
                is_admin=False,
                now=datetime.now(UTC),
                role_ids=(INTERNAL_ROLE,),
            )
        after = await person.client.get("/api/agents")
        me = (await person.client.get("/api/me")).json()
    assert (before.status_code, after.status_code) == (403, 200)
    assert "access_note" not in me


async def test_a_member_slack_places_in_another_workspace_is_outside_too(
    web_client: WebClientFactory, db_session_factory: Factory
) -> None:
    """Chat refuses them set-up whatever `audience_hold` says, and Slack has no such switch."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="slack", workspace_id="T1")
    agents = _Creatable(ma_agent(id="ag_w", name="helper", tenant_id=tenant.id))
    async with web_client(
        sessionmaker=db_session_factory,
        provider=fake_slack(team=("T1", "Acme")),
        settings=chat_settings(),
        anthropic=build_fake_anthropic(agents.router.dispatch),
    ) as client:
        start = await client.get("/auth/slack/start")
        state = parse_qs(urlsplit(start.headers["location"]).query)["state"][0]
        await client.get("/auth/slack/callback", params={"code": "c", "state": state})
        before = await client.post("/api/agents", json={"name": "scout"}, headers=OWN)
        async with db_session_factory.begin() as db:
            person = (await people_store.list_people(db, tenant_id=tenant.id))[0]
            await mark_principal_foreign(db, account_id=person.account_id)
        after = await client.post("/api/agents", json={"name": "ranger"}, headers=OWN)
    assert before.status_code == 200, before.text
    assert (after.status_code, after.json()) == (403, {"detail": TEAM_ONLY})


def test_only_the_caller_builds_who_is_asking() -> None:
    """Every other module asks `WebCaller.subject`, which says whether they are on the team.
    `Subject()` with nothing in it is nobody, so it may stand anywhere."""
    root = Path(daimon.adapters.web.__file__).parent
    found: list[str] = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text())
        names = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "daimon.core.authz"
            for alias in node.names
            if alias.name in ("Subject", "build_subject")
        }
        found += [
            path.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in names
            and (node.args or node.keywords)
        ]
    assert found == ["caller.py"]


async def _ask(person: Signed, factory: Factory, token: str) -> dict[str, Any]:
    """What `ask` on the open conversation answers the holder of `token`, from the tool server."""
    app = create_mcp_app(
        settings=discord_settings(mcp=_MCP, hub={}, discord={"bot_token": "bot"}),
        sessionmaker=factory,
        anthropic=build_fake_anthropic(person.agents.router.dispatch),
    )
    arguments: dict[str, object] = {"message": "How many tickets?", "handle": "ses_mine"}
    answer = await call_mcp_tool(app, token=token, name="ask", arguments=arguments)
    return cast("dict[str, Any]", answer["result"])


def _discord_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Discord's own word, asked before each `ask`: the person is in the server, a guest."""
    answers: dict[str, Any] = {
        f"members/{USER}": {"user": {"id": USER}, "roles": [GUEST_ROLE]},
        "": {"id": GUILD, "owner_id": "1"},
        "roles": [{"id": role, "permissions": "0"} for role in (GUILD, GUEST_ROLE)],
    }

    async def answer(
        _transport: httpx.AsyncHTTPTransport, request: httpx.Request
    ) -> httpx.Response:
        assert request.url.host == "discord.com", request.url
        path = request.url.path.removeprefix(f"/api/v10/guilds/{GUILD}").strip("/")
        return httpx.Response(200, json=answers[path])

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", answer)


def _conversation(person: Signed) -> list[dict[str, Any]]:
    """A conversation the key's holder has open at the provider, which answers "Nine tickets.";
    what is sent there is appended to the list."""
    router, agent, sent = person.agents.router, person.agents.agent, list[dict[str, Any]]()
    mine = {"daimon_account": str(person.person.account_id), "daimon_agent_chat": "true"}
    router.add_session(ma_session(id="ses_mine", agent=ma_session_agent_from(agent), metadata=mine))
    reply = turn_events(agent_text="Nine tickets.")

    def send(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        sent.append(json_body(request))
        at = datetime.now(UTC).isoformat()
        return send_events_response(
            [{"id": "sevt_q", "processed_at": at, **event} for event in sent[-1]["events"]]
        )

    router.add("POST", r"/v1/sessions/ses_mine/events$", send)
    router.add("GET", r"/v1/sessions/ses_mine/events/stream$", lambda _r, _m: sse_response(reply))
    router.add("GET", r"/v1/sessions/ses_mine/events$", lambda _r, _m: list_response(reply[:1]))
    return sent


async def test_the_key_of_an_assigned_outside_owner_works_while_the_web_refuses_them(
    web_client: WebClientFactory, db_session_factory: Factory, monkeypatch: pytest.MonkeyPatch
) -> None:
    _discord_answers(monkeypatch)
    async with signed_in(web_client, db_session_factory, roles=(GUEST_ROLE,)) as person:
        tenant_id, account_id = person.person.tenant_id, person.person.account_id
        async with db_session_factory.begin() as db:
            await make_ledger_entry(db, tenant=await get_tenant(db, tenant_id))
            token = await mint_agent_mcp_token(
                db,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="ag_w"),
                label="helper",
                secret=b"x" * 40,
                now=dt.datetime.now(dt.UTC),
                ttl_days=30,
                purpose="coding",
            )
        refused = await _set_up(person.client)
        sent = _conversation(person)
        answer = await _ask(person, db_session_factory, token)
        mine = (await person.client.get("/api/profile")).json()["keys"]
        revoked = await person.client.delete(f"/api/profile/keys/{mine[0]['id']}", headers=OWN)
    assert not answer.get("isError", False), answer
    assert answer["structuredContent"]["message"] == "Nine tickets.", answer
    assert len(sent) == 1 and "How many tickets?" in str(sent[0])
    assert refused == _ALL_REFUSED
    assert len(mine) == 1 and uuid.UUID(mine[0]["id"]), "the holder sees their key"
    assert revoked.status_code == 200, "and can still end it themselves"
