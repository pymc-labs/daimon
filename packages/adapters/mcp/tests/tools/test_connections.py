"""The chat tools that manage connections: who a person may name, that sharing is done
at once, and who may change an agent. The rules themselves are the core's and are tested there."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity, Role
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import connection_messages as messages_tool
from daimon.adapters.mcp.tools import connections as tool
from daimon.adapters.mcp.tools import workflows as workflow_tools
from daimon.adapters.mcp.tools.teams._client import TeamsBotClient
from daimon.core.config import HubSettings, McpIdentitySettings
from daimon.core.connections import calls
from daimon.core.connections.agent_use import SPACES_UNREAD
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.people import person_of
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import connections as store
from daimon.core.stores import security_audit
from daimon.core.stores import workspace_members as members
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role as DomainRole
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.teams_installations import record_teams_installation
from daimon.core.stores.tenants import get_tenant
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import (
    PeopleServer,
    share_people_server,
    share_with_an_unread_space,
)
from daimon.testing.shared_connections import tool as listed_tool
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.sim.teams import BotFrameworkAPI, roster_member
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_turns import Turns, agent_turns

NOW = datetime(2030, 1, 1, tzinfo=UTC)
URL = "https://docs.example.com/mcp"
HUB = "https://daimon.example.com/{platform}/mcp"


@dataclass
class Scene:
    turns: Turns
    admin: AuthIdentity
    member: AuthIdentity
    live: dict[tuple[uuid.UUID, str | None], tuple[Any, str]]

    @property
    def runtime(self) -> McpRuntime:
        return self.turns.runtime

    def set_up(self, **fields: Any) -> None:
        self.turns.runtime = replace(self.turns.runtime, **fields)

    @property
    def tenant_id(self) -> uuid.UUID:
        return self.turns.tenant.id

    async def carded(self, who: AuthIdentity) -> AuthIdentity:
        """`who` as the agent's running turn, for a call they approved on a real card."""
        if (who.account_id, who.platform) not in self.live:
            grant = f"grant-{len(self.live) + 1}"
            origin = await self.turns.turn(
                platform=who.platform,
                asker=self.turns.ana if who.account_id == self.turns.ana.id else self.turns.ben,
                chat_session_id=grant,
                thread_id=f"dm:{grant}",
                parent_channel_id=f"D{grant}",
                platform_message_id=f"m-{grant}",
            )
            self.live[who.account_id, who.platform] = (origin, grant)
        origin, grant = self.live[who.account_id, who.platform]
        turn = replace(who, chat_agent_id=self.turns.agent_id, chat_session_id=grant)
        return await self.turns.pressed(turn, origin)


def _auth(tenant_id: uuid.UUID, account_id: uuid.UUID, user: str, *, admin: bool) -> AuthIdentity:
    return AuthIdentity(
        account_id=account_id,
        tenant_id=tenant_id,
        role=Role.ADMIN if admin else Role.USER,
        platform="discord",
        platform_user_id=user,
        external_id="g-1",
        is_admin=admin,
        is_platform_admin=admin,
    )


@pytest.fixture
async def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    sessions = committing_sessionmaker
    turns = await agent_turns(sessions)
    changes = Deps(
        sessions=sessions,
        client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
        fernet=make_fernet(),
        identity=McpIdentitySettings(),
        public_url=None,
        clock=lambda: NOW,
    )
    deps = CallDeps(
        upstream=UpstreamDeps(
            sessions=sessions,
            fernet=make_fernet(),
            identity=McpIdentitySettings(),
            clock=lambda: NOW,
            wire=httpx.MockTransport(lambda _request: httpx.Response(500)),
        ),
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url=None,
        changes=changes,
    )
    turns.runtime = replace(turns.runtime, connections=deps)
    tenant_id = turns.tenant.id
    return Scene(
        turns,
        _auth(tenant_id, turns.ana.id, "u-ana", admin=True),
        _auth(tenant_id, turns.ben.id, "u-ben", admin=False),
        {},
    )


async def _added_by(scene: Scene, who: AuthIdentity, name: str = "Docs") -> str:
    async with scene.runtime.session_factory.begin() as session:
        conn = await store.create_connection(
            session,
            tenant_id=scene.tenant_id,
            key=name.lower(),
            name=name,
            url=f"https://{name.lower()}.example.com/mcp",
            sign_in="none",
            signed_server=None,
            added_by=who.account_id,
        )
    return conn.key


async def test_a_member_cannot_name_a_connection_they_do_not_reach(scene: Scene) -> None:
    handle = await _added_by(scene, scene.admin)
    shown = await tool.list_connections_impl(scene.runtime, scene.member)
    assert shown.connections == [], "an unshared connection is not listed to a member"
    with pytest.raises(ToolError, match="no connection by that name"):
        await tool.show_connection_impl(scene.runtime, scene.member, handle)
    with pytest.raises(ToolError, match="no connection by that name"):
        await tool.remove_connection_impl(scene.runtime, await scene.carded(scene.member), "Docs")


async def test_a_member_hears_why_a_connection_may_be_missing_for_now(scene: Scene) -> None:
    sessions = scene.runtime.session_factory
    async with sessions.begin() as session:
        await make_platform_principal(
            session, platform="discord", external_id="720000000000000001",
            tenant=await get_tenant(session, scene.tenant_id),
            account=await get_account(session, scene.member.account_id),
        )  # fmt: skip
        conn = await store.create_connection(
            session, tenant_id=scene.tenant_id, key="docs", name="Docs", url=URL, sign_in="none",
            signed_server=None, added_by=scene.admin.account_id,
        )  # fmt: skip
    await share_with_an_unread_space(sessions, conn)

    shown = await tool.list_connections_impl(scene.runtime, scene.member)
    assert (shown.connections, shown.note) == ([], SPACES_UNREAD)
    with pytest.raises(ToolError) as refused:
        await tool.show_connection_impl(scene.runtime, scene.member, "docs")
    assert str(refused.value) == SPACES_UNREAD
    everything = await tool.list_connections_impl(scene.runtime, scene.admin)
    assert [c.handle for c in everything.connections] == ["docs"] and everything.note is None


async def test_whoever_added_a_connection_or_an_admin_shares_it_at_once(scene: Scene) -> None:
    mine = await _added_by(scene, scene.member, "Wiki")
    theirs = await _added_by(scene, scene.admin, "Docs")
    kwargs: dict[str, Any] = {"people": (), "everyone": True, "space": None}

    for who, handle in ((scene.member, mine), (scene.admin, theirs)):
        done = await tool.share_connection_impl(
            scene.runtime, await scene.carded(who), connection=handle, **kwargs
        )
        assert done == "Shared."
    seen = (await tool.list_connections_impl(scene.runtime, scene.member)).connections
    assert {c.handle: c.waits_for_your_yes for c in seen} == {"wiki": False, "docs": True}


async def test_only_who_manages_a_connection_reads_its_address(scene: Scene) -> None:
    handle = await _added_by(scene, scene.admin)
    await tool.share_connection_impl(
        scene.runtime,
        await scene.carded(scene.admin),
        connection=handle,
        people=(),
        everyone=True,
        space=None,
    )
    seen = await tool.show_connection_impl(scene.runtime, scene.member, handle)
    assert (seen.server, seen.address) == ("docs.example.com", None)
    managed = await tool.show_connection_impl(scene.runtime, scene.admin, handle)
    assert managed.address == "https://docs.example.com/mcp"


async def test_only_whoever_added_it_or_an_admin_sets_what_it_may_do(scene: Scene) -> None:
    mine = await _added_by(scene, scene.member)
    theirs = await _added_by(scene, scene.admin, "Wiki")
    with pytest.raises(ToolError, match="Only an admin"):
        await tool.list_connection_calls_impl(scene.runtime, scene.member, None, None)
    async with scene.runtime.session_factory.begin() as session:
        for conn in await store.list_connections(session, tenant_id=scene.tenant_id):
            await store.add_share(
                session, tenant_id=scene.tenant_id, connection_id=conn.id, audience="everyone",
                requested_by=None,
            )  # fmt: skip
            await store.note_tools(
                session, tenant_id=scene.tenant_id, connection_id=conn.id,
                listed=[store.ToolNote("search", "read", {})],
            )  # fmt: skip
    changes = ({"tools": {"search": "full"}}, {"preapproved": True}, {"outside": True},
               {"channels": ["100000000000000001"]}, {"anywhere": True})  # fmt: skip
    for change in changes:
        with pytest.raises(ToolError, match="Only the person who added it or an admin"):
            await tool.change_connection_impl(
                scene.runtime, await scene.carded(scene.member), connection=theirs, **change
            )
        with pytest.raises(ToolError, match="Only the person who added it or an admin"):
            await tool.list_connection_calls_impl(scene.runtime, scene.member, theirs, None)
    async with scene.runtime.session_factory() as session:
        found = {c.key: c for c in await store.list_connections(session, tenant_id=scene.tenant_id)}
    assert not found[theirs].preapproved and not found[theirs].outside
    assert found[theirs].only_in is None

    await tool.list_connection_calls_impl(scene.runtime, scene.member, mine, None)
    for change in changes[:3] + changes[4:]:
        await tool.change_connection_impl(
            scene.runtime, await scene.carded(scene.member), connection=mine, **change
        )
    async with scene.runtime.session_factory() as session:
        (row,) = [
            t for c in await store.list_connections(session, tenant_id=scene.tenant_id)
            if c.key == mine
            for t in await store.list_tools(session, tenant_id=scene.tenant_id, connection_id=c.id)
        ]  # fmt: skip
        conn = next(
            c for c in await store.list_connections(session, tenant_id=scene.tenant_id)
            if c.key == mine
        )  # fmt: skip
    assert row.level == "full" and conn.preapproved and conn.outside
    assert conn.only_in is None, "anywhere, the last of them"


async def test_sharing_reaches_a_member_who_has_not_used_daimon_but_no_one_else(
    scene: Scene,
) -> None:
    handle = await _added_by(scene, scene.admin)
    kwargs: dict[str, Any] = {"connection": handle, "everyone": False, "space": None}
    with pytest.raises(ToolError, match="not a member of this server"):
        await tool.share_connection_impl(
            scene.runtime, await scene.carded(scene.admin), people=("999",), **kwargs
        )
    async with scene.runtime.session_factory.begin() as session:
        await members.upsert_member(
            session, tenant_id=scene.tenant_id, platform_user_id="999", is_admin=False, now=NOW
        )

    done = await tool.share_connection_impl(
        scene.runtime, await scene.carded(scene.admin), people=("999",), **kwargs
    )

    assert "Shared" in done, "a listed member is shared with before they ever message Daimon"
    async with scene.runtime.session_factory() as session:
        made = await find_platform_principal(
            session, tenant_id=scene.tenant_id, platform="discord", external_id="999"
        )
    assert made is not None, "their principal was made for the share"
    with pytest.raises(ToolError, match="does not know that person"):
        await tool.unshare_connection_impl(scene.runtime, scene.admin, people=("998",), **kwargs)
    nobody = _auth(scene.tenant_id, scene.admin.account_id, "1", admin=True)
    object.__setattr__(nobody, "platform_user_id", None)
    with pytest.raises(ToolError, match="from a chat by a person"):
        await tool.list_connections_impl(scene.runtime, nobody)


async def test_on_teams_a_person_is_shared_with_by_name(scene: Scene) -> None:
    """Nobody sees an id on Teams, so the rosters say who a name is: one person, or a question."""
    ada, sam, other = (str(uuid.uuid4()) for _ in range(3))
    teams = BotFrameworkAPI(tenant="entra")
    teams.rosters["t1"] = [
        roster_member(ada, name="Ada Lovelace", email="ada@example.com"),
        roster_member(sam, name="Sam Lee", email="sam@example.com"),
    ]
    teams.rosters["t2"] = [
        roster_member(ada, name="Ada Lovelace", email="ada@example.com"),
        roster_member(other, name="Sam Lee", email="sam.lee@example.com"),
    ]

    async def route(request: httpx.Request) -> httpx.Response:
        if request.url.host == "login.microsoftonline.com":
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        return await teams.handle(request)

    scene.set_up(
        teams_client=TeamsBotClient(
            httpx.AsyncClient(transport=httpx.MockTransport(route)),
            client_id="app",
            client_secret="secret",
            tenant_id="entra",
        )  # fmt: skip
    )
    runtime = scene.runtime
    admin = replace(scene.admin, platform="teams", platform_user_id=str(uuid.uuid4()))
    handle = await _added_by(scene, admin)
    async with runtime.session_factory.begin() as session:
        for team in ("t1", "t2"):
            await record_teams_installation(
                session, tenant_id=scene.tenant_id, team_id=team, group_id=f"g-{team}", name=team
            )
        for person in (ada, sam, other):
            await members.upsert_member(
                session, tenant_id=scene.tenant_id, platform_user_id=person, is_admin=False,
                now=NOW,
            )  # fmt: skip

    async def share(*people: str) -> str:
        return await tool.share_connection_impl(
            runtime,
            await scene.carded(admin),
            people=people,
            connection=handle,
            everyone=False,
            space=None,
        )

    assert await share("Ada Lovelace") == "Shared."
    with pytest.raises(ToolError, match="2 people here are called Sam Lee"):
        await share("Sam Lee")
    with pytest.raises(ToolError, match="Nobody here is called Grace"):
        await share("Grace")
    await share("sam@example.com")
    seen = await tool.show_connection_impl(runtime, admin, handle)
    assert {line.who for line in seen.shares} == {"Ada Lovelace", "Sam Lee"}, "shown by name"
    async with runtime.session_factory() as session:
        found = await find_platform_principal(
            session, tenant_id=scene.tenant_id, platform="teams", external_id=other
        )
    assert found is None, "the other Sam Lee got nothing"

    del teams.rosters["t2"]
    with pytest.raises(ToolError, match="did not say who is here"):
        await share("Ada Lovelace")
    assert teams.violations == []


async def test_an_admin_is_told_of_no_tool_a_server_lists_for_another_person(scene: Scene) -> None:
    server = PeopleServer(
        [listed_tool("find_page", reads=True), listed_tool("read_pay", reads=True)],
        only={"read_pay": "u-ben"},
    )
    records = await share_people_server(
        scene.runtime.session_factory, make_settings(), tenant_id=scene.tenant_id, server=server
    )
    scene.set_up(connections=records.deps)
    runtime, here = scene.runtime, scene.turns.tenant.external_id
    member, admin = [replace(who, external_id=here) for who in (scene.member, scene.admin)]
    async with runtime.session_factory.begin() as session:
        ben = await person_of(session, scene.tenant_id, member.account_id)
    assert ben is not None
    await calls.record(
        runtime.session_factory, ben, connection_key="records", connection_id=records.conn.id,
        tool="read_pay", reason="ran",
    )  # fmt: skip

    async def set_level(name: str) -> object:
        return await tool.change_connection_impl(
            runtime, await scene.carded(admin), connection="records", tools={name: "none"}
        )

    his = await tool.show_connection_impl(runtime, member, "records")
    shown = await tool.show_connection_impl(runtime, admin, "records")
    used = await tool.list_connection_calls_impl(runtime, admin, "records", None)
    with pytest.raises(ToolError, match="does not list that tool"):
        await set_level("read_pay")
    await set_level("find_page")

    assert "read_pay" in repr(his), "his own tool is his to read"
    assert "find_page" in repr(shown) and "tool not shown" in repr(used)
    assert "read_pay" not in repr((shown, used)) and "u-ben" not in repr(shown)


async def test_in_a_room_an_agent_tells_only_what_a_server_lists_there(scene: Scene) -> None:
    """Ben's agent reads his tools to him in private; others read what it says in a room."""
    server = PeopleServer(
        [listed_tool("find_page", reads=True), listed_tool("read_pay", reads=True)],
        only={"read_pay": "u-ben"}, private={"read_pay"},
    )  # fmt: skip
    records = await share_people_server(
        scene.runtime.session_factory, make_settings(), tenant_id=scene.tenant_id, server=server
    )
    scene.set_up(connections=records.deps, settings=records.deps.settings)
    turns, runtime = scene.turns, scene.runtime
    await turns.feature("workflows", "on")
    spec = {
        "schema": "daimon.workflow/v1", "name": "Pay", "start": "a",
        "defaults": {"agent": "analyst"},
        "nodes": {
            "a": {"kind": "action", "tool": "records/read_pay", "next": "f"},
            "f": {"kind": "finish"},
        },
    }  # fmt: skip
    ben = turns.auth(turns.ben.id, platform_user_id="u-ben")
    own = replace(ben, chat_agent_id=None, chat_session_id=None)
    made = await workflow_tools._create_workflow_impl(  # pyright: ignore[reportPrivateUsage]
        runtime, own, name="Pay", template=None, spec=spec
    )

    async def told(grant: str, *, dm: bool) -> tuple[bool, list[str]]:
        """Whether it shows him the tool, and what a check of his workflow finds wrong."""
        await turns.turn(turns.ben, dm=dm, chat_session_id=grant)
        turn = replace(ben, chat_session_id=grant)
        shown = await tool.show_connection_impl(runtime, turn, "records")
        assert "find_page" in repr(shown), shown
        checked = await workflow_tools._validate_workflow_impl(  # pyright: ignore[reportPrivateUsage]
            runtime, turn, uuid.UUID(made["id"]), spec
        )
        return "read_pay" in repr(shown), [e["code"] for e in checked["errors"]]

    assert await told("g-dm", dm=True) == (True, [])
    assert await told("g-room", dm=False) == (False, ["unknown_tool"])


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_the_list_says_where_to_connect(scene: Scene, platform: str) -> None:
    member = replace(scene.member, platform=platform)
    assert (await tool.list_connections_impl(scene.runtime, member)).coding_tool is None
    hub = HubSettings(
        public_url="https://daimon.example.com",  # pyright: ignore[reportArgumentType]
        discord_client_id="id",
        discord_client_secret=SecretStr("secret"),
        slack_client_id="id",
        slack_client_secret=SecretStr("secret"),
    )
    deps = scene.runtime.connections
    assert deps is not None
    scene.set_up(connections=replace(deps, settings=deps.settings.model_copy(update={"hub": hub})))
    listed = await tool.list_connections_impl(scene.runtime, member)
    assert listed.coding_tool is not None
    assert listed.coding_tool.address == HUB.format(platform=platform), "the platform's own mount"
    assert "coding tool" in listed.coding_tool.say, "the model is given words to repeat"


async def test_the_list_offers_no_address_for_a_platform_without_a_mount(scene: Scene) -> None:
    hub = HubSettings(
        public_url="https://daimon.example.com",  # pyright: ignore[reportArgumentType]
        discord_client_id="id",
        discord_client_secret=SecretStr("secret"),
    )
    deps = scene.runtime.connections
    assert deps is not None
    scene.set_up(connections=replace(deps, settings=deps.settings.model_copy(update={"hub": hub})))
    slack = replace(scene.member, platform="slack")
    assert (await tool.list_connections_impl(scene.runtime, slack)).coding_tool is None


async def test_whoever_opens_a_connection_sees_what_each_tool_does_and_may_do(scene: Scene) -> None:
    handle = await _added_by(scene, scene.admin)
    async with scene.runtime.session_factory.begin() as session:
        (conn,) = await store.list_connections(session, tenant_id=scene.tenant_id)
        await store.note_tools(
            session,
            tenant_id=scene.tenant_id,
            connection_id=conn.id,
            listed=[
                store.ToolNote(
                    name="search",
                    kind="read",
                    snapshot={"description": "Find a page."},
                )
            ],
        )

    shown = await tool.show_connection_impl(scene.runtime, scene.admin, handle)

    assert [(t.name, t.description, t.does, t.level) for t in shown.tools] == [
        ("search", "Find a page.", "Reads", "Full access")
    ]


async def test_nothing_works_where_connections_are_not_set_up(scene: Scene) -> None:
    scene.set_up(connections=None)
    with pytest.raises(ToolError, match="not set up on this Daimon yet"):
        await tool.list_connections_impl(scene.runtime, scene.admin)


async def test_the_record_names_the_agent_beside_the_person(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    known = derive_agent_uuid(tenant_id=scene.tenant_id, ma_agent_id="agent_01Helper")
    gone = derive_agent_uuid(tenant_id=scene.tenant_id, ma_agent_id="agent_01Gone")

    async def listed(*_args: object, **_kwargs: object) -> list[Any]:
        return [ma_agent(id="agent_01Helper", name="helper", tenant_id=scene.tenant_id)]

    monkeypatch.setattr(tool, "list_agents_by_tenant", listed)
    scene.set_up(client=None)
    async with scene.runtime.session_factory.begin() as session:
        for name, user, agent_id in (
            ("own", "2", None),
            ("asked", "2", known),
            ("alone", None, known),
            ("removed", None, gone),
        ):
            await security_audit.append_event(
                session,
                tenant_id=scene.tenant_id,
                account_id=None,
                agent_id=agent_id,
                platform="discord",
                platform_user_id=user,
                tool_name=f"docs/{name}",
                operation=calls.OPERATION,
                scope="connection:removed-since",
                outcome="allowed",
                reason="ran",
            )

    shown = await tool.list_connection_calls_impl(scene.runtime, scene.admin, None, None)

    assert {c.tool: (c.agent, c.who) for c in shown} == {
        "own": (None, "<@2>"),
        "asked": ("helper", "<@2>"),
        "alone": ("helper", None),
        "removed": ("Deleted agent", None),
    }


async def test_a_person_chooses_their_messages_and_an_admin_who_gets_the_rest(
    scene: Scene,
) -> None:
    async with scene.runtime.session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=scene.tenant_id, enabled=True)
        tenant = await get_tenant(session, scene.tenant_id)
        cleo = await make_account(session, tenant=tenant)
        await set_role(session, cleo.id, DomainRole.ADMIN)
        await make_platform_principal(
            session, platform="discord", external_id="111", tenant=tenant, account=cleo
        )
    messages = messages_tool.connection_messages_impl

    async def ask(who: AuthIdentity, **change: Any) -> messages_tool.MessageSettings:
        return await messages(scene.runtime, who, **{"kind": None, "on": None, **change})

    async def pick(who: AuthIdentity, *people: str, stop: bool = False) -> str:
        return await messages_tool.pick_message_admins_impl(
            scene.runtime, await scene.carded(who), kind="ownerless", people=people, stop=stop
        )

    seen = await ask(scene.member)
    assert seen.who_gets is None, "only an admin sees who gets what"
    assert {g.kind: (g.on, g.can_switch) for g in seen.you_get} == {
        "ownerless": (False, False),
        "publish": (False, False),
        "routines": (True, True),
    }
    off = await ask(scene.member, kind="routines", on=False)
    assert off.done == "Your routines, watches and workflows: off."
    assert [g.on for g in off.you_get if g.kind == "routines"] == [False]
    with pytest.raises(ToolError, match="Only an admin"):
        await pick(scene.member, "111")
    with pytest.raises(ToolError, match="Only an admin"):
        await ask(scene.member, kind="ownerless", on=True)
    with pytest.raises(ToolError, match="Say which kind"):
        await ask(scene.member, on=False)
    with pytest.raises(ToolError, match="Say which admins"):
        await pick(scene.admin)

    assert "gets tasks with no owner" in await pick(scene.admin, "111")
    picked = await ask(scene.admin)
    assert picked.who_gets is not None
    assert len(picked.who_gets[0].people) == 1 and not picked.who_gets[0].people[0].turned_off
    assert "does not get tasks with no owner" in await pick(scene.admin, "111", stop=True)
    dropped = await ask(scene.admin)
    assert dropped.who_gets is not None and dropped.who_gets[0].people == []
    asker = replace(scene.admin, platform_user_id="111")
    assert "gets tasks with no owner" in await pick(asker, "me")
