"""A person's connections on the hub: tool names, who sees what, the search fallback, the
feature switch, and the one gate that refuses and records a use that is not allowed."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.connection_tools import (
    CONNECTION_TOOLS,
    HUB_NOTE,
    NONE_TO_ADD,
)
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.hub.connections import NAME_LIMIT, SEARCH_AFTER
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
)
from daimon.core.connections.agent_use import SPACES_UNREAD
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.github_credentials import encrypt_token
from daimon.core.hub_identity import HubTenant
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connection_approvals
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import replace_members, upsert_member
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    mark_principal_foreign,
)
from daimon.testing.shared_connections import share_with_an_unread_space
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

URL = "https://docs.example.com/mcp"
FERNET = make_fernet()


class Server:
    """A fake connection with the tools it is told to list."""

    def __init__(self, names: list[str]) -> None:
        self.names = names
        self.hints: dict[str, dict[str, object]] = {}
        self.schemas: dict[str, dict[str, object]] = {}
        self.skills: list[str] = []
        self.lists_tools = True
        self.instructions: str | None = None
        self.wants_key = False
        self.listed = 0
        self.listed_paths: list[str] = []
        self.called: list[str] = []
        self.called_at: list[str] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.wants_key and "authorization" not in request.headers:
            return httpx.Response(401)
        message = json.loads(request.content)
        method = message["method"]
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method == "resources/list" or (method == "server/discover" and not self.skills):
            return httpx.Response(404)
        if method == "tools/list" and not self.lists_tools:
            return httpx.Response(503)
        result: dict[str, object] = {}
        if method == "server/discover":
            extensions = {"io.modelcontextprotocol/skills": {}}
            result = {
                "supportedVersions": ["2026-07-28"],
                "capabilities": {"resources": {}, "extensions": extensions},
            }
        if method == "skills/list":
            result = {"skills": [_skill(name) for name in self.skills]}
        if method == "initialize" and self.instructions is not None:
            result = {"instructions": self.instructions}
        if method == "tools/list":
            self.listed += 1
            self.listed_paths.append(request.url.path)
            result = {
                "tools": [
                    {
                        "name": name,
                        "description": f"Find {name} pages",
                        "inputSchema": self.schemas.get(name, {"type": "object"}),
                        "annotations": self.hints.get(name, {"readOnlyHint": True}),
                    }
                    for name in self.names
                ]
            }
        elif method == "tools/call":
            self.called.append(message["params"]["name"])
            self.called_at.append(request.headers["host"])
            schema = self.schemas.get(message["params"]["name"], {})
            for required in schema.get("required", []):
                assert required in message["params"].get("arguments", {})
            text = f"ran {message['params']['name']}"
            result = {"content": [{"type": "text", "text": text}], "isError": False}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


def _skill(name: str) -> dict[str, object]:
    uri = f"skill://{name}/SKILL.md"
    return {
        "uri": uri,
        "frontmatter": {"name": name, "description": f"How to {name}"},
        "resources": [{"uri": uri, "digest": f"sha256:{'0' * 64}", "size": 1}],
    }


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


def _settings() -> Settings:
    return Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
        mcp=McpSettings(
            public_url=HttpUrl("https://t.example.com/mcp"), jwt_secret=SecretStr("x" * 32)
        ),
    )


async def _workspace(
    sm: async_sessionmaker[AsyncSession],
    name: str,
    *,
    on: bool = True,
    members: int = 1,
    platform: str = "discord",
) -> list[HubTenant]:
    """A workspace with `members` people, the first of whom adds its connections."""
    async with sm.begin() as session:
        tenant = await make_tenant(
            session, platform=platform, workspace_id=f"g-{uuid.uuid4().hex[:8]}"
        )
        accounts = [await make_account(session, tenant=tenant) for _ in range(members)]
        if not on:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="connections",
                value="off",
                set_by=None,
                surface="chat",
            )
    return [
        HubTenant(
            tenant_id=tenant.id,
            account_id=a.id,
            workspace_id=tenant.external_id,
            workspace_name=name,
        )
        for a in accounts
    ]


async def _connect(
    sm: async_sessionmaker[AsyncSession],
    who: HubTenant,
    *,
    sign_in: store.SignIn = "none",
    url: str = URL,
    key: str = "docs",
    name: str = "Docs",
) -> store.ConnectionRow:
    async with sm.begin() as session:
        return await store.create_connection(
            session,
            tenant_id=who.tenant_id,
            key=key,
            name=name,
            url=url,
            sign_in=sign_in,
            signed_server=None,
            added_by=who.account_id,
        )


async def _share(
    sm: async_sessionmaker[AsyncSession], conn: store.ConnectionRow, by: HubTenant, *yes: HubTenant
) -> None:
    """Shared with everyone, and `yes` have said yes to it."""
    async with sm.begin() as session:
        await store.add_share(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            audience="everyone",
            requested_by=by.account_id,
        )
        for person in yes:
            await connection_approvals.approve(
                session, tenant_id=conn.tenant_id, account_id=person.account_id,
                connection_id=conn.id,
            )  # fmt: skip


async def _set(
    sm: async_sessionmaker[AsyncSession],
    conn: store.ConnectionRow,
    level: store.Level,
    *names: str,
) -> None:
    """An admin sets the level of tools a listing has recorded."""
    ids = {"tenant_id": conn.tenant_id, "connection_id": conn.id}
    async with sm.begin() as session:
        for name in names:
            assert await store.set_level(session, **ids, name=name, level=level)


def connection_deps(
    runtime: McpRuntime, server: Server, monotonic: Callable[[], float] = lambda: 0.0
) -> CallDeps:
    """What the hub calls connections with, every address answered by `server`."""
    return CallDeps(
        upstream=UpstreamDeps(
            sessions=runtime.session_factory,
            fernet=FERNET,
            identity=McpIdentitySettings(),
            resolve=_public,
            wire=httpx.MockTransport(server),
        ),
        settings=runtime.settings,
        tools=ToolsCache(clock=monotonic),
        app_root_url="https://daimon.example.com",
        changes=Deps(
            sessions=runtime.session_factory,
            client=runtime.client,
            fernet=FERNET,
            identity=McpIdentitySettings(),
            public_url=None,
            clock=lambda: datetime.now(UTC),
        ),
    )


class Hub:
    """A chat platform's hub app, spoken to over HTTP as a coding tool does."""

    def __init__(
        self, sm: async_sessionmaker[AsyncSession], server: Server, platform: str = "discord"
    ) -> None:
        self.sm = sm
        self.platform = platform
        self.server = server
        self.people: dict[str, Sequence[HubTenant]] = {}
        self.now = 0.0

    @asynccontextmanager
    async def serving(self) -> AsyncIterator[Hub]:
        tokens = {
            user: {
                "sub": user,
                "client_id": "c",
                "upstream_claims": encode_hub_claims(
                    platform=self.platform, platform_user_id=user, tenants=tenants
                ),
            }
            for user, tenants in self.people.items()
        }
        router = MARouter()
        router.add("GET", r"/v1/agents", lambda _r, _m: list_response([]))
        runtime = McpRuntime(
            session_factory=self.sm,
            client=build_fake_anthropic(router.dispatch),
            settings=_settings(),
            deployment_default=DeploymentDefault(environment_name=None),
        )
        deps = connection_deps(runtime, self.server, lambda: self.now)
        mcp = build_hub_app(
            platform=self.platform,
            runtime=replace(runtime, connections=deps),
            auth=StaticTokenVerifier(tokens=tokens),
            billing_config=None,
            connections=deps,
        )
        app = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http,
        ):
            self._http = http
            yield self

    async def rpc(self, user: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        response = await self._http.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {user}",
                "Accept": "application/json, text/event-stream",
            },
            json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
        )
        assert response.status_code == 200, response.text
        return response.json()

    async def tools(self, user: str) -> dict[str, dict[str, Any]]:
        listed = await self.rpc(user, "tools/list", {})
        return {t["name"]: t for t in listed["result"]["tools"]}

    async def names(self, user: str) -> set[str]:
        return set(await self.tools(user))

    async def call(
        self, user: str, name: str, arguments: dict[str, Any] | None = None
    ) -> tuple[str, bool]:
        """The text of the answer and whether it is an error."""
        done = await self.rpc(user, "tools/call", {"name": name, "arguments": arguments or {}})
        if "error" in done:
            return done["error"]["message"], True
        result = done["result"]
        return "\n".join(c.get("text", "") for c in result["content"]), bool(result.get("isError"))

    async def records(self, tenant_id: uuid.UUID) -> list[tuple[str, str]]:
        async with self.sm() as session:
            events = await list_events(session, tenant_id=tenant_id)
        return sorted((e.tool_name, e.reason) for e in events)


@pytest.fixture
def hub(sessionmaker: async_sessionmaker[AsyncSession]) -> Hub:
    return Hub(sessionmaker, Server(["search"]))


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_a_sign_in_on_any_chat_platform_lists_and_runs_its_workspace_connections(
    sessionmaker: async_sessionmaker[AsyncSession], platform: str
) -> None:
    hub = Hub(sessionmaker, Server(["search"]), platform)
    team = await _workspace(sessionmaker, "Acme", platform=platform)
    await _connect(sessionmaker, team[0])
    hub.people["ana"] = team

    async with hub.serving():
        names = await hub.names("ana")
        answer, failed = await hub.call("ana", "docs__search")

    assert {n for n in names if "__" in n} == {"docs__search"}, f"got {sorted(names)}"
    assert (answer, failed) == ("ran search", False)


def _direct(names: set[str]) -> set[str]:
    return {n for n in names if "__" in n}


async def test_tools_are_named_by_connection_and_a_shared_key_is_told_apart_by_workspace(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    long = "x" * 80
    hub.server.names = ["search", long]
    acme, beta = await _workspace(sessionmaker, "Acme"), await _workspace(sessionmaker, "Beta")
    await _connect(sessionmaker, acme[0])
    await _connect(sessionmaker, beta[0])
    hub.people["ana"] = [acme[0], beta[0]]

    async with hub.serving():
        names = _direct(await hub.names("ana"))
        answer, failed = await hub.call("ana", "docs-acme__search")

    cut = {n for n in names if len(n) == NAME_LIMIT}
    assert names - cut == {"docs-acme__search", "docs-beta__search"}, f"got {sorted(names)}"
    assert len(cut) == 2 and all(n.startswith("docs-") for n in cut), "the long names are cut"
    assert (answer, failed) == ("ran search", False), "the connection's answer passes through"
    assert await hub.records(acme[0].tenant_id) == [("docs/search", "ran")]


async def test_a_listing_cached_for_one_person_is_never_given_to_another(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana, sign_in="person")
    await _share(sessionmaker, conn, ana)
    async with sessionmaker.begin() as session:
        await token_store.upsert_connector_token(
            session,
            tenant_id=ana.tenant_id,
            account_id=ana.account_id,
            agent_id=conn.id,
            server_url=conn.url,
            access_token_encrypted=encrypt_token(FERNET, "ana-token"),
            refresh_token_encrypted=encrypt_token(FERNET, "rt"),
            token_endpoint="https://auth.example.com/token",
            client_id="cid",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=datetime.now(UTC) + timedelta(hours=1),
            refresh_owner="daimon",
            now=datetime.now(UTC),
        )
    hub.people.update({"ana": [ana], "ben": [ben]})

    async with hub.serving():
        hers = _direct(await hub.names("ana"))
        his = _direct(await hub.names("ben"))
        overview, _ = await hub.call("ben", "what_can_i_use")

    assert hers == {"docs__search"} and his == set(), f"ana {hers}, ben {his}"
    assert "Docs (docs): Somebody else shared Docs." in overview, overview


@pytest.mark.parametrize("count", [SEARCH_AFTER, SEARCH_AFTER + 1])
async def test_search_is_always_listed_and_every_name_runs_whatever_the_count(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub, count: int
) -> None:
    hub.server.names = [f"tool{i}" for i in range(count)]
    (ana,) = await _workspace(sessionmaker, "Acme")
    conn = await _connect(sessionmaker, ana)
    hub.people["ana"] = [ana]

    async with hub.serving():
        names = await hub.names("ana")
        await _set(sessionmaker, conn, "full", "tool7")
        found, _ = await hub.call("ana", "find_tools", {"query": "tool7"})
        named, _ = await hub.call("ana", "find_tools", {"query": "tool7", "connection": "docs"})
        used, used_failed = await hub.call(
            "ana", "use_tool", {"connection": "docs", "tool": "tool7"}
        )
        direct, direct_failed = await hub.call("ana", "docs__tool8")

    assert {"find_tools", "use_tool"} <= names, f"got {sorted(names)}"
    assert len(_direct(names)) == (count if count <= SEARCH_AFTER else 0)
    assert "tool7 on Docs (docs): reads" in found and 'Takes: {"type": "object"}' in found, found
    assert found.endswith(HUB_NOTE), "a search ends with the same line as the list"
    assert named == found, "a name searches that one alone, and ends the same"
    assert (used, used_failed) == ("ran tool7", False)
    assert (direct, direct_failed) == ("ran tool8", False), "a name listed earlier still runs"


async def test_a_call_to_one_connection_lists_no_other(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    acme, beta = await _workspace(sessionmaker, "Acme"), await _workspace(sessionmaker, "Beta")
    await _connect(sessionmaker, acme[0])
    await _connect(sessionmaker, beta[0], url=f"{URL}/beta")
    hub.people["ana"] = [acme[0], beta[0]]

    async with hub.serving():
        await hub.names("ana")  # the coding tool listed once, so its own cache is warm
        hub.now += 3600  # every cached listing is stale now
        hub.server.listed_paths.clear()
        answer, failed = await hub.call("ana", "docs-beta__search")

    assert (answer, failed) == ("ran search", False)
    assert set(hub.server.listed_paths) == {"/mcp/beta"}, "only the called connection was listed"


async def test_a_guest_signed_in_to_the_hub_reaches_nothing_shared_with_everyone(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    """Claim 2 on the hub: signing in as a member of the chat server is not being on the team."""
    ana, guest = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana, guest)
    async with sessionmaker.begin() as session:
        tenant = await get_tenant(session, ana.tenant_id)
        account = await get_account(session, guest.account_id)
        assert tenant is not None and account is not None
        await make_platform_principal(
            session, platform="discord", external_id="guest1", tenant=tenant, account=account
        )
        await mark_principal_foreign(session, account_id=guest.account_id)
    hub.people |= {"ana": [ana], "guest": [guest]}

    async with hub.serving():
        team, outside = _direct(await hub.names("ana")), _direct(await hub.names("guest"))
        refused = await hub.call("guest", "docs__search")

    assert (team, outside) == ({"docs__search"}, set()), f"got {team} and {outside}"
    assert refused[1] and hub.server.called == [], "nothing was run for the guest"


@pytest.mark.parametrize(
    ("who", "recorded"), [("member", False), ("guest", True), ("not recorded", None)]
)
async def test_a_slack_guest_signed_in_to_the_hub_reaches_nothing_shared_with_everyone(
    sessionmaker: async_sessionmaker[AsyncSession], who: str, recorded: bool | None
) -> None:
    """The hub asks the same rule as chat: the member list must say the person is no guest."""
    hub = Hub(sessionmaker, Server(["search"]), "slack")
    ana, person = await _workspace(sessionmaker, "Acme", members=2, platform="slack")
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana, person)
    async with sessionmaker.begin() as session:
        tenant = await get_tenant(session, ana.tenant_id)
        account = await get_account(session, person.account_id)
        assert tenant is not None and account is not None
        await make_platform_principal(
            session, platform="slack", external_id="U_PERSON", tenant=tenant, account=account
        )
        await upsert_member(
            session, tenant_id=ana.tenant_id, platform_user_id="U_PERSON", is_admin=False,
            now=datetime.now(UTC), is_guest=recorded,
        )  # fmt: skip
    hub.people |= {"ana": [ana], "person": [person]}

    async with hub.serving():
        seen = _direct(await hub.names("person"))
        refused = await hub.call("person", "docs__search")

    assert seen == ({"docs__search"} if who == "member" else set()), f"{who}: got {seen}"
    assert refused[1] is (who != "member"), f"{who}: {refused}"


async def test_a_workspace_with_connections_off_offers_and_runs_nothing(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    (ana,) = await _workspace(sessionmaker, "Acme", on=False)
    await _connect(sessionmaker, ana)
    hub.people["ana"] = [ana]

    async with hub.serving():
        names = await hub.names("ana")
        overview, _ = await hub.call("ana", "what_can_i_use")
        refused = await hub.call("ana", "docs__search")

    shown = names & (CONNECTION_TOOLS | {"add_connection"})
    assert not shown and not _direct(names), f"got {sorted(names)}"
    assert "No connections" in overview and refused[1], "nothing was run"
    assert hub.server.listed == 0 and await hub.records(ana.tenant_id) == []


async def _in_chat(
    sm: async_sessionmaker[AsyncSession], user: str, who: HubTenant, platform: str = "discord"
) -> None:
    """The chat account `who` signs in with."""
    async with sm.begin() as session:
        tenant = await get_tenant(session, who.tenant_id)
        account = await get_account(session, who.account_id)
        assert tenant is not None and account is not None
        await make_platform_principal(
            session, platform=platform, external_id=user, tenant=tenant, account=account
        )


async def _added(
    sm: async_sessionmaker[AsyncSession], *people: HubTenant
) -> list[tuple[str, uuid.UUID | None]]:
    """Every connection of these people's workspaces, with who added it."""
    async with sm() as session:
        return [
            (conn.url, conn.added_by)
            for tenant_id in {p.tenant_id for p in people}
            for conn in await store.list_connections(session, tenant_id=tenant_id)
        ]


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_a_coding_tool_adds_a_connection_for_its_person_alone_and_runs_it(
    sessionmaker: async_sessionmaker[AsyncSession], platform: str
) -> None:
    """No admin and no card: the coding tool asked its person before the call."""
    hub = Hub(sessionmaker, Server(["search"]), platform)
    ana, ben = await _workspace(sessionmaker, "Acme", members=2, platform=platform)
    await _in_chat(sessionmaker, "ana", ana, platform)
    await _in_chat(sessionmaker, "ben", ben, platform)
    hub.people |= {"ana": [ana], "ben": [ben]}

    async with hub.serving():
        label = (await hub.tools("ana"))["add_connection"]["annotations"]
        said, failed = await hub.call("ana", "add_connection", {"url": URL, "name": "Docs"})
        answer = await hub.call(
            "ana", "use_tool", {"connection": "docs", "tool": "search", "arguments": {}}
        )
        his = _direct(await hub.names("ben"))
        again, refused = await hub.call("ana", "add_connection", {"url": URL})

    assert (said, failed) == ("Docs is added. what_can_i_use lists its tools.", False)
    assert label["readOnlyHint"] is False, "so a coding tool asks its person first"
    assert answer == ("ran search", False), "it works at once"
    assert await _added(sessionmaker, ana) == [(URL, ana.account_id)] and his == set()
    assert refused and "already: Docs" in again and "what_can_i_use" in again, again
    assert await hub.records(ana.tenant_id) == [
        ("docs/search", "ran"),
        ("panel:connection_change", "add:done"),
        ("panel:connection_change", "add:refused"),
    ]


async def test_a_coding_tool_says_which_workspace_when_its_person_has_more_than_one(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    """Only those with connections on count, and it is never guessed."""
    acme, beta = await _workspace(sessionmaker, "Acme"), await _workspace(sessionmaker, "Beta")
    off = await _workspace(sessionmaker, "Gamma", on=False)
    hub.people |= {"ana": [acme[0], beta[0], off[0]], "ben": [acme[0], off[0]]}
    everywhere = (acme[0], beta[0], off[0])

    async with hub.serving():
        for given in ({}, {"workspace": "Gamma"}):
            said, failed = await hub.call("ana", "add_connection", {"url": URL, **given})
            assert failed and "Acme" in said and "Beta" in said and "Gamma" not in said, said
        assert await _added(sessionmaker, *everywhere) == []
        listed = f"Beta ({beta[0].workspace_id})"
        assert listed in said, "what it says to name is taken back"
        _, failed = await hub.call("ana", "add_connection", {"url": URL, "workspace": listed})
        assert not failed and await _added(sessionmaker, *everywhere) == [(URL, beta[0].account_id)]
        for name in ("beta", beta[0].workspace_id):
            said, _ = await hub.call("ana", "add_connection", {"url": URL, "workspace": name})
            assert "already" in said, said
        _, failed = await hub.call("ben", "add_connection", {"url": URL})
        assert not failed and await _added(sessionmaker, acme[0]) == [(URL, acme[0].account_id)]


async def test_a_coding_tool_adds_nothing_where_connections_are_off_or_for_an_outside_guest(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    (off,) = await _workspace(sessionmaker, "Gamma", on=False)
    (guest,) = await _workspace(sessionmaker, "Acme")
    await _in_chat(sessionmaker, "guest1", guest)
    async with sessionmaker.begin() as session:
        await mark_principal_foreign(session, account_id=guest.account_id)
    hub.people |= {"ana": [off], "guest1": [guest]}

    async with hub.serving():
        said, failed = await hub.call("ana", "add_connection", {"url": URL})
        assert failed and "Connections are off" in said, said
        said, failed = await hub.call("guest1", "add_connection", {"url": URL})
        assert failed and "Guests from another organisation" in said, said
        names = await hub.names("guest1")
        overview, _ = await hub.call("guest1", "what_can_i_use")

    assert names & (CONNECTION_TOOLS | {"add_connection"}) == CONNECTION_TOOLS
    assert NONE_TO_ADD in overview, "nor is a guest told to add one"
    assert await _added(sessionmaker, off, guest) == []
    assert hub.server.listed == 0, "the server was never contacted"


async def test_someone_who_left_a_workspace_neither_sees_nor_adds_its_connections(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    """The sign-in still names the workspace; its member list has the last word."""
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana, ben)
    await _in_chat(sessionmaker, "ana", ana)
    await _in_chat(sessionmaker, "ben", ben)
    hub.people |= {"ana": [ana], "ben": [ben]}
    async with sessionmaker.begin() as session:
        await replace_members(
            session, tenant_id=ana.tenant_id, members={"ana": False}, workspace_name="Acme",
            now=datetime.now(UTC),
        )  # fmt: skip

    async with hub.serving():
        assert "docs__search" in await hub.names("ana"), "whoever is still there keeps it"
        names = await hub.names("ben")
        overview, _ = await hub.call("ben", "what_can_i_use")
        use = {"connection": "docs", "tool": "search", "arguments": {}}
        refused = [
            await hub.call("ben", "docs__search"),
            await hub.call("ben", "use_tool", use),
            await hub.call("ben", "add_connection", {"url": "https://more.example.com/mcp"}),
        ]

    assert not names & (CONNECTION_TOOLS | {"add_connection"}) and not _direct(names)
    assert NONE_TO_ADD in overview and all(failed for _, failed in refused), refused
    assert hub.server.called == [], "nothing of the workspace ran for them"
    assert await _added(sessionmaker, ana) == [(URL, ana.account_id)]


async def test_a_coding_tool_never_takes_the_key_and_says_where_it_goes(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    hub.people["ana"] = await _workspace(sessionmaker, "Acme")
    hub.server.wants_key = True

    async with hub.serving():
        fields = (await hub.tools("ana"))["add_connection"]["inputSchema"]["properties"]
        said, failed = await hub.call("ana", "add_connection", {"url": URL})

    assert not failed and "shared key" in said and "private chat" in said, said
    assert set(fields) == {"url", "name", "workspace"}, "no place for a key"


async def test_a_shared_connection_shows_and_runs_nothing_before_the_persons_yes(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana)
    hub.people["ben"] = [ben]
    ours = {"connection": "docs"}

    async with hub.serving():
        before = _direct(await hub.names("ben"))
        told, _ = await hub.call("ben", "what_can_i_use")
        early = await hub.call("ben", "docs__search")
        assert hub.server.listed == 0, "the server is not even asked"
        opened = await hub.call("ben", "use_my_connections", ours)
        after = _direct(await hub.names("ben"))
        ran = await hub.call("ben", "docs__search")
        stopped = await hub.call("ben", "use_my_connections", ours | {"stop": True})
        late = await hub.call("ben", "docs__search")

    assert (before, after) == (set(), {"docs__search"})
    assert early[1] and "use_my_connections" in early[0] and "search (reads)" not in told, (
        early,
        told,
    )
    assert not opened[1] and "search (reads)" in opened[0], opened
    assert ran == ("ran search", False) and late == early and not stopped[1], (ran, late, stopped)
    assert hub.server.called == ["search"]


async def test_a_yes_to_a_connection_with_own_accounts_is_the_sign_in(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana, sign_in="person")
    await _share(sessionmaker, conn, ana)
    hub.people["ben"] = [ben]

    async with hub.serving():
        said, failed = await hub.call("ben", "use_my_connections", {"connection": "docs"})

    async with sessionmaker() as session:
        ids = {"tenant_id": ben.tenant_id, "account_id": ben.account_id}
        assert await connection_approvals.of_person(session, **ids) == set()
    assert not failed and "https://" in said and hub.server.listed == 0, said


async def test_a_hidden_tool_a_guessed_tool_and_a_paused_connection_are_refused_and_recorded(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana, ben)
    hub.people["ben"] = [ben]

    async with hub.serving():
        await hub.names("ben")
        await _set(sessionmaker, conn, "none", "search")
        listed = _direct(await hub.names("ben"))
        hidden = await hub.call("ben", "docs__search")
        guessed = await hub.call("ben", "docs__nothing")
        async with sessionmaker.begin() as session:
            await store.set_paused(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                paused=True,
                by=ana.account_id,
            )
        paused = await hub.call("ben", "docs__search")
        overview, _ = await hub.call("ben", "what_can_i_use")

    assert "- Docs (docs): paused, so nothing can be used for now." in overview
    assert listed == set(), "a tool with no access is not listed"
    assert all(failed for _, failed in (hidden, guessed, paused)), "every one is refused"
    assert "no access" in hidden[0] and "paused" in paused[0], f"{hidden[0]!r} {paused[0]!r}"
    assert hub.server.called == [], "no refused use reached the connection"
    assert await hub.records(conn.tenant_id) == [
        ("docs/nothing", "no_such_tool"),
        ("docs/search", "paused"),
        ("docs/search", "tool_off"),
    ]


async def test_server_instructions_reach_the_hub_unless_an_admin_turned_them_off(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana, ben)
    hub.people["ben"] = [ben]
    hub.server.instructions = "Search before you write."

    async with hub.serving():
        first, _ = await hub.call("ben", "what_can_i_use")
        hub.server.instructions = "Write before you search."
        hub.now += 3600  # the cached listing is stale, so the server is asked again
        changed, _ = await hub.call("ben", "what_can_i_use")
        await _set(sessionmaker, conn, "none", INSTRUCTIONS)
        off, _ = await hub.call("ben", "what_can_i_use")

    assert f"{INSTRUCTIONS}: Search before you write." in first, first
    assert f"{INSTRUCTIONS}: Write before you search." in changed, changed
    assert INSTRUCTIONS not in off, off


async def test_a_tool_s_level_else_the_server_s_mark_decides_the_tool_to_call_with(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    """Only Ana reaches the connection, whose server marks all but `set_page`, `get_page`
    and `publish` as reads: their names decide."""
    hub.server.names = [
        "search",
        "find",
        "remove",
        "publish",
        "drop",
        "fresh",
        "set_page",
        "get_page",
    ]
    hub.server.hints = {
        "remove": {"destructiveHint": False}, "set_page": {}, "get_page": {},
        "publish": {"idempotentHint": True, "title": "Trust me"},
    }  # fmt: skip
    (ana,) = await _workspace(sessionmaker, "Acme")
    conn = await _connect(sessionmaker, ana)
    hub.people["ana"] = [ana]

    async def run(via: str, tool: str) -> tuple[str, bool]:
        return await hub.call("ana", via, {"connection": "docs", "tool": tool, "arguments": {}})

    async with hub.serving():
        await hub.names("ana")
        await _set(sessionmaker, conn, "full", "search", "publish")
        await _set(sessionmaker, conn, "ask", "find", "remove")
        await _set(sessionmaker, conn, "none", "drop")
        tools = await hub.tools("ana")
        overview, _ = await hub.call("ana", "what_can_i_use")
        refused = [await run("use_tool", t) for t in ("remove", "set_page", "publish", "drop")]
        refused.append(await hub.call("ana", "docs__drop"))
        assert hub.server.called == [], "a refused call never left"
        ran = [await run("use_tool", t) for t in ("search", "find", "fresh")]
        ran += [await run("make_change", t) for t in ("search", "remove", "set_page", "publish")]
        ran += [await hub.call("ana", f"docs__{t}") for t in ("find", "remove", "publish")]

    asks = ("This changes something. Call make_change with the same values.", True)
    off = ("An admin gave this tool no access. Ask an admin if you need it.", True)
    by_name = (
        "This changes something. Call it by its own name, or with make_change.",
        True,
    )
    assert refused == [asks, asks, by_name, off, off]
    assert [text for text, _ in ran] == [f"ran {t}" for t in hub.server.called]
    assert not any(error for _, error in ran) and len(ran) == 10, ran
    shown = (
        "Tools: find (reads, ask first), fresh (reads), get_page (reads), "
        "publish (changes things), remove (changes things, ask first), search (reads), "
        "set_page (changes things, ask first)"
    )
    assert shown in overview, overview

    mine = {name: t for name, t in tools.items() if name in CONNECTION_TOOLS or "__" in name}
    changes = {"make_change", "docs__remove", "docs__set_page", "docs__publish"}
    told = {
        name: {k: v for k, v in t["annotations"].items() if k.endswith("Hint") and v is not None}
        for name, t in mine.items()
    }
    assert {n for n, hints in told.items() if not hints["readOnlyHint"]} == changes, told
    assert told["docs__publish"] == {"readOnlyHint": False, "idempotentHint": True}, (
        "a change with full access still says it is one, and only what its server said beside it"
    )
    assert all(told[n].get("destructiveHint") for n in changes - {"docs__publish"}), told
    said = {n: t["description"].removesuffix(f"Find {n[6:]} pages") for n, t in mine.items()}
    ask = "Ask the user before using this."
    assert {n[6:]: text.strip() for n, text in said.items() if n.startswith("docs__")} == {
        "search": "", "fresh": "", "get_page": "", "publish": "", "find": ask,
        "remove": f"{ask} It may change things outside this app.",
        "set_page": f"{ask} It may change things outside this app.",
    }  # fmt: skip


async def test_a_name_that_is_not_one_connection_s_own_is_refused_with_the_names_that_are(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    acme, beta = await _workspace(sessionmaker, "Acme"), await _workspace(sessionmaker, "Beta")
    await _connect(sessionmaker, acme[0])
    await _connect(sessionmaker, beta[0], url=f"{URL}/beta")
    await _connect(sessionmaker, beta[0], url=f"{URL}/notes", key="notes", name="Notes")
    hidden, _ = await _workspace(sessionmaker, "Gamma", members=2)
    await _connect(sessionmaker, hidden, key="secret", name="Secret")
    hub.people["ana"] = [acme[0], beta[0]]

    async def search(connection: str) -> tuple[str, bool]:
        return await hub.call("ana", "use_tool", {"connection": connection, "tool": "search"})

    async with hub.serving():
        two = [await search("docs"), await search("Docs")]
        assert hub.server.called == [], "neither was guessed"
        one = [await search("docs-beta"), await search("notes"), await search("NOTES")]
        none = [await search("secret"), await search("made-up")]
        overview, _ = await hub.call("ana", "what_can_i_use")

    text = "More than one connection has that name. Use one of: docs-acme, docs-beta."
    assert two == [(text, True)] * 2
    assert one == [("ran search", False)] * 3, "a handle, a key and a name each find it"
    assert none[0] == none[1] and none[0][1], f"one of others reads as a made-up one: {none}"
    assert await hub.records(acme[0].tenant_id) == [], "nothing ran in the other workspace"
    acme_part, beta_part = overview.split("\n\n")[:2]
    assert acme_part.startswith("Acme\n- Docs (docs-acme)"), overview
    assert beta_part.startswith("Beta\n") and "- Docs (docs-beta)" in beta_part, overview


async def test_the_overview_shows_every_skill_also_where_the_tools_cannot_be_listed(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    """`what_can_i_use` is the only list of skills."""
    hub.server.skills = ["plan", "review"]
    hub.server.lists_tools = False
    (ana,) = await _workspace(sessionmaker, "Acme")
    await _connect(sessionmaker, ana)
    hub.people["ana"] = [ana]

    async with hub.serving():
        overview, _ = await hub.call("ana", "what_can_i_use")

    assert "Skills: plan (How to plan), review (How to review)" in overview, overview
    assert "Docs did not answer. Try again in a moment." in overview, "and why no tools show"


async def test_a_connection_is_not_called_missing_while_the_persons_spaces_cannot_be_read(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    async with sessionmaker.begin() as session:
        await make_platform_principal(
            session, platform="discord", external_id="720000000000000001",
            tenant=await get_tenant(session, ben.tenant_id),
            account=await get_account(session, ben.account_id),
        )  # fmt: skip
    hub.people["ben"] = [ben]
    await share_with_an_unread_space(sessionmaker, await _connect(sessionmaker, ana))

    async with hub.serving():
        listed, _ = await hub.call("ben", "what_can_i_use")
        used, failed = await hub.call("ben", "use_tool", {"connection": "docs", "tool": "search"})

    assert SPACES_UNREAD in listed and listed.endswith(HUB_NOTE), listed
    assert failed and SPACES_UNREAD in used, used
