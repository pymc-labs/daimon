"""A person's connections on the hub: tool names, who sees what, the search fallback, the
feature switch, and the one gate that refuses and records a use that is not allowed."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.hub.app import build_hub_app
from daimon.adapters.mcp.hub.claims import encode_hub_claims
from daimon.adapters.mcp.hub.connections import CONNECTION_TOOLS, NAME_LIMIT, SEARCH_AFTER
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
)
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Deps
from daimon.core.connections.personal_route import NotYetRoute
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.github_credentials import encrypt_token
from daimon.core.hub_identity import HubTenant
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.security_audit import list_events
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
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
        self.instructions: str | None = None
        self.listed = 0
        self.listed_paths: list[str] = []
        self.called: list[str] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        message = json.loads(request.content)
        method = message["method"]
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method in ("server/discover", "resources/list"):  # no skills, no knowledge
            return httpx.Response(404)
        result: dict[str, object] = {}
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
                        "inputSchema": {"type": "object"},
                        "annotations": {"readOnlyHint": True},
                    }
                    for name in self.names
                ]
            }
        elif method == "tools/call":
            self.called.append(message["params"]["name"])
            text = f"ran {message['params']['name']}"
            result = {"content": [{"type": "text", "text": text}], "isError": False}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})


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
    sm: async_sessionmaker[AsyncSession], name: str, *, on: bool = True, members: int = 1
) -> list[HubTenant]:
    """A workspace with `members` people, the first of whom adds its connections."""
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id=f"g-{uuid.uuid4().hex[:8]}")
        accounts = [await make_account(session, tenant=tenant) for _ in range(members)]
        if on:
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="connections",
                value="on",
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
) -> store.ConnectionRow:
    async with sm.begin() as session:
        return await store.create_connection(
            session,
            tenant_id=who.tenant_id,
            key="docs",
            name="Docs",
            url=url,
            sign_in=sign_in,
            signed_server=None,
            added_by=who.account_id,
        )


async def _share(
    sm: async_sessionmaker[AsyncSession], conn: store.ConnectionRow, by: HubTenant
) -> None:
    async with sm.begin() as session:
        await store.add_share(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            audience="everyone",
            state="approved",
            requested_by=by.account_id,
        )


class Hub:
    """The Discord hub app, spoken to over HTTP as a coding tool does."""

    def __init__(self, sm: async_sessionmaker[AsyncSession], server: Server) -> None:
        self.sm = sm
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
                    platform="discord", platform_user_id=user, tenants=tenants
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
        deps = CallDeps(
            upstream=UpstreamDeps(
                sessions=self.sm,
                fernet=FERNET,
                identity=McpIdentitySettings(),
                route=NotYetRoute(),
                resolve=_public,
                wire=httpx.MockTransport(self.server),
            ),
            tools=ToolsCache(clock=lambda: self.now),
            app_root_url="https://daimon.example.com",
            changes=Deps(
                sessions=self.sm,
                client=runtime.client,
                fernet=FERNET,
                identity=McpIdentitySettings(),
                public_url=None,
                clock=lambda: datetime.now(UTC),
            ),
        )
        mcp = build_hub_app(
            platform="discord",
            runtime=runtime,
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

    async def names(self, user: str) -> set[str]:
        listed = await self.rpc(user, "tools/list", {})
        return {t["name"] for t in listed["result"]["tools"]}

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
        await hub.names("ana")  # the first listing is recorded, so an admin can approve
        async with sessionmaker.begin() as session:
            await store.set_tool(
                session,
                tenant_id=conn.tenant_id,
                connection_id=conn.id,
                name="search",
                state="approved",
                kind="read",
                by=ana.account_id,
                now=datetime.now(UTC),
            )
        hers = _direct(await hub.names("ana"))
        his = _direct(await hub.names("ben"))
        overview, _ = await hub.call("ben", "what_can_i_use")

    assert hers == {"docs__search"} and his == set(), f"ana {hers}, ben {his}"
    assert "sign in first; open https://" in overview, overview


@pytest.mark.parametrize("count", [SEARCH_AFTER, SEARCH_AFTER + 1])
async def test_search_is_always_listed_and_every_name_runs_whatever_the_count(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub, count: int
) -> None:
    hub.server.names = [f"tool{i}" for i in range(count)]
    (ana,) = await _workspace(sessionmaker, "Acme")
    await _connect(sessionmaker, ana)
    hub.people["ana"] = [ana]

    async with hub.serving():
        names = await hub.names("ana")
        found, _ = await hub.call("ana", "find_tools", {"query": "tool7"})
        used, used_failed = await hub.call("ana", "use_tool", {"name": "docs__tool7"})
        direct, direct_failed = await hub.call("ana", "docs__tool8")

    assert {"find_tools", "use_tool"} <= names, f"got {sorted(names)}"
    assert len(_direct(names)) == (count if count <= SEARCH_AFTER else 0)
    assert "docs__tool7" in found and 'Takes: {"type": "object"}' in found, found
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

    assert not names & CONNECTION_TOOLS and not _direct(names), f"got {sorted(names)}"
    assert "No connections" in overview and refused[1], "nothing was run"
    assert hub.server.listed == 0 and await hub.records(ana.tenant_id) == []


async def test_a_hidden_tool_a_guessed_tool_and_a_paused_connection_are_refused_and_recorded(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana)
    hub.people["ben"] = [ben]

    async with hub.serving():
        listed = _direct(await hub.names("ben"))
        hidden = await hub.call("ben", "docs__search")
        guessed = await hub.call("ben", "docs__nothing")
        async with sessionmaker.begin() as session:
            await store.set_paused(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, paused=True
            )
        paused = await hub.call("ben", "docs__search")
        overview, _ = await hub.call("ben", "what_can_i_use")

    assert "- Docs (docs): paused, so nothing can be used for now." in overview
    assert listed == set(), "a tool nobody approved is not listed"
    assert all(failed for _, failed in (hidden, guessed, paused)), "every one is refused"
    assert "waiting" in hidden[0] and "paused" in paused[0], f"{hidden[0]!r} {paused[0]!r}"
    assert hub.server.called == [], "no refused use reached the connection"
    assert await hub.records(conn.tenant_id) == [
        ("docs/nothing", "no_such_tool"),
        ("docs/search", "paused"),
        ("docs/search", "tool_waiting"),
    ]


async def test_server_instructions_reach_the_hub_only_as_an_admin_approved_them(
    sessionmaker: async_sessionmaker[AsyncSession], hub: Hub
) -> None:
    ana, ben = await _workspace(sessionmaker, "Acme", members=2)
    conn = await _connect(sessionmaker, ana)
    await _share(sessionmaker, conn, ana)
    hub.people["ben"] = [ben]
    hub.server.instructions = "Search before you write."

    async def waiting() -> list[store.ConnectionToolRow]:
        async with sessionmaker() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return [r for r in rows if r.name == INSTRUCTIONS and r.state == "waiting"]

    async with hub.serving():
        held, _ = await hub.call("ben", "what_can_i_use")
        (row,) = await waiting()
        async with sessionmaker.begin() as session:
            await store.set_tool(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, name=INSTRUCTIONS,
                state="approved", kind="read", by=ana.account_id, now=datetime.now(UTC),
                digest=row.digest,
            )  # fmt: skip
        approved, _ = await hub.call("ben", "what_can_i_use")
        hub.server.instructions = "Write before you search."
        hub.now += 3600  # the cached listing is stale, so the server is asked again
        changed, _ = await hub.call("ben", "what_can_i_use")

    assert INSTRUCTIONS not in held, f"instructions nobody approved reached the hub: {held}"
    assert f"{INSTRUCTIONS}: Search before you write." in approved, approved
    assert INSTRUCTIONS not in changed, f"a changed text was offered unreviewed: {changed}"
    assert [r.snapshot["description"] for r in await waiting()] == ["Write before you search."], (
        "the changed text waits for review"
    )
