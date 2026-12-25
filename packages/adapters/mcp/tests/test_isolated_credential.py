"""An isolated agent's credential on Daimon's own server: the tools that use connections, and
no other of the live registry, however the credential was made and whatever it calls."""

from __future__ import annotations

import datetime as dt
import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.middleware.held_tools import HELD_TOOL_ALLOWLIST
from daimon.adapters.mcp.middleware.isolated_tools import REFUSAL, UNREAD
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.capability_tools import CONNECTION_USE_TOOLS, ISOLATED_AGENT_TOOLS
from daimon.core.defaults.owned import owned_scope
from daimon.core.host_memory import HOST_MEMORY_TOOLS
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, mint_chat_mcp_token
from daimon.core.own_tools import hidden_for_set
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.turn_hold import TurnHold
from daimon.testing.asgi import mcp_session
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_tool_schema_snapshot import (
    _fully_configured_settings,  # pyright: ignore[reportPrivateUsage]
)

SECRET = b"a" * 32
AGENT = "agent_boxed"
TTL: Any = 900 / 86400
#: What an agent on a hosted provider keeps its own memory with; elsewhere it has a folder.
OWN_MEMORY = frozenset(HOST_MEMORY_TOOLS)
#: Refused to every agent with this setup, isolated or not (`own_tool_set`).
FOR_OTHERS = hidden_for_set(False, in_routine_run=False)
HOLD = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)


@dataclass
class Box:
    """Daimon's real server with every tool it has, and an admin's agent."""

    app: Any
    sessions: async_sessionmaker[AsyncSession]
    tenant: uuid.UUID
    admin: uuid.UUID
    marks: dict[str, str]
    """The agent's metadata at the provider, read afresh by each request; `down` in it: the
    provider answers nothing."""
    agent_id: str = AGENT

    @property
    def agent(self) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=self.tenant, ma_agent_id=self.agent_id)

    async def chat(self, **kwargs: Any) -> str:
        """What a Claude session's vault and a self-hosted turn carry."""
        async with self.sessions.begin() as session:
            token, _, _ = await mint_chat_mcp_token(
                session, account_id=self.admin, agent_id=self.agent, secret=SECRET,
                now=dt.datetime.now(dt.UTC), **kwargs,
            )  # fmt: skip
        return token

    async def hosted(self, **kwargs: Any) -> str:
        """What an OpenAI or Gemini turn carries."""
        async with self.sessions.begin() as session:
            return await mint_agent_mcp_token(
                session, account_id=self.admin, tenant_id=self.tenant, agent_id=self.agent,
                label=None, secret=SECRET, now=dt.datetime.now(dt.UTC), ttl_days=TTL,
                chat_execution=True, surface="provider_turn", **kwargs,
            )  # fmt: skip

    async def call(self, token: str, tool: str, **arguments: Any) -> str:
        params = {"name": tool, "arguments": arguments}
        return str(await mcp_session(self.app, token=token, method="tools/call", params=params))

    async def registry(self) -> set[str]:
        return {tool.name for tool in await self.app.state.mcp.local_provider.list_tools()}

    async def listed(self, token: str) -> set[str]:
        found = await mcp_session(self.app, token=token, method="tools/list")
        return {tool["name"] for tool in found["result"]["tools"]}  # type: ignore[index]

    async def refused(self, token: str, names: Sequence[str]) -> set[str]:
        """Those of `names` that a direct call never reaches: refused for an isolated agent,
        or before that as a tool only another kind of caller has."""
        out: set[str] = set()
        for name in names:
            params = {"name": name, "arguments": {}}
            done = await mcp_session(self.app, token=token, method="tools/call", params=params)
            unknown = name in FOR_OTHERS and any(
                word in str(done) for word in ("Unknown tool", "Nothing was done")
            )
            if REFUSAL in str(done) or unknown:
                out.add(name)
        return out


@pytest.fixture
async def box(
    sessionmaker: async_sessionmaker[AsyncSession], platform_admin_edge: None
) -> AsyncIterator[Box]:
    async with sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T-SYN")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="slack", external_id="U-SYN", tenant=tenant, account=account
        )
        await set_role(session, account.id, Role.ADMIN)
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"), key="connections",
            value="on", set_by=None, surface="cli",
        )  # fmt: skip
    marks: dict[str, str] = {}
    router = MARouter()

    def now() -> dict[str, Any]:
        agent = ma_agent(id=AGENT, name="Boxed", tenant_id=tenant.id)
        return agent.model_copy(update={"metadata": {**agent.metadata, **marks}}).model_dump(
            mode="json"
        )

    def listed(_request: httpx.Request, _match: object) -> httpx.Response:
        if "down" in marks:
            return httpx.Response(400, json={"error": {"type": "api_error", "message": "down"}})
        return httpx.Response(200, json={"data": [now()], "next_page": None})

    router.add("GET", r"/v1/agents$", listed)
    router.add("GET", rf"/v1/agents/{AGENT}$", lambda _r, _m: httpx.Response(200, json=now()))
    app = create_mcp_app(
        settings=_fully_configured_settings(),
        sessionmaker=sessionmaker,
        anthropic=build_fake_anthropic(router.dispatch),
    )
    yield Box(app, sessionmaker, tenant.id, account.id, marks)


@pytest.mark.parametrize("kind", ["chat", "held", "hosted"])
async def test_it_lists_and_calls_the_connection_tools_and_no_other(box: Box, kind: str) -> None:
    """Every tool the server has, so a tool added later is closed to it by default."""
    token = {
        "chat": lambda: box.chat(isolated=True),
        "held": lambda: box.chat(isolated=True, hold=HOLD),
        "hosted": lambda: box.hosted(isolated=True),
    }[kind]
    own = ISOLATED_AGENT_TOOLS | (OWN_MEMORY if kind == "hosted" else frozenset())
    if kind == "held":
        own = CONNECTION_USE_TOOLS  # others read it, so it does not ask there
    credential = await token()
    every = await box.registry() | {"search_tools", "call_tool", "no_such_tool"}
    assert own < every and len(every) > 150, "the whole registry was tried"
    assert await box.listed(credential) == own
    assert await box.refused(credential, sorted(every)) == every - own


async def test_no_proxy_call_reaches_another_tool(box: Box) -> None:
    credential = await box.chat(isolated=True)
    for name in ("list_agents", "what_can_i_use"):
        params = {"name": "call_tool", "arguments": {"name": name, "arguments": {}}}
        done = await mcp_session(box.app, token=credential, method="tools/call", params=params)
        assert REFUSAL in str(done), "the search proxies are not among its tools"


@pytest.mark.parametrize("provider", ["chat", "hosted"])
async def test_a_credential_from_before_the_claim_is_held_to_the_agent(
    box: Box, provider: str
) -> None:
    """A session that already runs, or a vault several sessions share, carries no claim."""
    box.marks["daimon_isolated"] = "true"
    old = await (box.chat() if provider == "chat" else box.hosted())
    own = ISOLATED_AGENT_TOOLS | (OWN_MEMORY if provider == "hosted" else frozenset())
    assert await box.listed(old) == own
    assert await box.refused(old, ["list_agents", "create_routine", "call_tool"]) == {
        "list_agents", "create_routine", "call_tool",
    }  # fmt: skip


async def test_an_agent_nobody_can_read_reads_but_changes_nothing(box: Box) -> None:
    """Its credential has no claim and nothing said yet whether it is isolated: what only reads
    runs, and what changes something is refused, also through the search proxy."""
    box.marks["down"] = "yes"
    old = await box.chat()
    for name in ("create_routine", "add_secret", "get_cli_token", "no_such_tool"):
        assert UNREAD in await box.call(old, name), f"{name} changes something, or may"
        assert UNREAD in await box.call(old, "call_tool", name=name, arguments={}), name
    for name in ("list_agents", "artifact_list", "what_can_i_use", "search_tools"):
        said = await box.call(old, name)
        assert UNREAD not in said and REFUSAL not in said, f"{name}: {said}"
    del box.marks["down"]
    assert UNREAD not in await box.call(old, "create_routine"), "once it can be read again"


async def test_an_isolated_agent_stays_so_while_nobody_can_read_it(box: Box) -> None:
    box.marks["daimon_isolated"] = "true"
    old = await box.chat()
    assert REFUSAL in await box.call(old, "create_routine"), "it was read"
    box.marks["down"] = "yes"
    for name in ("create_routine", "list_agents"):
        assert REFUSAL in await box.call(old, name), f"{name}: the last answer stands"
    assert await box.listed(old) == ISOLATED_AGENT_TOOLS


@pytest.mark.parametrize("isolated", [True, False])
async def test_an_agent_daimon_keeps_is_read_without_anthropic(box: Box, isolated: bool) -> None:
    class NoAnthropic:
        def __getattr__(self, name: str) -> object:
            raise AssertionError(f"a self-hosted reply reached Anthropic: {name}")

    spec = AgentSpec(
        name="own",
        model=ModelRef(provider="selfhosted", id="m"),
        metadata={"daimon_isolated": "true"} if isolated else {},
    )
    kept = await SelfHostedAgents(box.sessions).create(
        owned_scope(box.tenant, None), spec, key="own"
    )
    box.app = create_mcp_app(
        settings=_fully_configured_settings(),
        sessionmaker=box.sessions,
        anthropic=cast("AsyncAnthropic", NoAnthropic()),
    )
    box.agent_id = kept.ref.id
    listed = await box.listed(await box.chat())
    assert listed == ISOLATED_AGENT_TOOLS if isolated else {"search_tools", "call_tool"} <= listed


async def test_only_the_claim_narrows_an_agent_that_is_not_isolated(box: Box) -> None:
    ordinary = await box.chat()
    assert {"search_tools", "call_tool"} <= await box.listed(ordinary)
    assert await box.refused(ordinary, ["list_agents", "search_tools"]) == set()
    assert await box.listed(await box.chat(isolated=True)) == ISOLATED_AGENT_TOOLS


def test_a_shared_channel_takes_only_the_question_away() -> None:
    assert ISOLATED_AGENT_TOOLS - set(HELD_TOOL_ALLOWLIST) == {"use_my_connections"}
