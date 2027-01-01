"""An MCP client asks a fresh install's agent, as the plugin does with a coding key."""

from __future__ import annotations

import datetime as dt
import json
import logging
import uuid

from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.authz import Subject, Surface
from daimon.core.coding_keys import mint_coding_key
from daimon.core.config import McpSettings
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.security_audit import list_events
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.sim.discord import DiscordAPI
from daimon.testing.sim.script import Tool, Turn
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.types import ASGIApp

from .discord import GUILD, PERSON, Discord
from .world import World, metering, world

SECRET = "sim-mcp-secret-of-at-least-32-bytes"


async def test_ask_answers_through_the_agent_and_meters_it(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A coding key reaches the seeded agent; `ask` waits for the reply; usage is metered."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    mcp = McpSettings(
        public_url=HttpUrl("https://daimon.example.com/mcp"), jwt_secret=SecretStr(SECRET)
    )
    async with world(sessions, mcp=mcp) as w:
        rest = DiscordAPI(guild=GUILD, owner=PERSON)  # the MCP host checks membership over REST
        w.network.fakes[rest.host] = rest
        discord = Discord(w)
        await discord.install()
        tenant_id = discord.tenant_id
        (agent,) = [a for a in w.api.ma.agents.values() if a["name"] == "default"]
        async with w.sessions.begin() as db:  # an admin, as the GitHub connect flow makes one
            person = await get_or_create_platform_principal(
                db, tenant_id=tenant_id, platform="discord", external_id=str(PERSON)
            )
            await set_role(db, person.account_id, Role.ADMIN)
        actor = AgentActor(
            tenant_id=tenant_id,
            account_id=person.account_id,
            subject=Subject(is_admin=True, platform_user_id=str(person.account_id)),
            surface=Surface.WEB,
        )
        edit = AgentEditDeps(w.anthropic, w.sessions, public_url=str(mcp.public_url), settings=None)
        key = await mint_coding_key(  # the web app's "Create coding key"
            edit,
            actor=actor,
            ma_agent_id=str(agent["id"]),
            public_url=str(mcp.public_url),
            secret=SECRET.encode(),
            now=dt.datetime.now(dt.UTC),
        )
        tool = Tool("discord_search_messages", {"query": "launch notes"}, server="daimon-mcp")
        w.script.add(Turn("Found the launch notes.", tool, input_tokens=1500, output_tokens=90))
        app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
        answer = await call_mcp_tool(
            app, token=key.token, name="ask", arguments={"message": "find the launch notes"}
        )
        result = json.dumps(answer.get("result"))
        assert "Found the launch notes." in result, f"ask returns the reply: {answer}"
        metered, billed = await metering(w, tenant_id, "anthropic")
        assert metered == billed, f"the MCP turn is metered: {metered} != {billed}"
        w.network.assert_clean()


TEAM_ROLE, OTHER_ROLE = "710", "720"
#: A member of the server who does not own it, so their roles decide.
MEMBER = "4104"


class _Logged(logging.Handler):
    """What FastMCP logs. It keeps its records from the root logger, so `caplog` has none."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


async def _key_of_someone_on_the_team(
    w: World, mcp: McpSettings, tenant_id: uuid.UUID, agent_id: str
) -> str:
    """A server that holds people from outside, and the coding key one of its own team made."""
    now = dt.datetime.now(dt.UTC)
    async with w.sessions.begin() as db:
        await set_access_policy(
            db, tenant_id=tenant_id, policy=TenantAccessPolicy(internal_role_ids=(TEAM_ROLE,))
        )
        await set_feature_value(
            db,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key="audience_hold",
            value="on",
            set_by=None,
            surface="cli",
        )
        await upsert_member(  # what the stored member list says, and goes on saying
            db,
            tenant_id=tenant_id,
            platform_user_id=MEMBER,
            is_admin=False,
            now=now,
            role_ids=(TEAM_ROLE,),
        )
        person = await get_or_create_platform_principal(
            db, tenant_id=tenant_id, platform="discord", external_id=MEMBER
        )
        await set_role(db, person.account_id, Role.ADMIN)  # an admin when they made the key
    actor = AgentActor(
        tenant_id=tenant_id,
        account_id=person.account_id,
        subject=Subject(is_admin=True, platform_user_id=MEMBER),
        surface=Surface.WEB,
    )
    edit = AgentEditDeps(w.anthropic, w.sessions, public_url=str(mcp.public_url), settings=None)
    key = await mint_coding_key(
        edit,
        actor=actor,
        ma_agent_id=agent_id,
        public_url=str(mcp.public_url),
        secret=SECRET.encode(),
        now=now,
    )
    return key.token


async def test_a_session_an_old_key_started_makes_an_agent_only_for_the_team(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """The session keeps its credential while its person loses the role, Discord stops answering, and
    they leave.

    One test for the whole story: a world and its servers take seconds to start."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    mcp = McpSettings(
        public_url=HttpUrl("https://daimon.example.com/mcp"), jwt_secret=SecretStr(SECRET)
    )
    async with world(sessions, mcp=mcp) as w:
        rest = DiscordAPI(guild=GUILD, owner=PERSON)
        w.network.fakes[rest.host] = rest
        rest.member_roles[MEMBER] = [TEAM_ROLE]
        discord = Discord(w)
        await discord.install()
        (agent,) = [a for a in w.api.ma.agents.values() if a["name"] == "default"]
        key = await _key_of_someone_on_the_team(w, mcp, discord.tenant_id, str(agent["id"]))

        def server() -> ASGIApp:
            """A server started now: an older one keeps Discord's last answer for 30 seconds."""
            return create_mcp_app(
                settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic
            )

        async def use(app: ASGIApp, token: str, tool: str, arguments: dict[str, object]) -> str:
            told = await call_mcp_tool(app, token=token, name=tool, arguments=arguments)
            return json.dumps(told.get("result", told), ensure_ascii=False)

        async def make(app: ASGIApp, credential: str, name: str) -> list[str]:
            """Create one agent and copy the one that answers, as the session's agent would."""
            return [
                await use(app, credential, "call_tool", {"name": tool, "arguments": arguments})
                for tool, arguments in (
                    ("create_agent", {"name": name, "model": "claude-sonnet-5-6"}),
                    ("fork_agent", copied | {"new_name": f"{name}-copy"}),
                )
            ]

        copied = {"source_name": "default", "expected_ma_agent_id": str(agent["id"])}

        def made() -> set[str]:
            return {str(a["name"]) for a in w.api.ma.agents.values()} - before

        before = {str(a["name"]) for a in w.api.ma.agents.values()}
        on_the_team = server()
        w.script.add(Turn("Good morning."))
        assert "Good morning." in await use(on_the_team, key, "ask", {"message": "hello"})
        [credential] = [
            stored["auth"]["token"]
            for stored in w.api.vaults.credentials.values()
            if "daimon_session=" in stored["auth"].get("mcp_server_url", "")
        ]
        answers = await make(on_the_team, credential, "scout")
        assert made() == {"scout", "scout-copy"}, answers

        logged = _Logged()
        logging.getLogger("fastmcp").addHandler(logged)
        try:
            rest.member_roles[MEMBER] = [OTHER_ROLE]
            lost_the_role = server()
            refused = await make(lost_the_role, credential, "second")
            w.script.add(Turn("Still here."))  # the key itself goes on
            assert "Still here." in await use(lost_the_role, key, "ask", {"message": "and now?"})
            rest.down = True
            unanswered = await make(server(), credential, "third")
            rest.down = False
            rest.left.add(MEMBER)
            refused += await make(server(), credential, "fourth")
        finally:
            logging.getLogger("fastmcp").removeHandler(logged)
        told = "Only the team here can create an agent. Ask someone on the team."
        assert [told in answer for answer in refused] == [True] * 4, refused
        not_known = "I couldn't check your access just now."
        assert [not_known in answer for answer in unanswered] == [True] * 2, unanswered
        assert made() == {"scout", "scout-copy"}
        # An expected refusal is a denial in the audit and no error in the log.
        assert [r.getMessage() for r in logged.records if r.levelno > logging.INFO] == []
        async with w.sessions() as db:
            audited = await list_events(db, tenant_id=discord.tenant_id)
        assert [(row.tool_name, row.reason) for row in audited if row.outcome == "denied"] == [
            ("create_agent", "authz:client_requester"),
            ("fork_agent", "authz:client_requester"),
        ] * 3
