"""A Slack turn from a fresh install: the OAuth install route, then the real Socket Mode app."""

from __future__ import annotations

import datetime as dt
import json
import time
from typing import Any

import httpx
from cryptography.fernet import Fernet
from daimon.adapters.mcp.oauth_slack import build_oauth_slack_routes
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.authz import Subject, Surface
from daimon.core.coding_keys import mint_coding_key
from daimon.core.config import CryptoSettings, McpSettings, SlackSettings
from daimon.core.defaults.provisioning import reconcile_tenant_defaults
from daimon.core.github_credentials import build_multifernet
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.slack_oauth import mint_state
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.slack_bot_tokens import delete_slack_bot_token
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.sim.script import Tool, Turn
from daimon.testing.sim.slack import SlackAPI, aiohttp_routed
from daimon.testing.sim.tasks import settled
from pydantic import HttpUrl, SecretStr
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.requests import Request

from .world import World, metering, switch_to, world

TEAM, CHANNEL, PERSON = "T_SIM", "C_SIM", "U_PERSON"
SLACK = SlackSettings(
    signing_secret=SecretStr("sim-signing"),
    app_token=SecretStr("xapp-sim"),
    client_id="sim.client",
    client_secret=SecretStr("sim"),
)


class _Socket:
    """The Socket Mode connection: it only carries acks back to Slack."""

    def __init__(self) -> None:
        self.acks: list[SocketModeResponse] = []

    async def send_socket_mode_response(self, response: SocketModeResponse) -> None:
        self.acks.append(response)


async def _install(w: World) -> None:
    """The workspace admin approves the app; Slack redirects to the install callback."""
    fernet = build_multifernet(tuple(k.get_secret_value() for k in w.settings.crypto.keys))
    _, callback, _ = build_oauth_slack_routes(
        sessionmaker=w.sessions, settings=w.settings, fernet=fernet
    )
    state = mint_state(signing_secret="sim-signing", now=time.time())
    query = f"state={state}&code=sim-code".encode()
    scope: dict[str, Any] = {"type": "http", "method": "GET", "query_string": query, "headers": []}
    page = await callback(Request(scope))
    assert page.status_code == 200, f"the install succeeds: {page.body!r}"


def _mention(text: str, ts: str, thread_ts: str | None) -> SocketModeRequest:
    event = {"type": "app_mention", "channel": CHANNEL, "user": PERSON, "ts": ts, "event_ts": ts}
    event |= {"text": f"<@U_BOT> {text}", "team": TEAM}
    if thread_ts:
        event["thread_ts"] = thread_ts
    payload = {"team_id": TEAM, "event": event}
    return SocketModeRequest(type="events_api", envelope_id=f"env-{ts}", payload=payload)


async def _say(app: SlackApp, slack: SlackAPI, text: str, *, thread: str | None = None) -> str:
    """Mention the bot over Socket Mode; return the answer, posted as a new message
    after the progress card closes."""
    start, socket = len(slack.posts), _Socket()
    async with settled():
        await app.on_request(socket, _mention(text, slack.next_ts(), thread))  # pyright: ignore[reportArgumentType]
    assert socket.acks, "the event is acked first"
    shown = slack.texts(start)
    assert shown[0].startswith("Thinking…"), f"the turn shows progress first: {shown}"
    card, (method, _) = slack.posts[start][1], slack.posts[-1]
    closed = [args for kind, args in slack.posts[start:] if kind == "chat.update"]
    assert closed and closed[-1]["ts"] == card["ts"] and closed[-1]["text"] == "Done.", (
        f"the progress card closes as Done: {slack.posts[start:]}"
    )
    assert method == "chat.postMessage", f"the answer is a new message: {slack.posts[start:]}"
    return shown[-1]


async def test_a_fresh_install_answers_then_moves_to_openai(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """Install, a mention seeds the defaults and answers, then the thread goes on on OpenAI."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    crypto = CryptoSettings(keys=(SecretStr(Fernet.generate_key().decode()),))
    async with (
        world(sessions, slack=SLACK, crypto=crypto) as w,
        aiohttp_routed(w.network),
        httpx.AsyncClient() as http,
    ):
        slack = SlackAPI(team=TEAM)
        w.network.fakes[slack.host] = slack
        await _install(w)
        assert "Daimon is ready" in slack.texts()[0], f"the installer is welcomed: {slack.texts()}"
        runtime = SlackRuntime(
            settings=w.settings,
            anthropic=w.anthropic,
            sessionmaker=w.sessions,
            billing_config=None,
            http_client=http,
            resolver_cache=w.deps.resolver_cache,
            turn_deps=w.deps,
            deployment_default=w.deps.deployment_default,
        )
        app = SlackApp(runtime=runtime)
        app.start_orphan_recovery()
        tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM)
        tool = Tool("discord_search_messages", {"query": "launch notes"}, server="daimon-mcp")
        w.script.add(Turn("Found the launch notes.", tool, input_tokens=1500, output_tokens=90))
        w.script.add(Turn("Same notes, from OpenAI.", tool, input_tokens=1700, output_tokens=40))

        first = await _say(app, slack, "find the launch notes")
        assert "Found the launch notes." in first and "used" in first, f"reply and cost: {first}"
        metered, billed = await metering(w, tenant_id, "anthropic")
        assert metered == billed, f"a turn is metered as it ends: {metered} != {billed}"

        await switch_to(w, tenant_id, "openai", platform="slack", user_id=PERSON)
        second = await _say(app, slack, "again please", thread=slack.posts[1][1]["thread_ts"])
        assert "Same notes, from OpenAI." in second and w.openai.reported, f"on OpenAI: {second}"
        metered, billed = await metering(w, tenant_id, "openai")
        assert metered == billed, f"one usage row per model call: {metered} != {billed}"
        w.network.assert_clean()


async def test_an_old_key_makes_an_agent_only_while_slack_says_its_person_is_there(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """An active member, then the same credential once they have left, and once the app's token is
    gone. One test for the whole story: a world and its servers take seconds to start."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    crypto = CryptoSettings(keys=(SecretStr(Fernet.generate_key().decode()),))
    secret = "sim-mcp-secret-of-at-least-32-bytes"
    mcp = McpSettings(
        public_url=HttpUrl("https://daimon.example.com/mcp"), jwt_secret=SecretStr(secret)
    )
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=TEAM)
    async with world(sessions, slack=SLACK, crypto=crypto, mcp=mcp) as w, aiohttp_routed(w.network):
        slack = SlackAPI(team=TEAM)
        w.network.fakes[slack.host] = slack
        await _install(w)
        report = await reconcile_tenant_defaults(  # as the Slack app does when it starts
            w.anthropic, w.sessions, w.settings.defaults_root,
            tenant_id=tenant_id, settings=w.settings, public_url=str(mcp.public_url),
        )  # fmt: skip
        assert not report.is_failure()
        (agent,) = [a for a in w.api.ma.agents.values() if a["name"] == "default"]
        async with w.sessions.begin() as db:
            person = await get_or_create_platform_principal(
                db, tenant_id=tenant_id, platform="slack", external_id=PERSON
            )
            await set_role(db, person.account_id, Role.ADMIN)  # an admin when they made the key
        key = await mint_coding_key(
            AgentEditDeps(w.anthropic, w.sessions, public_url=str(mcp.public_url), settings=None),
            actor=AgentActor(
                tenant_id=tenant_id,
                account_id=person.account_id,
                subject=Subject(is_admin=True, platform_user_id=PERSON),
                surface=Surface.WEB,
            ),
            ma_agent_id=str(agent["id"]),
            public_url=str(mcp.public_url),
            secret=secret.encode(),
            now=dt.datetime.now(dt.UTC),
        )

        async def use(token: str, tool: str, arguments: dict[str, object]) -> str:
            """On a server started now: an older one keeps Slack's last answer for 30 seconds."""
            app = create_mcp_app(
                settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic
            )
            told = await call_mcp_tool(app, token=token, name=tool, arguments=arguments)
            return json.dumps(told.get("result", told), ensure_ascii=False)

        def made() -> set[str]:
            return {str(a["name"]) for a in w.api.ma.agents.values()} - before

        async def make(name: str) -> str:
            arguments = {"name": name, "model": "claude-sonnet-5-6"}
            return await use(
                credential, "call_tool", {"name": "create_agent", "arguments": arguments}
            )

        before = {str(a["name"]) for a in w.api.ma.agents.values()}
        w.script.add(Turn("Good morning."))
        assert "Good morning." in await use(key.token, "ask", {"message": "hello"})
        [credential] = [
            stored["auth"]["token"]
            for stored in w.api.vaults.credentials.values()
            if "daimon_session=" in stored["auth"].get("mcp_server_url", "")
        ]
        answer = await make("scout")
        assert made() == {"scout"}, answer

        slack.people[PERSON] = {"deleted": True}
        told = "Only the team here can create an agent. Ask someone on the team."
        assert told in await make("second")
        del slack.people[PERSON]
        async with w.sessions.begin() as db:
            await delete_slack_bot_token(db, team_id=TEAM)
        assert "I couldn't check your access just now." in await make("third")
        assert made() == {"scout"}
