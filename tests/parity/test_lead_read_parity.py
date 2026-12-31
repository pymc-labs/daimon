"""Every lead reader decides alike: MCP tools, the `/leads` queue and a card's Details.

One fake Discord REST transport serves a guild whose members differ only in
their native permissions on the sales channel A the leads were captured for,
the channel B configured since, and the leads' dossier threads. No provider,
Discord or Gmail request leaves the process.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import datetime as dt
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import discord.http
import httpx
import jwt
import pytest
import pytest_asyncio
import structlog.testing
from cryptography.fernet import Fernet
from daimon.adapters.discord.commands.leads import LeadsCog
from daimon.adapters.discord.tool_confirmation import (
    LEAD_DETAILS_REFUSED_MESSAGE,
    discord_confirmation_hook,
)
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools.discord._client import rest_client
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.config import (
    AnthropicSettings,
    CryptoSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    Settings,
)
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.discord_card import component_text
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    IntakeConfig,
    IntakeRecord,
    LeadEvidence,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
)
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import (
    READ_RULE_REFUSED,
    IntakeService,
    VerifiedSource,
    refusal_words,
)
from daimon.core.lead_source import EmailAttachment
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import CONTENT_FREE_CLAIM, mint_chat_mcp_token
from daimon.core.membership import Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Role
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.turn_origins import create_origin
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from daimon.testing.asgi import call_mcp_tool
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_platform_principal, make_tenant
from daimon.testing.ma import no_agents
from fastmcp.exceptions import ToolError
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text as sql_text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.types import ASGIApp

SECRET = b"lead-read-parity-secret-32-bytes"
FERNET_KEY = Fernet.generate_key().decode("ascii")
GUILD, A, B, ORIGIN, THREAD, PRIVATE, HOME = "111", "222", "444", "333", "999", "998", "777"
ROLE = "555"
VIEW, SEND, HISTORY = 1 << 10, 1 << 11, 1 << 16
ROLE_PERMS = VIEW | SEND | HISTORY | (1 << 35) | (1 << 38)
# Who each member is, natively. All hold the admitted role.
A_ONLY, B_ONLY, NO_HISTORY, OUTSIDE_PRIVATE, BOTH = "42", "43", "44", "45", "46"
MEMBERS = (A_ONLY, B_ONLY, NO_HISTORY, OUTSIDE_PRIVATE, BOTH)
# Only the facts parity test uses these: an administrator, the server's owner, a thread
# manager the sales channel hides, and a member under a timeout.
ADMIN, OWNER, MANAGER, TIMED = "47", "1", "48", "49"
ADMIN_ROLE, MANAGER_ROLE = "556", "557"
FORUM, MEDIA, NEWS = "600", "601", "602"
PRIVATE_THREAD_MEMBERS = {A_ONLY, BOTH}
KINDS = ("capture", "threaded", "private")
# Who may read each record captured for A, whatever is configured now.
READERS = {
    "capture": {A_ONLY, OUTSIDE_PRIVATE, BOTH},
    "threaded": {A_ONLY, OUTSIDE_PRIVATE, BOTH},
    "private": {A_ONLY, BOTH},
}


def _sentinel(kind: str) -> str:
    return f"Ada Lovelace SENTINEL {kind}"


def _deny(user: str, bits: int) -> dict[str, Any]:
    return {"id": user, "type": 1, "allow": "0", "deny": str(bits)}


def _guild() -> dict[str, Any]:
    everyone = {
        "id": GUILD,
        "name": "@everyone",
        "permissions": "0",
        "position": 0,
        "color": 0,
        "hoist": False,
        "managed": False,
        "mentionable": False,
        "flags": 0,
    }
    return {
        "id": GUILD,
        "name": "guild",
        "owner_id": "1",
        "afk_timeout": 0,
        "verification_level": 0,
        "default_message_notifications": 0,
        "explicit_content_filter": 0,
        "roles": [
            everyone,
            {**everyone, "id": ROLE, "name": "sales", "permissions": str(ROLE_PERMS)},
            {**everyone, "id": ADMIN_ROLE, "name": "admin", "permissions": str(1 << 3)},
            {**everyone, "id": MANAGER_ROLE, "name": "threads", "permissions": str(1 << 34)},
        ],
        "emojis": [],
        "features": [],
        "mfa_level": 0,
        "system_channel_flags": 0,
        "premium_tier": 0,
        "preferred_locale": "en-US",
        "nsfw_level": 0,
        "premium_progress_bar_enabled": False,
        "stickers": [],
    }


def _member(user: str) -> dict[str, Any]:
    return {
        "user": {
            "id": user,
            "username": f"u{user}",
            "discriminator": "0001",
            "global_name": None,
            "avatar": None,
            "bot": False,
            "flags": 0,
        },
        # A member whose roles were taken away (`Edge.withdrawn`) keeps none.
        "roles": []
        if _EDGES and user in _EDGES[0].withdrawn
        else [ROLE, *({ADMIN: [ADMIN_ROLE], MANAGER: [MANAGER_ROLE]}.get(user, []))],
        "communication_disabled_until": "2999-01-01T00:00:00+00:00" if user == TIMED else None,
        "joined_at": "2024-01-01T00:00:00+00:00",
        "deaf": False,
        "mute": False,
        "flags": 0,
    }


def _text(channel: str, overwrites: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "id": channel,
        "type": 0,
        "guild_id": GUILD,
        "name": f"c{channel}",
        "position": 0,
        "permission_overwrites": overwrites,
        "nsfw": False,
        "rate_limit_per_user": 0,
        "parent_id": None,
    }


def _thread(thread: str, *, private: bool) -> dict[str, Any]:
    return {
        "id": thread,
        "parent_id": A,
        "owner_id": "1",
        "name": "dossier",
        "type": 12 if private else 11,
        "message_count": 1,
        "member_count": 1,
        "thread_metadata": {
            "archived": False,
            "auto_archive_duration": 1440,
            "archive_timestamp": "2026-05-09T00:00:00+00:00",
        },
        "guild_id": GUILD,
    }


def _forum(channel: str, kind: int) -> dict[str, Any]:
    return _text(channel, [_deny(A_ONLY, VIEW)]) | {
        "type": kind,
        "available_tags": [],
        "default_reaction_emoji": None,
        "default_thread_rate_limit_per_user": 0,
        "default_sort_order": None,
        "default_forum_layout": 0,
        "flags": 0,
        "topic": None,
    }


CHANNELS: dict[str, dict[str, Any]] = {
    A: _text(A, [_deny(B_ONLY, VIEW), _deny(NO_HISTORY, HISTORY), _deny(MANAGER, VIEW)]),
    B: _text(B, [_deny(A_ONLY, VIEW), _deny(OUTSIDE_PRIVATE, VIEW), _deny(NO_HISTORY, HISTORY)]),
    ORIGIN: _text(ORIGIN, []),
    HOME: _text(HOME, []),
    THREAD: _thread(THREAD, private=False),
    PRIVATE: _thread(PRIVATE, private=True),
    FORUM: _forum(FORUM, 15),
    MEDIA: _forum(MEDIA, 16),
    NEWS: _text(NEWS, []) | {"type": 5},
}


async def _discord(route: discord.http.Route, _kwargs: dict[str, Any]) -> Any:
    last = route.url.rstrip("/").rsplit("/", 1)[-1]
    if route.path == "/guilds/{guild_id}":
        return _guild()
    if route.path == "/guilds/{guild_id}/members/{member_id}":
        return _member(last)
    if route.method == "GET" and route.path == "/channels/{channel_id}":
        return CHANNELS[str(route.channel_id)]
    if route.path == "/channels/{channel_id}/thread-members/{user_id}":
        if str(route.channel_id) == PRIVATE and last in PRIVATE_THREAD_MEMBERS:
            return {
                "id": PRIVATE,
                "user_id": last,
                "join_timestamp": "2026-01-01T00:00:00+00:00",
                "flags": 0,
            }
        raise discord.NotFound(MagicMock(status=404, reason="Not Found"), {"code": 10007})
    raise AssertionError(f"unexpected Discord request {route.method} {route.path}")


#: A mail lead intake's mailbox holds, in Gmail's raw form's text.
NEWSLETTER = "From: News <news@vendor.example>\nTo: intake@example.test\n\nThis week's news."


@dataclass
class Edge:
    """Gmail's and Discord's REST APIs at the network edge: every request this process's
    HTTP clients send out arrives here. Gmail's answers keep the fields of Gmail API v1's
    reference, values made up (shape not observed); Discord's member, guild and roles answers
    make every member a member with the invoker role, nothing more."""

    #: The intake mailbox the profile names (`_world` sets it).
    mailbox: str = ""
    #: The mail the mailbox holds, by Gmail message id.
    messages: dict[str, str] = dataclasses.field(default_factory=dict[str, str])
    #: The message ids a listing lists.
    listed: list[str] = dataclasses.field(default_factory=list[str])
    #: Every Gmail request, in order: method, path under the user, query and body.
    sent: list[tuple[str, str, dict[str, str], object]] = dataclasses.field(
        default_factory=list[tuple[str, str, dict[str, str], object]]
    )
    #: Run as a Gmail request arrives, before it is answered.
    before: Callable[[str], Awaitable[None]] | None = None
    #: Members whose roles were taken away: Discord answers them with none.
    withdrawn: set[str] = dataclasses.field(default_factory=set[str])

    async def handle(self, request: httpx.Request) -> httpx.Response:
        await request.aread()
        if request.url.host == "discord.com":
            return httpx.Response(200, json=self._discord(request.url.path), request=request)
        if request.url.host == "oauth2.googleapis.com":
            assert request.method == "POST" and request.url.path == "/token"
            self.sent.append(("POST", "token", {}, None))
            if self.before is not None:
                await self.before("token")
            return httpx.Response(200, json={"access_token": "refreshed"}, request=request)
        assert request.url.host == "gmail.googleapis.com", f"unexpected request {request.url}"
        path = request.url.path.removeprefix("/gmail/v1/users/me/")
        body = json.loads(request.content) if request.content else None
        self.sent.append((request.method, path, dict(request.url.params), body))
        if self.before is not None:
            await self.before(path)
        mail = path.removeprefix("messages/").removesuffix("/modify")
        answer: dict[str, object]
        if path == "profile":
            answer = {"emailAddress": self.mailbox, "historyId": "1"}
        elif path == "messages":
            found = [{"id": listed, "threadId": listed} for listed in self.listed]
            answer = (
                {"messages": found, "resultSizeEstimate": len(found)}
                if found
                else {"resultSizeEstimate": 0}
            )
        elif path.endswith("/modify"):
            answer = {"id": mail, "threadId": mail, "labelIds": []}
        else:
            answer = {
                "id": mail,
                "threadId": mail,
                "labelIds": ["INBOX", "UNREAD"],
                "internalDate": str(int(dt.datetime.now(dt.UTC).timestamp() * 1000)),
                "raw": base64.urlsafe_b64encode(self.messages[mail].encode()).decode(),
            }
        return httpx.Response(200, json=answer, request=request)

    def _discord(self, path: str) -> object:
        """The same server, channels and members Discord's own client library is answered
        from (`_discord`), as its REST API sends them."""
        parts = path.removeprefix("/api/v10/").split("/")
        match parts:
            case ["guilds", _]:
                return _guild()
            case ["guilds", _, "roles"]:
                return _guild()["roles"]
            case ["guilds", _, "members", member]:
                return _member(member)
            case ["channels", channel]:
                return CHANNELS[channel]
            case _:
                raise AssertionError(f"unexpected Discord request {path}")


@pytest.fixture(autouse=True)
def edge(monkeypatch: pytest.MonkeyPatch) -> Edge:
    """Gmail and Discord for this test, at the network edge (`Edge`); Discord's own client
    library, which the bot's channel reads use, answers from `CHANNELS`."""

    async def request(
        self: discord.http.HTTPClient, route: discord.http.Route, **kwargs: Any
    ) -> Any:
        if (
            route.method == "GET"
            and route.path == "/channels/{channel_id}"
            and str(route.channel_id) == A
            and faked.before is not None
        ):
            await faked.before("channel")
        return await _discord(route, kwargs)

    async def static_login(self: discord.http.HTTPClient, token: str) -> dict[str, Any]:
        return {"id": "1", "username": "bot", "discriminator": "0001", "avatar": None, "bot": True}

    faked = Edge()
    _EDGES[:] = [faked]

    transport_request = httpx.AsyncHTTPTransport.handle_async_request

    async def out(transport: httpx.AsyncHTTPTransport, sent: httpx.Request) -> httpx.Response:
        if sent.url.host == "127.0.0.1":
            return await transport_request(transport, sent)
        return await faked.handle(sent)

    monkeypatch.setattr(discord.http.HTTPClient, "request", request)
    monkeypatch.setattr(discord.http.HTTPClient, "static_login", static_login)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", out)
    return faked


#: The test's own edge, for `_world` to name the mailbox it configures.
_EDGES: list[Edge] = []


@pytest_asyncio.fixture
async def sessions(db_engine: AsyncEngine, db_clean: None) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, expire_on_commit=False)


@dataclass
class World:
    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    store: IntakeStore
    records: dict[str, uuid.UUID]
    tokens: dict[str, str]
    app: ASGIApp
    accounts: dict[str, uuid.UUID]

    async def mcp(self, member: str, tool: str, **arguments: object) -> tuple[bool, str]:
        """(refused, text) for one MCP call as `member`."""
        result = await call_mcp_tool(
            self.app, token=self.tokens[member], name=tool, arguments=arguments
        )
        payload: dict[str, Any] = result.get("result", result)
        text = " ".join(str(item.get("text", "")) for item in payload.get("content", []))
        return bool(payload.get("isError")), text

    def runtime(self) -> MagicMock:
        runtime = MagicMock()
        runtime.sessionmaker = self.sessions
        runtime.turn_deps.fernet = build_multifernet((FERNET_KEY,))
        resolver = MagicMock()
        resolver.resolve = AsyncMock(return_value=Membership(is_member=True, role_ids=(ROLE,)))
        runtime.turn_deps.membership_resolver = resolver
        return runtime

    @contextlib.asynccontextmanager
    async def guild(self) -> AsyncIterator[discord.Guild]:
        async with rest_client("parity") as client:
            yield await client.fetch_guild(int(GUILD))

    async def leads(self, member: str, intake_id: uuid.UUID | None) -> str:
        """The ephemeral `/leads` reply for `member`."""
        async with self.guild() as guild:
            interaction = MagicMock()
            interaction.client.runtime = self.runtime()
            interaction.guild_id = int(GUILD)
            interaction.guild = guild
            interaction.channel = None
            interaction.channel_id = int(ORIGIN)
            interaction.user.id = int(member)
            interaction.response.defer = AsyncMock()
            interaction.followup.send = AsyncMock()
            cog = LeadsCog(MagicMock())
            await cog.leads.callback(  # pyright: ignore[reportCallIssue]
                cog, interaction, str(intake_id) if intake_id else None
            )
            return str(interaction.followup.send.await_args.args[0])

    async def details(
        self, member: str, intake_id: uuid.UUID, *, remove: str | None = None
    ) -> list[str]:
        """What `member` is sent on clicking Details of a resolve card for this lead."""
        call = ToolCall(
            tool_use_id="resolve",
            server_name=DAIMON_SERVER_NAME,
            tool_name="lead_intake_resolve",
            input={
                "intake_id": str(intake_id),
                "resolution": {"company_id": "200", "evidence": f"{_sentinel('card')} verified"},
            },
        )
        prompt = prompt_for_tool_call(
            call, requester_platform_user_id=A_ONLY, now=dt.datetime.now(dt.UTC)
        )
        async with self.guild() as guild:
            channel = MagicMock(spec=discord.TextChannel)
            channel.id, channel.guild = int(ORIGIN), guild
            posted: list[discord.ui.LayoutView] = []

            async def send(*, view: discord.ui.LayoutView, allowed_mentions: Any) -> MagicMock:
                posted.append(view)
                return MagicMock(edit=AsyncMock())

            channel.send = send
            hook = discord_confirmation_hook(
                channel,
                runtime=self.runtime(),
                tenant_id=self.tenant_id,
                account_id=self.accounts[A_ONLY],
            )
            waiting = asyncio.create_task(hook(prompt))
            while not posted:
                await asyncio.sleep(0)
            details = next(
                item
                for item in posted[0].walk_children()
                if isinstance(item, discord.ui.Button) and item.label == "Details"
            )
            if remove == "erase":
                from daimon.core.stores.lead_intake import erase_actor

                async with self.sessions() as session, session.begin():
                    await erase_actor(session, self.tenant_id, A_ONLY)
            click = MagicMock()
            click.user.id = int(member)
            click.response.defer = AsyncMock()
            click.followup.send = AsyncMock()
            with patch("daimon.core.stores.lead_intake.datetime", wraps=dt.datetime) as clock:
                clock.now.return_value = dt.datetime.now(dt.UTC) + dt.timedelta(
                    days=91 if remove == "expire" else 0
                )
                await details.callback(click)
            waiting.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiting
            # Details and their refusals arrive as notice cards.
            return [
                "\n".join(component_text(sent.kwargs["view"].to_components()))
                for sent in click.followup.send.await_args_list
            ]


async def _world(
    sessions: async_sessionmaker[AsyncSession],
    *,
    reconfigure: bool = True,
    policy: TenantAccessPolicy | None = None,
    dm_origin: bool = False,
) -> World:
    now = dt.datetime.now(dt.UTC)
    tokens: dict[str, str] = {}
    accounts: dict[str, uuid.UUID] = {}
    async with sessions() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=GUILD)  # pyright: ignore[reportArgumentType]
        await set_access_policy(
            session,
            tenant_id=tenant.id,
            policy=policy or TenantAccessPolicy(invoker_role_ids=(ROLE,)),
        )
        for member in MEMBERS:
            principal = await make_platform_principal(
                session, platform="discord", external_id=member, tenant=tenant
            )
            accounts[member] = principal.account_id
            await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=principal.account_id,
                platform="discord",
                parent_channel_id=f"dm-{member}" if dm_origin else ORIGIN,
                thread_id=f"dm:{member}" if dm_origin else f"10{member}",
                responder_ma_agent_id="agent_x",
                responder_name="daimon",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + dt.timedelta(minutes=10),
                now=now,
                chat_session_id=f"session-{member}",
                attended=True,
                sender_foreign=False,
                shared_channel=False,
            )
            tokens[member], _, _ = await mint_chat_mcp_token(
                session,
                account_id=principal.account_id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_x"),
                secret=SECRET,
                chat_session_id=f"session-{member}",
                now=now,
            )
        await session.commit()
    store = IntakeStore(sessions, build_multifernet((FERNET_KEY,)), tenant.id)
    # The mailbox scan claims a Postgres advisory lock, which is database-wide, keyed
    # by the tenant (derived from GUILD, so equal in every xdist worker) and the
    # mailbox. A mailbox per test keeps two workers' scans from seeing ``intake_busy``.
    mailbox = f"owner-{uuid.uuid4().hex[:8]}@example.test"
    for faked in _EDGES:
        faked.mailbox = mailbox
    config = IntakeConfig(
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_x"),
        guild_id=GUILD,
        channel_id=A,
        source_connection_id="gmail",
        gmail_mailbox=mailbox,
        crm_connection_id="crm",
        portal_id="3",
        reconciliation_start=now,
    )
    credentials = {"hubspot_access_token": "synthetic"}
    await store.configure(config, credentials)
    records: dict[str, uuid.UUID] = {}
    for kind in KINDS:
        record = await store.accept(
            config,
            LeadSubmission(
                source=LeadSource(
                    kind="gmail",  # pyright: ignore[reportArgumentType]
                    mailbox=mailbox,
                    message_id=f"source-{kind}",
                ),
                evidence=LeadEvidence(original_text=_sentinel(kind)),
                classification="project",  # pyright: ignore[reportArgumentType]
                opportunity_description="Forecasting project",
                thread_title=_sentinel(kind),
                thread_content=_sentinel(kind),
            ),
            A_ONLY,
        )
        if kind != "capture":
            record.progress.discord_thread_id = THREAD if kind == "threaded" else PRIVATE
            await store.save(record)
        records[kind] = record.id
    if reconfigure:
        await store.configure(
            config.model_copy(update={"revision": 2, "channel_id": B}), credentials
        )
    app = create_mcp_app(
        anthropic=no_agents(),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=SecretStr(SECRET.decode()), public_url=HttpUrl("https://x/mcp")
            ),
            discord=DiscordSettings(bot_token=SecretStr("parity-bot-token")),
            crypto=CryptoSettings(keys=(SecretStr(FERNET_KEY),)),
            _env_file=None,  # type: ignore[call-arg]  # isolate from repo .env
        ),
        sessionmaker=sessions,
    )
    return World(sessions, tenant.id, store, records, tokens, app, accounts)


async def test_mcp_get_leads_and_card_details_agree_for_every_member_and_record(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(sessions)
    for kind in KINDS:
        intake = world.records[kind]
        for member in MEMBERS:
            allowed = member in READERS[kind]
            refused, text = await world.mcp(member, "lead_intake_get", intake_id=str(intake))
            assert (not refused and _sentinel(kind) in text) is allowed, (kind, member, text)
            assert (_sentinel(kind) in text) is allowed, (kind, member)
            queue = await world.leads(member, intake)
            assert (_sentinel(kind) in queue) is allowed, (kind, member, queue)
            sent = await world.details(member, intake)
            shown = any(_sentinel(kind) in page for page in sent)
            assert shown is allowed, (kind, member, sent)
            assert shown or sent == [LEAD_DETAILS_REFUSED_MESSAGE]


async def test_list_and_resume_omit_or_refuse_what_the_member_cannot_read(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(sessions)
    for member in MEMBERS:
        _, listed = await world.mcp(member, "lead_intake_list")
        _, batch = await world.mcp(member, "lead_intake_resume")
        for kind in KINDS:
            allowed = member in READERS[kind]
            assert (_sentinel(kind) in listed) is allowed, (member, kind, listed)
            # Automatic batches skip captures fenced by old destination/revision.
            assert _sentinel(kind) not in batch, (member, kind)
            refused, single = await world.mcp(
                member, "lead_intake_resume", intake_id=str(world.records[kind])
            )
            assert (_sentinel(kind) in single) is (allowed and member == BOTH), (member, kind)
            assert refused is not (allowed and member == BOTH), (member, kind, single)


async def test_the_queue_hides_thread_less_records_from_view_without_history(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(sessions, reconfigure=False)
    hidden = await world.leads(NO_HISTORY, None)
    assert all(str(intake) not in hidden for intake in world.records.values()), hidden
    assert "SENTINEL" not in hidden
    shown = await world.leads(OUTSIDE_PRIVATE, None)
    assert str(world.records["capture"]) in shown and str(world.records["private"]) not in shown
    for kind in KINDS:
        reply = await world.leads(NO_HISTORY, world.records[kind])
        assert "SENTINEL" not in reply and str(world.records[kind]) not in reply


async def test_an_agent_held_to_its_own_channel_reads_no_lead_from_a_dm(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    import daimon.core.executing_agent as executing_agent

    agent = MagicMock(metadata={})
    agent.name = "sales"
    monkeypatch.setattr(
        executing_agent, "find_agent_by_derived_uuid_cached", AsyncMock(return_value=agent)
    )
    # The agent is HOME's own; the member can read sales channel A natively and
    # runs it in a DM, outside every channel. Nothing read may be carried home.
    held = TenantAccessPolicy(
        invoker_role_ids=(ROLE,),
        channel_rules={HOME: ChannelRule(readers="own", writers="own")},
        agent_rules={"sales": AgentRule(runs_in=(HOME,))},
    )
    world = await _world(sessions, reconfigure=False, policy=held, dm_origin=True)
    intake = str(world.records["capture"])
    for tool, arguments in (
        ("lead_intake_get", {"intake_id": intake}),
        ("lead_intake_list", {}),
        ("lead_intake_read_source", {"message_id": "source-new"}),
        ("lead_intake_health", {}),
    ):
        refused, text = await world.mcp(A_ONLY, tool, **arguments)
        assert "SENTINEL" not in text, (tool, text)
        if tool != "lead_intake_list":
            # The rule that refused is said in words; its code goes to the log.
            assert refused, (tool, text)
            assert READ_RULE_REFUSED in text and "own_agents_only" not in text, (tool, text)
    # The same member, without the hold, reads the lead.
    await set_policy(world, TenantAccessPolicy(invoker_role_ids=(ROLE,)))
    refused, text = await world.mcp(A_ONLY, "lead_intake_get", intake_id=intake)
    assert not refused and _sentinel("capture") in text, text
    refused, text = await world.mcp(A_ONLY, "lead_intake_health")
    assert not refused and "apply_after" not in text, "the apply cursor is intake's own"


async def set_policy(world: World, policy: TenantAccessPolicy) -> None:
    async with world.sessions() as session:
        await set_access_policy(session, tenant_id=world.tenant_id, policy=policy)
        await session.commit()


@pytest.mark.parametrize("remove", ["erase", "expire"])
async def test_pending_card_loses_evidence_when_the_live_record_is_removed(
    sessions: async_sessionmaker[AsyncSession], remove: str
) -> None:
    world = await _world(sessions, reconfigure=False)
    intake = world.records["private"]
    assert await world.details(OUTSIDE_PRIVATE, intake) == [LEAD_DETAILS_REFUSED_MESSAGE]
    for member in (OUTSIDE_PRIVATE, A_ONLY):
        assert await world.details(member, intake, remove=remove) == [
            "This lead is no longer available."
        ]


@pytest.mark.parametrize("empty", [True, False])
async def test_resume_mailbox_checks_history_even_without_readable_records(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, empty: bool
) -> None:
    from daimon.core.lead_intake_ports import HttpIntakePorts

    scan = AsyncMock(return_value=(["synthetic-discovery"], None))
    monkeypatch.setattr(HttpIntakePorts, "scan", scan)
    world = await _world(sessions, reconfigure=False)
    if empty:
        from daimon.core.stores.lead_intake import erase_actor

        async with sessions() as session, session.begin():
            await erase_actor(session, world.tenant_id, A_ONLY)
    refused, text = await world.mcp(NO_HISTORY, "lead_intake_resume")
    assert refused and "synthetic-discovery" not in text
    scan.assert_not_awaited()
    refused, text = await world.mcp(BOTH, "lead_intake_resume")
    assert not refused and "synthetic-discovery" in text
    revoked = {
        **CHANNELS[A],
        "permission_overwrites": [*CHANNELS[A]["permission_overwrites"], _deny(BOTH, HISTORY)],
    }
    monkeypatch.setitem(CHANNELS, A, revoked)
    refused, text = await world.mcp(BOTH, "lead_intake_resume")
    assert refused and "synthetic-discovery" not in text


@pytest.mark.parametrize("hidden", ["private", "destination"])
async def test_list_pages_past_a_hundred_hidden_records(
    sessions: async_sessionmaker[AsyncSession], hidden: str
) -> None:
    world = await _world(sessions, reconfigure=False)
    config, _ = await world.store.configuration()
    template = (await world.store.get(world.records["capture"])).submission
    assert template is not None
    for index in range(101):
        draft = template.model_copy(
            update={"source": template.source.model_copy(update={"message_id": f"hidden-{index}"})}
        )
        record = await world.store.accept(config, draft, A_ONLY)
        record.progress.discord_thread_id = PRIVATE
        await world.store.save(record)
    member = OUTSIDE_PRIVATE
    if hidden == "destination":
        member = B_ONLY
        config = config.model_copy(update={"revision": 2, "channel_id": B})
        await world.store.configure(config, {"hubspot_access_token": "synthetic"})
    expected: list[str] = []
    for index in range(3):
        draft = template.model_copy(
            update={"source": template.source.model_copy(update={"message_id": f"visible-{index}"})}
        )
        record = await world.store.accept(config, draft, A_ONLY)
        expected.append(str(record.id))
    refused, first = await world.mcp(member, "lead_intake_list")
    assert not refused
    assert all(identity in first for identity in expected)
    refused, second = await world.mcp(member, "lead_intake_list", after_id=expected[0])
    assert not refused and expected[0] not in second
    assert all(identity in second for identity in expected[1:])


@pytest.mark.parametrize("fence", ["destination", "revision", "private_thread"])
async def test_resume_batch_skips_old_or_unreadable_captures_before_its_window(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, fence: str
) -> None:
    from daimon.core.lead_intake_service import IntakeService

    world = await _world(sessions, reconfigure=False)
    config, credentials = await world.store.configuration()
    template = (await world.store.get(world.records["capture"])).submission
    assert template is not None
    # More than a raw store page: skipping must precede both page and batch limits.
    for index in range(101):
        draft = template.model_copy(
            update={
                "source": template.source.model_copy(update={"message_id": f"deferred-{index}"})
            }
        )
        record = await world.store.accept(config, draft, A_ONLY)
        if fence == "private_thread":
            record.progress.discord_thread_id = PRIVATE
            await world.store.save(record)
    member = OUTSIDE_PRIVATE
    if fence != "private_thread":
        config = config.model_copy(
            update={"revision": 2, "channel_id": B if fence == "destination" else A}
        )
        await world.store.configure(config, credentials)
        member = B_ONLY if fence == "destination" else A_ONLY
    draft = template.model_copy(
        update={
            "source": template.source.model_copy(update={"message_id": "eligible-new"}),
            "evidence": template.evidence.model_copy(
                update={"original_text": "NEW ELIGIBLE EVIDENCE"}
            ),
            "thread_title": "NEW ELIGIBLE LEAD",
            "thread_content": "NEW ELIGIBLE CONTENT",
        }
    )
    eligible = await world.store.accept(config, draft, member)
    # Mode cutover keeps the capture revision; no live provider effects are needed.
    await world.store.configure(config.model_copy(update={"mode": "active"}), credentials)
    attempted: list[uuid.UUID] = []

    async def advance(service: IntakeService, intake_id: uuid.UUID) -> IntakeRecord:
        attempted.append(intake_id)
        return await service.store.get(intake_id)

    monkeypatch.setattr(IntakeService, "_resume", advance)
    for _ in range(2):
        attempted.clear()
        refused, text = await world.mcp(member, "lead_intake_resume")
        assert not refused and "NEW ELIGIBLE LEAD" in text, text
        assert eligible.id in attempted and len(attempted) <= 25
        if fence == "private_thread":
            assert all(identity != world.records["private"] for identity in attempted)
        else:
            assert attempted == [eligible.id]
            assert "SENTINEL" not in text
            for index in range(101):
                assert f"deferred-{index}" not in text


async def test_a_submit_through_mcp_cannot_fail_on_its_shape_and_a_refusal_is_recorded(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """FastMCP takes a long title and an unknown field; a refused submit leaves a trace."""

    async def source(
        _self: HttpIntakePorts, _config: IntakeConfig, source: LeadSource, _actor: str | None
    ) -> VerifiedSource:
        return VerifiedSource(
            source=source,
            text="From: Pat <pat@vendor.example>\n\nA link-building offer",
            sender_name="Pat",
            sender_address="pat@vendor.example",
            subject="Links",
        )

    monkeypatch.setattr(HttpIntakePorts, "source", source)
    world = await _world(sessions)
    draft = {"classification": "other", "thread_title": "Not a lead: " + "pitch " * 22}

    refused, text = await world.mcp(
        BOTH, "lead_intake_submit", draft={**draft, "message_id": "m1", "evidence": "From: Pat"}
    )
    assert not refused, text
    assert '"status":"rejected"' in text.replace(" ", ""), text
    assert "`evidence` is not a field of the draft" in text
    assert "link-building" not in text, "no mail text comes back"

    refused, text = await world.mcp(
        A_ONLY, "lead_intake_submit", draft={**draft, "message_id": "x" * 300}
    )
    assert refused and text, "a member who cannot see the sales channel is refused"
    # A draft of the wrong form reaches the service, which answers and records it.
    for malformed, field in (
        ({"message_id": "m3", "classification": None}, "classification"),
        ({"message_id": "m4", "classification": "other", "reason": {"SENTINEL": "Ada"}}, "reason"),
        ({"source": {"kind": "fax", "message_id": "m5"}, "classification": "other"}, "source"),
    ):
        refused, text = await world.mcp(BOTH, "lead_intake_submit", draft=malformed)
        assert refused and field in text and "wrong form" in text, (malformed, text)
        assert "SENTINEL" not in text and "Ada" not in text, "no value comes back"
    health = await world.store.health()
    assert health["failed_submits_last_day"] == 4
    assert health["status_counts"].get("rejected") == 1  # pyright: ignore[reportAttributeAccessIssue,reportUnknownMemberType]


async def test_a_submit_in_lead_intakes_own_chat_reaches_gmail_only_through_its_own_requests(
    sessions: async_sessionmaker[AsyncSession], edge: Edge
) -> None:
    """The registered tool, as a member submits a mail in lead intake's own chat today, with
    Gmail at the network edge: a mail that is not a lead is read whole once, then marked read
    and archived, and Gmail is asked nothing else."""
    world = await _world(sessions)
    config, _ = await world.store.configuration()
    await world.store.configure(
        config.model_copy(update={"mode": "active"}),
        {"hubspot_access_token": "synthetic", "gmail_access_token": "synthetic"},
    )
    message_id = "18c2f0a1b2c3d4e5"
    edge.messages[message_id] = NEWSLETTER
    refused, text = await world.mcp(
        BOTH,
        "lead_intake_submit",
        draft={"message_id": message_id, "classification": "other", "reason": "an offer"},
    )
    assert not refused, text
    assert edge.sent == [
        ("GET", "profile", {}, None),
        ("GET", f"messages/{message_id}", {"format": "raw"}, None),
        ("GET", "profile", {}, None),
        ("GET", f"messages/{message_id}", {"format": "minimal"}, None),
        ("GET", "profile", {}, None),
        ("POST", f"messages/{message_id}/modify", {}, {"removeLabelIds": ["INBOX", "UNREAD"]}),
    ]


async def _bind_flow(
    world: World, owner: uuid.UUID, do: dict[str, Any], home: str | None, items: str, as_: str
) -> uuid.UUID:
    """A published workflow with one For each over `inputs.<items>` running `do`, bound to
    lead intake: the shape every lead intake step runs in."""
    from daimon.core.stores.tenants import set_funding_mode
    from daimon.testing.workflows import _publish  # pyright: ignore[reportPrivateUsage]

    flow = {
        "schema": "daimon.workflow/v1",
        "name": "Lead intake",
        "start": "each",
        "nodes": {
            "each": {
                "kind": "for_each",
                "items": f"${{{{ inputs.{items} }}}}",
                "as": as_,
                "do": do,
                "next": "done",
            },
            "done": {"kind": "finish"},
        },
    }
    async with world.sessions() as session:
        await set_funding_mode(session, tenant_id=world.tenant_id, funding_mode="operator_funded")
        flow_id = await _publish(session, world.tenant_id, owner, flow, home)
        await session.commit()
    config, credentials = await world.store.configuration()
    await world.store.configure(
        config.model_copy(update={"workflow_id": flow_id, "revision": config.revision + 1}),
        credentials,
    )
    return flow_id


@contextlib.asynccontextmanager
async def _running_step(
    world: World, flow_id: uuid.UUID, owner: uuid.UUID, name: str | None, inputs: dict[str, Any]
) -> AsyncIterator[tuple[Any, Any, Any]]:
    """Claim the run's one item and open its lane grant, minting a credential when named."""
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.stores import workflow_runs
    from daimon.core.stores.lead_intake import workflow_execution
    from daimon.core.workflows import runs
    from daimon.testing.workflows import make_settings

    sessions = world.sessions
    run = await runs.start_run(
        sessions,
        make_settings(),
        tenant_id=world.tenant_id,
        start=runs.Start(
            flow_id, run_as_account_id=owner, triggered_by={"kind": "person"}, inputs=inputs
        ),
        now=dt.datetime.now(dt.UTC),
    )
    assert isinstance(run, workflow_runs.RunRow), run
    async with sessions() as session:
        item = (await workflow_runs.list_items(session, run_id=run.id))[0]
    claimed = await runs.claim(
        sessions, step_id=item.id, owner="w1", lease=dt.timedelta(minutes=5),
        now=dt.datetime.now(dt.UTC),
    )  # fmt: skip
    assert claimed is not None and claimed.step.lane
    async with sessions() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
    assert attempt is not None
    async with workflow_execution(
        sessions, world.tenant_id, run.id, lane=claimed.step.lane, lifetime_s=60
    ):
        if name is not None:
            async with sessions() as session:
                token, _, _ = await mint_chat_mcp_token(
                    session,
                    account_id=owner,
                    agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id="agent_x"),
                    secret=SECRET,
                    chat_session_id=f"session-{name}",
                    now=dt.datetime.now(dt.UTC),
                    routine_execution=current_intake_execution.get(),
                )
                await session.commit()
            world.tokens[name] = token
            yield run, claimed, attempt
            return
    yield run, claimed, attempt


async def test_the_deciding_session_credential_lists_and_calls_only_its_two_mail_tools(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
) -> None:
    import jwt
    from daimon.core.lead_intake_execution import current_intake_execution, lane_grant
    from daimon.core.mcp_auth import ISOLATED_CLAIM
    from daimon.core.mcp_hold import HOLD_CLAIM
    from daimon.core.session_seal import SEAL_CLAIM
    from daimon.core.stores.agent_daimon_tools import record_enabled_daimon_tools
    from daimon.core.stores.workflow_run_events import step_events
    from daimon.core.workflows import runs, step_tools
    from daimon.core.workflows.spec import AgentNode
    from daimon.core.workflows.step_session_terms import for_step
    from daimon.testing.asgi import mcp_session
    from daimon.testing.workflows import make_settings

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    node = {**DECIDES, "agent": "helper", "instructions": "Decide this mail."}
    flow_id = await _bind_flow(world, owner, node, ORIGIN, "mails", "mail")
    config, credentials = await world.store.configuration()
    await world.store.configure(config, {**credentials, "gmail_access_token": "synthetic"})
    message_id = "18c2f0a1b2c3d4e5"
    edge.messages[message_id] = NEWSLETTER
    digest = world.store.source_digest(config, message_id)
    await world.store.record_discovered(config, [message_id], uuid.uuid4())
    async with _running_step(
        world,
        flow_id,
        owner,
        None,
        {"mails": [{"mail": digest}]},
    ) as (run, claimed, attempt):
        terms = for_step(
            AgentNode.model_validate(node),
            run_id=run.id,
            step_id=claimed.step.id,
            execution_id=lane_grant(run.id, claimed.step.lane),
        )
        assert terms is not None
        assert current_intake_execution.get() is None
        async with sessions() as session:
            # The second is what the creator before these terms signs: it carries no mark.
            (token, _, _), (unmarked, _, _) = [
                await mint_chat_mcp_token(
                    session,
                    account_id=owner,
                    agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id="agent_x"),
                    secret=SECRET,
                    chat_session_id=str(uuid.uuid4()),
                    now=dt.datetime.now(dt.UTC),
                    workflow_execution=terms.execution,
                    content_free=marked,
                )
                for marked in (True, False)
            ]
            await session.commit()
        assert "content_free" not in jwt.decode(unmarked, SECRET, algorithms=["HS256"])

        claims = jwt.decode(token, SECRET, algorithms=["HS256"])
        assert claims["content_free"] is True
        assert claims["workflow_run_id"] == str(run.id)
        assert claims["execution_id"] == str(terms.execution.execution_id)
        assert not {HOLD_CLAIM, SEAL_CLAIM, ISOLATED_CLAIM} & claims.keys()

        world.tokens["terms"] = token
        await record_enabled_daimon_tools(
            sessions,
            tenant_id=world.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id="agent_x"),
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": "daimon-mcp",
                    "default_config": {"enabled": False},
                    "configs": [{"name": "where_am_i", "enabled": True}],
                }
            ],
        )
        listing = await mcp_session(world.app, token=token, method="tools/list", params={})
        tools = cast("dict[str, list[dict[str, str]]]", listing["result"])["tools"]
        assert len(tools) == 2
        assert {tool["name"] for tool in tools} == {
            "lead_intake_read_source",
            "lead_intake_decide",
        }
        # An unmarked credential keeps the listing and the calls it had.
        world.tokens["unmarked"] = unmarked
        listing = await mcp_session(world.app, token=unmarked, method="tools/list", params={})
        assert cast("dict[str, list[dict[str, str]]]", listing["result"])["tools"] == []
        refused, text = await world.mcp("unmarked", "now")
        assert not refused, text
        for tool in ("now", "where_am_i"):
            assert await world.mcp("terms", tool) == (True, "Tool call failed (ToolError).")
        # A search names no other tool either.
        found = await world.mcp("terms", "search_tools", query="list agents")
        assert found == (True, "Tool call failed (ToolError).")

        args = {"mail": digest, "step": str(attempt.id)}
        refused, text = await world.mcp("terms", "lead_intake_read_source", **args)
        assert not refused, text
        read = json.loads(text)
        assert read["read"] and read["text"]
        refused, text = await world.mcp(
            "terms",
            "lead_intake_decide",
            **args,
            read=read["read"],
            draft=NOT_A_LEAD,
        )
        assert not refused, text
        reply = json.loads(text)
        assert reply["status"] == "rejected"
        intake_id = uuid.UUID(reply["intake_id"])

        key = runs.key_of(claimed.step)
        async with sessions() as session:
            done = await step_tools.recorded(
                session,
                run_id=run.id,
                key=key,
                attempt_id=attempt.id,
            )
            events = await step_events(session, run.id, step_key=key, types=[step_tools.RECORDED])
        assert done is not None and done.result == "complete", done
        assert done.output is None and done.summary is None
        assert len(events) == 1
        mail = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message_id
        )
        decided = await world.store.existing(mail)
        assert decided is not None and decided.status == "rejected"
        assert decided.id == intake_id

        await runs.cancel_run(
            sessions,
            make_settings(),
            run_id=run.id,
            account_id=owner,
            now=dt.datetime.now(dt.UTC),
        )
        listing = await mcp_session(world.app, token=token, method="tools/list", params={})
        tools = cast("dict[str, list[dict[str, str]]]", listing["result"])["tools"]
        assert {tool["name"] for tool in tools} == {
            "lead_intake_read_source",
            "lead_intake_decide",
        }, "the listing does not follow the step"


@pytest.mark.parametrize(
    ("entry", "outermost", "framework_logger"),
    [
        ("decide", "ContentFreeRequest.__call__", "fastmcp.server.server"),
        ("proxy_decide", "ContentFreeRequest.__call__", "fastmcp.server.server"),
        ("read_failed_for_now", "ContentFreeRequest.__call__", "fastmcp.server.server"),
        ("read_outside_handler", "ContentFreeRequest.__call__", "fastmcp.server.server"),
    ],
)
async def test_a_mail_step_tool_error_keeps_its_text_out_of_logs_and_error_reports(
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    entry: str,
    outermost: str,
    framework_logger: str,
) -> None:
    import sentry_sdk
    import structlog
    from daimon.adapters.mcp.tools import lead_intake as lead_tool
    from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL
    from daimon.core.lead_intake_service import FailedForNow, IntakeService
    from daimon.core.logging_setup import clear_process_state, configure_logging
    from daimon.testing.sentry_capture import capture_sentry
    from sentry_sdk.integrations.asyncio import AsyncioIntegration
    from sentry_sdk.integrations.starlette import StarletteIntegration

    marker = "PRIVATE_MAIL_MARKER_38af4"

    def broken_draft(_draft: object) -> object:
        raise RuntimeError(f"tool quoted {marker}")

    async def failed_for_now(_self: IntakeService, _message_id: str) -> VerifiedSource:
        raise FailedForNow(f"tool quoted {marker}")

    async def outside_handler(_intake: object, _mail: str | None) -> str:
        raise RuntimeError(f"tool quoted {marker}")

    if entry in {"decide", "proxy_decide"}:
        monkeypatch.setattr(lead_tool, "parse_draft", broken_draft)
    elif entry == "read_failed_for_now":
        monkeypatch.setattr(IntakeService, "read_source", failed_for_now)
    elif entry == "read_outside_handler":
        monkeypatch.setattr(lead_tool, "_step_mail", outside_handler)
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    decides = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Decide this mail.",
        "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
        "session": "fresh",
        "skills": ["lead-intake"],
        "untrusted_waiver": "Each mail is decided alone.",
    }
    flow_id = await _bind_flow(world, owner, decides, A, "mails", "mail")
    config, _ = await world.store.configuration()
    own = world.store.source_digest(config, "m-own")
    await world.store.record_discovered(config, ["m-own"], uuid.uuid4())
    configure_logging("INFO", process="test")
    try:
        with capture_sentry(
            integrations=[StarletteIntegration(), AsyncioIntegration()]
        ) as transport:
            async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": own}]}) as (
                _,
                _,
                attempt,
            ):
                # Exercise the server-first claim before production workers mint it.
                claims = jwt.decode(
                    world.tokens["step"],
                    SECRET,
                    algorithms=["HS256"],
                    options={"verify_exp": False},
                )
                world.tokens["step"] = jwt.encode(
                    {**claims, CONTENT_FREE_CLAIM: True}, SECRET, algorithm="HS256"
                )
                if entry == "decide":
                    refused, reply = await world.mcp(
                        "step",
                        "lead_intake_decide",
                        mail=own,
                        step=str(attempt.id),
                        draft={"classification": "other", "reason": "ordinary"},
                    )
                elif entry == "proxy_decide":
                    refused, reply = await world.mcp(
                        "step",
                        "call_tool",
                        name="lead_intake_decide",
                        arguments={
                            "mail": own,
                            "step": str(attempt.id),
                            "draft": {"classification": "other", "reason": "ordinary"},
                        },
                    )
                else:
                    refused, reply = await world.mcp(
                        "step", "lead_intake_read_source", mail=own, step=str(attempt.id)
                    )
            sentry_sdk.flush()
    finally:
        structlog.reset_defaults()
        clear_process_state()
    output = capsys.readouterr()
    assert refused
    assert marker not in reply
    assert reply == "Tool call failed (ToolError)."
    rendered = output.out + output.err
    assert marker not in rendered, f"{entry} escaped {outermost}"
    assert framework_logger in rendered
    expected_error = "FailedForNow" if entry == "read_failed_for_now" else "RuntimeError"
    assert any(
        isinstance(payload, dict)
        and any(
            value.get("type") == expected_error
            for value in (payload.get("exception") or {}).get("values", [])
        )
        for payload in transport.payloads
    ), "FastMCP's escaping error must reach the error reporter"
    assert marker not in transport.rendered()


async def test_a_marked_deciding_step_still_reads_its_tools_fixed_words(
    sessions: async_sessionmaker[AsyncSession], edge: Edge
) -> None:
    marker = "PRIVATE_MAIL_MARKER_91f4b"
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    decides = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Decide this mail.",
        "tools": ["daimon-mcp/lead_intake_read_source", "daimon-mcp/lead_intake_decide"],
        "session": "fresh",
        "skills": ["lead-intake"],
        "untrusted_waiver": "Each mail is decided alone.",
    }
    flow_id = await _bind_flow(world, owner, decides, A, "mails", "mail")
    config, _ = await world.store.configuration()
    mail = world.store.source_digest(config, "m-own")
    edge.messages["m-own"] = NEWSLETTER + marker
    await world.store.record_discovered(config, ["m-own"], uuid.uuid4())

    def mark_step() -> None:
        claims = jwt.decode(world.tokens["step"], SECRET, algorithms=["HS256"])
        world.tokens["step"] = jwt.encode(
            {**claims, CONTENT_FREE_CLAIM: True}, SECRET, algorithm="HS256"
        )

    async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": mail}]}) as (
        _,
        _,
        attempt,
    ):
        mark_step()
        call = {"mail": mail, "step": str(attempt.id)}
        draft = {"classification": "other", "reason": "ordinary"}
        assert await world.mcp("step", "lead_intake_decide", **call, draft=draft) == (
            True,
            "Read this mail with lead_intake_read_source first, and pass the"
            " `read` value it returns.",
        )
        refused, text = await world.mcp("step", "lead_intake_read_source", **call)
        assert not refused and marker in text
        call["read"] = json.loads(text)["read"]
        assert await world.mcp(
            "step", "lead_intake_decide", **call, draft={"classification": "", "reason": "ordinary"}
        ) == (
            True,
            "Set classification to consulting, project, other or needs_person, then submit again.",
        )
        refused, text = await world.mcp(
            "step", "lead_intake_decide", **call, draft={"reason": "ordinary"}
        )
        assert (refused, text) == (
            True,
            "The draft has the wrong form. Send it as the tool describes.",
        )
        assert "classification" not in text
        assert await world.mcp(
            "step", "lead_intake_decide", **{**call, "step": "not-a-uuid"}, draft=draft
        ) == (True, "The mail tool arguments are invalid.")

        async def gone(path: str) -> None:
            if path == "messages/m-own":
                request = httpx.Request("GET", "https://gmail.googleapis.com/")
                raise httpx.HTTPStatusError(marker, request=request, response=httpx.Response(404))

        edge.before = gone
        edge.sent.clear()
        assert await world.mcp("step", "lead_intake_decide", **call, draft=draft) == (
            True,
            "This mail can no longer be decided here. The step has ended.",
        )
        assert ("GET", "messages/m-own", {"format": "raw"}, None) in edge.sent

    async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": mail}]}) as (
        _,
        _,
        attempt,
    ):
        mark_step()

        async def broken(path: str) -> None:
            if path == "messages/m-own":
                raise RuntimeError(edge.messages["m-own"])

        edge.before = broken
        edge.sent.clear()
        refused, text = await world.mcp(
            "step", "lead_intake_read_source", mail=mail, step=str(attempt.id)
        )
        assert refused and marker not in text
        assert ("GET", "messages/m-own", {"format": "raw"}, None) in edge.sent


async def test_an_ordinary_chat_calling_the_mail_read_tool_keeps_ordinary_logs(
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import structlog
    from daimon.core.content_free_logs import is_marked
    from daimon.core.logging_setup import clear_process_state, configure_logging

    marker = "PRIVATE_MAIL_MARKER_83b6a"
    seen: list[bool] = []

    async def broken_read(_self: IntakeService, _message_id: str) -> VerifiedSource:
        seen.append(is_marked())
        raise RuntimeError(f"tool quoted {marker}")

    monkeypatch.setattr(IntakeService, "read_source", broken_read)
    world = await _world(sessions, reconfigure=False)
    configure_logging("INFO", process="test")
    try:
        refused, _ = await world.mcp(BOTH, "lead_intake_read_source", message_id="m-own")
    finally:
        structlog.reset_defaults()
        clear_process_state()
    assert refused and seen == [False]
    output = capsys.readouterr()
    assert marker in output.out + output.err


@pytest.mark.parametrize("home", [A, None], ids=["homed", "homeless"])
async def test_a_workflow_step_reads_and_decides_only_its_own_mail(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch, home: str | None
) -> None:
    """Every lead intake tool the server lists, called with a lead intake workflow's step
    credential: only `lead_intake_read_source` and `lead_intake_decide`, for the mail its item
    names, pass admission; the decision finishes the step in fixed words, once."""
    from daimon.adapters.mcp.tools.lead_intake import register_lead_intake_tools
    from daimon.core.lead_intake_execution import (
        DECIDE_TOOL,
        READ_SOURCE_TOOL,
    )
    from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED
    from daimon.core.workflows import runs, step_tools
    from fastmcp import FastMCP

    # Every refusal of a step reads the same, in words: never its code.
    refusal = refusal_words(WORKFLOW_REFUSED)
    assert refusal is not None

    fetched: list[str] = []
    marker = "PRIVATE_MAIL_MARKER_9af2d"

    async def source(
        _self: HttpIntakePorts, _config: IntakeConfig, source: LeadSource, _actor: str | None
    ) -> VerifiedSource:
        fetched.append(source.message_id)
        if source.message_id == "m-deleted":  # listed, then deleted in Gmail
            request = httpx.Request("GET", "https://gmail.googleapis.com/")
            raise httpx.HTTPStatusError("gone", request=request, response=httpx.Response(404))
        return VerifiedSource(
            source=source,
            text=_sentinel("own-mail") + marker,
            sender_name=marker,
            subject=marker,
            attachments=(EmailAttachment(name=f"{marker}.png", kind="image/png"),),
        )

    monkeypatch.setattr(HttpIntakePorts, "source", source)
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    decides = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Decide this mail.",
        "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
        "session": "fresh",
        "skills": ["lead-intake"],
        "untrusted_waiver": "Each mail is decided alone.",
    }
    flow_id = await _bind_flow(world, owner, decides, home, "mails", "mail")
    config, _ = await world.store.configuration()
    own, other = world.store.source_digest(config, "m-own"), "m-other"
    await world.store.record_discovered(config, ["m-own", other, "m-deleted"], uuid.uuid4())

    def running_step(name: str, mail: str) -> AbstractAsyncContextManager[tuple[Any, Any, Any]]:
        return _running_step(world, flow_id, owner, name, {"mails": [{"mail": mail}]})

    async with running_step("step", own) as (run, claimed, attempt):
        # Every tool the lead intake module registers, read from its registration.
        probe = FastMCP(name="probe")
        register_lead_intake_tools(probe, MagicMock())
        lead_tools = sorted(t.name for t in await probe.list_tools())
        assert len(lead_tools) >= 7, f"the live registry lists the lead tools: {lead_tools}"
        # What the step reads of its two tools sends it to no file, which it cannot open: a
        # skill they name is its own, which its brief writes out (`brief_skills`).
        listed = {t.name: t for t in await probe.list_tools()}
        for key in (READ_SOURCE_TOOL, DECIDE_TOOL):
            tool = listed[key.split("/", 1)[1]]
            told = json.dumps([tool.description, tool.parameters])
            assert not re.search(r"SKILL\.md|/workspace|\bopen|\bfiles?\b", told, re.I), told
            assert set(re.findall(r"([\w-]+) skill\b", told)) <= set(decides["skills"]), told
        # A step's draft names no mail, since its step does; a submit's names it.
        fields = {
            name: listed[name].parameters["properties"]["draft"]["properties"].keys()
            for name in ("lead_intake_submit", "lead_intake_decide")
        }
        naming = {"source", "message_id"}
        assert naming <= fields["lead_intake_submit"] and not naming & fields["lead_intake_decide"]
        step = str(attempt.id)
        decision = {"classification": "other", "reason": marker}
        # Fields that name a mail, in the form models send them: the step's mail is decided.
        stray = {"source": {"kind": "gmail", "message_id": other}}
        arguments: dict[str, dict[str, object]] = {
            "lead_intake_read_source": {"mail": own, "step": step},
            "lead_intake_decide": {"mail": own, "step": step, "draft": {**decision, **stray}},
            "lead_intake_get": {"intake_id": str(world.records["threaded"])},
            "lead_intake_resolve": {
                "intake_id": str(world.records["threaded"]),
                "resolution": {"evidence": "A person checked it."},
            },
            "lead_intake_submit": {"draft": {"message_id": "m-own", "classification": "other"}},
            # A decide step is no research step: it learns no lead's domain, stores nothing.
            "lead_intake_research_subject": {"step": step, "lead": str(world.records["capture"])},
            "lead_intake_set_research": {
                "step": step,
                "lead": str(world.records["capture"]),
                "lines": ["x"],
            },
        }
        # Everything but the decision first: a decision ends the step.
        refused, text = await world.mcp(
            "step", "lead_intake_decide", **arguments["lead_intake_decide"]
        )
        assert refused and "Read this mail with lead_intake_read_source first" in text, text
        for tool in sorted(lead_tools, key=lambda t: t == "lead_intake_decide"):
            refused, text = await world.mcp("step", tool, **arguments.get(tool, {}))
            if tool == "lead_intake_read_source":
                assert not refused and _sentinel("own-mail") in text, f"its own mail: {text}"
                receipt = json.loads(text)["read"]
                # Another step's receipt, or this one for another mail, proves nothing.
                for wrong in (str(uuid.uuid4()), "not-a-receipt"):
                    refused, said = await world.mcp(
                        "step", "lead_intake_decide", **arguments["lead_intake_decide"], read=wrong
                    )
                    assert refused and "first" in said, said
                arguments["lead_intake_decide"]["read"] = receipt
            elif tool == "lead_intake_decide":
                assert not refused and "SENTINEL" not in text, f"its decision: {text}"
                assert json.loads(text)["notes"] == [], text
            else:
                said = refusal in text and WORKFLOW_REFUSED not in text
                assert refused and said, f"{tool} refuses a step: {text}"
        # Its read, and the decision's own check of the mail it names.
        assert fetched == ["m-own", "m-own"], "only the step's own mail was fetched"
        async with sessions() as session:
            done = await step_tools.recorded(
                session, run_id=run.id, key=runs.key_of(claimed.step), attempt_id=attempt.id
            )
        # The step's end is the decision in fixed words, never the agent's own.
        assert done is not None and done.result == "complete", done
        assert done.output is None and done.summary is None
        mail = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="m-own"
        )
        decided = await world.store.existing(mail)
        assert decided is not None and decided.status == "rejected"
        assert decided.submission is not None and decided.submission.reason == marker
        async with sessions() as session:
            workflow_tables = await session.scalars(
                sql_text(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = current_schema() AND table_name LIKE 'workflow_%'"
                )
            )
            for table in workflow_tables:
                assert isinstance(table, str) and table.isidentifier()
                found = await session.scalar(
                    sql_text(
                        f'SELECT EXISTS (SELECT 1 FROM "{table}" t '
                        "WHERE position(:marker in row_to_json(t)::text) > 0)"
                    ),
                    {"marker": marker},
                )
                assert not found, table
        other_mail = mail.model_copy(update={"message_id": other})
        assert await world.store.existing(other_mail) is None, "the draft's mail is not decided"
        other_digest = world.store.source_digest(config, other)
        gone = "no longer waits for a decision"
        for tool, refused_call, why in (
            ("lead_intake_read_source", {"mail": other_digest, "step": step}, refusal),
            ("lead_intake_read_source", {"message_id": "m-own", "step": step}, refusal),
            ("lead_intake_read_source", {"mail": own}, refusal),  # no step id
            ("lead_intake_read_source", {"mail": own, "step": str(uuid.uuid4())}, refusal),
            ("lead_intake_decide", {"mail": other_digest, "step": step, "draft": decision}, refusal),
            # Its own mail once decided: nothing to read, and the first decision stands
            # whatever a changed draft says.
            ("lead_intake_read_source", {"mail": own, "step": step}, gone),
            (
                "lead_intake_decide",
                {"mail": own, "step": step, "draft": {**decision, "classification": "routed"}},
                "already has a result",
            ),
        ):  # fmt: skip
            refused, text = await world.mcp("step", tool, **refused_call)
            assert refused and why in text, (tool, refused_call, text)
        assert fetched == ["m-own", "m-own"], "a refused call fetches nothing"
        again = await world.store.existing(mail)
        assert again is not None and again.status == "rejected", "the first decision stands"

    # A later step for the same mail (a retry of one that decided but never finished, or a
    # run that listed it too): it ends with the first decision, whatever its own draft says.
    async with running_step("retry", own) as (later, item, retry):
        changed = {"mail": own, "step": str(retry.id), "draft": {**decision, "route": "x"}}
        refused, text = await world.mcp("retry", "lead_intake_decide", **changed)
        assert not refused, text
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=later.id, key=runs.key_of(item.step), attempt_id=retry.id
            )
        assert ended is not None and ended.summary is None, ended
        assert fetched == ["m-own", "m-own"], "nothing is read or decided again"

    # A draft sent as JSON text, naming a mail decided already: the step's own is decided.
    async with running_step("text", other_digest) as (_, _, attempt):
        call = {"mail": other_digest, "step": str(attempt.id)}
        refused, text = await world.mcp("text", "lead_intake_read_source", **call)
        assert not refused, text
        call["read"] = json.loads(text)["read"]
        named = {"message_id": "m-own", "source": {"kind": "gmail", "message_id": "m-own"}}
        draft = json.dumps({**decision, **named})
        refused, text = await world.mcp("text", "lead_intake_decide", **call, draft=draft)
        assert not refused and json.loads(text)["notes"] == [], text
    decided = await world.store.existing(other_mail)
    assert decided is not None and decided.status == "rejected", decided

    # A mail that is gone (expired, or never listed): the step ends as failed, in fixed
    # words, rather than waiting for a finish it cannot make.
    gone_mail = world.store.source_digest(config, "m-gone")
    async with running_step("gone", gone_mail) as (late, item, attempt):
        call = {"mail": gone_mail, "step": str(attempt.id)}
        refused, text = await world.mcp("gone", "lead_intake_read_source", **call)
        assert refused and "Call lead_intake_decide to end this step" in text, text
        refused, text = await world.mcp("gone", "lead_intake_decide", **call, draft=decision)
        assert refused and "can no longer be decided" in text, text
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=late.id, key=runs.key_of(item.step), attempt_id=attempt.id
            )
        assert ended is not None and (ended.result, ended.kind) == ("fail", "missing_data")
        assert ended.reason == "Mail decision failed."

    # Still listed, but deleted in Gmail: reading says so, and deciding ends the step as
    # failed, so the run goes on and the mail is tried again next time.
    deleted = world.store.source_digest(config, "m-deleted")
    async with running_step("deleted", deleted) as (late, item, attempt):
        call = {"mail": deleted, "step": str(attempt.id)}
        # The read ends the step itself: with no mail read, nothing may be decided.
        refused, text = await world.mcp("deleted", "lead_intake_read_source", **call)
        assert refused and "can no longer be decided" in text and "gone" not in text, text
        refused, text = await world.mcp("deleted", "lead_intake_decide", **call, draft=decision)
        assert refused and text == refusal, text
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=late.id, key=runs.key_of(item.step), attempt_id=attempt.id
            )
        assert ended is not None and ended.result == "fail", ended

    # A rule refuses the read (the owner may no longer read leads): it would refuse every
    # try, so the read ends the step in fixed words rather than leave it waiting.
    async def denied(*_a: object, **_k: object) -> VerifiedSource:
        raise ToolError("sales_queue_read_denied")

    monkeypatch.setattr(IntakeService, "read_source", denied)
    async with running_step("denied", deleted) as (late, item, attempt):
        call = {"mail": deleted, "step": str(attempt.id)}
        refused, text = await world.mcp("denied", "lead_intake_read_source", **call)
        assert refused and "may not act on lead mail now" in text, text
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=late.id, key=runs.key_of(item.step), attempt_id=attempt.id
            )
        assert ended is not None and ended.result == "fail", ended

    # The mailbox refused Daimon's sign-in: the read ends the step saying so, and who fixes it.
    async def revoked(*_a: object, **_k: object) -> VerifiedSource:
        request = httpx.Request("GET", "https://gmail.googleapis.com/")
        raise httpx.HTTPStatusError("revoked", request=request, response=httpx.Response(401))

    monkeypatch.setattr(IntakeService, "read_source", revoked)
    async with running_step("revoked", deleted) as (late, item, attempt):
        call = {"mail": deleted, "step": str(attempt.id)}
        refused, text = await world.mcp("revoked", "lead_intake_read_source", **call)
        assert refused and "refused Daimon's sign-in" in text and "connect" in text, text


@pytest.mark.parametrize("body", [{"code": 10004}, {"code": 10013}, "<html>gone</html>"])
async def test_gateway_lead_thread_membership_failure_is_retryable(
    monkeypatch: pytest.MonkeyPatch, body: dict[str, int] | str
) -> None:
    from daimon.adapters.discord.lead_access import GatewayNativeLeadPermissions
    from daimon.core.lead_intake_service import FailedForNow

    request = discord.http.HTTPClient.request

    async def unavailable(client, route, **kwargs):
        if route.path == "/channels/{channel_id}/thread-members/{user_id}":
            raise discord.NotFound(MagicMock(status=404, reason="gone"), body)
        return await request(client, route, **kwargs)

    monkeypatch.setattr(discord.http.HTTPClient, "request", unavailable)
    async with rest_client("parity") as client:
        guild = await client.fetch_guild(int(GUILD))
        member = await guild.fetch_member(int(BOTH))
        with pytest.raises(FailedForNow, match="membership_unavailable"):
            await GatewayNativeLeadPermissions(guild, member).channel(PRIVATE)


async def test_core_rest_facts_match_the_discord_tools_for_every_member_and_place() -> None:
    """A workflow run's Discord facts (core, over REST) are the chat path's (discord.py), for
    every member of the parity server and every channel and thread there, refusals included."""
    import httpx
    from daimon.adapters.mcp.tools.discord._client import rest_client
    from daimon.adapters.mcp.tools.lead_intake import (  # pyright: ignore[reportPrivateUsage]
        McpNativeLeadPermissions,
        _resolve_member,
    )
    from daimon.core.lead_intake_discord import RestNativeLeadPermissions

    def rest(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/api/v10/", 1)[1].strip("/").split("/")
        if parts == ["guilds", GUILD]:
            return httpx.Response(200, json=_guild())
        if parts == ["guilds", GUILD, "roles"]:
            return httpx.Response(200, json=_guild()["roles"])
        if parts[:3] == ["guilds", GUILD, "members"]:
            return httpx.Response(200, json=_member(parts[3]))
        if parts[0] == "channels" and len(parts) == 2:
            found = CHANNELS.get(parts[1])
            return httpx.Response(200, json=found) if found else httpx.Response(404, json={})
        if parts[0] == "channels" and parts[2] == "thread-members":
            joined = parts[1] == PRIVATE and parts[3] in PRIVATE_THREAD_MEMBERS
            return (
                httpx.Response(200, json={"user_id": parts[3]})
                if joined
                else httpx.Response(404, json={"code": 10007})
            )
        raise AssertionError(f"unexpected Discord request {request.url.path}")

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(rest)) as http,
        rest_client("parity") as client,
    ):
        for member in (*MEMBERS, ADMIN, OWNER, MANAGER, TIMED):
            _, discord_member = await _resolve_member(client, GUILD, member)
            chat = McpNativeLeadPermissions(client, discord_member)
            run = RestNativeLeadPermissions(http, guild_id=GUILD, user_id=member)
            for place in sorted(CHANNELS):
                assert await run.channel(place) == await chat.channel(place), (member, place)


async def test_a_research_step_gets_only_its_leads_domain_and_stores_only_lines(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through the live tool registry: a research step learns its own lead's company domain
    and nothing else of the lead (every field holds a sentinel), reads no mail, decides
    nothing, and ends by storing its lines for the dossier."""
    from daimon.core.lead_intake_execution import RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL
    from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    researches = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Look up the company.",
        "tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL],
        "session": "fresh",
        "untrusted_waiver": "Each lead's company is looked up alone, by its domain only.",
    }
    flow_id = await _bind_flow(world, owner, researches, A, "leads", "lead")
    # Bound first: a lead of the configuration's current revision.
    config, _ = await world.store.configuration()
    lead = await world.store.accept(
        config,
        LeadSubmission(
            source=LeadSource(
                kind="gmail",  # pyright: ignore[reportArgumentType]
                mailbox=config.gmail_mailbox,
                message_id="source-research",
            ),
            evidence=LeadEvidence(
                original_text=_sentinel("mail"),
                enquirer_email="ada@team.acme.co.uk",
                enquirer_name=_sentinel("name"),
                company_name=_sentinel("company"),
                identity_verified=True,
            ),
            classification="project",  # pyright: ignore[reportArgumentType]
            opportunity_description=_sentinel("description"),
            thread_title=_sentinel("title"),
            thread_content=_sentinel("dossier"),
        ),
        A_ONLY,
    )
    lead.progress.discord_thread_id = PRIVATE
    await world.store.save(lead)
    inputs = {"leads": [{"lead": str(lead.id)}]}
    async with _running_step(world, flow_id, owner, "research", inputs) as (run, item, attempt):
        step, mine = str(attempt.id), str(lead.id)
        http_request = httpx.AsyncHTTPTransport.handle_async_request

        async def unknown_server(transport, request):
            if f"/guilds/{GUILD}/members/" in request.url.path:
                return httpx.Response(404, json={"code": 10004}, request=request)
            return await http_request(transport, request)

        sdk_request = discord.http.HTTPClient.request

        async def unknown_thread(client, route, **kwargs):
            if route.path == "/channels/{channel_id}/thread-members/{user_id}":
                raise discord.NotFound(MagicMock(status=404), {"code": 10013})
            return await sdk_request(client, route, **kwargs)

        for target, name, unavailable in (
            (httpx.AsyncHTTPTransport, "handle_async_request", unknown_server),
            (discord.http.HTTPClient, "request", unknown_thread),
        ):
            with monkeypatch.context() as patched:
                patched.setattr(target, name, unavailable)
                for tool, extra in (
                    ("lead_intake_research_subject", {}),
                    ("lead_intake_set_research", {"lines": ["Research draft."]}),
                ):
                    refused, said = await world.mcp("research", tool, step=step, lead=mine, **extra)
                    assert refused and "again shortly" in said and "step has ended" not in said, (
                        said
                    )
                    async with sessions() as session:
                        assert (
                            await step_tools.recorded(
                                session,
                                run_id=run.id,
                                key=runs.key_of(item.step),
                                attempt_id=attempt.id,
                            )
                            is None
                        )
            assert (await world.store.get(lead.id)).research_state is None

        refused, text = await world.mcp(
            "research", "lead_intake_research_subject", step=step, lead=mine
        )
        assert not refused and json.loads(text) == {"domain": "acme.co.uk"}, text
        for tool, call in (
            ("lead_intake_research_subject", {"step": step, "lead": str(world.records["capture"])}),
            ("lead_intake_read_source", {"step": step, "mail": "anything"}),
            ("lead_intake_get", {"intake_id": mine}),
        ):
            refused, said = await world.mcp("research", tool, **call)
            words = refusal_words(WORKFLOW_REFUSED) or "?"
            assert refused and words in said and WORKFLOW_REFUSED not in said, (tool, said)
            assert "SENTINEL" not in said, (tool, said)
        refused, text = await world.mcp(
            "research", "lead_intake_set_research", step=step, lead=mine,
            lines=["Acme makes forecasting tools.", "See https://acme.co.uk/about <@1>"],
        )  # fmt: skip
        assert not refused and "SENTINEL" not in text, text
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=run.id, key=runs.key_of(item.step), attempt_id=attempt.id
            )
        assert ended is not None and ended.summary == "Research stored for the lead's thread."
    stored = await world.store.get(lead.id)
    assert stored.research_state == "set" and stored.research is not None
    assert "Acme makes forecasting tools." in stored.research
    assert "https://" not in stored.research and "<@1>" not in stored.research

    # A lead the run may not read: the step learns nothing and stores nothing.
    from daimon.adapters.mcp.tools.lead_intake import IntakeSession

    async def unreadable(_self: object, _records: list[object]) -> list[object]:
        return []

    monkeypatch.setattr(IntakeSession, "visible", unreadable)
    hidden = await world.store.accept(
        config,
        lead.submission.model_copy(  # pyright: ignore[reportOptionalMemberAccess]
            update={
                "source": LeadSource(
                    kind="gmail",  # pyright: ignore[reportArgumentType]
                    mailbox=config.gmail_mailbox,
                    message_id="source-hidden",
                )
            }
        ),
        A_ONLY,
    )
    inputs = {"leads": [{"lead": str(hidden.id)}]}
    async with _running_step(world, flow_id, owner, "hidden", inputs) as (run, item, attempt):
        refused, text = await world.mcp(
            "hidden", "lead_intake_research_subject", step=str(attempt.id), lead=str(hidden.id)
        )
        assert refused and "No research for this lead" in text and "acme" not in text, text
    assert (await world.store.get(hidden.id)).research_state is None


@contextlib.asynccontextmanager
async def _step_credential(
    world: World, run_id: uuid.UUID, lane: str, owner: uuid.UUID, name: str
) -> AsyncIterator[None]:
    """A step credential for the claimed step in `lane`, as `name`: what the scheduler hands
    the step's session."""
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.stores.lead_intake import workflow_execution

    async with workflow_execution(
        world.sessions, world.tenant_id, run_id, lane=lane, lifetime_s=60
    ):
        async with world.sessions() as session:
            token, _, _ = await mint_chat_mcp_token(
                session,
                account_id=owner,
                agent_id=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id="agent_x"),
                secret=SECRET,
                chat_session_id=f"session-{name}",
                now=dt.datetime.now(dt.UTC),
                routine_execution=current_intake_execution.get(),
            )
            await session.commit()
        world.tokens[name] = token
        yield


#: A decide step's draft for a mail that is not a lead.
NOT_A_LEAD = {"classification": "other", "reason": "A newsletter."}
DECIDES = {
    "kind": "agent",
    "agent": "helper",
    "instructions": "Decide this mail.",
    "tools": ["daimon-mcp/lead_intake_read_source", "daimon-mcp/lead_intake_decide"],
    "session": "fresh",
    "skills": ["lead-intake"],
    "untrusted_waiver": "Each mail is decided alone.",
}


async def test_a_step_s_registered_tools_reach_gmail_only_while_its_attempt_holds(
    sessions: async_sessionmaker[AsyncSession], edge: Edge
) -> None:
    """A decide step's registered read and decide tools, with Gmail at the network edge: the
    profile and the step's one mail whole, for each; nothing once the run is cancelled after
    Gmail answered the profile, nothing once the owner's roles are taken away, and nothing
    once the workflow is paused."""
    from daimon.core.stores import workflows
    from daimon.core.workflows import runs
    from daimon.testing.workflows import make_settings

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, None, "mails", "mail")
    config, _ = await world.store.configuration()
    mails = ["18c2f0a1b2c3d4e5", "18c2f0a1b2c3d4e6", "18c2f0a1b2c3d4e7", "18c2f0a1b2c3d4e8"]
    edge.messages.update(dict.fromkeys(mails, NEWSLETTER))
    await world.store.record_discovered(config, mails, uuid.uuid4())
    digests = [world.store.source_digest(config, mail) for mail in mails]
    read = [("GET", "profile", {}, None), ("GET", f"messages/{mails[0]}", {"format": "raw"}, None)]

    def step(name: str, digest: str) -> AbstractAsyncContextManager[tuple[Any, Any, Any]]:
        return _running_step(world, flow_id, owner, name, {"mails": [{"mail": digest}]})

    async with step("decides", digests[0]) as (_, _, attempt):
        call: dict[str, object] = {"mail": digests[0], "step": str(attempt.id)}
        refused, text = await world.mcp("decides", "lead_intake_read_source", **call)
        assert not refused, text
        assert edge.sent == read
        call["read"] = json.loads(text)["read"]
        refused, text = await world.mcp("decides", "lead_intake_decide", **call, draft=NOT_A_LEAD)
        assert not refused, text
    assert edge.sent == read + read, "the decision checks the same mail again, nothing else"

    # The run is cancelled once Gmail answered the profile: the mail is never read.
    edge.sent.clear()
    async with step("cancelled", digests[1]) as (run, _, attempt):

        async def cancel(path: str) -> None:
            if path == "profile":
                await runs.cancel_run(
                    sessions, make_settings(), run_id=run.id, account_id=owner,
                    now=dt.datetime.now(dt.UTC),
                )  # fmt: skip

        edge.before = cancel
        call = {"mail": digests[1], "step": str(attempt.id)}
        refused, text = await world.mcp("cancelled", "lead_intake_read_source", **call)
        edge.before = None
        assert refused, text
    assert edge.sent == [("GET", "profile", {}, None)], "nothing after the attempt lost its run"

    # The owner's roles are taken away before the step reads: refused, Gmail asked nothing.
    edge.sent.clear()
    edge.withdrawn.add(BOTH)
    async with step("withdrawn", digests[3]) as (_, _, attempt):
        call = {"mail": digests[3], "step": str(attempt.id)}
        refused, text = await world.mcp("withdrawn", "lead_intake_read_source", **call)
        assert refused and "may not use Daimon in this server" in text, text
    edge.withdrawn.clear()
    assert edge.sent == []

    # The workflow is paused before the step reads: refused, and Gmail is asked nothing.
    edge.sent.clear()
    async with step("paused", digests[2]) as (_, _, attempt):
        async with sessions() as session:
            assert await workflows.pause_active(session, workflow_id=flow_id)
            await session.commit()
        call = {"mail": digests[2], "step": str(attempt.id)}
        refused, text = await world.mcp("paused", "lead_intake_read_source", **call)
        assert refused, text
    assert edge.sent == []


@pytest.mark.parametrize(
    ("tool", "during", "successor"),
    [
        pytest.param("read", "profile", "w2", id="read-reclaimed"),
        pytest.param("decide", "profile", "w2", id="decide-reclaimed"),
        pytest.param("read", "profile", "w1", id="read-same-owner"),
        pytest.param("decide", "raw", "w2", id="decide-raw-reclaimed"),
        pytest.param("decide", "raw", None, id="decide-raw-cancelled"),
        pytest.param("read", "raw", None, id="read-raw-cancelled"),
        pytest.param("read", "channel", "w2", id="before-refresh"),
        pytest.param("read", "token", "w2", id="during-refresh"),
    ],
)
async def test_a_saved_session_cannot_finish_an_old_mail_call(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    tool: str,
    during: str,
    successor: str | None,
) -> None:
    """Lose a claim during a real registered call, including a reattached session."""
    from daimon.core.lead_intake_workflow import WORKFLOW_REFUSED
    from daimon.core.stores import workflow_runs
    from daimon.core.workflows import runs, step_tools
    from daimon.testing.workflows import make_settings

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, None, "mails", "mail")
    config, credentials = await world.store.configuration()
    if during in {"channel", "token"}:
        await world.store.configure(
            config,
            {
                **credentials,
                "gmail_refresh_token": "synthetic-refresh",
                "gmail_client_id": "synthetic-client",
                "gmail_client_secret": "synthetic-secret",
            },
        )
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    digest = world.store.source_digest(config, message)
    inputs = {"mails": [{"mail": digest}]}
    profile = ("GET", "profile", {}, None)
    raw = ("GET", f"messages/{message}", {"format": "raw"}, None)
    settings = make_settings()

    async with _running_step(world, flow_id, owner, "saved", inputs) as (run, item, attempt):
        first: workflow_runs.StepRow = item.step
        run_id: uuid.UUID = run.id
        attempt_id: uuid.UUID = attempt.id
        assert first.lease_owner == "w1"
        assert first.lease_expires_at is not None
        expired = first.lease_expires_at + dt.timedelta(seconds=1)
        async with sessions.begin() as session:
            await workflow_runs.set_attempt_session(
                session,
                attempt_id=attempt_id,
                session_id="session-saved",
                now=dt.datetime.now(dt.UTC),
            )

        call: dict[str, object] = {"mail": digest, "step": str(attempt_id)}
        if tool == "decide":
            refused, text = await world.mcp("saved", "lead_intake_read_source", **call)
            assert not refused, text
            assert edge.sent == [profile, raw]
            call["read"] = json.loads(text)["read"]
            call["draft"] = NOT_A_LEAD
            edge.sent.clear()

        completed: list[str] = []
        trigger = f"messages/{message}" if during == "raw" else during

        async def lose(path: str) -> None:
            if path != trigger:
                return
            edge.before = None
            if successor is None:
                cancelled = await runs.cancel_run(
                    sessions,
                    settings,
                    run_id=run_id,
                    account_id=owner,
                    now=dt.datetime.now(dt.UTC),
                )
                if cancelled:
                    completed.append("cancelled")
                return
            await runs.reclaim(sessions, settings, step_id=first.id, now=expired)
            again = await runs.claim(
                sessions,
                step_id=first.id,
                owner=successor,
                lease=dt.timedelta(minutes=5),
                now=expired,
            )
            if again is not None:
                completed.append("reclaimed")

        edge.before = lose
        name = "lead_intake_decide" if tool == "decide" else "lead_intake_read_source"
        refused, text = await world.mcp("saved", name, **call)
        edge.before = None

        # The tool translates exceptions. Prove the loss happened outside its callback.
        async with sessions() as session:
            current_run = await workflow_runs.get_run(session, run_id, tenant_id=world.tenant_id)
            current = await workflow_runs.get_step(session, first.id)
            running = await workflow_runs.running_attempt(session, first.id)
            result = await step_tools.recorded(
                session, run_id=run_id, key=runs.key_of(first), attempt_id=attempt_id
            )
        assert current_run is not None
        if successor is None:
            assert completed == ["cancelled"]
            assert current_run.status == "cancelled"
        else:
            assert completed == ["reclaimed"]
            assert current_run.status == "running"
            assert current is not None and current.status == "running"
            assert current.generation > first.generation
            assert current.lease_owner == successor
            assert running is not None and running.id == attempt_id
            assert running.session_id == "session-saved"

        if during == "channel":
            assert edge.sent == []
        elif during == "token":
            assert edge.sent == [("POST", "token", {}, None)]
        elif during == "profile":
            assert edge.sent == [profile]
        else:
            assert edge.sent == [profile, raw]

        assert await world.store.decided(digest) is None
        assert await world.store.waiting(config, {digest}) == {digest}
        assert await world.store.discovered_message(config, digest) == message
        assert result is None, "the old call must not finish its successor's attempt"
        words = refusal_words(WORKFLOW_REFUSED)
        assert words is not None and refused and words in text, text
        assert "This week's news" not in text
        assert '"read"' not in text


class _InProcess:
    """Daimon's own actions, run in this process as the scheduler's client runs them."""

    def __init__(self, handlers: dict[str, Any]) -> None:
        self.handlers = handlers

    async def server_url(self, work: Any, server: str, /) -> str | None:
        return "daimon-actions:"

    async def call(self, work: Any, url: str, tool: str, *_a: Any, **_k: Any) -> Any:
        return await self.handlers[tool](work)


@pytest.mark.parametrize("path", ["managed-agents", "provider-lane-selfhosted"])
async def test_a_mail_decision_gets_one_model_message(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
) -> None:
    from daimon.adapters.scheduler.workflows import HeadlessLaneTurn, ProviderLaneTurn
    from daimon.core.ma_resolver import new_resolver_cache
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores import accounts, tenants
    from daimon.core.stores.workflow_run_events import list_events
    from daimon.core.turn.outcomes import drain_outcomes
    from daimon.core.workflows import mail_step_storage, runs, step_tools
    from daimon.core.workflows.agent_step import AgentStepExecutor
    from daimon.testing.ma_models import ma_agent
    from daimon.testing.mcp_sign_ins import SignInVaults
    from daimon.testing.turn_router import AGENT_ID, MODEL_ID, build_turn_router
    from daimon.testing.workflows import make_world
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic
    from mux.testing.drivers.anthropic.ma_models import (
        DEFAULT_ENV_NAME,
        ma_session,
        ma_session_agent,
    )
    from mux.testing.fake_model_server import say

    from .selfhosted_e2e import CHANNEL, MODEL, replying, selfhosted_e2e

    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    marker = "PRIVATE_MAIL_TEXT_375E"
    bodies: list[dict[str, Any]] = []
    unexpected: list[str] = []
    first_message = "Decide this mail."

    async with contextlib.AsyncExitStack() as stack:
        hosted = None
        if path == "provider-lane-selfhosted":
            hosted = await stack.enter_async_context(
                selfhosted_e2e(sessions, tmp_path, monkeypatch)
            )
            hosted.pi.script(replying(marker))
            hosted.gateway.script([say(marker)])
            node = {**DECIDES, "agent": "e2e", "model": MODEL, "instructions": first_message}
            async with sessions() as session:
                tenant = await tenants.get_tenant(session, hosted.tenant_id)
            assert tenant is not None
        else:
            node = {**DECIDES, "agent": "test-agent", "instructions": first_message}
            tenant = None
        nodes = {
            "each": {
                "kind": "for_each",
                "items": "${{ inputs.mails }}",
                "as": "mail",
                "do": node,
                "next": "done",
            },
            "done": {"kind": "finish"},
        }
        async with sessions() as session:
            world = await make_world(
                session,
                nodes,
                "each",
                tenant=tenant,
                home=CHANNEL if hosted else None,
                platform="slack",
            )
            tenant = await tenants.get_tenant(session, world.tenant_id)
            owner = await accounts.get_account(session, world.owner)
            assert tenant is not None and owner is not None
            await make_platform_principal(
                session, tenant=tenant, account=owner, platform="slack", external_id="U2"
            )
            await session.commit()
        await world.grant_all()
        cache = new_resolver_cache()
        settings = world.settings
        if hosted is not None:
            client = hosted.deps.anthropic
            provider = ProviderLaneTurn(hosted.deps)
        else:
            vaults = SignInVaults()
            allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
            agent = ma_agent(
                id=AGENT_ID,
                model=MODEL_ID,
                tenant_id=str(world.tenant_id),
                tools=[
                    {
                        "type": "mcp_toolset",
                        "mcp_server_name": "daimon-mcp",
                        "default_config": allow,
                        "configs": [],
                    }
                ],
                mcp_servers=[
                    {"type": "url", "name": "daimon-mcp", "url": "https://daimon.example/mcp"}
                ],
            ).model_dump(mode="json")
            vaults.router.add(
                "GET", r"/v1/agents/[^/]+", lambda _r, _m: httpx.Response(200, json=agent)
            )
            build_turn_router(
                str(world.tenant_id),
                agent_text=marker,
                sent_event_bodies=bodies,
                router=vaults.router,
                fresh_event_ids=True,
            )

            def create(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
                body = json.loads(request.content)
                agent = body["agent"]
                session = ma_session(
                    id="ses_mail",
                    agent=ma_session_agent(
                        id=agent["id"],
                        model=MODEL_ID,
                        mcp_servers=agent["mcp_servers"],
                        tools=agent["tools"],
                        skills=agent["skills"],
                    ),
                    environment_id=body["environment_id"],
                    metadata=body["metadata"],
                    vault_ids=body["vault_ids"],
                )
                vaults.router.add_session(session, with_archive=True)
                snapshot = session.model_dump(mode="json")
                vaults.router.add(
                    "POST",
                    r"/v1/sessions/ses_mail",
                    lambda _r, _m: httpx.Response(200, json=snapshot),
                )
                return httpx.Response(200, json=snapshot)

            vaults.router.add("POST", r"/v1/sessions", create)

            def dispatch(request: httpx.Request) -> httpx.Response:
                try:
                    return vaults.router.dispatch(request)
                except AssertionError as error:
                    unexpected.append(
                        f"{request.method} {request.url.path}?{request.url.query}: {error}"
                    )
                    raise

            client = await stack.enter_async_context(
                build_fake_anthropic(dispatch).copy(max_retries=0)
            )
            provider = None
            settings = settings.model_copy(
                update={
                    "mcp": McpSettings(
                        public_url=HttpUrl("https://daimon.example/mcp"),
                        jwt_secret=SecretStr(SECRET.decode()),
                    )
                }
            )
        turn = HeadlessLaneTurn(
            client,
            world.sm,
            settings,
            DeploymentDefault(environment_name=DEFAULT_ENV_NAME),
            cache,
            provider=provider,
        )
        executor = AgentStepExecutor(world.sm, settings, turn)
        mail_input = "digest-1"
        ledger = config = None
        if hosted is not None:
            ledger = IntakeStore(sessions, build_multifernet((FERNET_KEY,)), world.tenant_id)
            config = IntakeConfig(
                agent_id=uuid.uuid4(),
                guild_id=GUILD,
                channel_id=A,
                source_connection_id="gmail",
                gmail_mailbox="fixture@example.test",
                crm_connection_id="crm",
                portal_id="3",
                reconciliation_start=dt.datetime.now(dt.UTC),
            )
            await ledger.configure(config, {"hubspot_access_token": "synthetic"})
            await ledger.record_discovered(config, ["mail-1"], uuid.uuid4())
            mail_input = ledger.source_digest(config, "mail-1")
        run = await world.run(inputs={"mails": [{"mail": mail_input}]})
        claimed = await world.claim(run.id, "each[0]", now=dt.datetime.now(dt.UTC))
        await runs.execute(world.sm, settings, {"agent": executor}, claimed)
        await drain_outcomes()
        if hosted is not None:
            messages = [str(request.body) for request in hosted.gateway.requests]
        else:
            messages = [
                str(event)
                for body in bodies
                for event in body["events"]
                if event["type"] == "user.message"
            ]
        item = (await world.items(run.id))["each[0]"]
        async with world.sm() as session:
            events = await list_events(session, run.id)

    assert not unexpected, unexpected
    if hosted is not None:
        assert item.status == "failed"
        assert item.error_message == mail_step_storage.PATH_UNSUPPORTED_MESSAGE
        assert messages == []
        assert not any(event.type in {step_tools.BRIEF_SENT, "step.nudged"} for event in events)
        assert ledger is not None and config is not None
        assert await ledger.is_discovered(config, "mail-1")
        assert await ledger.decided(mail_input) is None
        return
    assert messages, repr([(event.type, event.data) for event in events])
    assert (item.status, item.error_class, item.error_message) == (
        "failed",
        "contract",
        "Mail decision failed.",
    ), repr([(event.type, event.data) for event in events])
    assert [
        event.data.get("reason")
        for event in events
        if event.step_key == "each[0]" and event.type == "step.failed"
    ] == ["no_result"]
    assert len(messages) == 1
    assert "Decide this mail." in messages[0]
    assert not any(event.type == "step.nudged" for event in events)
    assert marker not in str(events) and marker not in item.model_dump_json()


async def test_a_lost_deciding_session_response_is_posted_once_and_leaves_the_mail_waiting(
    sessions: async_sessionmaker[AsyncSession], edge: Edge, monkeypatch: pytest.MonkeyPatch
) -> None:
    import anthropic
    from daimon.core.constants import MA_MAX_RETRIES
    from daimon.core.headless_runner import run_turn
    from daimon.core.stores import workflow_runs
    from daimon.core.tool_safety import OPEN_TOOL_SAFETY
    from daimon.core.workflows import runs
    from daimon.core.workflows.agent_step import AgentStepExecutor
    from daimon.core.workflows.place import StepPlace
    from daimon.testing.ma_models import ma_agent
    from daimon.testing.sim.vaults import Vaults
    from daimon.testing.workflows import make_settings
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
    from mux.testing.drivers.anthropic.ma_models import ma_environment

    # A retry would come at once, so a second POST shows without its wait.
    monkeypatch.setattr(anthropic.AsyncAnthropic, "_calculate_retry_timeout", lambda *_a, **_k: 0.0)
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    mail = world.store.source_digest(config, "m-own")
    await world.store.record_discovered(config, ["m-own"], uuid.uuid4())
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    agent = ma_agent(
        id="agent_x",
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "default_config": allow,
                "configs": [],
            }
        ],
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://daimon.example/mcp"}],
    )
    router = MARouter()
    for method, path, handler in Vaults().routes():
        router.add(method, path, handler)
    for path, found in (("agents", agent), ("environments", ma_environment(id="env_x"))):
        body = found.model_dump(mode="json")
        router.add(
            "GET", rf"/v1/{path}/[^/]+", lambda _r, _m, body=body: httpx.Response(200, json=body)
        )
    posts: list[str] = []

    def lose(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/sessions"):
            posts.append(f"{request.method} {request.url.path}")
            raise httpx.ReadError("the response was lost", request=request)
        return router.dispatch(request)

    client = build_fake_anthropic(lose).copy(max_retries=MA_MAX_RETRIES)

    class Turn:
        async def admit(self, work: Any) -> StepPlace:
            return StepPlace()

        async def __call__(self, work: Any, *, message: str, step: Any, **_: Any) -> Any:
            return await run_turn(
                anthropic=client,
                agent_id=agent.id,
                environment_id="env_x",
                trigger_message=message,
                step=step,
                tenant_id=world.tenant_id,
                account_id=owner,
                agent_uuid=derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=agent.id),
                session_factory=sessions,
                mcp_settings=McpSettings(
                    public_url=HttpUrl("https://daimon.example/mcp"),
                    jwt_secret=SecretStr(SECRET.decode()),
                ),
                tool_safety=OPEN_TOOL_SAFETY,
            )

    async with _running_step(world, flow_id, owner, None, {"mails": [{"mail": mail}]}) as (
        _,
        claimed,
        attempt,
    ):
        settings = make_settings()
        executor = AgentStepExecutor(sessions, settings, Turn())
        await runs.execute(sessions, settings, {"agent": executor}, claimed)
    assert client.max_retries == MA_MAX_RETRIES == 8
    assert posts == ["POST /v1/sessions"]
    async with sessions() as session:
        step = await workflow_runs.get_step(session, claimed.step.id)
        [ended] = await workflow_runs.list_attempts(session, claimed.step.id)
    assert step is not None
    assert (step.status, step.error_message) == ("failed", "Mail decision failed.")
    assert (ended.id, ended.status, ended.error_class) == (attempt.id, "failed", "fatal")
    assert ended.session_id is None
    assert await world.store.is_discovered(config, "m-own")
    assert await world.store.decided(mail) is None


async def _publish_intake_workflow(world: World, owner: uuid.UUID) -> uuid.UUID:
    import yaml
    from daimon.core.stores import workflow_publish_requests as publish_requests
    from daimon.core.stores.tenants import set_funding_mode
    from daimon.core.workflows.spec import parse_spec
    from daimon.core.workflows.validate import grant_pins, validate_spec
    from daimon.testing.workflows import _publish  # pyright: ignore[reportPrivateUsage]

    root = Path(__file__).resolve().parents[2]
    text = (root / "defaults/workflows/lead_intake.yaml").read_text()
    spec = yaml.safe_load(text.replace("<AGENT>", "helper").replace("<DECIDE>", "Decide it."))
    spec.pop("triggers")
    async with world.sessions.begin() as session:
        await set_funding_mode(session, tenant_id=world.tenant_id, funding_mode="operator_funded")
        flow_id = await _publish(session, world.tenant_id, owner, spec, None)
        # The owner approves, at publish, every grant the version needs.
        parsed = parse_spec(spec)
        await publish_requests.add_grants(
            session,
            tenant_id=world.tenant_id,
            workflow_id=flow_id,
            version=1,
            grants=[
                {"kind": g.kind, "node_id": g.node, "pins": grant_pins(parsed, g.node, g.pin)}
                for g in validate_spec(parsed).grants
            ],
            approved_by=owner,
            now=dt.datetime.now(dt.UTC),
        )
    return flow_id


@pytest.mark.parametrize("stop", ["missing-receipt", "unreadable-source"])
async def test_undecided_mail_waits_for_the_next_workflow_run(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    stop: str,
) -> None:
    from daimon.core.authz import AgentRef
    from daimon.core.headless_runner import StepTurn
    from daimon.core.lead_intake_workflow import lead_intake_handlers
    from daimon.core.stores import workflow_runs
    from daimon.core.stores.workflow_deliveries import unsent_routine_posts
    from daimon.core.stores.workflow_run_events import list_events
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.workflows import runs
    from daimon.core.workflows.action_step import ActionStepExecutor
    from daimon.core.workflows.agent_step import AgentStepExecutor, LaneReply
    from daimon.core.workflows.place import StepPlace
    from daimon.testing.workflows import make_settings

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _publish_intake_workflow(world, owner)
    config, _ = await world.store.configuration()
    config = config.model_copy(
        update={"workflow_id": flow_id, "revision": config.revision + 1, "mode": "crm_paused"}
    )
    await world.store.configure(
        config, {"hubspot_access_token": "synthetic", "gmail_access_token": "synthetic"}
    )
    mail = "18c2f0a1b2c3d4e5"
    digest = world.store.source_digest(config, mail)
    edge.listed.append(mail)
    edge.messages[mail] = NEWSLETTER
    settings = make_settings()
    settings.discord = DiscordSettings(bot_token=SecretStr("parity-bot-token"))  # pyright: ignore[reportAttributeAccessIssue]

    async def no_agent(*_args: object) -> AgentRef:
        return AgentRef.none()

    handlers = lead_intake_handlers(sessions, settings, build_multifernet((FERNET_KEY,)), no_agent)
    action = ActionStepExecutor(sessions, settings, _InProcess(handlers))
    attempts: list[str] = []
    can_decide = False

    class Model:
        async def admit(self, work: runs.StepWork) -> StepPlace:
            return StepPlace()

        async def __call__(
            self,
            work: runs.StepWork,
            *,
            place: StepPlace,
            message: str,
            session_id: str | None,
            step: StepTurn,
            policy: ToolSafetyPolicy,
        ) -> LaneReply:
            assert work.step.lane is not None
            async with sessions() as session:
                attempt = await workflow_runs.running_attempt(session, work.step.id)
            assert attempt is not None
            attempts.append(work.step.inputs["item"]["mail"])
            name = f"turn-{len(attempts)}"
            await step.on_session(name)
            async with _step_credential(world, work.run.id, work.step.lane, owner, name):
                call = {"mail": digest, "step": str(attempt.id)}
                if can_decide:
                    refused, payload = await world.mcp(name, "lead_intake_read_source", **call)
                    assert not refused, payload
                    refused, payload = await world.mcp(
                        name,
                        "lead_intake_decide",
                        **call,
                        read=json.loads(payload)["read"],
                        draft=NOT_A_LEAD,
                    )
                    assert not refused, payload
                elif stop == "unreadable-source":
                    refused, payload = await world.mcp(
                        name, "lead_intake_read_source", step=str(attempt.id)
                    )
                    assert refused, payload
                else:
                    for _ in range(2):
                        refused, payload = await world.mcp(
                            name, "lead_intake_decide", **call, draft=NOT_A_LEAD
                        )
                        assert (
                            refused
                            and "Read this mail with lead_intake_read_source first" in payload
                        )
            return LaneReply()

    executors = {"action": action, "agent": AgentStepExecutor(sessions, settings, Model())}

    async def run_workflow() -> workflow_runs.RunRow:
        run = await runs.start_run(
            sessions,
            settings,
            tenant_id=world.tenant_id,
            start=runs.Start(flow_id, run_as_account_id=owner, triggered_by={"kind": "person"}),
            now=dt.datetime.now(dt.UTC),
        )
        assert isinstance(run, workflow_runs.RunRow), run
        for _ in range(12):
            async with sessions() as session:
                steps = await workflow_runs.list_steps(session, run.id)
                items = await workflow_runs.list_items(session, run_id=run.id)
                ended = await workflow_runs.get_run(session, run.id, tenant_id=world.tenant_id)
            ready = next((step for step in [*steps, *items] if step.status == "ready"), None)
            if ready is None:
                assert ended is not None
                return ended
            claimed = await runs.claim(
                sessions,
                step_id=ready.id,
                owner="w1",
                lease=dt.timedelta(minutes=5),
                now=dt.datetime.now(dt.UTC),
            )
            assert claimed is not None
            await runs.execute(sessions, settings, executors, claimed)
        pytest.fail("The workflow did not settle")

    for _ in range(2):
        failed = await run_workflow()
        assert (failed.status, failed.failure_message) == (
            "failed",
            "1 mail could not be decided. The next run tries it again. "
            "If this keeps happening, ask an admin.",
        )
        async with sessions() as session:
            [item] = await workflow_runs.list_items(session, run_id=failed.id)
            events = await list_events(session, failed.id)
            deliveries = await unsent_routine_posts(session, flow_id)
            holds = await session.scalar(
                sql_text("SELECT count(*) FROM lead_named_holds WHERE tenant_id = :tenant"),
                {"tenant": world.tenant_id},
            )
            assert holds == 0
        assert (item.status, item.error_class, item.error_message) == (
            "failed",
            "contract",
            "Mail decision failed.",
        )
        assert [
            event.data.get("reason")
            for event in events
            if event.step_key == "each[0]" and event.type == "step.failed"
        ] == ["no_result"]
        assert not any(event.type == "step.nudged" for event in events)
        assert [d.kind for d in deliveries if d.kind == "notice"] == ["notice"]
        assert await world.store.is_discovered(config, mail)
        assert await world.store.decided(digest) is None
        assert not any(path.endswith("/modify") for _, path, _, _ in edge.sent)

    assert attempts == [digest, digest]
    can_decide = True
    edge.messages[mail] = NEWSLETTER
    recovered = await run_workflow()
    assert (recovered.status, recovered.failure_message) == ("succeeded", None)
    assert attempts == [digest, digest, digest]
    record = await world.store.decided(digest)
    assert record is not None and record.status == "rejected"
    assert [body for _, path, _, body in edge.sent if path.endswith("/modify")] == [
        {"removeLabelIds": ["INBOX", "UNREAD"]}
    ]


@pytest.mark.parametrize("lost", [None, "cancelled", "reclaimed", "held"])
async def test_the_published_workflow_reaches_gmail_only_while_each_attempt_holds(
    sessions: async_sessionmaker[AsyncSession], edge: Edge, lost: str | None
) -> None:
    """The published template as the scheduler runs it, its decide step through the
    registered read and decide tools, Gmail at the network edge: the scan lists its window,
    the step reads the one mail whole, and delivery marks it read and archives it. A delivery
    whose run is cancelled, or whose step is reclaimed and taken up by another worker, once
    Gmail answered its first profile asks Gmail nothing more."""
    from daimon.core.authz import AgentRef
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.lead_intake_workflow import lead_intake_handlers
    from daimon.core.stores import workflow_runs
    from daimon.core.workflows import engine, runs
    from daimon.core.workflows.action_step import ActionStepExecutor
    from daimon.testing.workflows import make_settings
    from sqlalchemy import text as sql

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _publish_intake_workflow(world, owner)
    config, _ = await world.store.configuration()
    await world.store.configure(
        config.model_copy(
            update={"workflow_id": flow_id, "revision": config.revision + 1, "mode": "crm_paused"}
        ),
        {"hubspot_access_token": "synthetic", "gmail_access_token": "synthetic"},
    )
    if lost == "held":
        await world.store.set_policy(
            IntakePolicy.model_validate({"held_user_ids": {"legal": ["43"]}})
        )
    mail = "18c2f0a1b2c3d4e5"
    edge.messages[mail] = NEWSLETTER
    edge.listed.append(mail)
    settings = make_settings()
    settings.discord = DiscordSettings(bot_token=SecretStr("parity-bot-token"))  # pyright: ignore[reportAttributeAccessIssue]

    async def no_agent(*_args: object) -> AgentRef:
        return AgentRef.none()

    handlers = lead_intake_handlers(sessions, settings, build_multifernet((FERNET_KEY,)), no_agent)
    action = ActionStepExecutor(sessions, settings, _InProcess(handlers))

    async def agent(work: runs.StepWork) -> engine.Outcome:
        """The decide step's agent: it reads its mail and decides it is not a lead."""
        assert work.step.lane is not None
        async with sessions() as session:
            attempt = await workflow_runs.running_attempt(session, work.step.id)
        assert attempt is not None
        item = work.step.inputs["item"]
        async with _step_credential(world, work.run.id, work.step.lane, owner, "decide"):
            call: dict[str, object] = {"mail": item["mail"], "step": str(attempt.id)}
            refused, said = await world.mcp("decide", "lead_intake_read_source", **call)
            assert not refused, said
            call["read"] = json.loads(said)["read"]
            decision = (
                {"classification": "needs_person", "held_kind": "legal"}
                if lost == "held"
                else NOT_A_LEAD
            )
            refused, said = await world.mcp("decide", "lead_intake_decide", **call, draft=decision)
            assert not refused, said
        return engine.Succeeded(summary="Decided.")

    run = await runs.start_run(
        sessions, settings, tenant_id=world.tenant_id,
        start=runs.Start(flow_id, run_as_account_id=owner, triggered_by={"kind": "person"}),
        now=dt.datetime.now(dt.UTC),
    )  # fmt: skip
    assert isinstance(run, workflow_runs.RunRow), run
    delivering: list[workflow_runs.StepRow] = []
    replacements: list[runs.Claimed] = []

    async def lose(path: str) -> None:
        """The delivery's attempt loses its run, or its step, once Gmail answered."""
        if not delivering or path != "profile" or lost in (None, "held"):
            return
        step = delivering.pop()
        if lost == "cancelled":
            now = dt.datetime.now(dt.UTC)
            await runs.cancel_run(sessions, settings, run_id=run.id, account_id=owner, now=now)
            return
        # The worker's lease ran out unrenewed: reclaim it a second after it expired.
        assert step.lease_expires_at is not None
        expired = step.lease_expires_at + dt.timedelta(seconds=1)
        await runs.reclaim(sessions, settings, step_id=step.id, now=expired)
        # Another worker takes the step up again while the first is still in its call.
        again = await runs.claim(
            sessions, step_id=step.id, owner="w2", lease=dt.timedelta(minutes=5), now=expired
        )
        if again is not None:
            replacements.append(again)

    edge.before = lose
    for _ in range(12):
        async with sessions() as session:
            steps = [
                *await workflow_runs.list_steps(session, run.id),
                *await workflow_runs.list_items(session, run_id=run.id),
            ]
        ready = [s for s in steps if s.status == "ready"]
        if not ready:
            break
        claimed = await runs.claim(
            sessions, step_id=ready[0].id, owner="w1", lease=dt.timedelta(minutes=5),
            now=dt.datetime.now(dt.UTC),
        )  # fmt: skip
        assert claimed is not None
        if claimed.step.node_id == "apply":
            delivering.append(claimed.step)
            if lost in ("cancelled", "reclaimed"):
                edge.sent.clear()
        await runs.execute(sessions, settings, {"action": action, "agent": agent}, claimed)
        if claimed.step.node_id == "apply" and lost in ("cancelled", "reclaimed"):
            break
    if lost in ("cancelled", "reclaimed"):
        assert edge.sent == [("GET", "profile", {}, None)], "nothing after the attempt lost"
        if lost == "reclaimed":
            assert len(replacements) == 1
            replacement = replacements[0]
            assert replacement.step.status == "running"
            assert replacement.step.lease_owner == "w2"
        config, _ = await world.store.configuration()
        record = await world.store.decided(world.store.source_digest(config, mail))
        assert isinstance(record, IntakeRecord) and record.archive_due
        return
    async with sessions() as session:
        ended = await workflow_runs.get_run(session, run.id, tenant_id=world.tenant_id)
        [(start, end)] = (
            await session.execute(sql("SELECT window_start, window_end FROM lead_mailbox_scans"))
        ).all()
    assert ended is not None and ended.status == "succeeded", ended
    window = f"in:anywhere after:{int(start.timestamp()) - 1} before:{int(end.timestamp())}"
    read: list[tuple[str, str, dict[str, str], object]] = [
        ("GET", "profile", {}, None),
        ("GET", f"messages/{mail}", {"format": "raw"}, None),
    ]
    scan: list[tuple[str, str, dict[str, str], object]] = [
        ("GET", "profile", {}, None),
        ("GET", "messages", {"q": window, "includeSpamTrash": "true", "maxResults": "100"}, None),
    ]
    if lost == "held":
        assert await world.store.seen_source(config, mail)
        assert edge.sent == [*scan, *read, *read]
        return
    assert edge.sent == [
        *scan,
        *read,
        *read,
        ("GET", "profile", {}, None),
        ("GET", f"messages/{mail}", {"format": "minimal"}, None),
        ("GET", "profile", {}, None),
        ("POST", f"messages/{mail}/modify", {}, {"removeLabelIds": ["INBOX", "UNREAD"]}),
    ]


@pytest.mark.parametrize(
    ("mode", "case"),
    [
        ("capture", "named"),
        ("active", "named"),
        ("crm_paused", "named"),
        ("active", "no-owner"),
        ("active", "other"),
        ("active", "routine"),
        ("active", "undeliverable"),
        ("active", "interrupted"),
        ("active", "retry-clear"),
        ("active", "retry-name"),
    ],
)
async def test_named_mail_decision_paths(
    sessions: async_sessionmaker[AsyncSession],
    db_nullpool_engine: AsyncEngine,
    edge: Edge,
    capsys: pytest.CaptureFixture[str],
    mode: str,
    case: str,
) -> None:
    import structlog
    from daimon.core.lead_intake import IntakePolicy, NamedHoldReceipt, decision_words
    from daimon.core.lead_intake_execution import DECIDE_TOOL, READ_SOURCE_TOOL
    from daimon.core.lead_intake_notices import due_lead_notices
    from daimon.core.logging_setup import clear_process_state, configure_logging
    from daimon.core.stores import workflow_runs
    from daimon.core.stores.workflow_run_events import step_events
    from daimon.core.workflows import run_views, runs, step_tools
    from daimon.testing.eventually import eventually
    from daimon.testing.hang_limit import hang_limit
    from daimon.testing.sentry_capture import capture_sentry
    from structlog.typing import EventDict

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(
        world,
        owner,
        {
            "kind": "agent",
            "instructions": "Decide this mail.",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
            "skills": ["lead-intake"],
            "untrusted_waiver": "Each mail is decided alone.",
        },
        A,
        "mails",
        "mail",
    )
    config, _ = await world.store.configuration()
    config = config.model_copy(update={"mode": mode, "revision": config.revision + 1})
    await world.store.configure(
        config, {"hubspot_access_token": "synthetic", "gmail_access_token": "synthetic"}
    )
    policy = {
        "owner_user_ids": ["46"],
        "held_user_ids": {}
        if case in {"no-owner", "retry-name"}
        else {
            "legal": ["042" if case == "undeliverable" else "43"],
        },
    }
    await world.store.set_policy(IntakePolicy.model_validate(policy))
    message = "18c2f0a1b2c3d4e5"
    marker = "PRIVATE_MAIL_MARKER_264be"
    mail = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    edge.messages[message] = (
        f"From: {marker} <private-sender@example.test>\nTo: intake@example.test\n"
        f"Subject: {marker}\nMIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=mail\n\n"
        f"--mail\nContent-Type: text/plain\n\n{marker}\n"
        f'--mail\nContent-Type: application/pdf; name="{marker}.pdf"\n'
        f'Content-Disposition: attachment; filename="{marker}.pdf"\n\n'
        "Synthetic attachment\n--mail--\n"
    )
    if case == "other":
        edge.messages[message] = NEWSLETTER
    inputs = {"mails": [{"mail": digest}]}
    draft: dict[str, object] = {
        "classification": "other" if case == "other" else "needs_person",
        "reason": marker,
        "held_kind": "legal",
    }
    if case == "other":
        draft["held_kind"] = None
    receipt: dict[str, object] = {
        "intake_id": None,
        "status": "held",
        "outcome": (
            "Recorded: a person must see this mail. Leave it unread in the inbox"
            " and do not archive it."
        ),
        "review_reason": None,
        "notes": [],
    }

    async def channel_view() -> dict[str, object]:
        visible: dict[str, object] = {}
        for tool in ("lead_intake_list", "lead_intake_health"):
            refused, words = await world.mcp(A_ONLY, tool)
            assert not refused, words
            visible[tool] = json.loads(words)
        return visible

    refusals: list[object] = []
    named_page: run_views.StepDetail | None = None
    before = await channel_view()
    await world.store.record_discovered(config, [message], uuid.uuid4())
    waiting_view = await channel_view()
    waiting_health = await world.store.health()
    if case == "routine":
        refused, text = await world.mcp(
            BOTH,
            "lead_intake_submit",
            draft=draft
            | {
                "message_id": message,
            },
        )
        assert not refused, text
        assert json.loads(text)["status"] == "held"
    else:
        configure_logging("INFO", process="test")

        def observe_refusals(logger: object, method: str, event: EventDict) -> EventDict:
            if event.get("event") == "lead_intake.submit_refused":
                refusals.append(event.get("code"))
            return event

        if case == "undeliverable":
            structlog.configure(
                processors=[observe_refusals, *structlog.get_config()["processors"]]
            )
        try:
            with capture_sentry() as reports:
                async with _running_step(world, flow_id, owner, "decision", inputs) as (
                    run,
                    item,
                    attempt,
                ):
                    call: dict[str, object] = {
                        "mail": digest,
                        "step": str(attempt.id),
                        "draft": draft,
                    }
                    if case == "interrupted":
                        # Durable capture committed before the attempt could record its result.
                        await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
                        assert await world.store.capture_named_hold(config, mail, "legal") is None
                    else:
                        refused, text = await world.mcp(
                            "decision", "lead_intake_read_source", mail=digest, step=str(attempt.id)
                        )
                        assert not refused, text
                        if case != "other":
                            assert json.loads(text)["attachments"] == [
                                {"name": f"{marker}.pdf", "kind": "application/pdf"}
                            ]
                        call["read"] = json.loads(text)["read"]
                    if case in {"retry-clear", "retry-name"}:
                        # Hold the real source lock between selecting the path and writing it.
                        lock_sessions = async_sessionmaker(
                            db_nullpool_engine, expire_on_commit=False
                        )
                        lock_store = IntakeStore(lock_sessions, world.store.fernet, world.tenant_id)
                        async with asyncio.TaskGroup() as group, lock_sessions.begin() as blocker:
                            pid = await blocker.scalar(sql_text("SELECT pg_backend_pid()"))
                            await blocker.execute(
                                sql_text(
                                    "SELECT pg_advisory_xact_lock(hashtextextended(:source, 0))"
                                ),
                                {"source": f"{world.tenant_id}:{digest}"},
                            )
                            pending_call = group.create_task(
                                world.mcp("decision", "lead_intake_decide", **call)
                            )

                            async def waiting_for_source() -> bool:
                                async with lock_sessions() as session:
                                    return bool(
                                        await session.scalar(
                                            sql_text(
                                                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                                                "WHERE :pid = ANY(pg_blocking_pids(pid)))"
                                            ),
                                            {"pid": pid},
                                        )
                                    )

                            async with hang_limit("mail decision waits on the source lock"):
                                assert await eventually(waiting_for_source)
                            await lock_store.set_policy(
                                IntakePolicy.model_validate(
                                    {
                                        "owner_user_ids": ["46"],
                                        "held_user_ids": {}
                                        if case == "retry-clear"
                                        else {"legal": ["42"]},
                                    }
                                )
                            )
                        assert pending_call.result() == (
                            True,
                            "The decision could not be stored just now. "
                            "Call lead_intake_decide again in a moment.",
                        )
                        assert await world.store.existing(mail) is None
                        assert await channel_view() == waiting_view
                        async with sessions() as session:
                            assert (
                                await session.scalar(
                                    sql_text("SELECT count(*) FROM lead_named_holds")
                                )
                                == 0
                            )
                            assert (
                                await session.scalar(
                                    sql_text(
                                        "SELECT disposition FROM lead_mailbox_messages "
                                        "WHERE source_digest = :digest"
                                    ),
                                    {"digest": digest},
                                )
                                == "discovered"
                            )
                            pending_step = await workflow_runs.get_step(session, item.step.id)
                            assert pending_step is not None and pending_step.status == "running"
                            assert (
                                await step_tools.recorded(
                                    session,
                                    run_id=run.id,
                                    key=runs.key_of(item.step),
                                    attempt_id=attempt.id,
                                )
                                is None
                            )
                    refused, text = await world.mcp("decision", "lead_intake_decide", **call)
                    if case == "undeliverable":
                        assert refused and text.endswith(
                            "This mail could not be decided. The next run tries it again; "
                            "if this keeps happening, ask an admin. The step has ended."
                        ), text
                        fetched = len(edge.sent)
                        assert await world.mcp(
                            "decision",
                            "lead_intake_decide",
                            **(call | {"draft": {"classification": "needs_person"}}),
                        ) == (
                            True,
                            "Lead intake refused this call. A workflow's step only reads and "
                            "decides the mail its item names, with the step id its brief gives, "
                            "and only in a live run of the workflow lead intake is bound to, "
                            "run as that workflow's owner while it is on. If your call named "
                            "your own mail and step, stop here and say lead intake refused this run.",
                        )
                        assert len(edge.sent) == fetched
                        assert await world.store.existing(mail) is None
                        async with sessions() as session:
                            args = {"digest": digest}
                            assert (
                                await session.scalar(
                                    sql_text(
                                        "SELECT disposition FROM lead_mailbox_messages "
                                        "WHERE source_digest = :digest"
                                    ),
                                    args,
                                )
                                == "discovered"
                            )
                            for query in (
                                "SELECT count(*) FROM lead_named_holds WHERE source_digest = :digest",
                                "SELECT count(*) FROM lead_intake_failures WHERE source_digest = :digest",
                            ):
                                assert await session.scalar(sql_text(query), args) == 0
                        assert await channel_view() == waiting_view
                        failed_health = await world.store.health()
                        assert (
                            failed_health["failed_submits_last_day"]
                            == waiting_health["failed_submits_last_day"]
                            == 0
                        )
                        assert (
                            failed_health["last_failed_submit"]
                            is waiting_health["last_failed_submit"]
                            is None
                        )
                    else:
                        assert not refused, text
                        if case in {"no-owner", "retry-clear"}:
                            assert json.loads(text)["notes"] == []
                        if case in {"named", "interrupted", "retry-name"}:
                            assert json.loads(text) == receipt
                            replay_refused, replay = await world.mcp(
                                "decision", "lead_intake_decide", **call
                            )
                            assert not replay_refused and json.loads(replay) == receipt
                    async with sessions() as session:
                        ended = await step_tools.recorded(
                            session,
                            run_id=run.id,
                            key=runs.key_of(item.step),
                            attempt_id=attempt.id,
                        )
                        if case in {"undeliverable", "named"}:
                            events = await step_events(
                                session,
                                run.id,
                                step_key=runs.key_of(item.step),
                                types=[step_tools.RECORDED],
                            )
                            expected = ["fail"] if case == "undeliverable" else ["complete"]
                            assert [
                                event.data["result"]
                                for event in events
                                if event.data.get("attempt") == str(attempt.id)
                            ] == expected
                    assert ended is not None
                    if case == "undeliverable":
                        assert (ended.result, ended.kind, ended.reason) == (
                            "fail",
                            "missing_data",
                            "Mail decision failed.",
                        )
                    else:
                        assert (ended.result, ended.output, ended.summary, ended.reason) == (
                            "complete",
                            None,
                            None,
                            None,
                        )
                if case in {"named", "interrupted", "retry-name"}:
                    async with _running_step(world, flow_id, owner, "later", inputs) as (
                        run,
                        item,
                        attempt,
                    ):
                        refused, text = await world.mcp(
                            "later",
                            "lead_intake_decide",
                            mail=digest,
                            step=str(attempt.id),
                            draft={"classification": "other"},
                        )
                        assert not refused and json.loads(text) == receipt
                        async with sessions() as session:
                            later = await step_tools.recorded(
                                session,
                                run_id=run.id,
                                key=runs.key_of(item.step),
                                attempt_id=attempt.id,
                            )
                            named_page = await run_views.step_detail(
                                session,
                                run,
                                runs.key_of(item.step),
                                None,
                                now=dt.datetime.now(dt.UTC),
                            )
                        assert later == ended
                    assert marker not in reports.rendered()
        finally:
            clear_process_state()

    record = await world.store.existing(mail)
    async with sessions() as session:
        holds = (
            await session.execute(sql_text("SELECT kind, recipient_ids FROM lead_named_holds"))
        ).all()
        if case in {"named", "interrupted", "retry-name"}:
            assert holds == ([("legal", ["42"])] if case == "retry-name" else [("legal", ["43"])])
            assert record is None
            ledger = (
                await session.execute(
                    sql_text(
                        "SELECT disposition, intake_id, encrypted_message_id, mailbox_key "
                        "FROM lead_mailbox_messages WHERE source_digest = :digest"
                    ),
                    {"digest": digest},
                )
            ).one()
            assert ledger == ("expired", None, None, "")
            tables = list(
                await session.scalars(
                    sql_text(
                        "SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'"
                    )
                )
            )
            for table in tables:
                assert isinstance(table, str) and table.isidentifier()
                assert not await session.scalar(
                    sql_text(
                        f'SELECT EXISTS (SELECT 1 FROM "{table}" t '
                        "WHERE position(:marker in row_to_json(t)::text) > 0)"
                    ),
                    {"marker": marker},
                ), table
        else:
            assert holds == []
    if case in {"named", "interrupted", "retry-name", "undeliverable"}:
        assert record is None
        captured = capsys.readouterr()
        assert marker not in captured.out + captured.err
    else:
        assert record is not None and record.submission is not None
        assert record.status == "rejected"
        assert record.submission.reason is not None and record.submission.reason.endswith(marker)
        assert record.submission.needs_person is (case != "other")
        if case != "other":
            notices = await due_lead_notices(
                sessions, world.store.fernet, now=dt.datetime.now(dt.UTC)
            )
            assert [(notice.recipient_ids, notice.facts) for notice in notices] == [
                (("46",), ("Lead intake's agent marked it for a person.",)),
            ]
    if case == "undeliverable":
        assert refusals == ["mail_hold_undeliverable"]
        await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
        async with _running_step(world, flow_id, owner, "recovered", inputs) as (_, _, attempt):
            refused, text = await world.mcp(
                "recovered", "lead_intake_read_source", mail=digest, step=str(attempt.id)
            )
            assert not refused, text
            refused, text = await world.mcp(
                "recovered",
                "lead_intake_decide",
                mail=digest,
                step=str(attempt.id),
                draft=draft,
                read=json.loads(text)["read"],
            )
            assert not refused and json.loads(text) == receipt
        async with sessions() as session:
            assert list(
                await session.scalars(sql_text("SELECT recipient_ids FROM lead_named_holds"))
            ) == [["43"]]
        recovered_health = await world.store.health()
        assert recovered_health["failed_submits_last_day"] == 0
        assert recovered_health["last_failed_submit"] is None
        assert await channel_view() == before
    assert [request for request in edge.sent if request[0] == "POST"] == []
    if case in {"named", "interrupted", "retry-name"}:
        assert await world.store.seen_source(config, message)
        assert await channel_view() == before
        stored_decision = await world.store.decided(digest)
        assert isinstance(stored_decision, NamedHoldReceipt)
        assert decision_words(stored_decision) == "A person must see this mail."
        if mode == "active" and case == "named":
            assert named_page is not None
            ordinary = "18c2f0a1b2c3d4e6"
            edge.messages[ordinary] = edge.messages[message]
            await world.store.record_discovered(config, [ordinary], uuid.uuid4())
            ordinary_digest = world.store.source_digest(config, ordinary)
            async with _running_step(
                world, flow_id, owner, "ordinary", {"mails": [{"mail": ordinary_digest}]}
            ) as (plain_run, plain_item, plain_attempt):
                call = {"mail": ordinary_digest, "step": str(plain_attempt.id)}
                refused, text = await world.mcp("ordinary", "lead_intake_read_source", **call)
                assert not refused, text
                refused, text = await world.mcp(
                    "ordinary",
                    "lead_intake_decide",
                    **call,
                    read=json.loads(text)["read"],
                    draft={"classification": "needs_person"},
                )
                assert not refused and json.loads(text)["status"] == "held"
                async with sessions() as session:
                    ordinary_page = await run_views.step_detail(
                        session,
                        plain_run,
                        runs.key_of(plain_item.step),
                        None,
                        now=dt.datetime.now(dt.UTC),
                    )
            assert ordinary_page is not None
            exclude_times = {"activity": {"__all__": {"at"}}}
            assert named_page.model_dump(exclude=exclude_times) == (
                ordinary_page.model_dump(exclude=exclude_times)
            )
            assert named_page.input == {}
            assert named_page.summary is None

    if mode == "active" and case == "named":
        expired = "18c2f0a1b2c3d4e7"
        await world.store.record_discovered(config, [expired], uuid.uuid4())
        async with sessions.begin() as session:
            await session.execute(
                sql_text(
                    "UPDATE lead_mailbox_messages SET expires_at = :at WHERE source_digest = :digest"
                ),
                {
                    "at": dt.datetime(1970, 1, 1, tzinfo=dt.UTC),
                    "digest": world.store.source_digest(config, expired),
                },
            )
        edge.sent.clear()
        for message_id in (message, expired):
            assert await world.mcp(
                BOTH,
                "lead_intake_submit",
                draft={"message_id": message_id, "classification": "needs_person"},
            ) == (
                True,
                "This mail has already been handled or has expired. Do not submit it again.",
            )
            assert edge.sent == []


async def test_a_failed_private_capture_refuses_a_decision_already_waiting(
    sessions: async_sessionmaker[AsyncSession],
    db_nullpool_engine: AsyncEngine,
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.stores.workflow_run_events import step_events
    from daimon.core.workflows import runs, step_tools
    from daimon.testing.hang_limit import hang_limit

    from packages.core.tests.conftest import wait_for_pg_blocker

    expected_end = (
        "This mail could not be decided. The next run tries it again; "
        "if this keeps happening, ask an admin."
    )
    expected_refusal = (
        "Lead intake refused this call. A workflow's step only reads and "
        "decides the mail its item names, with the step id its brief gives, "
        "and only in a live run of the workflow lead intake is bound to, "
        "run as that workflow's owner while it is on. If your call named "
        "your own mail and step, stop here and say lead intake refused this run."
    )
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("042",)}))
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    mail = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    parked, release = asyncio.Event(), asyncio.Event()
    pid: int | None = None
    held_people = IntakeStore._held_people  # pyright: ignore[reportPrivateUsage]

    async def park_capture(
        store: IntakeStore, session: AsyncSession, config: IntakeConfig, kind: str
    ) -> tuple[str, ...]:
        nonlocal pid
        if not parked.is_set():
            pid = await session.scalar(sql_text("SELECT pg_backend_pid()"))
            parked.set()
            await release.wait()
        return await held_people(store, session, config, kind)

    monkeypatch.setattr(IntakeStore, "_held_people", park_capture)
    async with _running_step(world, flow_id, owner, "decision", {"mails": [{"mail": digest}]}) as (
        run,
        item,
        attempt,
    ):
        call = {"mail": digest, "step": str(attempt.id)}
        read_error, read_text = await world.mcp("decision", "lead_intake_read_source", **call)
        assert not read_error, read_text
        call["read"] = json.loads(read_text)["read"]
        async with asyncio.TaskGroup() as group:
            first = group.create_task(
                world.mcp(
                    "decision",
                    "lead_intake_decide",
                    **call,
                    draft={"classification": "needs_person", "held_kind": "legal"},
                )
            )
            try:
                async with hang_limit("private capture holds the attempt"):
                    await parked.wait()
                assert pid is not None
                second = group.create_task(
                    world.mcp(
                        "decision",
                        "lead_intake_decide",
                        **call,
                        draft={"classification": "needs_person"},
                    )
                )
                await wait_for_pg_blocker(
                    async_sessionmaker(db_nullpool_engine),
                    blocker=pid,
                    work=second,
                    boundary="the second decision waits for the attempt",
                )
            finally:
                release.set()
        assert await world.store.existing(mail) is None
        first_refused, first_reply = first.result()
        assert first_refused and first_reply.endswith(f"{expected_end} The step has ended.")
        assert second.result() == (True, expected_refusal)
        async with sessions() as session:
            assert (
                await session.scalar(
                    sql_text(
                        "SELECT disposition FROM lead_mailbox_messages WHERE source_digest = :digest"
                    ),
                    {"digest": digest},
                )
                == "discovered"
            )
            assert (
                await session.scalar(
                    sql_text("SELECT count(*) FROM lead_named_holds WHERE source_digest = :digest"),
                    {"digest": digest},
                )
                == 0
            )
            events = await step_events(
                session,
                run.id,
                step_key=runs.key_of(item.step),
                types=[step_tools.RECORDED],
            )
        assert [
            (event.data["result"], event.data["reason"])
            for event in events
            if event.data.get("attempt") == str(attempt.id)
        ] == [("fail", "Mail decision failed.")]


@pytest.mark.parametrize("entry", ["step", "attended"])
async def test_mail_settled_while_gmail_answers_is_not_sent_to_either_reader(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    entry: str,
) -> None:
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
    message = "18c2f0a1b2c3d4e5"
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    edge.messages[message] = (
        "From: Sender <private-sender@example.test>\nTo: intake@example.test\n"
        "Subject: Private subject marker\n\nPrivate body marker"
    )
    await world.store.record_discovered(config, [message], uuid.uuid4())

    async def settle(path: str) -> None:
        if path == f"messages/{message}":
            assert await world.store.capture_named_hold(config, source, "legal") is None

    edge.before = settle
    if entry == "attended":
        refused, reply = await world.mcp(BOTH, "lead_intake_read_source", message_id=message)
        assert refused, reply
        for marker in (
            "Private subject marker",
            "private-sender@example.test",
            "Private body marker",
        ):
            assert marker not in reply
    else:
        digest = world.store.source_digest(config, message)
        async with _running_step(world, flow_id, owner, "read", {"mails": [{"mail": digest}]}) as (
            run,
            item,
            attempt,
        ):
            step_reply = await world.mcp(
                "read",
                "lead_intake_read_source",
                mail=digest,
                step=str(attempt.id),
            )
            async with sessions() as session:
                ended = await step_tools.recorded(
                    session,
                    run_id=run.id,
                    key=runs.key_of(item.step),
                    attempt_id=attempt.id,
                )
            assert ended is not None and ended.result == "fail"
            assert step_reply[0] is True
            assert await world.store.named_receipt(world.store.digest_of(source)) is not None
            assert step_reply == (
                True,
                "This mail can no longer be decided here. The step has ended.",
            )
    assert await world.store.named_receipt(world.store.digest_of(source)) is not None


async def test_step_decision_checks_read_permission_again_after_its_read(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    async with _running_step(world, flow_id, owner, "decision", {"mails": [{"mail": digest}]}) as (
        run,
        item,
        attempt,
    ):
        call = {"mail": digest, "step": str(attempt.id)}
        refused, reply = await world.mcp("decision", "lead_intake_read_source", **call)
        assert not refused, reply
        fetched = len(edge.sent)
        monkeypatch.setitem(
            CHANNELS,
            A,
            {
                **CHANNELS[A],
                "permission_overwrites": [
                    *CHANNELS[A]["permission_overwrites"],
                    _deny(BOTH, HISTORY),
                ],
            },
        )
        refused, reply = await world.mcp(
            "decision",
            "lead_intake_decide",
            **call,
            read=json.loads(reply)["read"],
            draft={"classification": "needs_person"},
        )
        assert len(edge.sent) == fetched
        assert await world.store.existing(source) is None
        async with sessions() as session:
            ended = await step_tools.recorded(
                session,
                run_id=run.id,
                key=runs.key_of(item.step),
                attempt_id=attempt.id,
            )
        assert ended is not None and ended.result == "fail"
        assert refused and reply.endswith(
            "This step may not act on lead mail now. Ask an admin to check lead intake access. "
            "The step has ended."
        ), reply


async def test_lead_intake_decide_held_kind_invalid_leaves_the_step_open(
    sessions: async_sessionmaker[AsyncSession], edge: Edge
) -> None:
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.stores import workflow_runs
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))

    @contextlib.asynccontextmanager
    async def mail_step(
        name: str, message: str
    ) -> AsyncIterator[tuple[Any, Any, Any, dict[str, str], LeadSource]]:
        edge.messages[message] = NEWSLETTER
        await world.store.record_discovered(config, [message], uuid.uuid4())
        digest = world.store.source_digest(config, message)
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message
        )
        async with _running_step(world, flow_id, owner, name, {"mails": [{"mail": digest}]}) as (
            run,
            item,
            attempt,
        ):
            call = {"mail": digest, "step": str(attempt.id)}
            refused, text = await world.mcp(name, "lead_intake_read_source", **call)
            assert not refused, text
            call["read"] = json.loads(text)["read"]
            yield run, item, attempt, call, source

    async with mail_step("invalid-kind", "18c2f0a1b2c3d4e5") as (run, item, attempt, call, source):
        before = await world.store.health()
        for value, classification in (
            ("LEGAL", "needs_person"),
            (" legal ", "needs_person"),
            ("tax", "needs_person"),
            (7, "needs_person"),
            ("legal", "other"),
        ):
            assert await world.mcp(
                "invalid-kind",
                "lead_intake_decide",
                **call,
                draft={"classification": classification, "held_kind": value},
            ) == (
                True,
                "Use `held_kind` exactly as the tool lists it and only with "
                "classification needs_person, or leave it out, then decide again.",
            )
            assert await world.store.existing(source) is None
            assert await world.store.health() == before
            async with sessions() as session:
                assert await session.scalar(sql_text("SELECT count(*) FROM lead_named_holds")) == 0
                pending = await workflow_runs.get_step(session, item.step.id)
                assert pending is not None and pending.status == "running"
                assert (
                    await step_tools.recorded(
                        session, run_id=run.id, key=runs.key_of(item.step), attempt_id=attempt.id
                    )
                    is None
                )

        refused, text = await world.mcp(
            "invalid-kind",
            "lead_intake_decide",
            **call,
            draft={"classification": "needs_person", "held_kind": "legal"},
        )
        assert not refused, text
        assert json.loads(text)["status"] == "held"
        assert await world.store.existing(source) is None
        async with sessions() as session:
            assert list(
                await session.scalars(sql_text("SELECT recipient_ids FROM lead_named_holds"))
            ) == [["43"]]

    for name, message, draft in (
        ("omitted-kind", "18c2f0a1b2c3d4e6", {"classification": "needs_person"}),
        ("null-kind", "18c2f0a1b2c3d4e7", {"classification": "needs_person", "held_kind": None}),
    ):
        async with mail_step(name, message) as (_, _, _, call, source):
            refused, text = await world.mcp(name, "lead_intake_decide", **call, draft=draft)
            assert not refused, text
            assert json.loads(text)["status"] == "held"
            record = await world.store.existing(source)
            assert record is not None and record.submission is not None
            assert (record.status, record.submission.needs_person) == ("rejected", True)
            assert await world.store.named_receipt(world.store.digest_of(source)) is None
        async with sessions() as session:
            assert list(
                await session.scalars(sql_text("SELECT recipient_ids FROM lead_named_holds"))
            ) == [["43"]]


async def test_unreadable_settled_mail_has_one_workflow_refusal(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core.lead_intake import IntakePolicy, LeadClassification
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, None, "mails", "mail")
    config, _ = await world.store.configuration()
    await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
    ordinary, expired, named = "ordinary-hold", "expired-mail", "named-hold"
    await world.store.record_discovered(config, [ordinary, expired, named], uuid.uuid4())
    await world.store.accept(
        config,
        LeadSubmission(
            source=LeadSource(
                kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=ordinary
            ),
            evidence=LeadEvidence(original_text="Ordinary review."),
            classification=LeadClassification.OTHER,
            opportunity_description="Review",
            thread_title="Review",
            thread_content="Review",
            needs_person=True,
        ),
        BOTH,
    )
    async with sessions.begin() as session:
        await session.execute(
            sql_text(
                "UPDATE lead_mailbox_messages SET expires_at = :at WHERE source_digest = :digest"
            ),
            {
                "at": dt.datetime(1970, 1, 1, tzinfo=dt.UTC),
                "digest": world.store.source_digest(config, expired),
            },
        )
    await world.store.capture_named_hold(
        config,
        LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=named),
        "legal",
    )

    monkeypatch.setitem(
        CHANNELS,
        A,
        {
            **CHANNELS[A],
            "permission_overwrites": [*CHANNELS[A]["permission_overwrites"], _deny(BOTH, HISTORY)],
        },
    )
    for message in (ordinary, expired, named):
        digest = world.store.source_digest(config, message)
        async with _running_step(world, flow_id, owner, message, {"mails": [{"mail": digest}]}) as (
            run,
            item,
            attempt,
        ):
            assert await world.mcp(
                message,
                "lead_intake_decide",
                step=str(attempt.id),
                mail=digest,
                draft={"classification": "needs_person"},
            ) == (True, "This mail can no longer be decided here. The step has ended."), message
            async with sessions() as session:
                ended = await step_tools.recorded(
                    session, run_id=run.id, key=runs.key_of(item.step), attempt_id=attempt.id
                )
            assert ended is not None
            assert (ended.result, ended.kind, ended.reason) == (
                "fail",
                "missing_data",
                "Mail decision failed.",
            )


@pytest.mark.parametrize(
    ("arrival", "reader", "place", "readable"),
    [
        ("before", A_ONLY, "channel", False),
        ("before", BOTH, "channel", True),
        ("before", OUTSIDE_PRIVATE, "thread", False),
        ("captured", A_ONLY, "channel", False),
        ("captured", BOTH, "channel", True),
        ("captured", OUTSIDE_PRIVATE, "thread", False),
        ("accepted", A_ONLY, "channel", False),
        ("accepted", BOTH, "channel", True),
        ("accepted", OUTSIDE_PRIVATE, "thread", False),
        ("accepted", A_ONLY, "thread", True),
        ("accepted", OUTSIDE_PRIVATE, "starter", False),
        ("accepted", A_ONLY, "starter", True),
        ("accepted", OUTSIDE_PRIVATE, "uncertain", False),
        ("accepted", OUTSIDE_PRIVATE, "follow_up", False),
        ("accepted", A_ONLY, "follow_up", True),
    ],
)
async def test_a_step_gets_another_decision_only_when_it_may_read_that_record(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
    arrival: str,
    reader: str,
    place: str,
    readable: bool,
) -> None:
    from daimon.core.lead_intake import CapturedRoute, IntakePolicy, LeadClassification
    from daimon.core.workflows import runs, step_tools

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[reader]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    if arrival == "captured":
        await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    stored: list[IntakeRecord] = []
    earlier = world.records["private"]

    async def store_other() -> None:
        """Another decision sends the mail to channel B, which A_ONLY may not see, or to
        channel A, where only effects tell of the private thread OUTSIDE_PRIVATE is not in:
        its own ("thread"), one whose creation only its starter's id names ("starter") or
        nothing does ("uncertain"), or its earlier lead's ("follow_up")."""
        if stored:
            return
        stored.append(
            await world.store.accept(
                config,
                LeadSubmission(
                    source=source,
                    evidence=LeadEvidence(original_text="Another team's enquiry."),
                    classification=LeadClassification.PROJECT,
                    opportunity_description="Training",
                    thread_title="Training",
                    thread_content="Training",
                    follow_up_of=earlier if place == "follow_up" else None,
                ),
                BOTH,
                route=CapturedRoute(name="training") if place == "channel" else None,
                channel_id=B if place == "channel" else A,
            )
        )
        if place == "channel":
            return
        posted = earlier if place == "follow_up" else stored[0].id
        if place == "starter":
            await world.store.intent(posted, "starter", "starter-key")
            await world.store.finish(posted, "starter", PRIVATE)
        await world.store.intent(posted, "thread", "thread-key")
        if place in ("thread", "follow_up"):
            await world.store.finish(posted, "thread", PRIVATE)

    async with _running_step(world, flow_id, owner, "decision", {"mails": [{"mail": digest}]}) as (
        run,
        item,
        attempt,
    ):
        call = {"mail": digest, "step": str(attempt.id)}
        refused, text = await world.mcp("decision", "lead_intake_read_source", **call)
        assert not refused, text
        call["read"] = json.loads(text)["read"]
        if arrival == "before":
            existing = IntakeStore.existing

            async def settled_first(store: IntakeStore, mail: LeadSource) -> IntakeRecord | None:
                await store_other()
                return await existing(store, mail)

            monkeypatch.setattr(IntakeStore, "existing", settled_first)
        else:

            async def settle(path: str) -> None:
                if path == f"messages/{message}":
                    await store_other()

            edge.before = settle
        reply = await world.mcp(
            "decision",
            "lead_intake_decide",
            **call,
            draft={"classification": "needs_person", "held_kind": "legal"},
        )
        async with sessions() as session:
            ended = await step_tools.recorded(
                session, run_id=run.id, key=runs.key_of(item.step), attempt_id=attempt.id
            )
            assert await session.scalar(sql_text("SELECT count(*) FROM lead_named_holds")) == 0
    [record] = stored
    assert ended is not None
    if readable:
        assert reply[0] is False
        assert json.loads(reply[1])["intake_id"] == str(record.id)
        assert json.loads(reply[1])["status"] == "pending"
        assert ended.result == "complete"
    else:
        assert reply == (True, "This mail can no longer be decided here. The step has ended.")
        assert (ended.result, ended.kind, ended.reason) == (
            "fail",
            "missing_data",
            "Mail decision failed.",
        )


@pytest.mark.parametrize(
    ("code", "held_kind", "reply"),
    [
        (
            "policy_changed",
            "legal",
            "The decision could not be stored just now. Call lead_intake_decide again in a moment.",
        ),
        (
            "held_kind_invalid",
            "tax",
            "Use `held_kind` exactly as the tool lists it and only with classification"
            " needs_person, or leave it out, then decide again.",
        ),
        (
            "mail_hold_undeliverable",
            "legal",
            "This mail could not be decided. The next run tries it again; if this keeps"
            " happening, ask an admin. The step has ended.",
        ),
    ],
)
async def test_a_marked_step_reads_each_hold_refusal_and_its_log_keeps_the_code(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    capsys: pytest.CaptureFixture[str],
    code: str,
    held_kind: str,
    reply: str,
) -> None:
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.logging_setup import clear_process_state, configure_logging

    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, credentials = await world.store.configuration()
    # A person's id with a leading zero is none a hold can be delivered to.
    person = "043" if code == "mail_hold_undeliverable" else "43"
    await world.store.set_policy(IntakePolicy(held_user_ids={"legal": (person,)}))
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    digest = world.store.source_digest(config, message)

    async def replace_configuration(path: str) -> None:
        if path == f"messages/{message}":
            await world.store.configure(
                config.model_copy(
                    update={"gmail_mailbox": "new@example.test", "revision": config.revision + 1}
                ),
                credentials,
            )

    configure_logging("INFO", process="test")
    try:
        async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": digest}]}) as (
            _,
            _,
            attempt,
        ):
            claims = jwt.decode(world.tokens["step"], SECRET, algorithms=["HS256"])
            world.tokens["step"] = jwt.encode(
                {**claims, CONTENT_FREE_CLAIM: True}, SECRET, algorithm="HS256"
            )
            call = {"mail": digest, "step": str(attempt.id)}
            refused, text = await world.mcp("step", "lead_intake_read_source", **call)
            assert not refused, text
            call["read"] = json.loads(text)["read"]
            if code == "policy_changed":
                edge.before = replace_configuration
            capsys.readouterr()
            assert await world.mcp(
                "step",
                "lead_intake_decide",
                **call,
                draft={"classification": "needs_person", "held_kind": held_kind},
            ) == (True, reply)
    finally:
        clear_process_state()
    output = capsys.readouterr()
    lines = [
        json.loads(line) for line in (output.out + output.err).splitlines() if line.startswith("{")
    ]
    assert [
        line["code"] for line in lines if line.get("event") == "lead_intake.submit_refused"
    ] == [code]


@pytest.mark.parametrize("changed", ["workflow", "unbound", "channel"])
async def test_a_step_decides_only_under_the_configuration_that_admitted_it(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
    changed: str,
) -> None:
    world = await _world(sessions, reconfigure=False)
    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, credentials = await world.store.configuration()
    message = "18c2f0a1b2c3d4e5"
    edge.messages[message] = NEWSLETTER
    await world.store.record_discovered(config, [message], uuid.uuid4())
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    replacement = config.model_copy(
        update={
            "revision": config.revision + 1,
            **{
                "workflow": {"workflow_id": uuid.uuid4()},
                "unbound": {"workflow_id": None},
                "channel": {"channel_id": B},
            }[changed],
        }
    )
    discovered = IntakeStore.discovered_message

    async def replace_after_admission(
        store: IntakeStore, current: IntakeConfig, mail: str
    ) -> str | None:
        await world.store.configure(replacement, credentials)
        return await discovered(store, current, mail)

    async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": digest}]}) as (
        _,
        _,
        attempt,
    ):
        call = {"mail": digest, "step": str(attempt.id)}
        refused, text = await world.mcp("step", "lead_intake_read_source", **call)
        assert not refused, text
        call["read"] = json.loads(text)["read"]
        with monkeypatch.context() as patch, structlog.testing.capture_logs() as logs:
            patch.setattr(IntakeStore, "discovered_message", replace_after_admission)
            assert await world.mcp("step", "lead_intake_decide", **call, draft=NOT_A_LEAD) == (
                True,
                "The decision could not be stored just now. Call lead_intake_decide again in"
                " a moment.",
            )
        assert await world.store.existing(source) is None
        assert await world.store.waiting(replacement, [digest]) == {digest}
        assert [
            entry["code"] for entry in logs if entry["event"] == "lead_intake.submit_refused"
        ] == ["policy_changed"]
        refused, text = await world.mcp("step", "lead_intake_decide", **call, draft=NOT_A_LEAD)
    record = await world.store.existing(source)
    if changed != "channel":
        assert (refused, text) == (True, refusal_words("workflow_not_authorized"))
        assert record is None
    else:
        assert not refused, text
        assert record is not None and record.destination is not None
        assert record.destination.channel_id == B


@contextlib.asynccontextmanager
async def _step_about_to_decide(
    world: World, *, held: bool
) -> AsyncIterator[tuple[Any, Any, Any, dict[str, object], LeadSource]]:
    """A running deciding step that read its mail, its decide call and the mail."""
    from daimon.core.lead_intake import IntakePolicy
    from daimon.core.stores import workflow_runs

    owner = world.accounts[BOTH]
    flow_id = await _bind_flow(world, owner, DECIDES, A, "mails", "mail")
    config, _ = await world.store.configuration()
    if held:
        await world.store.set_policy(IntakePolicy(held_user_ids={"legal": ("43",)}))
    message = "18c2f0a1b2c3d4e5"
    await world.store.record_discovered(config, [message], uuid.uuid4())
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=message)
    digest = world.store.source_digest(config, message)
    async with _running_step(world, flow_id, owner, "step", {"mails": [{"mail": digest}]}) as (
        run,
        claimed,
        attempt,
    ):
        async with world.sessions.begin() as session:
            await workflow_runs.set_attempt_session(
                session, attempt_id=attempt.id, session_id="ses_1", now=dt.datetime.now(dt.UTC)
            )
        call: dict[str, object] = {"mail": digest, "step": str(attempt.id)}
        refused, text = await world.mcp("step", "lead_intake_read_source", **call)
        assert not refused, text
        call["read"] = json.loads(text)["read"]
        call["draft"] = (
            {"classification": "needs_person", "held_kind": "legal"} if held else NOT_A_LEAD
        )
        yield run, claimed, attempt, call, source


async def _stored_for(world: World, source: LeadSource) -> tuple[int, int, str]:
    """How many records and private holds there are for the mail, and its ledger row."""
    digest = {"digest": world.store.digest_of(source)}
    counts: list[int] = []
    async with world.sessions() as session:
        for table in ("lead_intakes", "lead_named_holds"):
            query = f"SELECT count(*) FROM {table} WHERE source_digest = :digest"
            counts.append(int(await session.scalar(sql_text(query), digest) or 0))
        query = "SELECT disposition FROM lead_mailbox_messages WHERE source_digest = :digest"
        disposition = str(await session.scalar(sql_text(query), digest))
    return counts[0], counts[1], disposition


@pytest.mark.parametrize("held", [False, True], ids=["record", "named_hold"])
@pytest.mark.parametrize("refused_by", ["claim", "completion"])
async def test_a_decision_its_step_cannot_end_with_is_not_stored(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
    refused_by: str,
    held: bool,
) -> None:
    """The step stopped running after the call was admitted, or already has a result."""
    from daimon.core.workflows import runs, step_tools
    from daimon.testing.workflows import make_settings

    edge.messages["18c2f0a1b2c3d4e5"] = NEWSLETTER
    world = await _world(sessions, reconfigure=False)
    async with _step_about_to_decide(world, held=held) as (run, claimed, attempt, call, source):
        stops = 0

        async def stop_first() -> None:
            nonlocal stops
            stops += 1
            now = dt.datetime.now(dt.UTC)
            if refused_by == "claim":
                assert claimed.step.lease_expires_at is not None
                expired = claimed.step.lease_expires_at + dt.timedelta(seconds=1)
                await runs.reclaim(sessions, make_settings(), step_id=claimed.step.id, now=expired)
                return
            async with sessions.begin() as session:
                grant = await step_tools.grant(
                    session,
                    attempt_id=attempt.id,
                    account_id=world.accounts[BOTH],
                    tenant_id=world.tenant_id,
                    lock=True,
                )
                await step_tools.complete(
                    session, grant, output=None, summary="", route=None, reason=None, now=now
                )

        name = "capture_named_hold" if held else "accept"
        store_it = getattr(IntakeStore, name)

        async def stopped(store: IntakeStore, *args: Any, **kwargs: Any) -> Any:
            await stop_first()
            return await store_it(store, *args, **kwargs)

        monkeypatch.setattr(IntakeStore, name, stopped)
        reply = await world.mcp("step", "lead_intake_decide", **call)
        assert stops == 1
        assert await _stored_for(world, source) == (0, 0, "discovered")
        assert reply == (
            True,
            refusal_words("workflow_not_authorized")
            if refused_by == "claim"
            else "This step already has a result. Stop here.",
        )


@pytest.mark.parametrize("held", [False, True], ids=["record", "named_hold"])
async def test_a_worker_lost_right_after_its_decision_is_stored_leaves_a_finished_step(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
    held: bool,
) -> None:
    """The decision and the step's end commit together, so no attempt decides the mail again."""
    from daimon.core.stores import workflow_runs
    from daimon.core.workflows import runs
    from daimon.core.workflows.agent_step import AgentStepExecutor
    from daimon.testing.workflows import make_settings

    edge.messages["18c2f0a1b2c3d4e5"] = NEWSLETTER
    world = await _world(sessions, reconfigure=False)
    settings = make_settings()
    async with _step_about_to_decide(world, held=held) as (_, claimed, _, call, source):
        decide = IntakeService.decide_in_step

        async def lost(service: IntakeService, *args: Any) -> None:
            await decide(service, *args)
            raise RuntimeError("the worker is lost")

        monkeypatch.setattr(IntakeService, "decide_in_step", lost)
        refused, _ = await world.mcp("step", "lead_intake_decide", **call)
        assert refused
        assert await _stored_for(world, source) == (
            (0, 1, "expired") if held else (1, 0, "rejected")
        )
        assert claimed.step.lease_expires_at is not None
        expired = claimed.step.lease_expires_at + dt.timedelta(seconds=1)
        await runs.reclaim(sessions, settings, step_id=claimed.step.id, now=expired)
        again = await runs.claim(
            sessions,
            step_id=claimed.step.id,
            owner="w2",
            lease=dt.timedelta(minutes=5),
            now=expired,
        )
        assert again is not None
        # Its turn is never asked: the step's end is already recorded.
        executor = AgentStepExecutor(sessions, settings, cast("Any", None), clock=lambda: expired)
        await runs.execute(sessions, settings, {"agent": executor}, again, clock=lambda: expired)
        async with sessions() as session:
            step = await workflow_runs.get_step(session, claimed.step.id)
            attempts = await workflow_runs.list_attempts(session, claimed.step.id)
        assert step is not None
        assert step.status == "succeeded"
        assert [a.status for a in attempts] == ["succeeded"]


@pytest.mark.parametrize("held", [False, True], ids=["record", "named_hold"])
@pytest.mark.parametrize("stored_by", ["this_call", "another_call"])
async def test_a_step_ends_once_with_its_decisions_words_whichever_call_stored_it(
    sessions: async_sessionmaker[AsyncSession],
    edge: Edge,
    monkeypatch: pytest.MonkeyPatch,
    stored_by: str,
    held: bool,
) -> None:
    from daimon.adapters.mcp.tools import lead_intake as lead_tool
    from daimon.core.lead_intake import HeldKind, LeadClassification
    from daimon.core.workflows import runs, step_tools

    edge.messages["18c2f0a1b2c3d4e5"] = NEWSLETTER
    world = await _world(sessions, reconfigure=False)
    words = "A person must see this mail." if held else "Not a lead."
    summaries: list[str] = []
    late_ends: list[object] = []
    complete, end_step = step_tools.complete, lead_tool._end_step  # pyright: ignore[reportPrivateUsage]

    async def completes(*args: Any, summary: str, **kwargs: Any) -> str:
        summaries.append(summary)
        return await complete(*args, summary=summary, **kwargs)

    async def ends(*args: Any, **kwargs: Any) -> None:
        late_ends.append(kwargs.get("decided"))
        await end_step(*args, **kwargs)

    monkeypatch.setattr(step_tools, "complete", completes)
    monkeypatch.setattr(lead_tool, "_end_step", ends)
    async with _step_about_to_decide(world, held=held) as (run, claimed, attempt, call, source):
        if stored_by == "another_call":
            config, _ = await world.store.configuration()
            if held:
                await world.store.capture_named_hold(config, source, HeldKind.LEGAL)
            else:
                await world.store.accept(
                    config,
                    LeadSubmission(
                        source=source,
                        evidence=LeadEvidence(original_text="A newsletter."),
                        classification=LeadClassification.OTHER,
                        opportunity_description="A newsletter",
                        thread_title="A newsletter",
                        thread_content="A newsletter",
                    ),
                    BOTH,
                )
        refused, text = await world.mcp("step", "lead_intake_decide", **call)
        assert not refused, text
        assert json.loads(text)["status"] == ("held" if held else "rejected")
        assert summaries == [words]
        assert late_ends == ([] if stored_by == "this_call" else [words])
        async with sessions() as session:
            done = await step_tools.recorded(
                session, run_id=run.id, key=runs.key_of(claimed.step), attempt_id=attempt.id
            )
        assert done is not None and done.result == "complete"
        assert await _stored_for(world, source) == (
            (0, 1, "expired") if held else (1, 0, "rejected")
        )
