"""An approved write to a server Daimon signs for, in the turn each app's press really wakes.

The person's message, the press and the woken turn go through each app's own code: its turn
makes the running-turn record, its tail (or the web chat's card route) wakes the next one,
and that turn's own hook runs the approved call through the relay. Only the model is
scripted. `test_signed_servers_parity.py` covers every place and every refusal with records
of the same shapes, which this file holds it to.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import httpx
import pytest
from daimon.core import mcp_tool_call
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpSettings
from daimon.core.continuity.continuation import RecentMessages
from daimon.core.host_calls import press_host_call
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import RelayBinding
from daimon.core.stores import tenant_ledger
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.host_call_cards import list_cards
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.turn_origins import bind_origin_session, get_session_origin
from daimon.core.stores.web_notices import WebControlNotice
from daimon.core.turn.mutation_gate import initial_send_prefix
from daimon.core.turn.prepare import PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn_origin import ExecutionFlags, current_origin_id, execution_origin
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Mount

from packages.adapters.mcp.tests.test_identity_relay import SECRET, _Person, _token
from packages.adapters.mcp.tests.test_identity_relay_access import _switch
from packages.adapters.mcp.tests.test_identity_relay_room import TEAM, _facts
from packages.adapters.mcp.tests.test_signed_servers_parity import (
    LISTED,
    PLACES,
    PUBLIC,
    At,
    Case,
    Provider,
    SignedServer,
    _provider_token,
)

from .conftest import AGENT_ID, ENV_ID, build_turn_router
from .drivers.discord_driver import DiscordDriver
from .drivers.slack_driver import SlackDriver
from .drivers.teams_driver import TeamsDriver, unsuperseded_continuations
from .drivers.web import WebDriver

pytestmark = pytest.mark.usefixtures("plain_cards")

_AGENT = "test-agent"
_TEAM_ROLE = "8001"
_TEAMS_ROOM = "19:signed@thread.tacv2"


@dataclass(frozen=True)
class _App:
    platform: str
    workspace: str
    user: str
    thread: str
    room: str
    seam: str


_APPS = {
    "discord thread": _App(
        "discord", "900004001", "555000444", "310000", "309999", "discord.bot"
    ),
    "slack thread": _App(
        "slack", "T_SIGNED", "U_SIGNED", "9300000010.000001", "C_SIGNED", "slack.app"
    ),
    "teams thread": _App(
        "teams", str(uuid.UUID(int=900004001)), str(uuid.UUID(int=555000444)),
        f"{_TEAMS_ROOM};messageid=1700000000000", _TEAMS_ROOM, "teams.app",
    ),
    "teams private chat": _App(
        "teams", str(uuid.UUID(int=900004001)), str(uuid.UUID(int=555000444)),
        "a:signed", "a:signed", "teams.app",
    ),
    "web chat": _App("web", "web-signed", str(uuid.UUID(int=77)), "", "", "web.turns"),
}  # fmt: skip


@dataclass
class _Turns:
    """The scripted model, in place of each app's `run_prepared_turn`: the person's turn asks
    for the write and Claude's credential of the same turn makes it; the woken turn runs its
    hook."""

    case: Case
    claude: Case
    origins: list[TurnOriginRow] = field(default_factory=list[TurnOriginRow])
    #: The web chat shows the card and takes the press itself.
    notice: Callable[[WebControlNotice], Awaitable[None]] | None = None
    told: str = ""
    failed: list[Exception] = field(default_factory=list[Exception])

    async def run(self, deps: object, prepared: PreparedTurn, **turn: Any) -> RunOutcome:
        try:
            return await self._run(prepared, **turn)
        except Exception as error:  # An app answers a failed turn in its own words.
            self.failed.append(error)
            raise

    async def _run(self, prepared: PreparedTurn, **turn: Any) -> RunOutcome:
        origin_id, admission = current_origin_id.get(), prepared.admission
        assert origin_id is not None and admission.grant is not None
        case, grant = self.case, str(origin_id)
        async with case.sessions.begin() as db:
            await bind_origin_session(
                db, origin_id=origin_id, chat_session_id=grant,
                human_invocation=admission.grant.human_invocation,
            )  # fmt: skip
            origin = await get_session_origin(
                db, tenant_id=case.person.tenant_id, account_id=case.person.account_id,
                platform=None, chat_session_id=grant,
                now=dt.datetime.now(dt.UTC),
            )  # fmt: skip
        assert origin is not None
        self.origins.append(origin)
        if (hook := initial_send_prefix.get()) is not None:
            flags = ExecutionFlags(hold=admission.hold, seal_ids=admission.origin_seal_ids)
            with execution_origin(origin_id, flags):
                self.told = await hook()
        else:
            assert prepared.mapping_id is not None
            binding = RelayBinding(_AGENT, prepared.mapping_id, grant=grant)
            self.claude.credential = await _token(case.sessions, case.person, binding)
            assert await self.claude.ask("write"), self.claude.logs
            case.credential = await _provider_token(
                case.sessions, case.person, case.provider, grant=grant
            )
            assert not await case.ask("write"), "it waits for the person's press"
            assert len(await self.cards()) == 1, f"{case.seen} {case.logs} {origin}"
            if self.notice is None:
                await self._press(origin)
            else:
                [card] = await self.cards()
                await self.notice(
                    WebControlNotice(
                        thread_id=origin.thread_id, card_id=f"hcc:{card.id}", title="File it?"
                    )
                )
        said = TurnState(content=[TextBlock(kind="text", text="Done.")])
        await turn["lifecycle"].on_render(said)
        return RunOutcome(
            state=said, ma_session_id=prepared.ma_session_id,
            mapping_id=prepared.mapping_id, recovered=False,
        )  # fmt: skip

    async def _press(self, origin: TurnOriginRow) -> None:
        async def admin(_: str) -> bool:
            return False

        [card] = await self.cards()
        pressed = await press_host_call(
            sessionmaker=self.case.sessions, enabled=True, tenant_id=origin.tenant_id,
            card_id=card.id, action="approve", clicker=card.requester_platform_user_id,
            message_id="msg-card", current_admin=admin, now=dt.datetime.now(dt.UTC),
        )  # fmt: skip
        assert pressed is not None and pressed.approved

    async def cards(self) -> list[Any]:
        async with self.case.sessions() as db:
            return list(await list_cards(db, tenant_id=self.case.person.tenant_id))


@contextlib.asynccontextmanager
async def _relay(case: Case) -> AsyncIterator[None]:
    """The woken turn's own MCP client reaches the relay, with no network between."""
    relay = Starlette(routes=[Mount("/mcp", app=case.build())])
    real = mcp_tool_call.mcp_tool_session

    async def public(_host: str, _port: int) -> str:
        return "93.184.216.34"

    def session(url: str, token: str | None) -> Any:
        return real(url, token, resolve=public, transport=httpx.ASGITransport(app=relay))

    # patch-ok: the client takes only a public https address, which no test server has
    with patch("daimon.core.mcp_tool_call.mcp_tool_session", session):
        yield


async def _say(app: _App, sessions: async_sessionmaker[AsyncSession], turns: _Turns) -> None:
    """The person's message; the app's own tail, or their press on the web, wakes the next turn."""
    tenant_id = turns.case.person.tenant_id
    router = build_turn_router(str(tenant_id), fresh_event_ids=True)
    if app.platform == "discord":  # A sealed room's session is read before it is used again.
        kept = ma_session(id="sess_parity_test", agent_id=AGENT_ID, environment_id=ENV_ID)
        answer = httpx.Response(200, json=kept.model_dump(mode="json"))
        router.add("GET", r"/v1/sessions/[^/]+", lambda _request, _match: answer)
        router.add("POST", r"/v1/sessions/[^/]+", lambda _request, _match: answer)
    seam = f"daimon.adapters.{app.seam}.run_prepared_turn"
    settings = McpSettings(public_url=HttpUrl(PUBLIC), jwt_secret=SecretStr(SECRET.decode()))
    message: dict[str, Any] = {
        "sessionmaker": sessions, "router": router, "tenant_id": tenant_id,
        "workspace_id": app.workspace, "user_id": app.user, "text": "file it", "mcp": settings,
    }  # fmt: skip
    if app.platform == "web":
        async with WebDriver() as web:
            await web._open(sessions, router, tenant_id)  # pyright: ignore[reportPrivateUsage]
            assert web._turns is not None  # pyright: ignore[reportPrivateUsage]
            turns.notice = web._turns.on_notice  # pyright: ignore[reportPrivateUsage]
            # patch-ok: the model's step, as every parity driver scripts it
            with patch(seam, turns.run):
                chat = await web._start_chat(app.user)  # pyright: ignore[reportPrivateUsage]
                await web._send(chat, "file it")  # pyright: ignore[reportPrivateUsage]
                [card] = await turns.cards()
                web._turns.deps = replace(web._turns.deps, mcp=settings)  # pyright: ignore[reportPrivateUsage]
                web._card_chats[f"hcc:{card.id}"] = chat  # pyright: ignore[reportPrivateUsage]
                pressed = await web.press_card(f"hcc:{card.id}", user_id=app.user, action="approve")
                assert pressed.status == 200, pressed
        return
    history = "daimon.adapters.discord.continuation_dispatch._latest_human_message_at"
    with (
        # patch-ok: the model's step, as every parity driver scripts it
        patch(seam, turns.run),
        # patch-ok: the suite's Discord thread has no history to read
        patch(history, new_callable=AsyncMock, return_value=RecentMessages()),
        unsuperseded_continuations(),
    ):
        if app.platform == "slack":
            await SlackDriver().dispatch_turn(**message, channel_id=app.room, thread_ts=app.thread)
        else:
            driver = _MembersDiscord() if app.platform == "discord" else TeamsDriver()
            await driver.dispatch_turn(**message, channel_id=app.thread)


class _MembersDiscord(DiscordDriver):
    """The sender is a member of the server; the shared driver's is unknown there, which
    Discord's own code reads as an outsider."""

    def _make_message(self, **where: str) -> discord.Message:
        message = super()._make_message(**where)
        member = MagicMock(spec=discord.Member)
        member.id, member.bot, member.display_name = message.author.id, False, "parity-user"
        role = MagicMock(spec=discord.Role)
        role.id = int(_TEAM_ROLE)
        role.is_default.return_value = False
        member.roles = [role]
        member.guild_permissions = discord.Permissions.none()
        message.author = member
        assert message.guild is not None
        message.guild.fetch_member = AsyncMock(return_value=member)
        return message


def _shape(at: At) -> tuple[object, ...]:
    """What `caller.verify` can tell places apart by, without the ids."""
    return (
        at.thread == at.parent, at.channel == at.thread, at.channel == at.parent,
        at.message == at.thread, at.woken == at.thread, at.woken == at.parent,
        at.cue is not None,
    )  # fmt: skip


@pytest.mark.parametrize("where", _APPS)
@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_the_turn_a_press_wakes_runs_the_write_as_the_person(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    provider: Provider,
    where: str,
) -> None:
    app, sessions = _APPS[where], committing_sessionmaker
    async with sessions.begin() as db_session:
        tenant = await make_tenant(db_session, platform=app.platform, workspace_id=app.workspace)
        await tenant_ledger.insert_entry(
            db_session, tenant_id=tenant.id, delta_usd=Decimal("100"), reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )  # fmt: skip
        principal = await get_or_create_platform_principal(
            db_session, tenant_id=tenant.id, platform=app.platform, external_id=app.user
        )
        if app.platform == "discord":
            await set_access_policy(
                db_session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(internal_role_ids=(_TEAM_ROLE,)),
            )
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT_ID)
    person = _Person(tenant.id, principal.account_id, agent_id)
    if app.platform == "discord":
        await _switch(sessions, person, "audience_hold", "on")
        await _facts(sessions, person, {app.room: TEAM})
    if app.platform == "teams":  # A private chat waits for more messages before it answers.
        await _switch(sessions, person, "dm_debounce_seconds", "0")
    server = LISTED.model_copy(
        update={
            "agents": (_AGENT,),
            "workspaces": frozenset({f"{app.platform}:{app.workspace}"}),
            "channel_scoped": False,
        }
    )
    case = Case(sessions, provider, person, server=server)
    claude = replace(case, provider="claude", upstream=SignedServer(), app=None)
    turns = _Turns(case, claude)
    async with _relay(case):
        await _say(app, sessions, turns)

    if turns.failed:
        raise turns.failed[0]
    assert "company data" in turns.told, (turns.told, case.logs)
    assert case.upstream.methods().count("tools/call") == 1, "one press runs one call"
    assert case.claims() == claude.claims(), "the server is told what Claude's write tells it"
    assert case.claims()["sub"] == f"{app.platform}:{app.user}"
    asked, woken = turns.origins
    assert (woken.human_invocation, woken.attended) == (False, True)
    made = At(
        asked.parent_channel_id, asked.thread_id, asked.platform_channel_id or "",
        asked.platform_message_id or "", app.platform, woken.platform_channel_id or "",
        woken.platform_message_id,
    )  # fmt: skip
    assert _shape(made) == _shape(PLACES[where]), made
