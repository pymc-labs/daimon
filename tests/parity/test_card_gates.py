"""A card is a notice, never a gate: what a person waits for after it still comes.

`daimon.core.card_step.as_notice` runs a card step whose flow has more to do. `GATES` lists every
place that uses it, with the test that makes the card step fail there; a place that is added or
removed changes the list. The request tool and the sign-in run here against real rows, with the
platform failing at its HTTP edge; the queued turn runs in each chat adapter's own tests. The
second half reads what each card in a Slack direct message says.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import functools
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, urlparse

import discord
import discord.http
import httpx
import pytest
from aioresponses import CallbackResult, aioresponses
from daimon.adapters.discord.agent_setup import github_requests as discord_cards
from daimon.adapters.mcp import oauth_github_personal
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import github_request_delivery as delivery
from daimon.adapters.mcp.tools import github_requests
from daimon.adapters.mcp.tools.github_connect import _github_connect_impl
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.adapters.slack.agent_setup import github_requests as slack_cards
from daimon.adapters.slack.app import SlackApp
from daimon.core.card_step import as_notice
from daimon.core.config import DiscordSettings, HubSettings
from daimon.core.github_credentials import encrypt_token
from daimon.core.github_request_cards import continuation_card_text
from daimon.core.github_request_decisions import added_text
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role, TurnOriginRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access import stage_grant
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    lookup_request,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.factories import (
    make_account,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

from packages.adapters.mcp.tests.tools.test_own_dm_cards import _Discord, _github_runtime

ROOT = Path(__file__).resolve().parents[2]
A = "packages/adapters"
_HERE = "tests/parity/test_card_gates.py::test_what_comes_after_a_card_still_comes"
_UNREAD = (
    "tests/parity/test_card_gates.py"
    "::test_a_read_that_only_a_card_needs_stops_nothing_when_it_fails"
)
_READY = "test_the_queued_work_runs_once_when_its_card_cannot_be_shown"
#: What each gate's card step is called, and the test of what comes after it.
GATES = {
    (f"{A}/slack/daimon/adapters/slack/agent_setup/github_requests.py", "slack.waiting_card"): (
        f"{A}/slack/tests/test_dm_github_requests.py"
        "::test_the_connect_link_is_sent_once_when_the_card_before_it_cannot_be_shown"
    ),
    (f"{A}/slack/daimon/adapters/slack/direct_messages.py", "slack.ready_card"): (
        f"{A}/slack/tests/test_dm_github_requests.py::{_READY}"
    ),
    (f"{A}/discord/daimon/adapters/discord/bot.py", "discord.ready_card"): (
        f"{A}/discord/tests/test_dm_github_requests.py::{_READY}"
    ),
    (
        f"{A}/discord/daimon/adapters/discord/agent_setup/github_requests.py",
        "discord.waiting_card",
    ): (
        "tests/parity/test_card_gates.py"
        "::test_the_discord_connect_link_is_sent_once_when_the_card_before_it_cannot_be_shown"
    ),
    (f"{A}/mcp/daimon/adapters/mcp/tools/github_requests.py", "github_request.asker_card"): _HERE,
    (f"{A}/mcp/daimon/adapters/mcp/tools/github_requests.py", "github_request.admin_card"): _HERE,
    (f"{A}/mcp/daimon/adapters/mcp/tools/github_requests.py", "github_request.denial_card"): _HERE,
    (f"{A}/mcp/daimon/adapters/mcp/tools/github_requests.py", "github_request.earlier_cards"): (
        _UNREAD
    ),
    (f"{A}/mcp/daimon/adapters/mcp/oauth_github_personal.py", "github_sign_in.failed_card"): _HERE,
    (f"{A}/mcp/daimon/adapters/mcp/oauth_github_personal.py", "github_sign_in.failed_cards"): (
        _UNREAD
    ),
    (f"{A}/mcp/daimon/adapters/mcp/oauth_github_personal.py", "github_sign_in.linked_card"): _HERE,
}


def test_the_gates_are_the_ones_listed() -> None:
    found = [
        (str(path.relative_to(ROOT)), called)
        for path in sorted((ROOT / "packages").rglob("*.py"))
        if "/daimon/" in str(path.relative_to(ROOT))
        for called in re.findall(r'\bas_notice\([^"]*call="([^"]+)"', _text(path))
    ]
    calls = sum(
        len(re.findall(r"\bas_notice\(", _text(path)))
        for path in (ROOT / "packages").rglob("*.py")
        if "/daimon/" in str(path.relative_to(ROOT))
    )
    assert sorted(found) == sorted(GATES), "add the gate here with the test of what follows it"
    assert calls == len(GATES), "every call names itself with `call=`"
    for test in GATES.values():
        path, _, name = test.partition("::")
        assert f"async def {name}(" in _text(ROOT / path)


def _text(path: Path) -> str:
    return path.read_text()


@pytest.mark.parametrize("stop", [asyncio.CancelledError, KeyboardInterrupt, SystemExit])
async def test_a_stop_passes(stop: type[BaseException]) -> None:
    with pytest.raises(stop):
        await as_notice(AsyncMock(side_effect=stop), call="test")


# --- what comes after a card -------------------------------------------------------------------

TEAM, GUILD, MAYA, ADMIN = "T1", "111", "42", "88"
DM, ROOM, THREAD = "333", "444", "555"
#: How a card step fails: the platform does not answer, answers a 200 nobody can read or refuses
#: the bot, and an exception that no platform raises, which stands for a bug of ours.
FAILURES: dict[str, Any] = {
    "timeout": TimeoutError(),
    "unreadable": ["malformed"],
    "bug": ZeroDivisionError("a bug of ours"),
    "login_refused": discord.LoginFailure("Improper token has been passed."),
}


@dataclass
class World:
    """One workspace with Maya, who asked, and an admin; the platform fails once `bad` is set."""

    sessions: async_sessionmaker[AsyncSession]
    platform: str
    runtime: McpRuntime
    tenant_id: uuid.UUID
    accounts: dict[str, uuid.UUID]
    bad: Any = None
    #: Calls that failed.
    tried: list[str] = field(default_factory=list[str])
    #: Whether only the first call fails, and the calls that were answered after it.
    once: bool = False
    #: What Discord answers a look for the thread, when Daimon has lost it.
    lost: Exception | None = None
    shown: list[str] = field(default_factory=list[str])
    #: What happens while the platform takes a card in the conversation, before it shows.
    while_written: Callable[[str], Awaitable[None]] | None = None

    def fail(self) -> Any:
        bad = self.bad
        if self.once:
            self.bad = None
        return bad

    #: What a press did, in order.
    steps: list[str] = field(default_factory=list[str])
    #: The text of each card Slack was given.
    said: list[str] = field(default_factory=list[str])
    #: Everything Slack was sent, as it was sent.
    sent: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    #: Whether the Discord bot already knows who is in the server, and the last press it was given.
    members_known: bool = True
    pressed: Any = None
    #: What happens while Slack shows the next windows, one for each.
    while_shown: list[Callable[[], Awaitable[None]]] = field(
        default_factory=list[Callable[[], Awaitable[None]]]
    )
    #: Who Slack says is an admin of the workspace.
    admins: set[str] = field(default_factory=lambda: {ADMIN})
    #: Whether the provider still has the agent, and what else happens while it is asked.
    agent_there: bool = True
    provider_down: bool = False
    meanwhile: str | None = None

    @property
    def workspace(self) -> str:
        return TEAM if self.platform == "slack" else GUILD

    async def ask(
        self, *, room: bool = False, by: str = MAYA, repo: str = "acme/site"
    ) -> AccessRequest:
        """A saved request whose card was shown."""
        parent = ROOM if room else ("D1" if self.platform == "slack" else DM)
        async with self.sessions.begin() as session:
            request = await request_access(
                session, tenant_id=self.tenant_id, requester_account_id=self.accounts[by],
                requester_platform_user_id=by, platform=self.platform,  # type: ignore[arg-type]
                parent_channel_id=parent, thread_id=THREAD if room else f"dm:{uuid.uuid4()}",
                agent_id=derive_agent_uuid(tenant_id=self.tenant_id, ma_agent_id="agent_x"),
                ma_agent_id="agent_x", agent_name="Researcher", repo_name=repo,
                requested_work="Fix the footer", is_admin=by == ADMIN, required_ability="write",
            )  # fmt: skip
            assert await record_delivery(
                session, tenant_id=self.tenant_id, request_id=request.id,
                recipient_account_id=self.accounts[by], platform_user_id=by, message_id="9001",
            )  # fmt: skip
        return request

    async def status(self, request: AccessRequest) -> str:
        async with self.sessions() as session:
            row = await lookup_request(session, request_id=request.id)
        assert row is not None
        return row.status

    async def turn(self, *, room: bool = False) -> tuple[AuthIdentity, TurnOriginRow]:
        now = datetime.now(UTC)
        async with self.sessions.begin() as session:
            origin = await create_origin(
                session, tenant_id=self.tenant_id, account_id=self.accounts[MAYA],
                platform=self.platform,
                parent_channel_id=ROOM if room else "D1" if self.platform == "slack" else DM,
                thread_id=THREAD if room else f"dm:{uuid.uuid4()}", responder_ma_agent_id="agent_x",
                responder_name="Researcher", configuration_target_ma_agent_id=None,
                configuration_target_name=None, role=Role.USER, sender_foreign=False,
                shared_channel=False, expires_at=now + timedelta(minutes=10), now=now,
                chat_session_id="session-1",
            )  # fmt: skip
        auth = AuthIdentity(
            account_id=self.accounts[MAYA], tenant_id=self.tenant_id, role=Role.USER,
            platform=self.platform, external_id=self.workspace, platform_user_id=MAYA,
            chat_session_id="session-1",
        )  # fmt: skip
        return auth, origin

    @property
    def adapter(self) -> Any:
        """What the chat adapters read of their runtime."""
        agents = MARouter()
        there = [ma_agent(id="agent_x", name="Researcher", tenant_id=self.tenant_id)]
        agents.add_agent_list(*there * self.agent_there)

        async def dispatch(request: httpx.Request) -> httpx.Response:
            self.steps.append("agent lookup")
            if self.meanwhile is not None:
                async with self.sessions.begin() as session:
                    await session.execute(text(self.meanwhile))
                self.meanwhile = None
            if self.provider_down:
                return httpx.Response(503)
            return agents.dispatch(request)

        return SimpleNamespace(
            sessionmaker=self.sessions, settings=self.runtime.settings, slack_http=None,
            fernet=self.runtime.fernet, anthropic=build_fake_anthropic(dispatch),
        )  # fmt: skip


@pytest.fixture
async def world(
    request: pytest.FixtureRequest,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> Any:
    platform: str = request.param
    async with committing_sessionmaker.begin() as session:
        workspace = TEAM if platform == "slack" else GUILD
        tenant = await make_tenant(session, platform=platform, workspace_id=workspace)
        accounts: dict[str, uuid.UUID] = {}
        for person in (MAYA, ADMIN):
            account = await make_account(session, tenant=tenant)
            await make_platform_principal(
                session, platform=platform, external_id=person, tenant=tenant, account=account
            )
            accounts[person] = account.id
        await set_role(session, accounts[ADMIN], Role.ADMIN)
        runtime = _github_runtime(committing_sessionmaker, tenant.id)
        assert runtime.fernet is not None
        await upsert_slack_bot_token(
            session, team_id=TEAM, encrypted_token=encrypt_token(runtime.fernet, "xoxb-test")
        )
        await github_app_installations.upsert(
            session, installation_id=701, account_login="acme", repo_full_names=["acme/site"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant.id, repo_id=701, full_name="acme/site", installation_id=701
        )
    settings = runtime.settings.model_copy(
        update={
            "discord": DiscordSettings(bot_token=SecretStr("t")),
            "hub": HubSettings(discord_client_id="c", discord_client_secret=SecretStr("s")),
        }
    )
    runtime = replace(runtime, settings=settings)
    made = World(committing_sessionmaker, platform, runtime, tenant.id, accounts)
    with _platform(made, monkeypatch):
        yield made


class _platform:
    """Discord and Slack at their HTTP edge: reads answer, and what shows a card fails."""

    def __init__(self, world: World, monkeypatch: pytest.MonkeyPatch) -> None:
        self.world, self.slack = world, aioresponses()
        reads = _Discord()

        async def request(_http: object, route: discord.http.Route, **kwargs: Any) -> Any:
            shows = route.path.startswith("/channels/{channel_id}/messages")
            if world.bad is not None and shows:
                world.tried.append(f"{route.method} {route.path}")
                bad = world.fail()
                if isinstance(bad, Exception):
                    raise bad
                return bad.decode() if isinstance(bad, bytes) else bad
            if shows:
                card = json.dumps(kwargs.get("json"), ensure_ascii=False)
                if world.while_written is not None:
                    await world.while_written(card)
                world.shown.append(card)
            if world.lost is not None and route.path == "/channels/{channel_id}":
                world.tried.append(f"{route.method} {route.path}")
                raise world.lost
            # The thread of a room; every other id names what `_Discord` knows.
            reads.type = 11 if str(getattr(route, "channel_id", "")) == THREAD else 1
            answer: Any = await reads.handler(route, kwargs)
            return {**answer, "id": THREAD} if reads.type == 11 else answer

        async def login(_http: object, _token: str) -> dict[str, Any]:
            if isinstance(world.bad, discord.LoginFailure):
                world.tried.append("login")
                raise world.fail()
            return {"id": "1", "username": "daimon", "discriminator": "0", "avatar": None}

        monkeypatch.setattr(discord.http.HTTPClient, "request", request)
        monkeypatch.setattr(discord.http.HTTPClient, "static_login", login)

    def __enter__(self) -> None:
        mock: Any = self.slack.__enter__()

        async def answer(url: object, **sent: Any) -> CallbackResult:
            fields = sent.get("json") or {}
            if self.world.while_written is not None and str(url).endswith("postEphemeral"):
                await self.world.while_written(json.dumps(fields, ensure_ascii=False))
            bad = self.world.bad
            self.world.tried.append(str(url).rpartition("/")[2])
            self.world.sent.append(fields)
            for card in (fields, *fields.get("attachments", ())):
                self.world.said += [card[key] for key in ("text", "fallback") if card.get(key)]
                sections = [
                    b for b in card.get("blocks", ()) if b["type"] == "section" and "text" in b
                ]
                self.world.said += [block["text"]["text"] for block in sections]
            if "view" in fields and self.world.while_shown:
                await self.world.while_shown.pop(0)()
            if isinstance(bad, Exception):
                raise bad
            if isinstance(bad, bytes):
                return CallbackResult(body=bad, content_type="application/gzip")
            return CallbackResult(payload=bad)

        def person(url: Any, **sent: Any) -> CallbackResult:
            asked = (sent.get("params") or url.query)["user"]
            facts = {"team_id": TEAM, "deleted": False, "is_bot": False}
            user = {"id": asked, "is_admin": asked in self.world.admins, **facts}
            return CallbackResult(payload={"ok": True, "user": user})

        mock.get(re.compile(r"https://slack\.com/api/users\.info.*"), callback=person, repeat=True)
        for method in (mock.post, mock.get):
            method(re.compile(r"https://slack\.com/api/.*"), callback=answer, repeat=True)

    def __exit__(self, *_: object) -> None:
        self.slack.__exit__(None, None, None)


Place = Callable[[World], Awaitable[None]]
_ASK = "of this server to run /github connect there"


async def _request(w: World, *, room: bool = False, repo: str = "acme/other") -> Any:
    auth, origin = await w.turn(room=room)
    return await request_github_access_impl(
        w.runtime, auth, origin_context_id=str(origin.id), repo_name=repo,
        required_ability="write", remaining_work="Fix the footer of the site",
    )  # fmt: skip


async def _saved(w: World, result: Any) -> None:
    async with w.sessions() as session:
        saved = await lookup_request(session, request_id=result.request_id)
    assert saved is not None and saved.status == "open", "the request waits"


async def _person_mode(w: World) -> None:
    async with w.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=w.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip


async def admin_step(w: World) -> None:
    result = await _request(w)
    where = "to run /github" if w.platform == "slack" else _ASK
    assert (result.status, result.message) == (
        "no_admin",
        f"I haven't asked an admin. Ask an admin {where} and add acme/other to Researcher. "
        "Researcher goes on here by itself once it is added.",
    )
    await _saved(w, result)


async def no_admin(w: World) -> None:
    result = await _request(w, room=True)
    assert (result.status, result.message) == (
        "no_admin",
        "No admin is available. Ask an admin to run /github.",
    )
    await _saved(w, result)


async def person_link(w: World) -> None:
    await _person_mode(w)
    result = await _request(w)
    home = "/github" if w.platform == "slack" else "/github home"
    assert (result.status, result.message) == (
        "waiting",
        f"I couldn't show you the card to link GitHub. Run {home} to link your account. "
        "I'll go on after that.",
    )
    await _saved(w, result)


async def admin_card(w: World) -> None:
    result = await _request(w, room=True)
    assert result.status == "no_admin" and "I've asked" not in result.message
    assert result.message.endswith("Ask an admin to run /github.")
    await _saved(w, result)


async def main_link(w: World) -> None:
    """The agent has the repo and Maya has no GitHub link, without personal access."""
    await _grant(w)
    result = await _request(w, repo="acme/site")
    home = "/github" if w.platform == "slack" else "/github home"
    assert (result.status, result.message) == (
        "personal_link",
        f"I couldn't show you the card to link GitHub. Run {home} to link your account. "
        "I'll go on after that.",
    )
    await _saved(w, result)


async def _grant(w: World) -> None:
    async with w.sessions.begin() as session:
        await stage_grant(
            session, tenant_id=w.tenant_id, repo_id=701,
            agent_id=derive_agent_uuid(tenant_id=w.tenant_id, ma_agent_id="agent_x"),
            baseline_access="none", ceiling_access="write", granted_by_account_id=None,
        )  # fmt: skip


async def denial(w: World) -> None:
    await _person_mode(w)
    await _grant(w)
    now = datetime.now(UTC)
    async with w.sessions.begin() as session:
        await pair(
            session, tenant_id=w.tenant_id, account_id=w.accounts[MAYA], platform=None,
            platform_user_id=None, github_user_id=42, login="maya", made_by=w.accounts[MAYA],
        )  # fmt: skip
        await make_github_repo_facts(session, tenant_id=w.tenant_id, repo_id=701, checked_at=now)
        await make_github_account_access(
            session, tenant_id=w.tenant_id, account_id=w.accounts[MAYA], repo_id=701,
            level="read", checked_at=now, fresh_until=now + timedelta(hours=1),
        )  # fmt: skip
    result = await _request(w, repo="acme/site")
    assert (result.status, result.message) == (
        "unavailable",
        "Their GitHub account doesn't have the access this request needs.",
    )


async def _sign_in(w: World, *, cancelled: bool = False) -> httpx.Response:
    """Maya, who has two requests, signs in to GitHub or refuses there; the page she gets."""
    for repo in ("acme/site", "acme/other"):
        await w.ask(repo=repo)
    async with w.sessions.begin() as session:
        url = await mint_link(
            session, tenant_id=w.tenant_id, account_id=w.accounts[MAYA], platform=w.platform,
            platform_user_id=MAYA, root_url="https://mcp.test",
        )  # fmt: skip

    def api(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={
            "/api/oauth2/token": {"access_token": "d"}, "/api/users/@me": {"id": MAYA},
            "/login/oauth/access_token": {
                "access_token": "a", "refresh_token": "r", "expires_in": 28800,
                "refresh_token_expires_in": 15897600,
            },
            "/user": {"id": 17, "login": "maya"},
        }[request.url.path])  # fmt: skip

    fernet = w.runtime.fernet
    assert fernet is not None
    start, platform_callback, github_callback = build_personal_link_routes(
        settings=w.runtime.settings, sessionmaker=w.sessions, fernet=fernet, runtime=w.runtime,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(api)),
    )  # fmt: skip
    app = Starlette(routes=[
        Route("/oauth/github/link/platform-callback", platform_callback),
        Route("/oauth/github/link/{token}", start),
        Route("/oauth/github/callback", github_callback),
    ])  # fmt: skip
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="https://mcp.test") as browser:

        async def follow(path: str, response: httpx.Response) -> httpx.Response:
            state = parse_qs(urlparse(response.headers["location"]).query)["state"][0]
            refused = cancelled and path == "/oauth/github/callback"
            query = {"state": state} if refused else {"state": state, "code": "code"}
            return await browser.get(path, params=query)

        verified = await follow("/oauth/github/link/platform-callback", await browser.get(url))
        page = await follow("/oauth/github/callback", verified)
    async with w.sessions() as session:
        states = (await session.scalars(text("SELECT status FROM github_access_requests"))).all()
    assert states == ["open", "open"]
    return page


async def linked_cards(w: World) -> None:
    page = await _sign_in(w)
    assert page.status_code == 200, page.text
    assert "This GitHub account doesn&#x27;t have access to what this request needs." in page.text
    async with w.sessions() as session:
        assert await session.scalar(text("SELECT count(*) FROM github_user_links")) == 1
    assert len(w.tried) == 2, "the second card is tried after the first one failed"


async def failed_cards(w: World) -> None:
    w.once = True
    page = await _sign_in(w, cancelled=True)
    assert page.status_code == 200, page.text
    assert "GitHub wasn&#x27;t linked" in page.text
    assert len(w.tried) == 1, "the first card failed"
    [second] = w.shown
    assert "GitHub wasn't linked." in second and "Try again" in second


async def failed_page(w: World) -> None:
    page = await _sign_in(w, cancelled=True)
    assert page.status_code == 200, page.text
    assert "GitHub wasn&#x27;t linked" in page.text and "Try again" in page.text


def _cases() -> Iterator[Any]:
    tool = (admin_step, person_link, main_link, admin_card, denial)
    for platform, places, failures in (
        ("discord", (*tool, linked_cards, failed_cards), list(FAILURES)),
        ("slack", tool, list(FAILURES)[:3]),
    ):
        for place in places:
            for failure in failures:
                name = f"{platform}-{place.__name__}-{failure}"
                yield pytest.param(platform, place, failure, id=name)


@pytest.mark.parametrize(("world", "place", "failure"), _cases(), indirect=["world"])
async def test_what_comes_after_a_card_still_comes(
    world: World, place: Place, failure: str
) -> None:
    world.bad = FAILURES[failure]
    await place(world)
    assert world.tried, "the card was tried"


@pytest.mark.parametrize("world", ["discord", "slack"], indirect=True)
async def test_a_card_that_cannot_be_built_stops_nothing_after_it(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Maya's request to another agent, which no longer checks each person, goes on after it."""
    waits = await world.ask()
    await _person_mode(world)
    agent = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id="agent_y")
    async with world.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET waits_for = 'person', agent_id = :id"),
            {"id": agent},
        )
        await set_feature_value(
            session, tenant_id=world.tenant_id, target=FeatureTarget("agent", agent_id="agent_y"),
            key="github_user_access", value="off", set_by=None, surface="cli",
        )  # fmt: skip
    build = MagicMock(side_effect=ZeroDivisionError("a bug of ours"))
    monkeypatch.setattr(  # patch-ok: a bug in building the card; the replacement only raises
        github_requests, "_person_wait_card", build
    )
    result = await _request(world)
    home = "/github" if world.platform == "slack" else "/github home"
    assert build.call_count == 1, "the card was tried"
    assert (result.status, result.message) == (
        "waiting",
        f"I couldn't show you the card to link GitHub. Run {home} to link your account. "
        "I'll go on after that.",
    )
    await _saved(world, result)
    assert await world.status(waits) == "ready"


@pytest.mark.parametrize("world", ["discord", "slack"], indirect=True)
@pytest.mark.parametrize(
    ("builder", "place"), [("requester_card", no_admin), ("dm_admin_step_card", admin_step)]
)
async def test_the_tool_answers_when_the_card_of_an_admin_wait_cannot_be_built(
    world: World, monkeypatch: pytest.MonkeyPatch, builder: str, place: Place
) -> None:
    world.bad = FAILURES["timeout"]
    build = MagicMock(side_effect=ZeroDivisionError("a bug of ours"))
    monkeypatch.setattr(  # patch-ok: a bug in building the card; the replacement only raises
        github_requests, builder, build
    )
    await place(world)
    assert build.call_count == 1, "the card is built once"


def _unread() -> Iterator[Any]:
    asker, link = "list_asker_requests", "account_link_is_broken"
    for platform in ("discord", "slack"):
        for place, module, read in (
            (admin_step, github_requests, asker),
            (person_link, github_requests, asker),
            (main_link, github_requests, link),
        ):
            yield pytest.param(platform, place, module, read, id=f"{platform}-{place.__name__}")
    # Only Discord's sign-in runs here, as above.
    yield pytest.param(
        "discord", failed_page, oauth_github_personal, asker, id="discord-failed_page"
    )


@pytest.mark.parametrize(("world", "place", "module", "read"), _unread(), indirect=["world"])
async def test_a_read_that_only_a_card_needs_stops_nothing_when_it_fails(
    world: World, monkeypatch: pytest.MonkeyPatch, place: Place, module: Any, read: str
) -> None:
    """PostgreSQL refuses the read, which also ends the transaction it runs in."""
    world.bad, failed = FAILURES["timeout"], list[str]()

    async def refused(session: AsyncSession, **_: object) -> None:
        failed.append(read)
        await session.execute(text("SELECT 1 / 0"))

    monkeypatch.setattr(module, read, refused)  # patch-ok: the replacement only raises
    await place(world)
    assert failed == [read]


@pytest.mark.parametrize("world", ["discord"], indirect=True)
@pytest.mark.parametrize("shared", [True, False], ids=["shared review", "own card"])
@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        TypeError("list indices must be integers or slices, not str"),
        ZeroDivisionError("a bug of ours"),
    ],
    ids=["timeout", "unreadable", "bug"],
)
async def test_the_discord_connect_link_is_sent_once_when_the_card_before_it_cannot_be_shown(
    world: World, failure: Exception, shared: bool
) -> None:
    """Discord takes a press that is acknowledged within three seconds, and the link needs it."""
    request = await world.ask(room=True, by=MAYA if shared else ADMIN)
    async with world.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET admin_card_message_id = '9050'")
        )
    admin = SimpleNamespace(
        id=int(ADMIN), display_name="Ada",
        guild_permissions=SimpleNamespace(administrator=True, manage_guild=True),
    )  # fmt: skip
    guild = SimpleNamespace(
        id=int(GUILD), name="Acme", owner_id=int(ADMIN), get_member=lambda _id: admin
    )
    pressed = MagicMock()
    pressed.data = {"custom_id": f"github_request:{request.id}:connect" + ":9050" * shared}
    pressed.message.id = 9050 if shared else 9001
    pressed.channel_id, pressed.user.id = int(THREAD), int(ADMIN)
    pressed.client = discord.Client(intents=discord.Intents.none())
    pressed.client.get_guild = lambda _id: guild

    async def defer(**how: object) -> None:
        # An update of the pressed message: nothing changes on it until it is edited.
        assert how == ({"ephemeral": True, "thinking": False} if shared else {"thinking": False})
        world.steps.append(f"acknowledged while {await world.status(request)}")

    async def edit(**_: object) -> None:
        world.steps.append("card")
        raise failure

    async def send(**_: object) -> None:
        world.steps.append("private answer")

    pressed.response.defer = AsyncMock(side_effect=defer)
    pressed.response.edit_message = pressed.response.send_message = AsyncMock()
    pressed.edit_original_response = AsyncMock(side_effect=edit)
    pressed.followup.send = AsyncMock(side_effect=send)
    assert await discord_cards.handle_request_card(pressed, world.adapter)
    assert list(dict.fromkeys(world.steps)) == [
        "acknowledged while open", "agent lookup", "card", "private answer",
    ]  # fmt: skip
    assert pressed.edit_original_response.await_count == 1, "the card was tried"
    pressed.response.send_message.assert_not_awaited()
    [link] = pressed.followup.send.await_args_list
    sent = json.dumps(link.kwargs["view"].to_components())
    assert "/oauth/github/connect/" in sent and link.kwargs["ephemeral"] is True
    assert await world.status(request) == "waiting_github"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize("failure", ["timeout", "bug"])
async def test_a_review_window_that_cannot_show_the_link_does_not_say_it_waits(
    world: World, failure: str
) -> None:
    """The window's update holds the link itself, so its failure is no failed notice."""
    request = await world.ask(room=True)
    async with world.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET admin_card_message_id = '9.5'")
        )
    window = {"request_id": str(request.id), "channel_id": ROOM, "message_id": "9.5"}
    world.bad = FAILURES[failure]
    with pytest.raises(type(world.bad)):
        await slack_cards.handle_action(world.adapter, {
            "team": {"id": TEAM, "name": "Acme"}, "user": {"id": ADMIN, "name": "Ada"},
            "view": {"id": "V1", "private_metadata": json.dumps(window)},
            "actions": [
                {"action_id": "github_request__decision", "value": f"{request.id}:connect"}
            ],
        })  # fmt: skip
    assert world.tried == ["views.update"]
    assert await world.status(request) == "waiting_github"


# --- what a card in a Slack direct message says --------------------------------------------------


def _slack_app(w: World) -> Any:
    app = SimpleNamespace(runtime=w.adapter, _workspace_names={}, _bot_user_ids={})
    app._bot_user_id = functools.partial(SlackApp._bot_user_id, app)
    app._workspace_name = functools.partial(SlackApp._workspace_name, app)
    return app


#: Each sentence a request card says there, as its first line and, below its facts, the rest.
SENTENCES = [
    # The request tool.
    ("Link GitHub so Daimon can check that you have access to what this request needs.", ""),
    ("Your GitHub link stopped working. Link again?", ""),
    ("Daimon is checking your GitHub access.", ""),
    ("This GitHub account doesn't have access to what this request needs.", ""),
    (
        "This team allows you to read that repository, but not change it. "
        "Ask an admin to change the team's limit.",
        "",
    ),
    ("You asked for another repo instead.", ""),
    ("This request was replaced.", ""),
    ("✓ GitHub access is ready. Researcher is continuing.", ""),
    (
        "Researcher can't use this repo for you yet.",
        "No admin was asked. Ask an admin to run /github.",
    ),
    # The sign-in.
    ("✓ Linked as @maya", ""),
    ("✓ Linked as @maya. Daimon is checking your GitHub access.", ""),
    ("GitHub wasn't linked.", ""),
    # An admin's answer, a press, the end of the wait.
    ("Waiting for GitHub confirmation.", ""),
    ("An admin declined GitHub access for this request.", ""),
    ("✓ Added. Researcher is continuing.", ""),
    ("Request cancelled.", ""),
    ("✓ An admin added this repo. Researcher is continuing.", ""),
    ("✓ This repo was added. Researcher is continuing.", ""),
    ("✓ Researcher is continuing.", ""),
]


def _slack_says(w: World, *, named: bool) -> str:
    """Slack answers again, with the workspace's name or without; the facts its cards then show."""
    w.bad = {"ok": True, "ts": "9.1", "message_ts": "9.1", **({"team": "Acme"} if named else {})}
    return "Server: Acme\nRepo: acme/site" if named else "Repo: acme/site"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize("named", [True, False], ids=["server and repo", "repo only"])
@pytest.mark.parametrize("waits_for", [None, "person"], ids=["admin wait", "person wait"])
async def test_every_slack_dm_card_names_its_server_and_repo(
    world: World, waits_for: str | None, named: bool
) -> None:
    facts, request = _slack_says(world, named=named), await world.ask()
    async with world.sessions.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET waits_for = :kind"), {"kind": waits_for}
        )
    client = await slack_cards.resolve_web_client(world.adapter, team_id=TEAM)
    assert client is not None
    for title, rest in SENTENCES:
        words = f"{title}\n{rest}" if rest else title
        expected = f"{title}\n{facts}" + (f"\n\n{rest}" if rest else "")
        world.said.clear()
        assert await delivery.deliver_private_request_card(
            world.runtime, tenant_id=world.tenant_id, platform="slack", workspace_id=TEAM,
            request_id=request.id, recipient_account_id=world.accounts[MAYA],
            platform_user_id=MAYA, card=delivery.RequestCard(words, None),
        )  # fmt: skip
        assert await slack_cards.update_requester_card(
            world.adapter, client, tenant_id=world.tenant_id, request_id=request.id, text=words,
            can_cancel=False,
        )  # fmt: skip
        assert world.said.count(expected) >= 2
    world.said.clear()
    assert await SlackApp._post_github_request_expiry(_slack_app(world), request)
    assert f"Stopped waiting for GitHub access. Ask again any time.\n{facts}" in world.said


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize("named", [True, False], ids=["server and repo", "repo only"])
@pytest.mark.parametrize(
    ("mode", "sentence"),
    [("off", "You asked for another repo instead."), ("on", "This request was replaced.")],
)
async def test_a_replaced_slack_dm_request_names_the_repo_it_was_about(
    world: World, mode: str, sentence: str, named: bool
) -> None:
    facts = _slack_says(world, named=named)
    async with world.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=world.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
    auth, origin = await world.turn()
    for repo in ("acme/site", "acme/other"):
        world.said.clear()
        await request_github_access_impl(
            world.runtime, auth, origin_context_id=str(origin.id), repo_name=repo,
            required_ability="write", remaining_work="Fix the footer of the site",
        )  # fmt: skip
    assert f"{sentence}\n{facts}" in world.said
    if mode == "off":
        # This card's own words name the repo, so it has no line for it.
        server = "Server: Acme\n\n" if named else ""
        assert (
            f"Researcher can't use this repo for you yet.\n{server}No admin was asked. Ask an admin "
            "to run /github and add acme/other to Researcher. "
            "Researcher goes on here by itself once it is added."
        ) in world.said


def test_the_sentences_composed_from_a_name_are_the_ones_listed() -> None:
    request: Any = SimpleNamespace(agent_name="Researcher", approved_by_account_id=uuid.uuid4())
    titles = {title for title, _ in SENTENCES}
    assert added_text("Researcher") in titles
    assert {
        continuation_card_text(request, added_by_admin=known) for known in (True, False)
    } < titles


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize(
    ("named", "repo", "facts"),
    [
        (True, "acme/new", "Server: Acme\n\n"),
        (False, "acme/new", ""),
        (True, None, None),
    ],
    ids=["server", "no server name", "no repo asked for"],
)
async def test_the_connect_card_of_a_slack_dm_names_its_server(
    world: World, named: bool, repo: str | None, facts: str | None
) -> None:
    _slack_says(world, named=named)
    auth, origin = await world.turn()
    result = await _github_connect_impl(
        world.runtime, replace(auth, is_admin=True, is_platform_admin=True),
        origin_context_id=str(origin.id), repo_name=repo,
    )  # fmt: skip
    assert result.status == "sent"
    # The words name the repo themselves.
    asked = (
        "Nothing is connected yet.\n\nTap the button and tick the repos for Researcher. "
        "They stay until you remove them."
        if facts is None
        else f"Nothing is connected yet.\n{facts}Tap the button. On the page, click Add repos, "
        "make sure acme/new is ticked, click Add 1 repo, then Save changes."
    )
    assert asked in world.said
