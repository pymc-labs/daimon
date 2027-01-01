"""A GitHub access request in a direct message: one card, from the question to the answer.

Every row is real: the request, the grant, the conversation, the queued work. Only Discord and
the agent's model are fakes; the tool that posts the card is tested with the MCP adapter.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import discord
import discord.http
import httpx
import pytest
from cryptography.fernet import Fernet, MultiFernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_requests import handle_request_card
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_request_delivery import (
    _discord_person_denial_card,
    person_denial_card,
)
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.core.config import CryptoSettings, GithubAppSettings
from daimon.core.discord_card import component_text
from daimon.core.github_connect_delivery import poll_once
from daimon.core.github_request_cards import dm_card_parts
from daimon.core.github_request_decisions import decline
from daimon.core.github_request_expiry import poll_expired_requests_once
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    list_asker_requests,
    lookup_request,
    ready_and_continue,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_connect import digest, mint_invitation
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.github_request_actions import (
    finish_confirmed_requests,
    go_on_with_granted_dms,
)
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.turn_origin import turn_origin
from daimon.testing.connect_contract import AGENT, ANSWER
from daimon.testing.factories import (
    make_github_account_access,
    make_github_repo_facts,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text

from .test_own_dm_cards import (
    CHANNEL,
    GUILD,
    LEFT,
    MAYA,
    MESSAGE,
    OTHER,
    OVER,
    UNKNOWN,
    Dm,
    posted_data,
    replaced,
    talked,
)
from .test_own_dm_cards import dm as dm

SITE = "acme/site"


@pytest.mark.parametrize(
    ("presser", "repo", "named", "server", "line", "cached"),
    [
        (MAYA, "acme/site", "acme/site", "Acme", "Server: Acme\n", True),
        (MAYA, "acme/my_site_2", r"acme/my\_site\_2", "Acme", "Server: Acme\n", True),
        (MAYA, "acme/site", "acme/site", "Acme", "Server: Acme\n", False),
        (MAYA, "acme/site", "acme/site", "Acme_Corp*", "Server: Acme\\_Corp\\*\n", False),
        (MAYA, "acme/site", "acme/site", r"A\_b", "Server: A\\\\\\_b\n", False),
        (MAYA, "acme/site", "acme/site", None, "", False),
        (OTHER, "acme/site", "acme/site", "Acme", "Server: Acme\n", True),
    ],
)
async def test_personal_denial_recovery_button_in_direct_message(
    dm: Dm, presser: int, repo: str, named: str, server: str | None, line: str, cached: bool
) -> None:
    if not cached:
        dm.bot._connection._guilds = {}  # pyright: ignore[reportPrivateUsage]
    settings = dm.bot.runtime.settings
    dm.bot.runtime = replace(
        dm.bot.runtime,
        settings=settings.model_copy(
            update={
                "mcp": settings.mcp.model_copy(update={"app_root_url": HttpUrl("https://mcp.test")})
            }
        ),
    )
    denial = _discord_person_denial_card(
        account_id=dm.chat.account_id,
        dm_parts=dm_card_parts(person_denial_card().text, server=server, repo_names=[repo]),
    )
    shown = "\n".join(component_text(denial.to_components()))
    assert shown.endswith(f"\n{line}Repo: {named}")

    async def press(view: discord.ui.LayoutView, label: str) -> discord.ui.LayoutView:
        interaction = dm.interaction(presser, view)
        [button] = [
            item
            for item in view.walk_children()
            if isinstance(item, discord.ui.Button) and item.label == label
        ]
        interaction.data = {"custom_id": button.custom_id}
        assert await handle_request_card(interaction, dm.bot.runtime)
        return interaction.edit_original_response.call_args.kwargs["view"]

    changed = await press(denial, "Use another GitHub account")
    if presser == MAYA:
        await press(changed, "Get a new link")
        card = f"### Link GitHub.\n{line}Repo: {named}\n\nOpen GitHub to link your account."
        assert dm.edits == [card, card]
    else:
        [refused] = dm.edits
        assert "This link is unavailable." in refused
        assert "Link GitHub" not in refused


async def test_personal_denial_press_is_acknowledged_before_membership_lookup(dm: Dm) -> None:
    settings = dm.bot.runtime.settings
    dm.bot.runtime = replace(
        dm.bot.runtime,
        settings=settings.model_copy(
            update={
                "mcp": settings.mcp.model_copy(update={"app_root_url": HttpUrl("https://mcp.test")})
            }
        ),
    )
    entered, release = asyncio.Event(), asyncio.Event()

    async def member(_tenant: uuid.UUID, _guild: str, _user: str) -> Membership:
        entered.set()
        await release.wait()
        return Membership(is_member=True)

    dm.bot.runtime = replace(
        dm.bot.runtime,
        turn_deps=replace(
            dm.bot.runtime.turn_deps,
            membership_resolver=CachedMembershipResolver(member),
        ),
    )
    interaction = dm.interaction(MAYA, github_card("Use another GitHub account."))
    interaction.data = {"custom_id": f"github_person_link:{dm.chat.account_id}"}
    task = asyncio.create_task(handle_request_card(interaction, dm.bot.runtime))
    await entered.wait()
    assert interaction.response.defer.await_count == 1
    release.set()
    assert await task


ADDED = "✓ Added. helper is continuing."
READY = "✓ An admin added this repo. helper is continuing."
STOPPED = "Stopped waiting for GitHub access. Ask again any time."
EXPIRE = text("UPDATE github_access_requests SET expires_at = now() - interval '1 minute'")


@dataclass
class Chat:
    """The direct message as Maya sees it: one card, and whatever is posted beside it."""

    dm: Dm
    request: AccessRequest
    components: list[dict[str, Any]]
    posted: list[str] = field(default_factory=list[str])
    #: The channel and message each edit from outside a press reached.
    edited: list[tuple[int, int]] = field(default_factory=list[tuple[int, int]])

    @property
    def text(self) -> str:
        return "\n".join(component_text(self.components))

    @property
    def buttons(self) -> dict[str, str]:
        """What each button does: its persistent id, or the page it opens."""
        found: dict[str, str] = {}

        def walk(items: list[dict[str, Any]]) -> None:
            for item in items:
                if item["type"] == 2:
                    found[item["label"]] = item.get("custom_id") or item["url"]
                walk(item.get("components", []))

        walk(self.components)
        return found

    async def press(self, label: str, user: int = MAYA) -> None:
        await self.press_id(self.buttons[label], user)

    async def press_id(
        self,
        custom_id: str,
        user: int = MAYA,
        *,
        once_taken: Callable[[], Awaitable[None]] | None = None,
        before_shown: Callable[[], Awaitable[None]] | None = None,
        after_shown: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        view = discord.ui.LayoutView.from_message(_message(self))
        it = self.dm.interaction(user, view)
        it.data = {"custom_id": custom_id}
        it.user.display_name = "Maya"

        async def shown(**sent: Any) -> None:
            if before_shown is not None:
                await before_shown()
            self.components = sent["view"].to_components()
            if after_shown is not None:
                await after_shown()

        async def taken(**_: object) -> None:
            it.response.is_done.return_value = True
            if once_taken is not None:
                await once_taken()

        it.response.defer.side_effect = taken
        it.edit_original_response.side_effect = shown
        assert await handle_request_card(it, self.dm.bot.runtime)
        it.followup.send.assert_not_awaited()
        it.response.send_message.assert_not_awaited()

    async def saved(self) -> AccessRequest:
        async with self.dm.sessions() as session:
            row = await lookup_request(session, request_id=self.request.id)
        assert row is not None
        return row

    async def granted(self) -> bool:
        async with self.dm.sessions() as session:
            grants = await github_access.list_agent_grants(
                session, tenant_id=self.request.tenant_id, agent_id=self.request.agent_id
            )
        return bool(grants)

    async def goes_on(self) -> list[str]:
        """What the agent answers when its queued work runs. The grant goes first, so that the
        turn asks GitHub for nothing: what a turn does with a repo is tested elsewhere."""
        async with self.dm.sessions.begin() as session:
            await session.execute(text("DELETE FROM agent_github_grants"))
        return await self.dm.poll()


def _message(chat: Chat) -> discord.Message:
    state = chat.dm.bot._connection  # pyright: ignore[reportPrivateUsage]
    channel = chat.dm.bot.get_partial_messageable(CHANNEL)
    data: Any = {**posted_data(), "components": chat.components}
    return discord.Message(state=state, channel=channel, data=data)  # pyright: ignore[reportArgumentType]


async def ask(
    dm: Dm,
    *buttons: tuple[str, str],
    admin: bool = True,
    linked: bool = True,
    person_wait: bool = False,
    server: uuid.UUID | None = None,
    server_name: str = "Acme",
    agent_name: str = "helper",
) -> Chat:
    """Maya's agent asked for `SITE`, and its card is in her direct message."""
    key = Fernet.generate_key().decode()
    dm.bot.runtime = replace(
        dm.bot.runtime,
        settings=dm.bot.runtime.settings.model_copy(
            update={
                "github_app": GithubAppSettings(
                    app_id="1",
                    app_slug="app",
                    private_key=SecretStr("key"),
                    client_id="client",
                    client_secret=SecretStr("secret"),
                ),
                "crypto": CryptoSettings(keys=(SecretStr(key),)),
            }
        ),
    )
    tenant_id = server or dm.tenant_id
    account = dm.chat.account_id
    dm.members[str(MAYA)] = Membership(is_member=True, is_admin=admin)
    async with dm.sessions.begin() as session:
        await set_role(session, account, Role.ADMIN if admin else Role.USER)
        if linked:
            await save_verified_link(
                session,
                intent_account_id=account,
                platform="discord",
                platform_user_id=str(MAYA),
                github_user_id=2211,
                login="maya",
                access_token="a",
                refresh_token="r",
                expires_in=3600,
                refresh_expires_in=7200,
                fernet=MultiFernet([Fernet(key.encode())]),
            )
    async with dm.sessions.begin() as session:
        request = await request_access(
            session,
            tenant_id=dm.tenant_id,
            requester_account_id=account,
            requester_platform_user_id=str(MAYA),
            platform="discord",
            parent_channel_id=str(CHANNEL),
            thread_id=dm.chat.scope_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
            ma_agent_id=AGENT,
            agent_name=agent_name,
            repo_name=SITE,
            requested_work="fix the footer",
            is_admin=admin,
            waits_for="person" if person_wait else None,
        )
        await record_delivery(
            session,
            tenant_id=dm.tenant_id,
            request_id=request.id,
            recipient_account_id=account,
            platform_user_id=str(MAYA),
            message_id=str(MESSAGE),
        )
    controls = [
        discord.ui.Button[Any](label=label, custom_id=f"github_request:{request.id}:{action}")
        for label, action in (*buttons, ("Cancel request", "cancel"))
    ]
    title, facts = (
        discord.utils.escape_markdown(part)
        for part in dm_card_parts(
            "The question\nServer: Wrong", server=server_name, repo_names=[SITE]
        )
    )
    view = card_view(facts, title=title, controls=card_rows(controls))
    chat = Chat(dm, request, view.to_components())

    async def edited(channel: int, message: int, *, params: Any) -> dict[str, Any]:
        chat.edited.append((channel, message))
        chat.components = params.payload["components"]
        return posted_data()

    async def sent(_channel: int, *, params: Any) -> dict[str, Any]:
        chat.posted.append("\n".join(component_text(params.payload["components"])))
        return posted_data()

    http: Any = dm.bot.http
    http.edit_message, http.send_message = edited, sent
    http.get_message = AsyncMock(
        side_effect=lambda *_: {**posted_data(), "components": chat.components}  # pyright: ignore[reportUnknownLambdaType]
    )
    http.logs_from = AsyncMock(
        side_effect=lambda *_, **__: [{**posted_data(), "components": chat.components}]  # pyright: ignore[reportUnknownLambdaType]
    )
    return chat


async def connect(dm: Dm, *names: str, on: int = 701) -> None:
    """GitHub's app now covers these repos of the server."""
    async with dm.sessions.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=on, account_login="acme", repo_full_names=list(names)
        )
        for number, name in enumerate(names):
            await make_tenant_github_repo(
                session,
                tenant_id=dm.tenant_id,
                repo_id=on + number,
                full_name=name,
                installation_id=on,
            )


async def confirm(dm: Dm, url: str, name: str) -> None:
    """Maya ticks `name` on GitHub's page behind `url`, and the bot's poller looks."""
    await connect(dm, name)
    async with dm.sessions.begin() as session:
        await finish_confirmed_requests(
            session, tenant_id=dm.tenant_id, approved_by_account_id=dm.chat.account_id
        )
        changed = await session.execute(
            text(
                "UPDATE github_connect_invitations SET used_at = now(), "
                "connected_repos = CAST(:repos AS jsonb) WHERE token_hash = :token"
            ),
            {
                "repos": json.dumps([{"name": name}]),
                "token": digest(url.rpartition("/")[2]),
            },
        )
        assert changed.rowcount == 1, "the button holds the link that was used"  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
    delivered = await poll_once(
        dm.sessions,
        platform="discord",
        deliver=dm.bot._send_connect_notice,  # pyright: ignore[reportPrivateUsage]
    )
    assert delivered == 1


@pytest.mark.parametrize("before", [False, True], ids=["first turn", "later turn"])
async def test_an_admin_adds_a_connected_repo_and_the_agent_goes_on(dm: Dm, before: bool) -> None:
    if before:
        await talked(dm)
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    await chat.press("Add repo")
    assert ADDED in chat.text and "Server: Acme" in chat.text and SITE in chat.text, chat.text
    assert not chat.buttons and await chat.granted()
    assert await chat.goes_on() == [ANSWER], "the agent answers in the same direct message"
    assert ADDED in chat.text and not chat.posted and not dm.notices


@pytest.fixture(params=[True, False], ids=["server_cached", "after_a_restart"])
def servers(dm: Dm, request: pytest.FixtureRequest) -> None:
    """Right after a restart the bot's own list of servers is empty; its cards name one."""
    if not request.param:
        dm.bot._connection._guilds = {}  # pyright: ignore[reportPrivateUsage]


@pytest.mark.usefixtures("servers")
async def test_an_admin_connects_a_repo_on_the_same_card_and_the_agent_goes_on(dm: Dm) -> None:
    chat = await ask(dm, ("Connect and add", "connect"))
    await chat.press("Connect and add")
    assert list(chat.buttons) == ["Connect GitHub", "Cancel request"]
    assert chat.text.endswith("\n-# Server: Acme") and SITE in chat.text, chat.text
    assert not await chat.granted(), "GitHub has not confirmed anything yet"

    await confirm(dm, chat.buttons["Connect GitHub"], SITE)
    assert await chat.granted()
    assert await chat.goes_on() == [ANSWER]
    assert chat.text == f"### {READY}\nServer: Acme\nRepo: {SITE}" and not chat.buttons
    assert set(chat.edited) == {(CHANNEL, MESSAGE)} and not chat.posted and not dm.notices


@pytest.mark.parametrize(
    ("server", "agent", "shown"),
    [
        ("Acme", "Server: Other", "Acme"),
        ("#Acme", "helper", "#Acme"),
        ("- Acme", "helper", "- Acme"),
        ("> Acme", "helper", "> Acme"),
        ("Acme_Corp*", "helper", r"Acme\_Corp\*"),
        (r"\#A\_b", "helper", r"\\#A\\\_b"),
        (r"[A\_B](x)", "helper", r"\[A\_B](x)"),
    ],
)
@pytest.mark.parametrize("cached", [True, False])
async def test_every_card_writes_the_servers_name_the_same_way(
    dm: Dm, server: str, agent: str, shown: str, cached: bool
) -> None:
    """`shown` is the name as the first card writes it. After a restart the bot has no other
    source for it; before one, it writes the name anew."""
    if cached:
        dm.bot._connection._guilds[GUILD].name = server  # pyright: ignore[reportPrivateUsage]
    else:
        dm.bot._connection._guilds = {}  # pyright: ignore[reportPrivateUsage]
    chat = await ask(dm, ("Connect and add", "connect"), server_name=server, agent_name=agent)
    settings = dm.bot.runtime.settings
    faces = settings.agent_identity.model_copy(update={"enabled": True})
    dm.bot.runtime = replace(
        dm.bot.runtime, settings=settings.model_copy(update={"agent_identity": faces})
    )
    assert f"\nServer: {shown}\nRepo: {SITE}\n\nServer: Wrong" in chat.text

    await chat.press("Connect and add")
    heading, footer = component_text(chat.components)
    assert heading.startswith(f"### Connect GitHub\n-# {agent}\n"), heading
    assert footer == f"-# Server: {shown}"
    async with dm.sessions() as session:
        label = await session.scalar(text("SELECT workspace_label FROM github_connect_invitations"))
    assert label == (server if cached else "this Discord server")

    await chat.press("Cancel request")
    assert chat.text == f"### Request cancelled.\nServer: {shown}\nRepo: {SITE}"


@pytest.mark.usefixtures("servers")
async def test_an_admin_who_connected_another_repo_is_asked_again_on_the_card(dm: Dm) -> None:
    chat = await ask(dm, ("Connect and add", "connect"))
    await chat.press("Connect and add")
    await confirm(dm, chat.buttons["Connect GitHub"], "acme/other")
    assert chat.text == (
        f"### Let helper use {SITE}?\nServer: Acme\n\nYou connected acme/other only. "
        "GitHub will ask someone who manages it to confirm.\nThe agent can read and change the repo."
    )
    assert list(chat.buttons) == ["Connect and add", "Cancel request"]
    assert not await chat.granted() and not chat.posted

    await chat.press("Connect and add")
    assert "Connect GitHub" in chat.buttons, "and can go on from there"


def _status(status: str) -> Any:
    return text(
        "UPDATE github_access_requests SET status = :status, approved_by_account_id = "
        "CASE WHEN :status = 'ready' THEN requester_account_id END"
    ).bindparams(status=status)


@pytest.mark.parametrize("shows_last", ["the second press", "the first press"])
async def test_two_presses_of_add_repo_leave_the_answer_of_the_one_that_added_it(
    dm: Dm, shows_last: str
) -> None:
    """Both start while the request is open. The first adds the repo; the second changes nothing."""
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    agents = MARouter()
    agent = ma_agent(id=AGENT, name="helper", tenant_id=dm.tenant_id)
    agents.add_agent_list(agent)
    agents.add_agent(agent)
    asked, goes_on = [asyncio.Event(), asyncio.Event()], [asyncio.Event(), asyncio.Event()]

    async def provider(request: httpx.Request) -> httpx.Response:
        number = sum(event.is_set() for event in asked)
        if number < len(asked):
            asked[number].set()
            await goes_on[number].wait()
        return agents.dispatch(request)

    dm.bot.runtime = replace(dm.bot.runtime, anthropic=build_fake_anthropic(provider))
    added, may_show = asyncio.Event(), asyncio.Event()

    async def first_shows() -> None:
        added.set()
        await may_show.wait()

    add = chat.buttons["Add repo"]
    card = f"### {ADDED}\nServer: Acme\nRepo: {SITE}"
    async with hang_limit("both presses"):
        first = asyncio.create_task(chat.press_id(add, before_shown=first_shows))
        await asked[0].wait()
        second = asyncio.create_task(chat.press_id(add))
        await asked[1].wait()
        goes_on[0].set()
        await added.wait()
        if shows_last == "the second press":
            may_show.set()
            await first
            assert (chat.text, chat.buttons) == (card, {})
        goes_on[1].set()
        await second
        assert (chat.text, chat.buttons) == (card, {})
        may_show.set()
        await first
    assert (chat.text, chat.buttons) == (card, {})
    assert await chat.goes_on() == [ANSWER]


ENDS = ["second Add repo", "cancel", "decline in the server", "expiry"]
DECLINED = "An admin declined GitHub access for this request."
ENDED = (ADDED, "Request cancelled.", DECLINED, STOPPED)
CONNECT_CARD = "Connect GitHub"


@pytest.mark.parametrize("end", ENDS)
@pytest.mark.parametrize(
    ("button", "connected", "moment", "says"),
    [
        # What the press writes when nothing else happens: that the repo was added.
        ("approve", True, "before the write", ENDED),
        ("approve", True, "during the write", (ADDED, ADDED, ADDED, ADDED)),
        # The question again, with Connect.
        ("approve", False, "before the write", ENDED),
        ("approve", False, "during the write", ENDED),
        # The link to connect the repo. Add repo does nothing while that link is open.
        ("connect", False, "before the write", ENDED),
        ("connect", False, "during the write", (CONNECT_CARD, *ENDED[1:])),
    ],
)
async def test_the_card_says_how_the_request_ended_whichever_write_is_last(
    dm: Dm, button: str, connected: bool, moment: str, says: tuple[str, ...], end: str
) -> None:
    """`end` finishes while one press is under way: before it writes the card, or after it has
    read the request and before Discord shows what it wrote."""
    chat = await ask(dm, ("The button", button))
    if connected:
        await connect(dm, SITE)
    agents = MARouter()
    agents.add_agent_list(ma_agent(id=AGENT, name="helper", tenant_id=dm.tenant_id))
    buttons = f"github_request:{chat.request.id}"
    finished: list[str] = []
    lookups = 0

    async def finish() -> None:
        if finished:
            return
        finished.append(end)
        if end == "second Add repo":
            if not connected:
                await connect(dm, SITE)
            await chat.press_id(f"{buttons}:approve")
        elif end == "cancel":
            await chat.press_id(f"{buttons}:cancel")
        elif end == "decline in the server":
            await decline(dm.sessions, tenant_id=dm.tenant_id, request=chat.request)
        else:
            async with dm.sessions.begin() as session:
                await session.execute(EXPIRE)

    async def provider(request: httpx.Request) -> httpx.Response:
        nonlocal lookups
        lookups += 1
        # The question is written after a second look at the agent, the other cards after one.
        asks_again = button == "approve" and not connected
        if moment == "before the write" and lookups == (2 if asks_again else 1):
            await finish()
        return agents.dispatch(request)

    dm.bot.runtime = replace(dm.bot.runtime, anthropic=build_fake_anthropic(provider))
    async with hang_limit("the press"):
        await chat.press_id(
            f"{buttons}:{button}",
            before_shown=finish if moment == "during the write" else None,
        )
    assert finished == [end]
    said = says[ENDS.index(end)]
    if said == CONNECT_CARD:
        assert list(chat.buttons) == ["Connect GitHub", "Cancel request"]
    else:
        assert (chat.text, chat.buttons) == (f"### {said}\nServer: Acme\nRepo: {SITE}", {})


@pytest.mark.parametrize("person_wait", [True, False], ids=["switch on", "switch off"])
@pytest.mark.parametrize("moment", ["before the write", "during the write"])
@pytest.mark.parametrize(
    ("end", "said"),
    [
        ("signed in", "✓ helper is continuing."),
        ("cancel", "Request cancelled."),
        ("expiry", STOPPED),
    ],
)
async def test_a_late_sign_in_link_never_covers_how_the_request_ended(
    dm: Dm, person_wait: bool, moment: str, end: str, said: str
) -> None:
    """With the switch off, a request that waits for a sign-in is stored like any other."""
    chat = await ask(
        dm, ("Link GitHub", "link"), admin=False, linked=False, person_wait=person_wait
    )
    finished: list[str] = []

    async def finish() -> None:
        if finished:
            return
        finished.append(end)
        if end == "cancel":
            await chat.press("Cancel request")
            return
        async with dm.sessions.begin() as session:
            if end == "expiry":
                await session.execute(EXPIRE)
            else:
                assert await ready_and_continue(
                    session, tenant_id=dm.tenant_id, request_id=chat.request.id
                )

    before = moment == "before the write"
    async with hang_limit("the press"):
        await chat.press_id(
            chat.buttons["Link GitHub"],
            once_taken=finish if before else None,
            before_shown=None if before else finish,
        )
    assert finished == [end]
    assert (chat.text, chat.buttons) == (f"### {said}\nServer: Acme\nRepo: {SITE}", {})


@pytest.mark.parametrize(
    ("last", "lead"),
    [
        ("the press", "Connect the repo first."),
        ("the answer to the link", "You connected acme/other only."),
    ],
)
async def test_a_used_connect_link_does_not_come_back(dm: Dm, last: str, lead: str) -> None:
    """Maya connects another repo before the press that wrote the link looks at the request again."""
    chat = await ask(dm, ("Connect and add", "connect"))
    agents = MARouter()
    agents.add_agent_list(ma_agent(id=AGENT, name="helper", tenant_id=dm.tenant_id))
    answering, press_done = asyncio.Event(), asyncio.Event()
    answers: list[asyncio.Task[None]] = []

    async def provider(request: httpx.Request) -> httpx.Response:
        if last == "the answer to the link" and answers and not answering.is_set():
            answering.set()
            await press_done.wait()
        return agents.dispatch(request)

    async def use_the_link() -> None:
        if answers:
            return
        answers.append(
            asyncio.create_task(confirm(dm, chat.buttons["Connect GitHub"], "acme/other"))
        )
        await (answers[0] if last == "the press" else answering.wait())

    dm.bot.runtime = replace(dm.bot.runtime, anthropic=build_fake_anthropic(provider))
    async with hang_limit("the press and the answer"):
        await chat.press_id(chat.buttons["Connect and add"], after_shown=use_the_link)
        press_done.set()
        await answers[0]
    assert chat.text == (
        f"### Let helper use {SITE}?\nServer: Acme\n\n{lead} GitHub will ask someone who manages "
        "it to confirm.\nThe agent can read and change the repo."
    )
    assert list(chat.buttons) == ["Connect and add", "Cancel request"]
    assert not chat.posted and not await chat.granted()


async def test_a_cancel_after_the_repo_was_added_says_that_it_was_added(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    cancel = chat.buttons["Cancel request"]
    await chat.press("Add repo")
    await chat.press_id(cancel)
    assert chat.text == f"### {ADDED}\nServer: Acme\nRepo: {SITE}" and not chat.buttons
    assert await chat.granted()


@pytest.mark.parametrize("label", ["Add repo", "Cancel request"])
async def test_a_press_on_a_request_that_is_erased_meanwhile_says_so(dm: Dm, label: str) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)

    async def erased() -> None:
        async with dm.sessions.begin() as session:
            await session.execute(text("DELETE FROM github_access_requests"))

    await chat.press_id(chat.buttons[label], once_taken=erased)
    assert "This request is unavailable." in chat.text and "The question" in chat.text


async def test_an_add_that_is_no_longer_possible_turns_into_connect_and_add(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await chat.press("Add repo")
    assert chat.text == (
        f"### Let helper use {SITE}?\nServer: Acme\n\nConnect the repo first. GitHub will ask "
        "someone who manages it to confirm.\nThe agent can read and change the repo."
    )
    connect_id = f"github_request:{chat.request.id}:connect"
    assert list(chat.buttons.items()) == [
        ("Connect and add", connect_id),
        ("Cancel request", f"github_request:{chat.request.id}:cancel"),
    ]
    await chat.press("Connect and add")
    assert list(chat.buttons) == ["Connect GitHub", "Cancel request"]


@pytest.mark.parametrize(
    ("change", "said"),
    [
        (EXPIRE, STOPPED),
        (_status("cancelled"), "Request cancelled."),
        (_status("declined"), "An admin declined GitHub access for this request."),
        (_status("ready"), ADDED),
    ],
    ids=["expired", "cancelled", "declined", "ready"],
)
async def test_a_request_that_ends_while_the_presser_is_checked_stays_ended(
    dm: Dm, change: Any, said: str
) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)

    async def member(_tenant: uuid.UUID, _guild: str, _user: str) -> Membership:
        async with dm.sessions.begin() as session:
            await session.execute(change)
        return Membership(is_member=True, is_admin=True)

    turn_deps = replace(
        dm.bot.runtime.turn_deps, membership_resolver=CachedMembershipResolver(member)
    )
    dm.bot.runtime = replace(dm.bot.runtime, turn_deps=turn_deps)
    await chat.press("Add repo")
    assert said in chat.text and not chat.buttons
    assert not await chat.granted()


async def test_a_member_whose_repo_an_admin_added_in_the_server_goes_on(dm: Dm) -> None:
    chat = await ask(dm, admin=False)
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 0, (
            "nobody added it yet"
        )
        await github_access.stage_grant(
            session,
            tenant_id=dm.tenant_id,
            agent_id=chat.request.agent_id,
            repo_id=701,
            baseline_access="write",
            ceiling_access="write",
            granted_by_account_id=dm.rooms.chats["admin"].account_id,
        )
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 1
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 0, "and only once"
    assert await chat.goes_on() == [ANSWER]
    assert READY in chat.text and not chat.buttons and not chat.posted, chat.text


@pytest.mark.parametrize(
    ("mode", "linked", "adder", "sentence"),
    [
        ("on", False, "admin", "✓ An admin added this repo. helper is continuing."),
        ("off", True, "admin", "✓ An admin added this repo. helper is continuing."),
        ("shadow", True, "admin", "✓ An admin added this repo. helper is continuing."),
        ("off", False, "admin", "✓ An admin added this repo. helper is continuing."),
        ("shadow", False, "admin", "✓ An admin added this repo. helper is continuing."),
        ("on", False, "owner", "✓ This repo was added. helper is continuing."),
        ("off", True, "owner", "✓ This repo was added. helper is continuing."),
    ],
)
async def test_a_grant_wakes_a_dm_with_the_grant_kept(
    dm: Dm, mode: str, linked: bool, adder: str, sentence: str
) -> None:
    chat = await ask(dm, admin=False, linked=linked)
    if mode != "on":
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        app_settings = dm.bot.runtime.settings.github_app.model_copy(
            update={
                "private_key": SecretStr(
                    key.private_bytes(
                        serialization.Encoding.PEM,
                        serialization.PrivateFormat.PKCS8,
                        serialization.NoEncryption(),
                    ).decode()
                )
            }
        )
        settings = dm.bot.runtime.settings.model_copy(update={"github_app": app_settings})
        dm.bot.runtime = replace(
            dm.bot.runtime,
            settings=settings,
            turn_deps=replace(
                dm.bot.runtime.turn_deps,
                settings=settings,
                agent_github_app=app_settings,
                fernet=MultiFernet(
                    [Fernet(secret.get_secret_value().encode()) for secret in settings.crypto.keys]
                ),
            ),
        )
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        if adder == "owner":
            # The agent's owner, no admin, connected it for this agent alone.
            await session.execute(
                text("UPDATE tenant_github_repos SET scope_agent_id = :agent WHERE repo_id = 701"),
                {"agent": chat.request.agent_id},
            )
        await github_access.stage_grant(
            session, tenant_id=dm.tenant_id, agent_id=chat.request.agent_id,
            repo_id=701, baseline_access="write", ceiling_access="write",
            granted_by_account_id=dm.rooms.chats[
                "admin" if adder == "admin" else "member"
            ].account_id,
        )  # fmt: skip
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 1
    async with dm.sessions() as session:
        wake = await get_continuation(session, idempotency_key=chat.request.id)
    assert wake is not None and wake.reason == "github_access_ready"
    if mode != "on":
        real_send = httpx.AsyncHTTPTransport.handle_async_request

        async def app_request(
            transport: httpx.AsyncHTTPTransport, request: httpx.Request
        ) -> httpx.Response:
            if request.url.host == "api.github.com":
                return httpx.Response(201, json={"token": "installation-token"}, request=request)
            return await real_send(transport, request)

        with patch.object(httpx.AsyncHTTPTransport, "handle_async_request", app_request):
            assert await dm.poll() == [ANSWER]
    else:
        assert await dm.poll() == [ANSWER]
    assert await chat.granted(), "the continued turn kept the grant"
    assert sentence in chat.text, chat.text
    assert not chat.buttons and not chat.posted


@pytest.mark.parametrize("mode", ["on", "off"])
async def test_personal_wait_wake_in_dm_names_only_the_continuing_agent(dm: Dm, mode: str) -> None:
    chat = await ask(dm, admin=False, person_wait=True)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        assert await ready_and_continue(session, tenant_id=dm.tenant_id, request_id=chat.request.id)
    assert await chat.goes_on() == [ANSWER]
    assert "✓ helper is continuing." in chat.text
    assert "An admin added" not in chat.text and "access is ready" not in chat.text


_ODD = [{"type": 1, "id": 1, "components": [{"type": 2, "id": 2, "style": 1, "custom_id": 7}]}]


@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        ["malformed"],
        {**posted_data(), "components": _ODD},
        ZeroDivisionError("a bug of ours"),  # nothing Discord or its library raises
    ],
    ids=["timeout", "not_an_object", "malformed_component", "bug"],
)
@pytest.mark.parametrize("step", ["fetch", "edit"])
async def test_the_queued_work_runs_once_when_its_card_cannot_be_shown(
    dm: Dm, step: str, failure: Exception | list[str] | dict[str, Any]
) -> None:
    chat = await ask(dm, admin=False, person_wait=True)
    async with dm.sessions.begin() as session:
        assert await ready_and_continue(session, tenant_id=dm.tenant_id, request_id=chat.request.id)
    broken = (
        AsyncMock(side_effect=failure)
        if isinstance(failure, Exception)
        else AsyncMock(return_value=failure)
    )
    http: Any = dm.bot.http
    setattr(http, "get_message" if step == "fetch" else "edit_message", broken)
    assert [await dm.poll(), await dm.poll()] == [[ANSWER], []]
    assert broken.await_count == 1, "the card was tried"
    async with dm.sessions() as session:
        wake = await get_continuation(session, idempotency_key=chat.request.id)
    assert wake is not None
    assert (wake.status, wake.skip_reason, wake.attempts) == ("delivered", None, 1)
    assert (await chat.saved()).status == "ready"


async def test_sign_in_wake_does_not_become_an_admin_action_after_mode_changes(dm: Dm) -> None:
    chat = await ask(dm, admin=False)
    async with dm.sessions.begin() as session:
        assert await ready_and_continue(session, tenant_id=dm.tenant_id, request_id=chat.request.id)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
    assert await chat.goes_on() == [ANSWER]
    assert "✓ helper is continuing." in chat.text
    assert "An admin added" not in chat.text and "access is ready" not in chat.text


@pytest.mark.parametrize(
    ("own_level", "expected"),
    [("write", "ready"), ("read", "unavailable"), (None, "waiting"), ("unsettled", "waiting")],
)
async def test_continued_dm_agent_calls_the_request_tool(
    dm: Dm, own_level: str | None, expected: str
) -> None:
    chat = await ask(dm, admin=False, linked=False)
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await github_access.stage_grant(
            session, tenant_id=dm.tenant_id, agent_id=chat.request.agent_id,
            repo_id=701, baseline_access="write", ceiling_access="write",
            granted_by_account_id=dm.rooms.chats["admin"].account_id,
        )  # fmt: skip
        if own_level is not None:
            await pair(
                session, tenant_id=dm.tenant_id, account_id=dm.chat.account_id,
                platform=None, platform_user_id=None, github_user_id=2211,
                login="maya", made_by=dm.chat.account_id,
            )  # fmt: skip
            now = datetime.now(UTC)
            await make_github_repo_facts(
                session, tenant_id=dm.tenant_id, repo_id=701, checked_at=now
            )
            if own_level != "unsettled":
                await make_github_account_access(
                    session, tenant_id=dm.tenant_id, account_id=dm.chat.account_id,
                    repo_id=701, level=own_level, github_user_id=2211, checked_at=now,
                    fresh_until=now + timedelta(hours=1),
                )  # fmt: skip
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 1

    results: list[Any] = []
    sent: list[dict[str, Any]] = []
    fernet = MultiFernet(
        [
            Fernet(secret.get_secret_value().encode())
            for secret in dm.bot.runtime.settings.crypto.keys
        ]
    )
    app_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    app_settings = dm.bot.runtime.settings.github_app.model_copy(
        update={
            "private_key": SecretStr(
                app_key.private_bytes(
                    serialization.Encoding.PEM,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                ).decode()
            )
        }
    )
    settings = dm.bot.runtime.settings.model_copy(update={"github_app": app_settings})
    dm.bot.runtime = replace(
        dm.bot.runtime,
        settings=settings,
        turn_deps=replace(
            dm.bot.runtime.turn_deps,
            settings=settings,
            agent_github_app=app_settings,
            fernet=fernet,
        ),
    )
    runtime = McpRuntime(
        session_factory=dm.sessions,
        client=dm.rooms.turns.anthropic,
        settings=settings,
        deployment_default=dm.bot.runtime.deployment_default,
        fernet=fernet,
    )
    auth = AuthIdentity(
        account_id=dm.chat.account_id, tenant_id=dm.tenant_id,
        role=Role.USER, platform="discord", external_id=str(GUILD),
        platform_user_id=str(MAYA), chat_session_id="scripted-dm-turn",
    )  # fmt: skip

    async def call_tool() -> None:
        async with turn_origin(
            dm.sessions, tenant_id=dm.tenant_id, account_id=dm.chat.account_id,
            platform="discord", parent_channel_id=str(CHANNEL), thread_id=dm.chat.scope_id,
            responder_ma_agent_id=AGENT, responder_name="helper", role=Role.USER,
            sender_foreign=False, shared_channel=False, chat_session_id="scripted-dm-turn",
        ) as origin:  # fmt: skip
            results.append(
                await request_github_access_impl(
                    runtime,
                    auth,
                    origin_context_id=str(origin.id),
                    repo_name=SITE,
                    required_ability="write",
                    remaining_work="Fix the footer of the site",
                )
            )

    class ScriptedStream(httpx.AsyncByteStream):
        def __init__(self, response: httpx.Response) -> None:
            self.response = response

        async def __aiter__(self):  # type: ignore[no-untyped-def]
            await call_tool()
            async for chunk in self.response.aiter_bytes():
                yield chunk

        async def aclose(self) -> None:
            await self.response.aclose()

    transport = dm.rooms.turns.anthropic._client._transport  # type: ignore[attr-defined]
    original = transport.handle_async_request

    async def scripted(request: httpx.Request) -> httpx.Response:
        response = await original(request)
        if request.url.path.endswith("/events/stream"):
            return httpx.Response(
                response.status_code,
                headers=response.headers,
                stream=ScriptedStream(response),
                request=request,
            )
        return response

    def person(number: int) -> dict[str, Any]:
        return {
            "id": str(number), "username": "maya", "discriminator": "0001",
            "global_name": "Maya", "avatar": None, "bot": number == 1, "flags": 0,
        }  # fmt: skip

    async def rest(_client: object, route: discord.http.Route, **kwargs: Any) -> object:
        if route.path == "/guilds/{guild_id}":
            return {
                "id": str(GUILD), "name": "Acme", "owner_id": "1", "roles": [],
                "channels": [], "emojis": [], "features": [],
            }  # fmt: skip
        if route.path == "/guilds/{guild_id}/members/{member_id}":
            return {
                "user": person(MAYA), "roles": [], "joined_at": "2026-01-01T00:00:00+00:00",
                "deaf": False, "mute": False, "flags": 0,
            }  # fmt: skip
        if route.path == "/channels/{channel_id}":
            return {"id": str(CHANNEL), "type": 1, "recipients": [person(MAYA)]}
        if route.path.startswith("/channels/{channel_id}/messages"):
            assert str(route.channel_id) == str(CHANNEL)
            sent.append(kwargs["json"])
            return posted_data()
        raise AssertionError(f"unexpected REST route: {route.method} {route.path}")

    async def login(_client: object, _token: str) -> dict[str, Any]:
        return person(1)

    real_send = httpx.AsyncHTTPTransport.handle_async_request

    async def app_request(
        app_transport: httpx.AsyncHTTPTransport, request: httpx.Request
    ) -> httpx.Response:
        if request.url.host == "api.github.com":
            return httpx.Response(201, json={"token": "installation-token"}, request=request)
        return await real_send(app_transport, request)

    with (
        patch.object(transport, "handle_async_request", scripted),
        patch.object(discord.http.HTTPClient, "request", rest),
        patch.object(discord.http.HTTPClient, "static_login", login),
        patch.object(httpx.AsyncHTTPTransport, "handle_async_request", app_request),
    ):
        assert await dm.poll() == [ANSWER]
    assert len(results) == 1 and results[0].status == expected
    assert "✓ An admin added this repo. helper is continuing." in chat.text
    assert await chat.granted()
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=dm.tenant_id) == 0
    async with dm.sessions() as session:
        original = await lookup_request(session, request_id=chat.request.id)
        wake = await get_continuation(session, idempotency_key=chat.request.id)
        open_rows = await list_asker_requests(
            session, tenant_id=dm.tenant_id, account_id=dm.chat.account_id
        )
    assert original is not None and original.status == "ready" and wake is not None
    assert not any(row.waits_for is None for row in open_rows)
    if own_level == "read":
        assert any("Use another GitHub account" in json.dumps(card) for card in sent)
        assert all("Cancel request" not in json.dumps(card) for card in sent)
        assert open_rows == []
    elif own_level is None:
        assert any("Link GitHub" in json.dumps(card) for card in sent)
        assert any("Cancel request" in json.dumps(card) for card in sent)
        assert len(open_rows) == 1 and open_rows[0].waits_for == "person"
    elif own_level == "unsettled":
        assert any("checking your GitHub access" in json.dumps(card) for card in sent)
        assert all("Link GitHub" not in json.dumps(card) for card in sent)
        assert len(open_rows) == 1 and open_rows[0].waits_for == "person"
    else:
        assert not sent, "the ready row needs no second card"
        assert open_rows == []


async def test_linking_an_account_opens_from_the_card_and_the_link_can_be_renewed(dm: Dm) -> None:
    chat = await ask(dm, ("Link GitHub", "link"), admin=False, linked=False)
    await chat.press("Link GitHub")
    first = chat.buttons["Open GitHub"]
    assert "The link works for 10 minutes." in chat.text and "Server: Acme" in chat.text
    await chat.press("Get a new link")
    assert chat.buttons["Open GitHub"] != first and first.startswith("http")
    assert list(chat.buttons) == ["Open GitHub", "Get a new link", "Cancel request"]


@pytest.mark.usefixtures("servers")
async def test_a_cancelled_request_says_so_on_its_card(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await chat.press("Cancel request")
    assert chat.text == f"### Request cancelled.\nServer: Acme\nRepo: {SITE}" and not chat.buttons
    assert (await chat.saved()).status == "cancelled"


async def test_a_request_nobody_answered_says_so_on_its_card(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    async with dm.sessions.begin() as session:
        await session.execute(EXPIRE)
    asked = chat.components
    await chat.press("Add repo")
    assert STOPPED in chat.text and not chat.buttons, "a press before the poller looked"

    chat.components = asked
    post = dm.bot._post_github_request_expiry  # pyright: ignore[reportPrivateUsage]
    assert await poll_expired_requests_once(dm.sessions, platform="discord", post=post) == 1
    assert STOPPED in chat.text and "Server: Acme" in chat.text and SITE in chat.text, chat.text
    assert not chat.buttons and chat.edited == [(CHANNEL, MESSAGE)] and not chat.posted
    dm.channel.send.assert_not_awaited()


async def test_every_expired_request_of_a_chat_changes_its_own_card(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    async with dm.sessions.begin() as session:
        other = await request_access(
            session,
            tenant_id=dm.tenant_id,
            requester_account_id=dm.chat.account_id,
            requester_platform_user_id=str(MAYA),
            platform="discord",
            parent_channel_id=str(CHANNEL),
            thread_id=dm.chat.scope_id,
            agent_id=uuid.uuid4(),
            ma_agent_id="agent_02",
            agent_name="writer",
            repo_name="acme/docs",
            requested_work="fix a typo",
            is_admin=True,
        )
        await record_delivery(
            session,
            tenant_id=dm.tenant_id,
            request_id=other.id,
            recipient_account_id=dm.chat.account_id,
            platform_user_id=str(MAYA),
            message_id="445",
        )
        await session.execute(EXPIRE)
    post = dm.bot._post_github_request_expiry  # pyright: ignore[reportPrivateUsage]
    await poll_expired_requests_once(dm.sessions, platform="discord", post=post)
    assert set(chat.edited) == {(CHANNEL, MESSAGE), (CHANNEL, 445)}


# --- who may not press, and where a press grants nothing ---


async def _another_person(chat: Chat) -> None:
    await chat.press("Add repo", OTHER)


async def _left(chat: Chat) -> None:
    chat.dm.members[str(MAYA)] = Membership(is_member=False)
    await chat.press("Add repo")


async def _unknown(chat: Chat) -> None:
    chat.dm.members[str(MAYA)] = Membership()
    await chat.press("Add repo")


async def _not_an_admin(chat: Chat) -> None:
    """The stored role still says admin; Discord no longer does."""
    chat.dm.members[str(MAYA)] = Membership(is_member=True, is_admin=False)
    await chat.press("Add repo")


async def _replaced(chat: Chat) -> None:
    await replaced(chat.dm)
    await chat.press("Add repo")


async def _elsewhere(chat: Chat) -> None:
    """The same button on another message of the direct message."""
    async with chat.dm.sessions.begin() as session:
        await session.execute(text("UPDATE github_access_requests SET parent_channel_id = '555'"))
    await chat.press("Add repo")


@pytest.mark.parametrize(
    ("press", "said"),
    [
        (_another_person, "This request is unavailable."),
        (_left, LEFT),
        (_unknown, UNKNOWN),
        (_not_an_admin, "Only a server admin can approve GitHub requests."),
        (_replaced, OVER),
        (_elsewhere, "This request is unavailable."),
    ],
    ids=["another-person", "left", "unknown", "not-an-admin", "replaced", "another-place"],
)
async def test_a_press_that_may_not_grant_grants_nothing_and_says_why_on_the_card(
    dm: Dm, press: Callable[[Chat], Awaitable[None]], said: str
) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    await press(chat)
    assert said in chat.text and "The question" in chat.text, chat.text
    assert "Add repo" in chat.buttons, "the card stays as it was"
    assert not await chat.granted() and (await chat.saved()).status == "open"


async def test_a_card_from_another_server_asks_that_server_who_presses(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        other = await make_tenant(session, platform="discord", workspace_id="222")
        await session.execute(
            text("UPDATE github_access_requests SET tenant_id = :id"), {"id": other.id}
        )
    await chat.press("Add repo")
    assert "This request is unavailable." in chat.text and not await chat.granted()


async def test_a_request_of_a_replaced_conversation_can_still_be_cancelled(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await replaced(dm)
    dm.members[str(MAYA)] = Membership()
    await chat.press("Cancel request")
    assert "Request cancelled." in chat.text and (await chat.saved()).status == "cancelled"


async def test_no_shared_admin_button_works_in_a_direct_message(dm: Dm) -> None:
    chat = await ask(dm)
    await connect(dm, SITE)
    for action in ("review", f"approve:{MESSAGE}", "decline", "hide"):
        await chat.press_id(f"github_request:{chat.request.id}:{action}")
    assert not await chat.granted() and (await chat.saved()).status == "open"


# --- the sign-in card of a connection nobody's request waits for ---


@pytest.mark.parametrize(("card_is_there", "cached"), [(True, True), (True, False), (False, True)])
async def test_a_connection_made_from_a_direct_message_says_so_there(
    dm: Dm, card_is_there: bool, cached: bool
) -> None:
    chat = await ask(dm)
    if not cached:
        dm.bot._connection._guilds = {}  # pyright: ignore[reportPrivateUsage]
    async with dm.sessions.begin() as session:
        await session.execute(text("DELETE FROM github_access_requests"))
        token = await mint_invitation(
            session,
            tenant_id=dm.tenant_id,
            requester_account_id=dm.chat.account_id,
            requester_label="Maya",
            requester_platform_user_id=str(MAYA),
            workspace_label="Acme",
            verified_platform_admin=True,
            origin_platform="discord",
            origin_parent_channel_id=str(CHANNEL),
            origin_thread_id=dm.chat.scope_id,
        )
    url = f"https://daimon.example/oauth/github/connect/{token}"
    button = discord.ui.Button[Any](label="Connect GitHub", url=url)
    asked = card_view(
        "Connect GitHub", footer="Server: Acme", controls=card_rows([button])
    ).to_components()
    if card_is_there:
        chat.components = asked
    await confirm(dm, url, SITE)
    said = chat.text if card_is_there else "\n".join(chat.posted)
    assert f"Connected {SITE}. Ready." in said and "Server: Acme" in said, said
    assert len(chat.posted) == (0 if card_is_there else 1) and "Connect GitHub" not in chat.buttons
