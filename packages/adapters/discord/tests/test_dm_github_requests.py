"""A GitHub access request in a direct message: one card, from the question to the answer.

Every row is real: the request, the grant, the conversation, the queued work. Only Discord and
the agent's model are fakes; the tool that posts the card is tested with the MCP adapter.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock

import discord
import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.discord.agent_setup.github_card_ui import github_card
from daimon.adapters.discord.agent_setup.github_requests import handle_request_card
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.discord.dm_github_requests import show_settled
from daimon.core.config import CryptoSettings, GithubAppSettings
from daimon.core.discord_card import component_text
from daimon.core.github_connect_delivery import poll_once
from daimon.core.github_request_expiry import (
    poll_expired_requests_once,
    poll_settled_dm_requests_once,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import Membership
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    lookup_request,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_connect import digest, mint_invitation
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.github_request_actions import (
    finish_confirmed_requests,
    go_on_with_granted_dms,
)
from daimon.testing.connect_contract import AGENT, ANSWER
from daimon.testing.factories import (
    make_github_account_access,
    make_github_repo_facts,
    make_tenant,
    make_tenant_github_repo,
)
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text

from .test_own_dm_cards import (
    CHANNEL,
    LEFT,
    MAYA,
    MESSAGE,
    OTHER,
    OVER,
    UNKNOWN,
    Dm,
    posted_data,
    replaced,
)
from .test_own_dm_cards import dm as dm

SITE = "acme/site"


@pytest.mark.parametrize("presser", [MAYA, OTHER])
async def test_personal_denial_recovery_button_in_direct_message(dm: Dm, presser: int) -> None:
    settings = dm.bot.runtime.settings
    dm.bot.runtime = replace(
        dm.bot.runtime,
        settings=settings.model_copy(
            update={
                "mcp": settings.mcp.model_copy(update={"app_root_url": HttpUrl("https://mcp.test")})
            }
        ),
    )
    view = github_card("Use another GitHub account.")
    interaction = dm.interaction(presser, view)
    interaction.data = {"custom_id": f"github_person_link:{dm.chat.account_id}"}
    assert await handle_request_card(interaction, dm.bot.runtime)
    shown = "\n".join(dm.edits)
    if presser == MAYA:
        assert "Server: Acme" in shown and "Link GitHub" in shown
    else:
        assert "Link GitHub" not in shown


ADDED = "✓ Added. helper is continuing."
READY = "✓ GitHub access is ready. helper is continuing."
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

    async def press_id(self, custom_id: str, user: int = MAYA) -> None:
        view = discord.ui.LayoutView.from_message(_message(self))
        it = self.dm.interaction(user, view)
        it.data = {"custom_id": custom_id}
        it.user.display_name = "Maya"

        async def shown(**sent: Any) -> None:
            self.components = sent["view"].to_components()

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
    server: uuid.UUID | None = None,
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
            agent_name="helper",
            repo_name=SITE,
            requested_work="fix the footer",
            is_admin=admin,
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
    view = card_view("The question", controls=card_rows(controls))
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


async def test_an_admin_adds_a_connected_repo_and_the_agent_goes_on(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await connect(dm, SITE)
    await chat.press("Add repo")
    assert ADDED in chat.text and "Server: Acme" in chat.text and SITE in chat.text, chat.text
    assert not chat.buttons and await chat.granted()
    assert await chat.goes_on() == [ANSWER], "the agent answers in the same direct message"
    assert ADDED in chat.text and not chat.posted and not dm.notices


async def test_an_admin_connects_a_repo_on_the_same_card_and_the_agent_goes_on(dm: Dm) -> None:
    chat = await ask(dm, ("Connect and add", "connect"))
    await chat.press("Connect and add")
    assert list(chat.buttons) == ["Connect GitHub", "Cancel request"]
    assert "Server: Acme" in chat.text and SITE in chat.text, chat.text
    assert not await chat.granted(), "GitHub has not confirmed anything yet"

    await confirm(dm, chat.buttons["Connect GitHub"], SITE)
    assert await chat.granted()
    assert await chat.goes_on() == [ANSWER]
    assert READY in chat.text and not chat.buttons, chat.text
    assert set(chat.edited) == {(CHANNEL, MESSAGE)} and not chat.posted and not dm.notices


async def test_an_admin_who_connected_another_repo_is_asked_again_on_the_card(dm: Dm) -> None:
    chat = await ask(dm, ("Connect and add", "connect"))
    await chat.press("Connect and add")
    await confirm(dm, chat.buttons["Connect GitHub"], "acme/other")
    assert f"Let helper use {SITE}?" in chat.text, chat.text
    assert "You connected acme/other only." in chat.text and "Server: Acme" in chat.text
    assert list(chat.buttons) == ["Connect and add", "Cancel request"]
    assert not await chat.granted() and not chat.posted

    await chat.press("Connect and add")
    assert "Connect GitHub" in chat.buttons, "and can go on from there"


async def test_a_member_whose_repo_an_admin_added_in_the_server_goes_on(dm: Dm) -> None:
    chat = await ask(dm, admin=False)
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session) == 0, "nobody added it yet"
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
        assert await go_on_with_granted_dms(session) == 1
        assert await go_on_with_granted_dms(session) == 0, "and only once"
    assert await chat.goes_on() == [ANSWER]
    assert READY in chat.text and not chat.buttons and not chat.posted, chat.text


@pytest.mark.parametrize(
    ("own_level", "limit", "outcome", "word", "button"),
    [
        ("read", "write", "refused", "doesn't have access", "Use another GitHub account"),
        ("write", "read", "limit", "team's limit", None),
    ],
)
async def test_granted_dm_settles_person_outcome_on_its_card(
    dm: Dm, own_level: str, limit: str, outcome: str, word: str, button: str | None
) -> None:
    chat = await ask(dm, admin=False)
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=dm.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        now = datetime.now(UTC)
        await make_github_repo_facts(session, tenant_id=dm.tenant_id, repo_id=701, checked_at=now)
        await make_github_account_access(
            session,
            tenant_id=dm.tenant_id,
            account_id=chat.request.requester_account_id,
            repo_id=701,
            level=own_level,
            checked_at=now,
            github_user_id=2211,
        )
        if limit == "read":
            await session.execute(
                text("UPDATE tenant_github_repos SET max_access = 'read' WHERE repo_id = 701")
            )
        await github_access.stage_grant(
            session,
            tenant_id=dm.tenant_id,
            agent_id=chat.request.agent_id,
            repo_id=701,
            baseline_access="none",
            ceiling_access="write",
            granted_by_account_id=dm.rooms.chats["admin"].account_id,
        )
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session) == 1
    saved = await chat.saved()
    assert saved.status == "cancelled" and saved.dm_settled_outcome == outcome
    assert (
        await poll_settled_dm_requests_once(
            dm.sessions,
            platform="discord",
            post=lambda request: show_settled(dm.bot, dm.bot.runtime, request),
        )
        == 1
    )
    assert word in chat.text and "Server: Acme" in chat.text
    assert (button in chat.buttons) if button else not chat.buttons
    assert "Cancel request" not in chat.buttons
    assert not chat.posted


async def test_granted_dm_without_a_held_person_answer_starts_a_fetch(dm: Dm) -> None:
    chat = await ask(dm, admin=False)
    original_card = (chat.text, dict(chat.buttons))
    await connect(dm, SITE)
    async with dm.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=dm.tenant_id,
            target=FeatureTarget("workspace"),
            key="github_user_access",
            value="on",
            set_by=None,
            surface="cli",
        )
        await github_access.stage_grant(
            session,
            tenant_id=dm.tenant_id,
            agent_id=chat.request.agent_id,
            repo_id=701,
            baseline_access="none",
            ceiling_access="write",
            granted_by_account_id=dm.rooms.chats["admin"].account_id,
        )
    needs_fetch: list[AccessRequest] = []
    async with dm.sessions.begin() as session:
        assert await go_on_with_granted_dms(session, needs_fetch=needs_fetch) == 0
    assert [row.id for row in needs_fetch] == [chat.request.id]
    assert (await chat.saved()).status == "open"
    assert (chat.text, chat.buttons) == original_card


async def test_linking_an_account_opens_from_the_card_and_the_link_can_be_renewed(dm: Dm) -> None:
    chat = await ask(dm, ("Link GitHub", "link"), admin=False, linked=False)
    await chat.press("Link GitHub")
    first = chat.buttons["Open GitHub"]
    assert "The link works for 10 minutes." in chat.text and "Server: Acme" in chat.text
    await chat.press("Get a new link")
    assert chat.buttons["Open GitHub"] != first and first.startswith("http")
    assert list(chat.buttons) == ["Open GitHub", "Get a new link", "Cancel request"]


async def test_a_cancelled_request_says_so_on_its_card(dm: Dm) -> None:
    chat = await ask(dm, ("Add repo", "approve"))
    await chat.press("Cancel request")
    assert "Request cancelled." in chat.text and not chat.buttons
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


@pytest.mark.parametrize("card_is_there", [True, False])
async def test_a_connection_made_from_a_direct_message_says_so_there(
    dm: Dm, card_is_there: bool
) -> None:
    chat = await ask(dm)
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
    asked = card_view("Connect GitHub", controls=card_rows([button])).to_components()
    if card_is_there:
        chat.components = asked
    await confirm(dm, url, SITE)
    said = chat.text if card_is_there else "\n".join(chat.posted)
    assert f"Connected {SITE}. Ready." in said and "Server: Acme" in said, said
    assert len(chat.posted) == (0 if card_is_there else 1) and "Connect GitHub" not in chat.buttons
