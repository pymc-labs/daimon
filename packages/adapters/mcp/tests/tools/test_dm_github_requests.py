"""`request_github_access` in a direct message: one card for the asker, and a true answer.

The rows, the card and the tool are real; Discord and Slack are fakes at their HTTP edge. What a
press on the card does is tested with the Discord adapter.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

import discord.http
import pytest
from aioresponses import CallbackResult, aioresponses
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_request_delivery import (
    deliver_private_request_card,
    deliver_shared_admin_card,
)
from daimon.adapters.mcp.tools.github_requests import (
    GitHubRequestResult,
    request_github_access_impl,
)
from daimon.core.github_credentials import encrypt_token
from daimon.core.github_request_cards import RequestCard
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.domain import FeatureTarget, TurnOriginRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import lookup_request
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.factories import make_platform_principal, make_tenant, make_tenant_github_repo
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_own_dm_cards import _github_runtime, _turn, _words
from .test_own_dm_cards import chat as chat

SITE = "acme/site"
STEP = (
    "Ask an admin of this server to run /github connect there and add acme/site to Researcher. "
    "Researcher goes on here by itself once it is added."
)


@dataclass
class Dm:
    """Maya's direct message: the cards in it, each as it reads now."""

    runtime: McpRuntime
    auth: AuthIdentity
    origin: TurnOriginRow
    cards: dict[str, dict[str, Any]] = field(default_factory=dict[str, dict[str, Any]])

    async def ask(self, repo: str = SITE) -> GitHubRequestResult:
        return await request_github_access_impl(
            self.runtime, self.auth, origin_context_id=str(self.origin.id), repo_name=repo,
            required_ability="write", remaining_work="Fix the footer of the site",
        )  # fmt: skip

    def words(self, card: str = "9101") -> str:
        return _words(self.cards[card])

    def buttons(self, card: str = "9101") -> dict[str, str]:
        found = re.findall(
            r'"custom_id": "github_request:[^:"]+:(\w+)"[^}]*?"label": "([^"]+)"',
            json.dumps(self.cards[card], sort_keys=True),
        )
        return {label: action for action, label in found}


@pytest.fixture
async def dm(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], chat: Any
) -> Dm:
    auth, origin = await _turn(db_session)
    made = Dm(_github_runtime(db_session_factory, auth.tenant_id), auth, origin)
    first: Callable[..., Any] = chat.handler

    async def handler(route: discord.http.Route, kwargs: dict[str, Any]) -> object:
        if route.method == "PATCH":
            made.cards[str(route.url).rpartition("/")[2]] = kwargs["json"]
            return {**sent, "components": kwargs["json"]["components"]}
        answer = await first(route, kwargs)
        if route.method == "POST":
            number = str(9101 + len(made.cards))
            made.cards[number] = kwargs["json"]
            answer = {**answer, "id": number}
            sent.update(answer)
        return answer

    sent: dict[str, Any] = {}
    chat.handler = handler
    return made


def admin(dm: Dm) -> None:
    dm.auth = replace(dm.auth, is_admin=True, is_platform_admin=True)


async def connect(dm: Dm, *, granted: bool = False) -> None:
    async with dm.runtime.session_factory.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=701, account_login="acme", repo_full_names=[SITE]
        )
        await make_tenant_github_repo(
            session, tenant_id=dm.auth.tenant_id, repo_id=701, full_name=SITE, installation_id=701
        )
        if granted:
            await github_access.stage_grant(
                session, tenant_id=dm.auth.tenant_id, repo_id=701,
                agent_id=derive_agent_uuid(
                    tenant_id=dm.auth.tenant_id, ma_agent_id=dm.origin.responder_ma_agent_id
                ),
                baseline_access="none", ceiling_access="write", granted_by_account_id=None,
            )  # fmt: skip


async def link(dm: Dm) -> None:
    """Maya has signed in to GitHub."""
    assert dm.runtime.fernet is not None
    async with dm.runtime.session_factory.begin() as session:
        await save_verified_link(
            session, intent_account_id=dm.auth.account_id, platform="discord",
            platform_user_id="42", github_user_id=42, login="maya", access_token="a",
            refresh_token="r", expires_in=3600, refresh_expires_in=7200, fernet=dm.runtime.fernet,
        )  # fmt: skip


async def test_an_admin_gets_one_card_that_names_the_server_and_the_repo(dm: Dm) -> None:
    admin(dm)
    result = await dm.ask()
    assert (result.status, result.message) == ("waiting", ""), "the card says it all"
    assert list(dm.cards) == ["9101"]
    assert "Server: Acme" in dm.words() and SITE in dm.words() and "<@" not in dm.words()
    assert dm.buttons() == {"Connect and add": "connect", "Cancel request": "cancel"}

    assert (await dm.ask()).status == "waiting"
    assert list(dm.cards) == ["9101"], "asked again, it is the same card"


async def test_an_admin_whose_server_has_the_repo_can_add_it_at_once(dm: Dm) -> None:
    admin(dm)
    await connect(dm)
    await dm.ask()
    assert dm.buttons() == {"Add repo": "approve", "Cancel request": "cancel"}


async def test_a_member_reads_which_admin_step_is_needed_and_no_admin_is_asked(dm: Dm) -> None:
    await connect(dm)
    result = await dm.ask()
    assert result.status == "no_admin"
    assert result.message == ("I haven't asked an admin. The card here says what to ask one for.")
    assert list(dm.cards) == ["9101"], "no second card, for an admin or anyone"
    assert "No admin was asked." in dm.words() and STEP in dm.words(), dm.words()
    assert "connected" not in dm.words(), "no more about the repo than a server tells"
    assert dm.buttons() == {"Cancel request": "cancel"}

    assert result.request_id is not None
    assert not await deliver_shared_admin_card(
        dm.runtime, tenant_id=dm.auth.tenant_id, request_id=result.request_id,
        platform="discord", workspace_id="111", admin_user_ids=["7"],
    )  # fmt: skip
    assert list(dm.cards) == ["9101"], "whoever asks for one"


@pytest.mark.parametrize("place", ["direct message", "thread"])
async def test_a_member_whose_agent_has_the_repo_goes_on_at_once(dm: Dm, place: str) -> None:
    if place == "thread":
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(text("UPDATE turn_origins SET thread_id = '555'"))
    await connect(dm, granted=True)
    await link(dm)
    result = await dm.ask()
    assert (result.status, dm.cards) == ("ready", {}), "there is nothing to ask an admin for"


async def test_a_member_without_own_access_does_not_learn_that_the_server_has_the_repo(
    dm: Dm,
) -> None:
    await link(dm)
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
    await dm.ask()
    unknown = dm.words()
    assert "Your own GitHub account needs access to the repo too." in unknown, unknown
    await connect(dm, granted=True)
    assert (await dm.ask()).status == "no_admin" and dm.words() == unknown


async def test_a_card_that_could_not_be_posted_is_not_promised(dm: Dm, chat: Any) -> None:
    chat.member = 10007  # Maya left the server
    result = await dm.ask()
    assert result.message == f"I haven't asked an admin. {STEP}"
    admin(dm)
    assert "couldn't show you the GitHub card" in (await dm.ask()).message
    assert dm.cards == {}


async def test_a_person_who_must_link_github_gets_the_button_on_the_card(dm: Dm) -> None:
    await connect(dm, granted=True)
    result = await dm.ask()
    assert result.status == "personal_link"
    assert result.message == "Link your GitHub account from the card here. I'll go on after that."
    assert "Server: Acme" in dm.words() and "Link GitHub so Daimon can check" in dm.words()
    assert dm.buttons() == {"Link GitHub": "link", "Cancel request": "cancel"}


async def test_asking_for_another_repo_ends_the_first_card(dm: Dm) -> None:
    await dm.ask()
    await dm.ask("acme/docs")
    assert "You asked for another repo instead." in dm.words()
    assert dm.buttons() == {}, "nothing is left to press on it"
    assert "acme/docs" in dm.words("9102")


async def test_the_daily_limit_does_not_say_an_admin_was_asked(dm: Dm) -> None:
    for number in range(3):
        await dm.ask(f"acme/repo-{number}")
    assert (await dm.ask()).message == (
        "That is all your GitHub requests for today. No admin was asked."
    )


async def test_the_page_that_links_an_account_changes_the_card_without_a_turn(dm: Dm) -> None:
    """The OAuth page has no turn to post by: it may change the card, never post one."""
    request_id = (await dm.ask()).request_id
    assert request_id is not None

    async def show(on: uuid.UUID) -> bool:
        return await deliver_private_request_card(
            dm.runtime, tenant_id=dm.auth.tenant_id, platform="discord", workspace_id="111",
            request_id=on, recipient_account_id=dm.auth.account_id, platform_user_id="42",
            card=RequestCard("✓ Linked as @maya", None),
        )  # fmt: skip

    assert await show(request_id)
    assert "Linked as" in dm.words() and "Server: Acme" in dm.words() and dm.buttons() == {}
    assert list(dm.cards) == ["9101"]


@pytest.mark.parametrize("is_admin", [True, False])
async def test_a_slack_direct_message_is_named_as_no_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    is_admin: bool,
) -> None:
    auth, origin = await _turn(db_session)
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T1")
    maya = await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant
    )
    runtime = _github_runtime(db_session_factory, tenant.id)
    assert runtime.fernet is not None
    await upsert_slack_bot_token(
        db_session, team_id="T1", encrypted_token=encrypt_token(runtime.fernet, "xoxb-test")
    )
    await db_session.execute(
        text(
            "UPDATE turn_origins SET tenant_id = :tenant, account_id = :account, "
            "platform = 'slack', parent_channel_id = 'D1' WHERE id = :id"
        ),
        {"tenant": tenant.id, "account": maya.account_id, "id": origin.id},
    )
    await db_session.commit()
    auth = replace(
        auth, tenant_id=tenant.id, account_id=maya.account_id, platform="slack",
        external_id="T1", platform_user_id="U1", is_admin=is_admin, is_platform_admin=is_admin,
    )  # fmt: skip
    posts: list[dict[str, Any]] = []

    def posted(_url: object, **kwargs: Any) -> CallbackResult:
        posts.append(kwargs["json"])
        return CallbackResult(payload={"ok": True, "message_ts": "5.1"})

    with aioresponses() as slack:
        mock: Any = slack
        for method in ("chat.postEphemeral", "chat.postMessage"):
            mock.post(f"https://slack.com/api/{method}", callback=posted, repeat=True)
        result = await Dm(runtime, auth, origin).ask()
    [post] = posts
    assert (post["channel"], post["user"]) == ("D1", "U1") and not post.get("thread_ts"), post
    if is_admin:
        assert result.message == ""
    else:
        assert result.status == "no_admin" and "to run /github and add acme/site" in str(post)
    assert result.request_id is not None
    async with db_session_factory() as session:
        saved = await lookup_request(session, request_id=result.request_id)
    assert saved is not None and saved.admin_card_message_id is None
