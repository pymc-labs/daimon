"""`request_github_access` in a direct message: one card for the asker, and a true answer.

The rows, the card and the tool are real; Discord and Slack are fakes at their HTTP edge. What a
press on the card does is tested with the Discord adapter.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import html
import json
import re
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

import asyncpg
import discord.http
import httpx
import pytest
from aiohttp import ClientConnectionError
from aioresponses import CallbackResult, aioresponses
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.oauth_github_personal import build_personal_link_routes
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_request_delivery import (
    deliver_private_request_card,
    deliver_shared_admin_card,
)
from daimon.adapters.mcp.tools.github_requests import (
    GitHubRequestResult,
    request_github_access_impl,
)
from daimon.adapters.scheduler.github_requests_resume import resume_github_requests
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.config import HubSettings
from daimon.core.continuity.continuation import HumanMessage, RecentMessages
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.github_credentials import encrypt_token
from daimon.core.github_request_cards import RequestCard
from daimon.core.github_request_decisions import approve_connected
from daimon.core.integration_views import load_github_overview
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_access, github_app_installations, github_request_actions
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, Role, TaskContinuationRow, TurnOriginRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    _thread_lock_key,
    cancel_request,
    claim_due_expiry_group,
    get_delivery,
    grant_wake_key,
    list_asker_requests,
    lookup_request,
    request_access,
)
from daimon.core.stores.github_linked_request_outcomes import commit_linked_request
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.github_person_identity import pair, unpair_person
from daimon.core.stores.github_personal_links import mint_link
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.task_continuations import get_continuation, record_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import create_origin, delete_origin, get_active_origin
from daimon.core.turn_origin import turn_origin
from daimon.testing.factories import (
    make_account,
    make_agent_github_grant,
    make_broken_github_sign_in,
    make_github_account_access,
    make_github_repo_facts,
    make_platform_principal,
    make_tenant,
    make_tenant_github_repo,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

from .test_own_dm_cards import _github_runtime, _turn, _words
from .test_own_dm_cards import chat as chat

SITE = "acme/site"
#: The platform never answered: neither error is the platform's own refusal.
UNREACHABLE = [
    pytest.param(TimeoutError(), id="timeout"),
    pytest.param(ClientConnectionError("gone"), id="disconnected"),
]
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

    async def ask(
        self, repo: str = SITE, *, work: str = "Fix the footer of the site"
    ) -> GitHubRequestResult:
        return await request_github_access_impl(
            self.runtime, self.auth, origin_context_id=str(self.origin.id), repo_name=repo,
            required_ability="write", remaining_work=work,
        )  # fmt: skip

    def words(self, card: str = "9101") -> str:
        return _words(self.cards[card])

    def buttons(self, card: str = "9101") -> dict[str, str]:
        """Every button on the card: its label, and the action it runs or the page it opens."""
        found: dict[str, str] = {}
        todo: list[Any] = [self.cards[card]]
        while todo:
            node = todo.pop()
            if isinstance(node, list):
                todo.extend(cast("list[Any]", node))
            elif isinstance(node, dict):
                part = cast("dict[str, Any]", node)
                todo.extend(part.values())
                if part.get("type") == discord.ComponentType.button.value:
                    assert part["label"] not in found, "two buttons read the same"
                    target = str(part.get("url") or part["custom_id"])
                    found[part["label"]] = re.sub(r"^github_request:[^:]+:", "", target)
        return found


@pytest.fixture
async def dm(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], chat: Any
) -> Dm:
    auth, origin = await _turn(db_session)
    return _capture_dm(db_session_factory, chat, auth, origin)


@pytest.fixture
async def person_dm(committing_sessionmaker: async_sessionmaker[AsyncSession], chat: Any) -> Dm:
    async with committing_sessionmaker() as session:
        auth, origin = await _turn(session)
    return _capture_dm(committing_sessionmaker, chat, auth, origin)


def _capture_dm(
    sessions: async_sessionmaker[AsyncSession], chat: Any, auth: AuthIdentity, origin: TurnOriginRow
) -> Dm:
    made = Dm(_github_runtime(sessions, auth.tenant_id), auth, origin)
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


async def _saved_with_card(dm: Dm, result: GitHubRequestResult, message_id: str | None) -> None:
    """The request waits, and only a card that was posted has a delivery row."""
    assert result.request_id is not None
    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=result.request_id)
        delivery = await get_delivery(
            session,
            tenant_id=dm.auth.tenant_id,
            request_id=result.request_id,
            recipient_account_id=dm.auth.account_id,
        )
    assert saved is not None and saved.status == "open"
    assert (delivery.message_id if delivery else None) == message_id


async def admin(dm: Dm) -> None:
    """The asker is an admin, whom the turn they write in stores as one."""
    dm.auth = replace(dm.auth, is_admin=True, is_platform_admin=True)
    async with dm.runtime.session_factory.begin() as session:
        await set_role(session, dm.auth.account_id, Role.ADMIN)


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


async def person_mode(dm: Dm) -> None:
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip


async def _on_admin_wait(dm: Dm, *, room: bool = False) -> None:
    await person_mode(dm)
    await link(dm)
    if room:
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(
                text("UPDATE turn_origins SET thread_id = '555' WHERE id = :id"),
                {"id": dm.origin.id},
            )


async def _room_with_visible_admin(dm: Dm, chat: Any) -> None:
    await _on_admin_wait(dm, room=True)
    chat.type = 11
    chat.guild_roles = [
        {
            "id": "111",
            "name": "@everyone",
            "permissions": "1024",
            "position": 0,
            "color": 0,
            "hoist": False,
            "managed": False,
            "mentionable": False,
            "flags": 0,
        }
    ]
    async with dm.runtime.session_factory.begin() as session:
        tenant = await get_tenant(session, dm.auth.tenant_id)
        assert tenant is not None
        admin_account = await make_account(session, tenant=tenant)
        await session.execute(
            text("UPDATE accounts SET role = 'admin' WHERE id = :id"), {"id": admin_account.id}
        )
        await make_platform_principal(
            session, platform="discord", external_id="88", tenant=tenant,
            account=admin_account,
        )  # fmt: skip


@pytest.mark.parametrize("room", [False, True])
async def test_on_admin_wait_without_a_notified_admin_uses_its_card_words(
    person_dm: Dm, room: bool
) -> None:
    dm = person_dm
    await _on_admin_wait(dm, room=room)
    result = await dm.ask()
    assert result.status == "no_admin"
    assert "I've asked an admin" not in result.message
    assert ("No admin can see" if room else "I haven't asked an admin") in result.message


async def test_on_room_admin_mention_cap_does_not_claim_an_admin_was_asked(
    person_dm: Dm, chat: Any
) -> None:
    dm = person_dm
    await _room_with_visible_admin(dm, chat)
    async with dm.runtime.session_factory.begin() as session:
        tenant = await get_tenant(session, dm.auth.tenant_id)
        assert tenant is not None
        for number in range(3):
            prior_asker = await make_account(session, tenant=tenant)
            prior = await request_access(
                session, tenant_id=dm.auth.tenant_id, requester_account_id=prior_asker.id,
                requester_platform_user_id=str(100 + number), platform="discord",
                parent_channel_id=dm.origin.parent_channel_id, thread_id="555",
                agent_id=uuid.uuid4(), ma_agent_id=f"prior-{number}", agent_name="Helper",
                repo_name=f"acme/prior-{number}", requested_work="Continue task", is_admin=False,
            )  # fmt: skip
            await session.execute(
                text("UPDATE github_access_requests SET admin_notified_at = now() WHERE id = :id"),
                {"id": prior.id},
            )
    result = await dm.ask()
    assert result.status == "no_admin"
    assert result.message == "The request was posted without notifying an admin."
    assert dm.words("9102") == "### The request was posted without notifying an admin."


@pytest.mark.parametrize("post_error", [pytest.param(None, id="refused"), *UNREACHABLE])
async def test_on_room_failed_admin_card_does_not_claim_an_admin_was_asked(
    person_dm: Dm, chat: Any, post_error: Exception | None
) -> None:
    dm = person_dm
    await _room_with_visible_admin(dm, chat)
    chat.fail_posts, chat.post_error = 1, post_error
    result = await dm.ask()
    assert chat.fail_posts == 0
    assert result.status == "no_admin"
    assert result.message == "No admin is available. Ask an admin to run /github."
    assert result.request_id is not None
    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=result.request_id)
    assert saved is not None and saved.status == "open"
    assert (saved.admin_card_message_id, saved.admin_notified_at) == (None, None)


@pytest.mark.parametrize("room", [False, True])
async def test_on_admin_gets_approval_card_and_failed_post_fallback(
    person_dm: Dm, chat: Any, room: bool
) -> None:
    dm = person_dm
    await _on_admin_wait(dm, room=room)
    await admin(dm)
    first = await dm.ask()
    assert first.status == "waiting"
    if room:
        assert "couldn't show you the GitHub card" in first.message
    else:
        assert first.message == "" and "Connect and add" in json.dumps(dm.cards)
    chat.member = 10007
    second = await dm.ask("acme/other")
    assert "couldn't show you the GitHub card" in second.message


async def test_on_dm_admin_wait_daily_cap_and_confirmation_reask(person_dm: Dm) -> None:
    dm = person_dm
    await _on_admin_wait(dm)
    for number in range(3):
        await dm.ask(f"acme/repo-{number}")
    assert (
        await dm.ask()
    ).message == "That is all your GitHub requests for today. No admin was asked."

    async with dm.runtime.session_factory.begin() as session:
        await session.execute(
            text(
                "UPDATE github_access_requests SET status = 'waiting_github' WHERE thread_id = :thread AND status = 'open'"
            ),
            {"thread": dm.origin.thread_id},
        )
    cards = dict(dm.cards)
    result = await dm.ask("acme/repo-2")
    assert result.message == "The card here still waits for you to confirm on GitHub."
    assert dm.cards == cards


@pytest.mark.parametrize(
    ("case", "sentence", "buttons"),
    [
        ("no_tie", "Link GitHub so Daimon can check", ("Link GitHub", "Cancel request")),
        ("broken", "Your GitHub link stopped working", ("Link GitHub", "Cancel request")),
        ("checking", "Daimon is checking your GitHub access", ("Cancel request",)),
        ("refused", "This GitHub account doesn't have access", ("Use another GitHub account",)),
    ],
)
@pytest.mark.parametrize(
    ("can_post", "post_error"),
    [
        pytest.param(True, None, id="posted"),
        pytest.param(False, None, id="refused"),
        *(pytest.param(False, *error.values, id=error.id) for error in UNREACHABLE),
    ],
)
async def test_person_rows_use_the_own_dm_card_and_keep_the_tool_answer(
    person_dm: Dm,
    chat: Any,
    case: str,
    sentence: str,
    buttons: tuple[str, ...],
    can_post: bool,
    post_error: Exception | None,
) -> None:
    dm = person_dm
    await person_mode(dm)
    if case == "broken":
        async with dm.runtime.session_factory.begin() as session:
            await make_broken_github_sign_in(
                session, account_id=dm.auth.account_id, platform="discord", platform_user_id="42"
            )
    elif case in ("checking", "refused"):
        async with dm.runtime.session_factory.begin() as session:
            await pair(
                session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
                platform=None, platform_user_id=None, github_user_id=42, login="maya",
                made_by=dm.auth.account_id,
            )  # fmt: skip
        if case == "checking":
            await connect(dm, granted=True)
            async with dm.runtime.session_factory.begin() as session:
                await make_github_repo_facts(
                    session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=datetime.now(UTC)
                )
            dm.runtime = replace(dm.runtime, fernet=None)
        if case == "refused":
            await connect(dm, granted=True)
            now = datetime.now(UTC)
            async with dm.runtime.session_factory.begin() as session:
                await make_github_repo_facts(
                    session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
                )
                await make_github_account_access(
                    session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
                    repo_id=701, level="read", checked_at=now,
                    fresh_until=now + timedelta(hours=1),
                )  # fmt: skip
    if post_error is not None:
        chat.fail_posts, chat.post_error = 1, post_error
    elif not can_post:
        chat.member = 10007
    result = await dm.ask()
    if can_post:
        assert list(dm.cards) == ["9101"]
        words = dm.words()
        assert sentence in words and "Server: Acme" in words and SITE in words
        raw = json.dumps(dm.cards["9101"])
        assert all(button in raw for button in buttons)
        assert ("Cancel request" in raw) == (case != "refused")
    else:
        assert dm.cards == {}
    expected_message = (
        "Their GitHub account doesn't have the access this request needs."
        if case == "refused"
        else "Still checking their GitHub access. The request continues when the check is done."
        if case == "checking"
        else "I couldn't show you the card to link GitHub. Run /github home to link your account. I'll go on after that."
        if not can_post
        else "I've asked them to link GitHub. The request continues when they have."
    )
    assert result.message == expected_message, (
        "a failed post must still give the agent the row's sentence"
    )
    assert chat.fail_posts == 0
    if case != "refused":
        await _saved_with_card(dm, result, "9101" if can_post else None)
    if case == "refused":
        assert "doesn't have the access" in result.message
        async with dm.runtime.session_factory() as session:
            assert (
                await list_asker_requests(
                    session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id
                )
                == []
            )


@pytest.mark.parametrize("can_post", [True, False])
@pytest.mark.parametrize("kind", ["missing_agent_repo", "grant_too_low"])
async def test_on_admin_wait_in_a_dm_asks_nobody(
    person_dm: Dm, chat: Any, can_post: bool, kind: str
) -> None:
    dm = person_dm
    await person_mode(dm)
    async with dm.runtime.session_factory.begin() as session:
        await pair(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            platform=None, platform_user_id=None, github_user_id=42, login="maya",
            made_by=dm.auth.account_id,
        )  # fmt: skip
    if kind == "grant_too_low":
        await connect(dm)
        now = datetime.now(UTC)
        async with dm.runtime.session_factory.begin() as session:
            await github_access.stage_grant(
                session, tenant_id=dm.auth.tenant_id, repo_id=701,
                agent_id=derive_agent_uuid(
                    tenant_id=dm.auth.tenant_id,
                    ma_agent_id=dm.origin.responder_ma_agent_id,
                ),
                baseline_access="none", ceiling_access="read", granted_by_account_id=None,
            )  # fmt: skip
            await make_github_repo_facts(
                session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
            )
            await make_github_account_access(
                session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
                repo_id=701, level="write", checked_at=now,
                fresh_until=now + timedelta(hours=1),
            )  # fmt: skip
    if not can_post:
        chat.member = 10007
    result = await dm.ask()
    assert result.status == "no_admin"
    assert result.message.startswith("I haven't asked an admin.")
    if can_post:
        assert "Server: Acme" in dm.words() and SITE in dm.words()
        assert "Your own GitHub account needs access" in dm.words()
        assert dm.buttons() == {"Cancel request": "cancel"}
        assert result.message == "I haven't asked an admin. The card here says what to ask one for."
    else:
        assert dm.cards == {} and "Ask an admin" in result.message


async def test_an_admin_gets_one_card_that_names_the_server_and_the_repo(dm: Dm) -> None:
    await admin(dm)
    result = await dm.ask()
    assert (result.status, result.message) == ("waiting", ""), "the card says it all"
    assert list(dm.cards) == ["9101"]
    assert "Server: Acme" in dm.words() and SITE in dm.words() and "<@" not in dm.words()
    assert dm.buttons() == {"Connect and add": "connect", "Cancel request": "cancel"}

    assert (await dm.ask()).status == "waiting"
    assert list(dm.cards) == ["9101"], "asked again, it is the same card"


async def test_an_admin_whose_server_has_the_repo_can_add_it_at_once(dm: Dm) -> None:
    await admin(dm)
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


async def test_a_member_whose_own_access_is_unconfirmed_is_told_of_the_check_and_not_that_the_repo_is_connected(
    person_dm: Dm,
) -> None:
    dm = person_dm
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
    result = await dm.ask()
    assert result.status == "waiting"
    assert "This request was replaced" in dm.words() and dm.buttons() == {}
    assert "checking your GitHub access" in dm.words("9102")
    assert "connected" not in dm.words("9102")


@pytest.mark.parametrize(
    ("own_level", "expected_status", "expected_words"),
    [
        ("write", "ready", "GitHub access is ready"),
        ("read", "unavailable", "This GitHub account doesn't have access"),
        ("limit", "unavailable", "This team allows you to read"),
    ],
)
async def test_settled_row_replaces_the_requesters_existing_dm_card(
    person_dm: Dm, own_level: str, expected_status: str, expected_words: str
) -> None:
    dm = person_dm
    await person_mode(dm)
    first = await dm.ask()
    assert first.request_id is not None and dm.buttons() == {
        "Link GitHub": "link",
        "Cancel request": "cancel",
    }
    await connect(dm, granted=True)
    if own_level == "limit":
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant"
                ),
                {"tenant": dm.auth.tenant_id},
            )
    now = datetime.now(UTC)
    async with dm.runtime.session_factory.begin() as session:
        await pair(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            platform=None, platform_user_id=None, github_user_id=42, login="maya",
            made_by=dm.auth.account_id,
        )  # fmt: skip
        await make_github_repo_facts(
            session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
        )
        await make_github_account_access(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            repo_id=701, level="read" if own_level == "read" else "write", checked_at=now,
            fresh_until=now + timedelta(hours=1),
        )  # fmt: skip
    await next_turn(dm)
    result = await dm.ask()
    assert result.status == expected_status and result.request_id is None
    assert list(dm.cards) == ["9101"], "the one card is changed in place"
    assert expected_words in dm.words()
    if own_level == "write":
        assert "Researcher is continuing" in dm.words()
        assert "Continue the request" not in dm.words()
    assert "Cancel request" not in json.dumps(dm.cards["9101"])


@pytest.mark.parametrize("outcome", ["ready", "limit", "refused"])
async def test_another_repo_retires_the_old_card_without_stamping_its_outcome(
    person_dm: Dm, outcome: str
) -> None:
    dm = person_dm
    await person_mode(dm)
    old = await dm.ask("acme/other")
    assert old.request_id is not None and "Repo: acme/other" in dm.words()
    await connect(dm, granted=True)
    now = datetime.now(UTC)
    async with dm.runtime.session_factory.begin() as session:
        await pair(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            platform=None, platform_user_id=None, github_user_id=42, login="maya",
            made_by=dm.auth.account_id,
        )  # fmt: skip
        await make_github_repo_facts(
            session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
        )
        await make_github_account_access(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            repo_id=701, level="read" if outcome == "refused" else "write",
            checked_at=now, fresh_until=now + timedelta(hours=1),
        )  # fmt: skip
        if outcome == "limit":
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant"
                ),
                {"tenant": dm.auth.tenant_id},
            )
    if outcome == "ready":
        card = dm.cards["9101"]
        assert (await dm.ask()).status == "ready"
        assert await request_status(dm, old.request_id) == "open", "this turn's other work waits"
        assert dm.cards == {"9101": card}
        await next_turn(dm)
    result = await dm.ask()
    assert result.status == ("ready" if outcome == "ready" else "unavailable")
    assert "Repo: acme/other" in dm.words()
    assert "You asked for another repo instead." in dm.words()
    assert "GitHub access is ready" not in dm.words()
    assert "This team allows you to read" not in dm.words()
    assert dm.buttons() == {}
    if outcome == "refused":
        assert "This GitHub account doesn't have access" in dm.words("9102")
        assert "Use another GitHub account" in json.dumps(dm.cards["9102"])
        assert "github_person_link:" in json.dumps(dm.cards["9102"])


@pytest.mark.parametrize("outcome", ["ready", "limit", "refused"])
async def test_a_thread_card_is_retired_when_a_person_wait_ends(
    person_dm: Dm, chat: Any, outcome: str
) -> None:
    dm = person_dm
    await _on_admin_wait(dm, room=True)
    chat.type = 11
    await connect(dm, granted=True)
    now = datetime.now(UTC)
    async with dm.runtime.session_factory.begin() as session:
        await make_github_repo_facts(
            session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
        )
    original_runtime = dm.runtime
    dm.runtime = replace(dm.runtime, fernet=None)
    first = await dm.ask()
    assert first.request_id is not None
    assert "checking your GitHub access" in dm.words()
    assert "Cancel request" in json.dumps(dm.cards["9101"])
    dm.runtime = original_runtime
    async with dm.runtime.session_factory.begin() as session:
        await make_github_account_access(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            repo_id=701, level="read" if outcome == "refused" else "write",
            checked_at=now, fresh_until=now + timedelta(hours=1),
        )  # fmt: skip
        if outcome == "limit":
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant"
                ),
                {"tenant": dm.auth.tenant_id},
            )
    await next_turn(dm)
    second = await dm.ask()
    assert second.status == ("ready" if outcome == "ready" else "unavailable")
    assert dm.words().endswith("This request is finished.")
    assert dm.buttons() == {}
    assert SITE not in dm.words()
    if outcome == "refused":
        assert "Use another GitHub account" in json.dumps(dm.cards["9102"])


async def test_a_newer_thread_request_retires_the_previous_card(person_dm: Dm, chat: Any) -> None:
    dm = person_dm
    await _on_admin_wait(dm, room=True)
    chat.type = 11
    await connect(dm, granted=True)
    first = await dm.ask()
    assert first.request_id is not None and "Cancel request" in json.dumps(dm.cards["9101"])
    second = await dm.ask("acme/other")
    assert second.request_id is not None and second.request_id != first.request_id
    assert dm.words().endswith("This request was replaced.")
    assert dm.buttons() == {}
    assert SITE not in dm.words()


async def test_a_card_that_could_not_be_posted_is_not_promised(dm: Dm, chat: Any) -> None:
    chat.member = 10007  # Maya left the server
    result = await dm.ask()
    assert result.message == f"I haven't asked an admin. {STEP}"
    await admin(dm)
    assert "couldn't show you the GitHub card" in (await dm.ask()).message
    assert dm.cards == {}


@pytest.mark.parametrize("room", [False, True])
async def test_an_admin_is_answered_when_the_reads_for_their_card_fail(
    person_dm: Dm, chat: Any, room: bool
) -> None:
    """The database refuses one read, after the request is saved."""
    dm = person_dm
    if room:
        await _on_admin_wait(dm, room=True)
        chat.type = 11
    await admin(dm)
    engine = dm.runtime.session_factory.kw["bind"].sync_engine
    failed: list[str] = []

    def fails_once(_conn: Any, _cursor: Any, statement: str, *_: Any) -> None:
        if "FROM agent_github_grant_drafts" in statement and not failed:
            failed.append(statement)
            raise OperationalError(statement, {}, Exception("the connection is gone"))

    event.listen(engine, "before_cursor_execute", fails_once)
    try:
        result = await dm.ask()
    finally:
        event.remove(engine, "before_cursor_execute", fails_once)
    assert len(failed) == 1
    assert (result.status, result.message) == (
        "waiting",
        "I couldn't show you the GitHub card. Run /github connect to add the repo.",
    )
    assert dm.cards == {}
    await _saved_with_card(dm, result, None)


async def test_a_person_who_must_link_github_gets_the_button_on_the_card(dm: Dm) -> None:
    await connect(dm, granted=True)
    result = await dm.ask()
    assert result.status == "personal_link"
    assert result.message == "Link your GitHub account from the card here. I'll go on after that."
    assert "Server: Acme" in dm.words() and "Link GitHub so Daimon can check" in dm.words()
    assert dm.buttons() == {"Link GitHub": "link", "Cancel request": "cancel"}


async def test_on_person_wait_with_failed_card_delivery_gives_home_recovery(
    person_dm: Dm, chat: Any
) -> None:
    await person_mode(person_dm)
    await connect(person_dm, granted=True)
    chat.member = 10007  # The platform refuses the card after the request is saved.
    result = await person_dm.ask()
    assert result.status == "waiting"
    assert "couldn't show you the card to link GitHub" in result.message
    assert "Run /github home" in result.message
    assert person_dm.cards == {}


async def until_waiting(dm: Dm, holder: AsyncSession, waiter: asyncio.Task[Any]) -> None:
    """Return once `waiter` waits for a lock that `holder` has."""
    engine = dm.runtime.session_factory.kw["bind"]
    assert isinstance(engine, AsyncEngine)
    pid = int(await holder.scalar(text("SELECT pg_backend_pid()")))
    watcher = await asyncpg.connect(
        dsn=engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    try:
        async with hang_limit("the call to wait on the lock"):
            while not await watcher.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                "WHERE $1::integer = ANY(pg_blocking_pids(pid)))",
                pid,
            ):
                assert not waiter.done(), "the call ended before it waited"
    finally:
        await watcher.close()


async def test_pairing_removed_during_last_request_lock_is_handled_after_admin_approval(
    person_dm: Dm,
) -> None:
    dm = person_dm
    await person_mode(dm)
    await connect(dm)
    async with dm.runtime.session_factory.begin() as session:
        await pair(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            platform=None, platform_user_id=None, github_user_id=42, login="maya",
            made_by=dm.auth.account_id,
        )  # fmt: skip
    agent_id = derive_agent_uuid(
        tenant_id=dm.auth.tenant_id, ma_agent_id=dm.origin.responder_ma_agent_id
    )
    key = _thread_lock_key(
        dm.auth.tenant_id, "discord", dm.origin.thread_id, dm.auth.account_id, agent_id
    )
    async with dm.runtime.session_factory.begin() as holder:
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
        )
        asking = asyncio.create_task(dm.ask())
        try:
            await until_waiting(dm, holder, asking)
            assert await unpair_person(
                holder,
                tenant_id=dm.auth.tenant_id,
                account_id=dm.auth.account_id,
                platform="discord",
                platform_user_id=dm.auth.platform_user_id,
            )
        except BaseException:
            asking.cancel()
            await asyncio.gather(asking, return_exceptions=True)
            raise
    async with hang_limit("request after pairing removal"):
        first = await asking
    assert first.request_id is not None and first.status == "no_admin"
    async with dm.runtime.session_factory.begin() as session:
        tenant = await get_tenant(session, dm.auth.tenant_id)
        assert tenant is not None
        admin_account = await make_account(session, tenant=tenant)
        await set_role(session, admin_account.id, Role.ADMIN)
    assert await approve_connected(
        dm.runtime.session_factory,
        tenant_id=dm.auth.tenant_id,
        request_id=first.request_id,
        account_id=admin_account.id,
        agent="unknown",
    )
    async with dm.runtime.session_factory() as session:
        approved = await lookup_request(session, request_id=first.request_id)
        continuation = await get_continuation(session, idempotency_key=first.request_id)
    assert approved is not None and approved.status == "ready"
    assert approved.approved_by_account_id == admin_account.id and continuation is not None
    async with turn_origin(
        dm.runtime.session_factory,
        tenant_id=dm.auth.tenant_id,
        account_id=dm.auth.account_id,
        platform="discord",
        parent_channel_id=dm.origin.parent_channel_id,
        thread_id=dm.origin.thread_id,
        responder_ma_agent_id=dm.origin.responder_ma_agent_id,
        responder_name=dm.origin.responder_name,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        chat_session_id=dm.auth.chat_session_id,
    ) as continued:
        second = await request_github_access_impl(
            dm.runtime, dm.auth, origin_context_id=str(continued.id), repo_name=SITE,
            required_ability="write", remaining_work="Fix the footer of the site",
        )  # fmt: skip
    assert second.status == "waiting" and second.request_id is not None
    async with dm.runtime.session_factory() as session:
        waiting = await lookup_request(session, request_id=second.request_id)
    assert waiting is not None and waiting.waits_for == "person"
    assert "Link GitHub" in dm.words("9102")
    assert dm.buttons("9102") == {"Link GitHub": "link", "Cancel request": "cancel"}


async def test_asking_for_another_repo_ends_the_first_card(dm: Dm) -> None:
    await dm.ask()
    await dm.ask("acme/docs")
    assert "You asked for another repo instead." in dm.words()
    assert dm.buttons() == {}, "nothing is left to press on it"
    assert "acme/docs" in dm.words("9102")


async def test_person_wait_replacement_never_points_to_a_card_below(person_dm: Dm) -> None:
    await person_mode(person_dm)
    await person_dm.ask()
    await person_dm.ask("acme/docs")
    assert "This request was replaced." in person_dm.words()
    assert "below" not in person_dm.words()
    assert person_dm.buttons() == {}
    assert "acme/docs" in person_dm.words("9102")


async def test_request_expired_after_listing_is_gone_and_keeps_its_card(person_dm: Dm) -> None:
    await person_mode(person_dm)
    first = await person_dm.ask()
    assert first.request_id is not None
    async with person_dm.runtime.session_factory() as session:
        [listed] = await list_asker_requests(
            session, tenant_id=person_dm.auth.tenant_id, account_id=person_dm.auth.account_id
        )
    card = dict(person_dm.cards)
    async with person_dm.runtime.session_factory.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET expires_at = :expired WHERE id = :id"),
            {"expired": datetime.now(UTC) - timedelta(seconds=1), "id": listed.id},
        )
    result = await commit_linked_request(
        person_dm.runtime.session_factory,
        tenant_id=person_dm.auth.tenant_id,
        account_id=person_dm.auth.account_id,
        request=listed,
        linked_identity=None,
    )
    assert result == "gone"
    assert person_dm.cards == card
    async with person_dm.runtime.session_factory() as session:
        assert await get_continuation(session, idempotency_key=listed.id) is None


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
    assert posts, result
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


@pytest.mark.parametrize(
    ("case", "sentence", "expected_buttons"),
    [
        ("no_tie", "Link GitHub so Daimon can check", {"Link GitHub", "Cancel request"}),
        ("no_tie_thread", "Link GitHub so Daimon can check", {"Link GitHub", "Cancel request"}),
        ("no_tie_two_repos", "Link GitHub so Daimon can check", {"Link GitHub", "Cancel request"}),
        ("broken", "Your GitHub link stopped working", {"Link GitHub", "Cancel request"}),
        ("checking", "Daimon is checking your GitHub access", {"Cancel request"}),
        ("checking_then_ready", "Daimon is checking your GitHub access", {"Cancel request"}),
        ("checking_then_limit", "Daimon is checking your GitHub access", {"Cancel request"}),
        ("checking_then_refused", "Daimon is checking your GitHub access", {"Cancel request"}),
        ("refused", "This GitHub account doesn't have access", {"Use another GitHub account"}),
    ],
)
@pytest.mark.parametrize(
    ("can_post", "post_error"),
    [
        pytest.param(True, None, id="posted"),
        pytest.param(False, None, id="refused"),
        *(pytest.param(False, *error.values, id=error.id) for error in UNREACHABLE),
    ],
)
async def test_slack_person_rows_reach_a_direct_message(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    case: str,
    sentence: str,
    expected_buttons: set[str],
    can_post: bool,
    post_error: Exception | None,
) -> None:
    initial_case, _, settled_outcome = case.partition("_then_")
    in_thread = case == "no_tie_thread"
    second_origin = None
    now = datetime.now(UTC)
    async with committing_sessionmaker() as session:
        _auth, origin = await _turn(session)
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T1")
        maya = await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant
        )
        runtime = _github_runtime(committing_sessionmaker, tenant.id)
        assert runtime.fernet is not None
        await upsert_slack_bot_token(
            session, team_id="T1", encrypted_token=encrypt_token(runtime.fernet, "xoxb-test")
        )
        await session.execute(
            text(
                "UPDATE turn_origins SET tenant_id = :tenant, account_id = :account, "
                "platform = 'slack', parent_channel_id = :channel, thread_id = :thread "
                "WHERE id = :id"
            ),
            {
                "tenant": tenant.id, "account": maya.account_id, "id": origin.id,
                "channel": "C1" if in_thread else "D1",
                "thread": "1234.5678" if in_thread else origin.thread_id,
            },
        )  # fmt: skip
        if case == "no_tie_two_repos":
            second_origin = await create_origin(
                session,
                tenant_id=tenant.id,
                account_id=maya.account_id,
                platform="slack",
                parent_channel_id="D1",
                thread_id=f"dm:{uuid.uuid4()}",
                responder_ma_agent_id=origin.responder_ma_agent_id,
                responder_name="Researcher",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                expires_at=now + timedelta(minutes=10),
                now=now,
                sender_foreign=False,
                shared_channel=False,
                chat_session_id=_auth.chat_session_id,
            )
        await set_feature_value(
            session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        if initial_case == "broken":
            await make_broken_github_sign_in(
                session, account_id=maya.account_id, platform="slack", platform_user_id="U1"
            )
        elif initial_case in ("checking", "refused"):
            await pair(
                session, tenant_id=tenant.id, account_id=maya.account_id,
                platform=None, platform_user_id=None, github_user_id=42, login="maya",
                made_by=maya.account_id,
            )  # fmt: skip
            await github_app_installations.upsert(
                session, installation_id=701, account_login="acme", repo_full_names=[SITE]
            )
            await make_tenant_github_repo(
                session, tenant_id=tenant.id, repo_id=701,
                full_name=SITE, installation_id=701,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=tenant.id, repo_id=701,
                agent_id=derive_agent_uuid(
                    tenant_id=tenant.id, ma_agent_id=origin.responder_ma_agent_id
                ),
                baseline_access="none", ceiling_access="write", granted_by_account_id=None,
            )  # fmt: skip
            await make_github_repo_facts(session, tenant_id=tenant.id, repo_id=701, checked_at=now)
            if initial_case == "refused":
                await make_github_account_access(
                    session, tenant_id=tenant.id, account_id=maya.account_id,
                    repo_id=701, level="read", checked_at=now,
                    fresh_until=now + timedelta(hours=1),
                )  # fmt: skip
    auth = replace(
        _auth, tenant_id=tenant.id, account_id=maya.account_id, platform="slack",
        external_id="T1", platform_user_id="U1",
    )  # fmt: skip
    posts: list[dict[str, Any]] = []

    def posted(_url: object, **kwargs: Any) -> CallbackResult:
        posts.append(kwargs["json"])
        if post_error is not None:
            raise post_error
        return CallbackResult(
            payload={"ok": True, "message_ts": "5.1"}
            if can_post
            else {"ok": False, "error": "channel_not_found"}
        )

    @contextmanager
    def slack_posts() -> Iterator[None]:
        with aioresponses() as slack:
            mock: Any = slack
            mock.post(
                "https://slack.com/api/auth.test",
                payload={"ok": True, "team": "Acme Studio", "team_id": "T1", "user_id": "BOT"},
                repeat=True,
            )
            mock.post("https://slack.com/api/chat.postEphemeral", callback=posted, repeat=True)
            yield

    with slack_posts():
        result = await Dm(runtime, auth, origin).ask()
        if second_origin is not None:
            second = await Dm(runtime, auth, second_origin).ask("acme/docs")
            assert second.status == "waiting"
    assert posts, result
    post = posts[0]
    assert post["user"] == "U1"
    words = str(post["blocks"])
    if in_thread:
        assert (post["channel"], post["thread_ts"]) == ("C1", "1234.5678")
        assert "Acme Studio" not in words
        assert "acme/site" not in words
    else:
        assert post["channel"] == "D1" and not post.get("thread_ts"), post
        assert "Server: Acme Studio" in words
        assert "Repo: acme/site" in words
    if second_origin is not None:
        assert len(posts) == 2
        assert "acme/docs" not in words
        second_words = str(posts[1]["blocks"])
        assert "Server: Acme Studio" in second_words
        assert "Repo: acme/docs" in second_words
        assert "acme/site" not in second_words
        async with committing_sessionmaker() as session:
            pending = await list_asker_requests(
                session, tenant_id=tenant.id, account_id=maya.account_id
            )
        assert sorted(row.repo_names for row in pending) == [["acme/docs"], ["acme/site"]]
    else:
        assert len(posts) == 1
    assert sentence in words
    labels = {
        action["text"]["text"]
        for block in post["blocks"]
        for action in block.get("elements", ())
        if action.get("type") == "button"
    }
    assert labels == expected_buttons
    assert result.message == (
        "Their GitHub account doesn't have the access this request needs."
        if initial_case == "refused"
        else "Still checking their GitHub access. The request continues when the check is done."
        if initial_case == "checking"
        else "I couldn't show you the card to link GitHub. Run /github to link your account. I'll go on after that."
        if not can_post
        else "I've asked them to link GitHub. The request continues when they have."
    )
    if initial_case == "refused":
        assert result.status == "unavailable" and result.request_id is None
        async with committing_sessionmaker() as session:
            assert (
                await list_asker_requests(session, tenant_id=tenant.id, account_id=maya.account_id)
                == []
            )
    else:
        assert result.status == "waiting"
        await _saved_with_card(Dm(runtime, auth, origin), result, "5.1" if can_post else None)
    if settled_outcome and can_post:
        async with committing_sessionmaker.begin() as session:
            await make_github_account_access(
                session, tenant_id=tenant.id, account_id=maya.account_id,
                repo_id=701, level="read" if settled_outcome == "refused" else "write",
                checked_at=now, fresh_until=now + timedelta(hours=1),
            )  # fmt: skip
            if settled_outcome == "limit":
                await session.execute(
                    text(
                        "UPDATE tenant_github_repos SET max_access = 'read' WHERE tenant_id = :tenant"
                    ),
                    {"tenant": tenant.id},
                )
        with slack_posts():
            later = Dm(runtime, auth, origin)
            await next_turn(later)
            second = await later.ask()
        assert second.status == ("ready" if settled_outcome == "ready" else "unavailable")
        expected = (
            "GitHub access is ready"
            if settled_outcome == "ready"
            else "This team allows you to read"
            if settled_outcome == "limit"
            else "This GitHub account doesn't have access"
        )
        retired_cards = [post for post in posts[1:] if expected in str(post)]
        assert retired_cards, "the prior request needs a terminal card"
        retired_card = retired_cards[0]
        assert not any(
            action.get("type") == "button"
            for block in retired_card["blocks"]
            for action in block.get("elements", ())
        )


async def wait_then_switch(dm: Dm, chat: Any, *, mode: str, room: bool) -> GitHubRequestResult:
    """Maya's wait is saved with personal access on, which is then set to `mode`."""
    await _on_admin_wait(dm, room=room)
    if room:
        chat.type = 11
    await connect(dm, granted=True)
    async with dm.runtime.session_factory.begin() as session:
        await make_github_repo_facts(
            session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=datetime.now(UTC)
        )
    answering = dm.runtime
    dm.runtime = replace(dm.runtime, fernet=None)  # GitHub can't confirm Maya's access yet.
    first = await dm.ask()
    assert first.status == "waiting" and first.request_id is not None
    dm.runtime = answering
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
    return first


@pytest.mark.parametrize("room", [False, True], ids=["direct message", "thread"])
@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_a_later_turn_with_access_goes_on_for_a_personal_wait(
    person_dm: Dm, chat: Any, mode: str, room: bool
) -> None:
    """ "Linked it, go on": the next turn does the work, and the old wait does not."""
    dm = person_dm
    first = await wait_then_switch(dm, chat, mode=mode, room=room)
    assert first.request_id is not None
    await next_turn(dm)
    second = await dm.ask()
    assert (second.status, second.message) == (
        "ready",
        "GitHub access is ready. Continue the request.",
    )
    await resume_github_requests(dm.runtime.session_factory, dm.runtime.settings, None)
    async with dm.runtime.session_factory() as session:
        queued = await session.scalar(text("SELECT count(*) FROM task_continuations"))
        saved = await lookup_request(session, request_id=first.request_id)
    assert queued == 0, "the later turn does the work, and nothing repeats it"
    assert saved is not None and saved.status == "cancelled"
    assert list(dm.cards) == ["9101"] and dm.buttons() == {}
    if room:
        assert dm.words().endswith("This request is finished.") and SITE not in dm.words()
    else:
        assert "✓ GitHub access is ready. Researcher is continuing." in dm.words()
        assert "Server: Acme" in dm.words() and "Repo: acme/site" in dm.words()


@pytest.mark.parametrize("mode", ["off", "on"])
async def test_a_wait_cancelled_meanwhile_keeps_its_card(
    person_dm: Dm, chat: Any, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Maya cancels just before the call locks her wait: "continuing" would be untrue.

    From that lock on, a cancel waits for the call.
    """
    dm = person_dm
    first = await wait_then_switch(dm, chat, mode=mode, room=False)
    if mode == "on":
        now = datetime.now(UTC)
        async with dm.runtime.session_factory.begin() as session:
            await make_github_account_access(
                session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
                repo_id=701, level="write", checked_at=now, fresh_until=now + timedelta(hours=1),
            )  # fmt: skip
    assert first.request_id is not None
    request_id, words = first.request_id, dm.words()
    look = github_request_actions.handed_out_for_turn

    async def cancelled_first(session: AsyncSession, **kwargs: Any) -> uuid.UUID | None:
        async with dm.runtime.session_factory.begin() as other:
            assert await cancel_request(
                other, tenant_id=dm.auth.tenant_id, request_id=request_id,
                account_id=dm.auth.account_id,
            )  # fmt: skip
        return await look(session, **kwargs)

    monkeypatch.setattr(  # patch-ok: the real call runs, after what another press did
        github_request_actions, "handed_out_for_turn", cancelled_first
    )
    second = await dm.ask()
    assert (second.status, second.message) == (
        "ready",
        "GitHub access is ready. Continue the request.",
    )
    assert dm.words() == words and "continuing" not in words
    async with dm.runtime.session_factory() as session:
        rows = (await session.execute(text("SELECT status FROM github_access_requests"))).all()
        queued = await session.scalar(text("SELECT count(*) FROM task_continuations"))
    assert [row.status for row in rows] == ["cancelled"] and queued == 0


def _agent_id(dm: Dm) -> uuid.UUID:
    return derive_agent_uuid(
        tenant_id=dm.auth.tenant_id, ma_agent_id=dm.origin.responder_ma_agent_id
    )


async def connect_for(dm: Dm, **limits: str) -> None:
    """`SITE` is connected for this `agent` alone, for the whole `server`, or both."""
    async with dm.runtime.session_factory.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=701, account_login="acme", repo_full_names=[SITE]
        )
        for scope, limit in limits.items():
            scope_agent_id = {"agent": _agent_id(dm), "server": None}[scope]
            await make_tenant_github_repo(
                session, tenant_id=dm.auth.tenant_id, repo_id=701, full_name=SITE,
                installation_id=701, scope_agent_id=scope_agent_id,
            )  # fmt: skip
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = :limit "
                    "WHERE scope_agent_id IS NOT DISTINCT FROM :agent"
                ),
                {"limit": limit, "agent": scope_agent_id},
            )


async def make_admin(dm: Dm) -> uuid.UUID:
    async with dm.runtime.session_factory.begin() as session:
        tenant = await get_tenant(session, dm.auth.tenant_id)
        assert tenant is not None
        account = await make_account(session, tenant=tenant)
        await set_role(session, account.id, Role.ADMIN)
    return account.id


async def sign_in(dm: Dm) -> str:
    """Maya opens her link and signs in at Discord and GitHub; the page she ends on."""

    def vendor(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "/api/oauth2/token": {"access_token": "discord-access"},
                "/api/users/@me": {"id": "42"},
                "/login/oauth/access_token": {
                    "access_token": "github-access",
                    "refresh_token": "github-refresh",
                    "expires_in": 28800,
                    "refresh_token_expires_in": 15897600,
                },
                "/user": {"id": 17, "login": "maya"},
            }[request.url.path],
        )

    assert dm.runtime.fernet is not None
    async with dm.runtime.session_factory.begin() as session:
        url = await mint_link(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id,
            platform="discord", platform_user_id="42", root_url="https://mcp.test",
        )  # fmt: skip
    start, platform_callback, github_callback = build_personal_link_routes(
        settings=dm.runtime.settings.model_copy(
            update={
                "hub": HubSettings(
                    discord_client_id="discord-client",
                    discord_client_secret=SecretStr("discord-secret"),
                )
            }
        ),
        sessionmaker=dm.runtime.session_factory,
        fernet=dm.runtime.fernet,
        runtime=dm.runtime,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(vendor)),
    )
    app = Starlette(
        routes=[
            Route("/oauth/github/link/platform-callback", platform_callback),
            Route("/oauth/github/link/{token}", start),
            Route("/oauth/github/callback", github_callback),
        ]
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="https://mcp.test"
    ) as browser:
        page = await browser.get(url)
        for path in ("/oauth/github/link/platform-callback", "/oauth/github/callback"):
            state = parse_qs(urlparse(page.headers["location"]).query)["state"][0]
            page = await browser.get(path, params={"state": state, "code": "code"})
    assert page.status_code == 200
    heading = re.search(r"<h1>(.*?)</h1>", page.text)
    assert heading is not None
    return html.unescape(heading[1])


@pytest.mark.parametrize("room", [False, True], ids=["direct message", "thread"])
@pytest.mark.parametrize(
    ("limits", "pinned"),
    [
        ({"server": "write"}, False),
        ({"agent": "write"}, False),
        ({"agent": "write"}, True),
        ({"agent": "write", "server": "write"}, True),
    ],
    ids=["for the server", "for this agent", "for a pinned agent", "for both, pinned"],
)
async def test_an_approved_request_goes_on_when_its_asker_signs_in(
    person_dm: Dm, chat: Any, limits: dict[str, str], pinned: bool, room: bool
) -> None:  # fmt: skip
    """However the repo is connected to the agent, the admin's approval holds after sign-in."""
    dm = person_dm
    await connect_for(dm, **limits)
    async with dm.runtime.session_factory.begin() as session:
        if room:
            chat.type = 11
            await session.execute(text("UPDATE turn_origins SET thread_id = '555'"))
        if pinned:
            await set_access_policy(
                session, tenant_id=dm.auth.tenant_id,
                policy=TenantAccessPolicy(agent_rules={"Researcher": AgentRule(runs_in=("9",))}),
            )  # fmt: skip
    first = await dm.ask()
    assert first.request_id is not None
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=first.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip
    assert await request_status(dm, first.request_id) == "ready"
    # The turn the approval started asks again, which is a new request: the first is closed.
    await next_turn(dm)
    second = await dm.ask()
    assert second.request_id is not None and second.request_id != first.request_id
    assert second.status == "personal_link"
    card = "9103" if room else "9102"  # After the cards of the first request.
    assert dm.buttons(card) == {"Link GitHub": "link", "Cancel request": "cancel"}

    page = await sign_in(dm)

    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=second.request_id)
        queued = await get_continuation(session, idempotency_key=second.request_id)
    assert saved is not None
    assert (page, saved.status, queued is not None) == (
        "Linked as @maya. You can close this tab; your request is continuing.",
        "ready",
        True,
    )
    assert "✓ Linked as @maya" in dm.words(card) and dm.buttons(card) == {}


async def next_turn(dm: Dm) -> None:
    """The turn that asked is over, and another one runs in the same conversation."""
    async with dm.runtime.session_factory.begin() as session:
        await end_turn_and_begin_next(dm, session)


async def end_turn_and_begin_next(dm: Dm, session: AsyncSession) -> None:
    now = datetime.now(UTC)
    place = await session.execute(
        text("SELECT tenant_id, account_id, platform FROM turn_origins WHERE id = :id"),
        {"id": dm.origin.id},
    )
    tenant_id, account_id, platform = place.one()
    over = await get_active_origin(
        session, origin_id=dm.origin.id, tenant_id=tenant_id, account_id=account_id,
        platform=platform, now=now,
    )  # fmt: skip
    assert over is not None
    await delete_origin(session, origin_id=over.id)
    dm.origin = await create_origin(
        session, tenant_id=over.tenant_id, account_id=over.account_id,
        platform=over.platform, parent_channel_id=over.parent_channel_id, thread_id=over.thread_id,
        responder_ma_agent_id=over.responder_ma_agent_id, responder_name=over.responder_name,
        configuration_target_ma_agent_id=None, configuration_target_name=None, role=Role.USER,
        expires_at=now + timedelta(minutes=10), now=now, sender_foreign=False,
        shared_channel=False, chat_session_id=over.chat_session_id,
    )  # fmt: skip


WORK = "Fix the footer of the site"
GOES_ON = "Linked as @maya. You can close this tab; your request is continuing."


async def approved(dm: Dm) -> uuid.UUID:
    """Maya asked, and an admin gave the agent the repo."""
    await connect_for(dm, agent="write")
    asked = await dm.ask()
    assert asked.request_id is not None
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=asked.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip
    return asked.request_id


async def request_status(dm: Dm, request_id: uuid.UUID) -> str:
    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=request_id)
    assert saved is not None
    return saved.status


async def queued_work(dm: Dm) -> dict[uuid.UUID, str]:
    """The state of every entry queued in the conversation, by its request."""
    async with dm.runtime.session_factory() as session:
        rows = await session.execute(text("SELECT idempotency_key, status FROM task_continuations"))
        return {key: status for key, status in rows}


async def run_queue(dm: Dm, *, wrote_at: datetime | None = None) -> list[str]:
    """Run all that is due in the conversation; the work each started turn was given.
    With `wrote_at`, Maya sent a message then."""
    router = MARouter()
    router.add_agent(
        ma_agent(
            id="agent_x", name="Researcher", model="m", tenant_id=dm.auth.tenant_id,
            created_at=datetime.now(UTC),
        )
    )  # fmt: skip
    started: list[str] = []

    async def follow_up(_row: TaskContinuationRow, work: str) -> None:
        started.append(work)

    async def recent(_row: TaskContinuationRow) -> RecentMessages:
        return RecentMessages(() if wrote_at is None else (HumanMessage("42", wrote_at),))

    async def notice(words: str) -> None:
        raise AssertionError(f"unexpected notice: {words}")

    await dispatch_pending_continuations(
        dm.runtime.session_factory, build_fake_anthropic(router.dispatch),
        tenant_id=dm.auth.tenant_id, platform="discord", thread_id=dm.origin.thread_id,
        run_follow_up=follow_up, post_notice=notice, latest_user_message_at=recent,
    )  # fmt: skip
    return started


@pytest.mark.parametrize("linked", [False, True], ids=["signed out", "signed in"])
@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_an_approval_closes_the_request_and_queues_its_work_once(
    person_dm: Dm, mode: str, linked: bool
) -> None:
    dm = person_dm
    if linked:
        await link(dm)
    await connect_for(dm, agent="write")
    asked = await dm.ask()
    assert asked.request_id is not None
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=asked.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip
    assert await request_status(dm, asked.request_id) == "ready"
    assert await queued_work(dm) == {asked.request_id: "pending"}
    assert await run_queue(dm) == [WORK]
    assert await run_queue(dm) == []


IN_ITS_OWN_REPLY = "This request went through. The work starts in its own reply here."


async def request_rows(dm: Dm) -> int:
    async with dm.runtime.session_factory() as session:
        return int(await session.scalar(text("SELECT count(*) FROM github_access_requests")) or 0)


@pytest.mark.parametrize("room", [False, True], ids=["direct message", "thread"])
@pytest.mark.parametrize("linked", [False, True], ids=["signed out", "signed in"])
@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_the_turn_that_asked_does_not_start_or_repeat_work_an_approval_queued(
    person_dm: Dm, chat: Any, mode: str, linked: bool, room: bool
) -> None:
    dm = person_dm
    if room:
        chat.type = 11
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(text("UPDATE turn_origins SET thread_id = '555'"))
        dm.origin = dm.origin.model_copy(update={"thread_id": "555"})
    if linked:
        await link(dm)
    await connect_for(dm, agent="write")
    first = await dm.ask()
    assert first.request_id is not None
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        if linked:
            now = datetime.now(UTC)
            await make_github_repo_facts(
                session, tenant_id=dm.auth.tenant_id, repo_id=701, checked_at=now
            )
            await make_github_account_access(
                session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id, repo_id=701,
                level="write", checked_at=now, fresh_until=now + timedelta(hours=1),
            )  # fmt: skip
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=first.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip
    cards = dict(dm.cards)

    again = await dm.ask()

    assert (again.status, again.message) == ("waiting", IN_ITS_OWN_REPLY)
    assert await request_rows(dm) == 1 and dm.cards == cards
    if not linked:
        assert await sign_in(dm) == "Linked as @maya."
    assert await queued_work(dm) == {first.request_id: "pending"}
    assert await run_queue(dm) == [WORK]
    assert await run_queue(dm) == []


HEADER = "Change the header of the site"


async def saved_work(dm: Dm) -> dict[uuid.UUID | None, tuple[str | None, str]]:
    """Each request's work and state, by the turn that last saved it."""
    async with dm.runtime.session_factory() as session:
        rows = await session.execute(
            text("SELECT turn_origin_id, requested_work, status FROM github_access_requests")
        )
        return {turn: (work, status) for turn, work, status in rows}


@pytest.mark.parametrize(
    ("mode", "granted"),
    [("off", False), ("off", True), ("on", False), ("on", True)],
    ids=["off, asks", "off, has access", "on, asks", "on, has access"],
)
async def test_a_call_that_outlives_its_turn_leaves_the_newer_turns_request_alone(
    person_dm: Dm, mode: str, granted: bool
) -> None:
    """The footer's call waits for a lock. Its turn ends, and the next one asks for the header."""
    dm = person_dm
    await link(dm)
    await set_mode(dm, mode)
    await connect(dm, granted=granted)
    await maya_reaches(dm, 701, "write")
    async with dm.runtime.session_factory.begin() as holder:
        await holder.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"github-tenant-grants:{dm.auth.tenant_id}"},
        )
        late = asyncio.create_task(dm.ask())
        try:
            await until_waiting(dm, holder, late)
            # The newer turn's call had the lock first.
            await end_turn_and_begin_next(dm, holder)
            await request_access(
                holder, tenant_id=dm.auth.tenant_id, platform="discord",
                requester_account_id=dm.auth.account_id, requester_platform_user_id="42",
                parent_channel_id=dm.origin.parent_channel_id,
                thread_id=dm.origin.thread_id, agent_id=_agent_id(dm),
                ma_agent_id=dm.origin.responder_ma_agent_id, agent_name="Researcher",
                repo_name=SITE, requested_work=HEADER, is_admin=False,
                waits_for="person" if granted else None, turn_origin_id=dm.origin.id,
            )  # fmt: skip
        except BaseException:
            late.cancel()
            await asyncio.gather(late, return_exceptions=True)
            raise
    async with hang_limit("the call of the turn that ended"):
        with pytest.raises(ToolError, match="^That reply has ended, so nothing was asked"):
            await late
    assert await saved_work(dm) == {dm.origin.id: (HEADER, "open")}
    assert dm.cards == {} and await queued_work(dm) == {}


@pytest.mark.parametrize("linked", [False, True], ids=["signed out", "signed in"])
async def test_a_later_turns_other_work_in_the_repo_is_not_taken_for_a_repeat(
    person_dm: Dm, linked: bool
) -> None:
    dm = person_dm
    if linked:
        await link(dm)
    await connect_for(dm, agent="write")
    first, footer_turn = await dm.ask(), dm.origin.id
    assert first.request_id is not None
    await next_turn(dm)
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=first.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip

    second = await dm.ask(work=HEADER)

    footer = {footer_turn: (WORK, "ready")}
    if linked:
        assert second.status == "ready" and await saved_work(dm) == footer
    else:
        assert second.status == "personal_link"
        assert await saved_work(dm) == {**footer, dm.origin.id: (HEADER, "open")}
    assert await queued_work(dm) == {first.request_id: "pending"}
    assert await run_queue(dm) == [WORK]


@pytest.mark.parametrize("mode", ["off", "on"])
async def test_a_request_that_a_later_turn_saved_again_is_that_turns_own(
    person_dm: Dm, mode: str
) -> None:
    dm = person_dm
    await link(dm)
    if mode == "on":
        await person_mode(dm)
    first = await dm.ask()
    assert first.request_id is not None
    assert await saved_work(dm) == {dm.origin.id: (WORK, "open")}
    await next_turn(dm)
    assert (await dm.ask(work=HEADER)).request_id == first.request_id
    assert await saved_work(dm) == {dm.origin.id: (HEADER, "open")}
    await connect_for(dm, agent="write")
    assert await approve_connected(
        dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
        request_id=first.request_id, account_id=await make_admin(dm), agent="unknown",
    )  # fmt: skip

    again = await dm.ask(work=HEADER)

    assert (again.status, again.message) == ("waiting", IN_ITS_OWN_REPLY)
    assert await saved_work(dm) == {dm.origin.id: (HEADER, "ready")}
    assert await queued_work(dm) == {first.request_id: "pending"}
    assert await run_queue(dm) == [HEADER]


async def granted_in_the_server(dm: Dm) -> uuid.UUID:
    """An admin gives the agent the repo without answering the request."""
    await connect_for(dm, agent="write")
    admin_id = await make_admin(dm)
    async with dm.runtime.session_factory.begin() as session:
        await github_access.stage_grant(
            session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=701,
            baseline_access="write", ceiling_access="write", granted_by_account_id=admin_id,
        )  # fmt: skip
    return admin_id


async def scheduled_pass(dm: Dm) -> None:
    await resume_github_requests(dm.runtime.session_factory, dm.runtime.settings, None)


async def other_repo_too(dm: Dm) -> None:
    """The agent and Maya get write in a second repo of the same GitHub account."""
    async with dm.runtime.session_factory.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=701, account_login="acme", repo_full_names=[SITE, "acme/other"]
        )
        await make_tenant_github_repo(
            session, tenant_id=dm.auth.tenant_id, repo_id=702, full_name="acme/other",
            installation_id=701,
        )  # fmt: skip
        await make_agent_github_grant(
            session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=702
        )
    await maya_reaches(dm, 702, "write")


@pytest.mark.parametrize("mode", ["off", "on"])
@pytest.mark.parametrize("pass_first", [True, False], ids=["the pass first", "the call first"])
async def test_two_repos_granted_during_a_turn_start_its_saved_work_once(
    person_dm: Dm, mode: str, pass_first: bool
) -> None:
    """Maya's change needs two repos. An admin gives the agent both in the server."""
    dm = person_dm
    await link(dm)
    await set_mode(dm, mode)
    assert (await dm.ask(work=WORK)).status in ("waiting", "no_admin")
    await granted_in_the_server(dm)
    await maya_reaches(dm, 701, "write")
    await other_repo_too(dm)
    if pass_first:
        await scheduled_pass(dm)

    second = await dm.ask(repo="acme/other", work=HEADER)

    assert second.status == "ready"
    await scheduled_pass(dm)
    assert await saved_work(dm) == {dm.origin.id: (WORK, "ready")}
    assert await run_queue(dm) == [WORK] and await run_queue(dm) == []


async def set_mode(dm: Dm, mode: str) -> None:
    async with dm.runtime.session_factory.begin() as session:
        await set_feature_value(
            session, tenant_id=dm.auth.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip


async def maya_reaches(dm: Dm, repo_id: int, level: str, *, checked: bool = False) -> None:
    """GitHub has confirmed what Maya herself may do in this repo."""
    now = datetime.now(UTC)
    async with dm.runtime.session_factory.begin() as session:
        if not checked:
            await make_github_repo_facts(
                session, tenant_id=dm.auth.tenant_id, repo_id=repo_id, checked_at=now
            )
        await make_github_account_access(
            session, tenant_id=dm.auth.tenant_id, account_id=dm.auth.account_id, repo_id=repo_id,
            level=level, checked_at=now, fresh_until=now + timedelta(hours=1),
        )  # fmt: skip


async def in_a_thread(dm: Dm, chat: Any) -> None:
    chat.type = 11
    async with dm.runtime.session_factory.begin() as session:
        await session.execute(text("UPDATE turn_origins SET thread_id = '555'"))
    dm.origin = dm.origin.model_copy(update={"thread_id": "555"})


@pytest.mark.parametrize("room", [False, True], ids=["direct message", "thread"])
@pytest.mark.parametrize("pass_first", [False, True], ids=["repeat first", "pass first"])
@pytest.mark.parametrize(
    ("waits_for", "mode"),
    [
        ("admin", "off"), ("admin", "shadow"), ("admin", "on"),
        ("person", "off"), ("person", "shadow"), ("person", "on"),
    ],
)  # fmt: skip
async def test_work_a_turn_saved_is_started_by_the_queue_alone(
    person_dm: Dm, chat: Any, waits_for: str, mode: str, pass_first: bool, room: bool
) -> None:
    """Access arrives while the turn runs, and it asks again, before or after the scheduled pass.
    Its session may have no token for the repo, so the work starts in its own reply."""
    dm = person_dm
    admin_id = None
    if waits_for == "person":
        first = await wait_then_switch(dm, chat, mode=mode, room=room)
        await maya_reaches(dm, 701, "write", checked=True)
        if room:
            dm.origin = dm.origin.model_copy(update={"thread_id": "555"})
    else:
        if room:
            await in_a_thread(dm, chat)
        await link(dm)
        await set_mode(dm, mode)
        first = await dm.ask()
        admin_id = await granted_in_the_server(dm)
        await maya_reaches(dm, 701, "write")
    assert first.request_id is not None
    cards = dict(dm.cards)
    if pass_first:
        await scheduled_pass(dm)

    again = await dm.ask()
    await scheduled_pass(dm)

    assert (again.status, again.message) == ("waiting", IN_ITS_OWN_REPLY)
    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=first.request_id)
    assert saved is not None and (saved.status, saved.approved_by_account_id) == ("ready", admin_id)
    assert await queued_work(dm) == {first.request_id: "pending"}
    assert await run_queue(dm) == [WORK]
    # The queued turn changes a direct message's card when it starts.
    if room and not (pass_first and waits_for == "person"):
        who = "✓ An admin added this repo. " if admin_id is not None else "✓ "
        mine = max(dm.cards)
        assert (dm.words(mine), dm.buttons(mine)) == (f"### {who}Researcher is continuing.", {})
        del dm.cards[mine], cards[mine]
    assert dm.cards == cards


#: The repo of a request the call answers: the saved request's own, or another one.
OTHER = "acme/other"


@pytest.mark.parametrize("room", [False, True], ids=["direct message", "thread"])
@pytest.mark.parametrize(
    ("later", "repo"), [(True, SITE), (True, OTHER), (False, OTHER)],
    ids=["later turn, same repo", "later turn, other repo", "same turn, other repo"],
)  # fmt: skip
@pytest.mark.parametrize(
    ("mode", "answer"),
    [("off", "ready"), ("shadow", "ready"), ("on", "ready"), ("on", "limit"), ("on", "refused")],
)
async def test_an_answer_leaves_other_work_that_waits_for_an_admin(
    person_dm: Dm, chat: Any, mode: str, answer: str, later: bool, repo: str, room: bool
) -> None:
    dm = person_dm
    if room:
        await in_a_thread(dm, chat)
    await link(dm)
    await set_mode(dm, mode)
    first = await dm.ask()
    assert first.request_id is not None
    cards = dict(dm.cards)
    await granted_in_the_server(dm)
    if repo == OTHER:
        async with dm.runtime.session_factory.begin() as session:
            await github_app_installations.upsert(
                session, installation_id=701, account_login="acme", repo_full_names=[SITE, OTHER]
            )
            await make_tenant_github_repo(
                session, tenant_id=dm.auth.tenant_id, repo_id=702, full_name=OTHER,
                installation_id=701,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=702,
                baseline_access="write", ceiling_access="write", granted_by_account_id=None,
            )  # fmt: skip
    if answer == "limit":
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(text("UPDATE tenant_github_repos SET max_access = 'read'"))
    await maya_reaches(dm, 701 if repo == SITE else 702, "read" if answer == "refused" else "write")
    if repo == OTHER:
        await maya_reaches(dm, 701, "write")
    if later:
        await next_turn(dm)

    second = await dm.ask(repo, work=HEADER)

    assert second.status == ("ready" if answer == "ready" else "unavailable"), second.message
    assert await request_status(dm, first.request_id) == "open"
    assert {number: dm.cards[number] for number in cards} == cards
    assert await queued_work(dm) == {}
    if answer == "ready" and not room:
        await scheduled_pass(dm)
        assert await run_queue(dm) == [WORK]


@pytest.mark.parametrize("answer", ["limit", "refused"])
async def test_an_answer_that_refuses_ends_the_turns_own_wait_for_that_repo(
    person_dm: Dm, answer: str
) -> None:
    dm = person_dm
    await link(dm)
    await set_mode(dm, "on")
    first = await dm.ask()
    assert first.request_id is not None
    await granted_in_the_server(dm)
    if answer == "limit":
        async with dm.runtime.session_factory.begin() as session:
            await session.execute(text("UPDATE tenant_github_repos SET max_access = 'read'"))
    await maya_reaches(dm, 701, "read" if answer == "refused" else "write")
    assert (await dm.ask()).status == "unavailable"
    assert await request_status(dm, first.request_id) == "cancelled"
    await scheduled_pass(dm)
    assert await queued_work(dm) == {}


async def test_the_turn_that_asked_does_not_repeat_work_queued_when_a_wait_settled(
    person_dm: Dm, chat: Any
) -> None:
    """Nobody approved here: personal access was switched off while the request waited."""
    dm = person_dm
    first = await wait_then_switch(dm, chat, mode="off", room=False)
    assert first.request_id is not None
    await resume_github_requests(dm.runtime.session_factory, dm.runtime.settings, None)
    again = await dm.ask()
    assert (again.status, again.message) == ("waiting", IN_ITS_OWN_REPLY)
    assert await queued_work(dm) == {first.request_id: "pending"}
    assert await run_queue(dm) == [WORK]


async def test_work_that_was_dropped_can_be_asked_for_again(person_dm: Dm) -> None:
    dm = person_dm
    request_id = await approved(dm)
    assert await run_queue(dm, wrote_at=datetime.now(UTC)) == []
    assert await queued_work(dm) == {request_id: "skipped"}
    again = await dm.ask()
    assert again.status == "personal_link" and again.request_id != request_id


@pytest.mark.parametrize(
    ("after", "starts", "left"),
    [(False, [WORK], "delivered"), (True, [], "skipped")],
    ids=["while the approval waited", "after the approval"],
)
async def test_only_a_message_after_the_approval_replaces_the_approved_work(
    person_dm: Dm, after: bool, starts: list[str], left: str
) -> None:
    """An approval can take days, and "ok, thanks" in the meantime must not drop the work. The
    approval counts from when it decides, not from when its transaction began."""
    dm = person_dm
    await connect_for(dm, agent="write")
    asked = await dm.ask()
    assert asked.request_id is not None
    admin_id = await make_admin(dm)
    async with dm.runtime.session_factory.begin() as holder:
        await holder.execute(
            text("SELECT id FROM accounts WHERE id = :id FOR UPDATE"), {"id": admin_id}
        )
        approving = asyncio.create_task(
            approve_connected(
                dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
                request_id=asked.request_id, account_id=admin_id, agent="unknown",
            )
        )  # fmt: skip
        try:
            await until_waiting(dm, holder, approving)
        except BaseException:
            approving.cancel()
            await asyncio.gather(approving, return_exceptions=True)
            raise
        wrote_at = datetime.now(UTC)
    async with hang_limit("the approval"):
        assert await approving
    if after:
        wrote_at = datetime.now(UTC)
    assert await run_queue(dm, wrote_at=wrote_at) == starts
    assert await queued_work(dm) == {asked.request_id: left}


async def test_an_approved_request_never_says_it_stopped_waiting(person_dm: Dm) -> None:
    """Its asker never linked GitHub, and its seven days are over."""
    dm = person_dm
    request_id = await approved(dm)
    async with dm.runtime.session_factory.begin() as session:
        told = await claim_due_expiry_group(
            session, platform="discord", now=datetime.now(UTC) + timedelta(days=8)
        )
    assert told == []
    assert await request_status(dm, request_id) == "ready"


async def shown_to_admins(dm: Dm) -> list[uuid.UUID]:
    """The requests in the admins' web list."""
    async with dm.runtime.session_factory() as session:
        overview = await load_github_overview(
            session, tenant_id=dm.auth.tenant_id,
            subject=Subject(is_admin=True, platform_user_id="1"),
            agent_ids=[_agent_id(dm)], now=datetime.now(UTC),
        )  # fmt: skip
    return [request.id for request in overview.requests]


LINK_CARD = (
    "### Link GitHub so Daimon can check that you have access to what this request needs."
    "\nServer: Acme\nRepo: acme/site"
)


async def test_known_limit_asking_again_after_an_approval_shows_admins_a_request(
    person_dm: Dm,
) -> None:
    """Personal access is Off and only Maya's sign-in is missing, yet the second request is saved
    as one that waits for an admin."""
    dm = person_dm
    first_id = await approved(dm)
    assert await shown_to_admins(dm) == []

    await next_turn(dm)
    second = await dm.ask()

    assert second.status == "personal_link" and second.request_id is not None
    async with dm.runtime.session_factory() as session:
        rows = await session.execute(
            text(
                "SELECT id, status, approved_by_account_id IS NULL, waits_for, "
                "admin_card_message_id, admin_notified_at FROM github_access_requests "
                "ORDER BY created_at"
            )
        )
        assert [tuple(row) for row in rows] == [
            (first_id, "ready", False, None, None, None),
            (second.request_id, "open", True, None, None, None),
        ]
    assert await shown_to_admins(dm) == [second.request_id]
    assert dm.words("9102") == LINK_CARD
    assert dm.buttons("9102") == {"Link GitHub": "link", "Cancel request": "cancel"}
    # Two of the three requests a day are used: one more goes through, and the next does not.
    assert (await dm.ask("acme/other")).status == "no_admin"
    assert (await dm.ask("acme/another")).status == "waiting"


async def test_known_limit_a_first_ask_for_a_repo_the_agent_has_shows_admins_a_request(
    person_dm: Dm,
) -> None:
    dm = person_dm
    await connect(dm, granted=True)
    asked = await dm.ask()
    assert asked.status == "personal_link" and asked.request_id is not None
    assert dm.words() == LINK_CARD
    assert await shown_to_admins(dm) == [asked.request_id]


async def test_a_sign_in_after_the_work_was_done_does_not_start_it_again(person_dm: Dm) -> None:
    """With personal access Off the approved turn has its token, whoever asked."""
    dm = person_dm
    request_id = await approved(dm)
    assert await run_queue(dm) == [WORK]

    assert await sign_in(dm) == "Linked as @maya."

    assert await queued_work(dm) == {request_id: "delivered"}
    assert await run_queue(dm) == []


async def test_a_sign_in_does_not_bring_back_work_a_newer_message_replaced(person_dm: Dm) -> None:
    dm = person_dm
    request_id = await approved(dm)
    wrote_at = datetime.now(UTC)
    assert await sign_in(dm) == "Linked as @maya."
    assert await queued_work(dm) == {request_id: "pending"}
    assert await run_queue(dm, wrote_at=wrote_at) == []
    assert await queued_work(dm) == {request_id: "skipped"}
    assert await run_queue(dm, wrote_at=wrote_at) == []


@pytest.mark.parametrize(
    "limits",
    [{"agent": "read"}, {"agent": "read", "server": "write"}],
    ids=["for this agent", "for both, the server's allows writing"],
)
async def test_a_sign_in_does_not_go_on_with_a_repo_the_agent_can_only_read(
    person_dm: Dm, limits: dict[str, str]
) -> None:
    """The grant allows writing, but the agent's own connection stops at reading."""
    dm = person_dm
    await connect_for(dm, **limits)
    first = await dm.ask()
    assert first.request_id is not None
    async with dm.runtime.session_factory.begin() as session:
        await github_access.stage_grant(
            session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=701,
            baseline_access="write", ceiling_access="write",
            granted_by_account_id=dm.auth.account_id,
        )  # fmt: skip
    page = await sign_in(dm)
    assert page == "This GitHub account doesn't have access to what this request needs."
    async with dm.runtime.session_factory() as session:
        saved = await lookup_request(session, request_id=first.request_id)
        queued = await get_continuation(session, idempotency_key=first.request_id)
    assert saved is not None and saved.status == "open" and queued is None
    assert "This GitHub account doesn't have access to what this request needs." in dm.words()
    assert dm.buttons() == {"Use another GitHub account": "link", "Cancel request": "cancel"}


#: What became of work in the queue, as the dispatcher records it.
ENTRY: dict[str, str] = {
    "pending": "status = 'pending'",
    "claimed": "status = 'claimed', started_at = now()",
    "interrupted": "status = 'skipped', skip_reason = 'interrupted', started_at = now()",
    "superseded": "status = 'skipped', skip_reason = 'skip_superseded'",
    "delivered": "status = 'delivered', started_at = now()",
    "cancelled": "status = 'cancelled'",
}


async def approved_by_the_release_before(dm: Dm, request_id: uuid.UUID, entry: str) -> uuid.UUID:
    """That release left the request open, and queued its work under a key of its own."""
    admin_id = await granted_in_the_server(dm)
    async with dm.runtime.session_factory.begin() as session:
        await session.execute(
            text("UPDATE github_access_requests SET approved_by_account_id = :admin"),
            {"admin": admin_id},
        )
        await record_continuation(
            session, tenant_id=dm.auth.tenant_id, platform="discord",
            parent_channel_id=dm.origin.parent_channel_id, thread_id=dm.origin.thread_id,
            requester_account_id=dm.auth.account_id, requester_external_user_id="42",
            target_ma_agent_id=dm.origin.responder_ma_agent_id, target_name="Researcher",
            reason="github_access_ready", idempotency_key=grant_wake_key(request_id),
            requested_work=WORK, available_at=datetime.now(UTC),
        )  # fmt: skip
        await session.execute(text(f"UPDATE task_continuations SET {ENTRY[entry]}"))
    return admin_id


async def entries(dm: Dm) -> list[tuple[Any, ...]]:
    async with dm.runtime.session_factory() as session:
        rows = await session.execute(
            text(
                "SELECT idempotency_key, requested_work, status, skip_reason, started_at "
                "FROM task_continuations ORDER BY created_at"
            )
        )
        return [tuple(row) for row in rows]


@pytest.mark.parametrize("entry", ENTRY)
@pytest.mark.parametrize("met_by", ["sign-in", "pass", "approval", "end of the wait"])
async def test_a_request_that_the_release_before_queued_is_finished(
    person_dm: Dm, met_by: str, entry: str
) -> None:
    dm = person_dm
    first = await dm.ask()
    assert first.request_id is not None
    admin_id = await approved_by_the_release_before(dm, first.request_id, entry)
    before = await entries(dm)

    if met_by == "sign-in":
        assert await sign_in(dm) == "Linked as @maya."
    elif met_by == "pass":
        async with dm.runtime.session_factory.begin() as session:
            # The pass looks at it once the approver's account is erased.
            await session.execute(
                text("UPDATE github_access_requests SET approved_by_account_id = NULL")
            )
        await scheduled_pass(dm)
    elif met_by == "approval":
        assert not await approve_connected(
            dm.runtime.session_factory, tenant_id=dm.auth.tenant_id,
            request_id=first.request_id, account_id=admin_id, agent="unknown",
        )  # fmt: skip
    else:
        async with dm.runtime.session_factory.begin() as session:
            assert (
                await claim_due_expiry_group(
                    session, platform="discord", now=datetime.now(UTC) + timedelta(days=8)
                )
                == []
            )

    assert await request_status(dm, first.request_id) == "ready"
    assert await entries(dm) == before
    assert await run_queue(dm) == ([WORK] if entry == "pending" else [])


@pytest.mark.parametrize("only_this_agent", [True, False], ids=["agent's repo", "server's repo"])
async def test_an_approval_of_the_release_before_is_finished_without_its_queue_entry(
    person_dm: Dm, only_this_agent: bool
) -> None:
    """A short retention can delete the work that ran before the person signs in."""
    dm = person_dm
    first = await dm.ask()
    assert first.request_id is not None
    await approved_by_the_release_before(dm, first.request_id, "delivered")
    async with dm.runtime.session_factory.begin() as session:
        if not only_this_agent:
            await session.execute(text("UPDATE tenant_github_repos SET scope_agent_id = NULL"))
        await session.execute(text("DELETE FROM task_continuations"))

    assert await sign_in(dm) == "Linked as @maya."

    assert await request_status(dm, first.request_id) == "ready"
    assert await entries(dm) == []


@pytest.mark.parametrize(
    ("mode", "entry"),
    [
        ("off", "pending"), ("off", "interrupted"), ("off", "superseded"), ("off", "delivered"),
        ("on", "pending"),
    ],
)  # fmt: skip
async def test_new_work_is_not_saved_on_a_request_the_release_before_finished(
    person_dm: Dm, mode: str, entry: str
) -> None:
    dm = person_dm
    footer = await dm.ask()
    assert footer.request_id is not None
    await approved_by_the_release_before(dm, footer.request_id, entry)
    before = await entries(dm)
    footer_turn = dm.origin.id
    await next_turn(dm)
    await set_mode(dm, mode)

    header = await dm.ask(work=HEADER)

    assert header.request_id not in (None, footer.request_id)
    assert await saved_work(dm) == {footer_turn: (WORK, "ready"), dm.origin.id: (HEADER, "open")}
    if mode == "on":
        assert header.status == "waiting" and await entries(dm) == before
        return
    assert header.status == "personal_link"
    assert await sign_in(dm) == GOES_ON
    assert await entries(dm) == [*before, (header.request_id, HEADER, "pending", None, None)]
    assert await run_queue(dm) == [*([WORK] if entry == "pending" else []), HEADER]
    assert await run_queue(dm) == []


@pytest.mark.parametrize("linked", [False, True], ids=["signed out", "signed in"])
async def test_a_turn_does_not_repeat_its_work_that_the_release_before_queued_meanwhile(
    person_dm: Dm, linked: bool
) -> None:
    dm = person_dm
    if linked:
        await link(dm)
    first = await dm.ask()
    assert first.request_id is not None
    await approved_by_the_release_before(dm, first.request_id, "pending")
    for _ in range(2):
        again = await dm.ask()
        assert (again.status, again.message) == ("waiting", IN_ITS_OWN_REPLY)
    assert await request_rows(dm) == 1
    assert await queued_work(dm) == {grant_wake_key(first.request_id): "pending"}
    assert await run_queue(dm) == [WORK]


@pytest.mark.parametrize(
    ("mode", "reaches", "status"),
    [
        ("off", "all", "no_admin"), ("shadow", "all", "no_admin"), ("on", "all", "no_admin"),
        ("off", "one", "no_admin"), ("shadow", "one", "no_admin"), ("on", "one", "ready"),
    ],
)  # fmt: skip
async def test_ready_is_asked_of_the_persons_own_tokens(
    person_dm: Dm, mode: str, reaches: str, status: str
) -> None:
    """The agent has repos from 13 GitHub accounts, added before the limit. Tokens cover 12, and
    the one asked for was added last. With personal access On, someone who can use only that one
    gets its token."""
    dm = person_dm
    await link(dm)
    await set_mode(dm, mode)
    async with dm.runtime.session_factory.begin() as session:
        for number in range(1, 14):
            name = SITE if number == 13 else f"org{number}/repo"
            await github_app_installations.upsert(
                session, installation_id=number, account_login=name.partition("/")[0],
                repo_full_names=[name],
            )  # fmt: skip
            await make_tenant_github_repo(
                session, tenant_id=dm.auth.tenant_id, repo_id=number, full_name=name,
                installation_id=number,
            )  # fmt: skip
            await make_agent_github_grant(
                session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=number
            )
        await session.execute(
            text(
                "UPDATE tenant_github_repos "
                "SET authorized_at = authorized_at - interval '1 hour' WHERE repo_id < 13"
            )
        )
    for number in range(1, 14):
        await maya_reaches(dm, number, "write" if reaches == "all" or number == 13 else "none")
    assert (await dm.ask()).status == status


@pytest.mark.parametrize("saved", [False, True], ids=["first call", "repeated call"])
@pytest.mark.parametrize("newer", ["read-only", "writable"])
@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_ready_is_only_said_for_a_repo_that_gets_a_token(
    person_dm: Dm, mode: str, newer: str, saved: bool
) -> None:
    """Two GitHub accounts each hold a repo of this name, and one may only be read. With personal
    access Off such a name gets no token at all; with it On the writable one does."""
    dm = person_dm
    await link(dm)
    await set_mode(dm, mode)
    first = await dm.ask() if saved else None
    async with dm.runtime.session_factory.begin() as session:
        for repo_id, level in ((701, "write"), (702, "read")):
            await github_app_installations.upsert(
                session, installation_id=repo_id, account_login="acme", repo_full_names=[SITE]
            )
            await make_tenant_github_repo(
                session, tenant_id=dm.auth.tenant_id, repo_id=repo_id, full_name=SITE,
                installation_id=repo_id,
            )  # fmt: skip
            await github_access.stage_grant(
                session, tenant_id=dm.auth.tenant_id, agent_id=_agent_id(dm), repo_id=repo_id,
                baseline_access="read", ceiling_access="write", granted_by_account_id=None,
            )  # fmt: skip
            is_newer = (level == "read") == (newer == "read-only")
            await session.execute(
                text(
                    "UPDATE tenant_github_repos SET max_access = :level, "
                    "authorized_at = now() - :age * interval '1 day' WHERE repo_id = :repo"
                ),
                {"level": level, "age": 1 if is_newer else 2, "repo": repo_id},
            )
    await maya_reaches(dm, 701, "write")
    await maya_reaches(dm, 702, "write")

    answer = await dm.ask()

    if mode == "on":
        assert answer.status == ("waiting" if saved else "ready")
        assert len(await queued_work(dm)) == saved
        return
    assert answer.status == "no_admin", "the request is saved, and this server has no admin"
    assert answer.request_id is not None
    assert first is None or answer.request_id == first.request_id
    assert await request_status(dm, answer.request_id) == "open"
    assert await queued_work(dm) == {}
