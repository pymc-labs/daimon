"""GitHub access requests, notices and queued work in a Slack direct message.

Its conversation is no Slack thread, so nothing sent there may name one. The rows and the
agent's turns are real.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import aiohttp
import httpx
import pytest
import yarl
from aioresponses import CallbackResult
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.adapters.slack.agent_setup.github_requests import handle_action, update_requester_card
from daimon.adapters.slack.blockkit import NEUTRAL_COLOR
from daimon.adapters.slack.credential_submissions import run_env_credential_submission
from daimon.adapters.slack.direct_messages import handle_direct_message
from daimon.core import output_delivery
from daimon.core.config import GithubAppSettings, McpSettings
from daimon.core.continuity import private_chats
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.timers import TimerError, schedule_timer
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.credential_requests import mint_request_token
from daimon.core.github_request_expiry import poll_expired_requests_once
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.native_admins import GroupMembersCache
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.channel_budgets import set_channel_budget
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import (
    get_conversation_by_scope,
    set_dm_enabled,
    start_conversation,
)
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import ContinuationReason, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    list_asker_requests,
    lookup_request,
    ready_and_continue,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.github_person_identity import pair
from daimon.core.stores.github_request_actions import go_on_with_granted_dms
from daimon.core.stores.task_continuations import get_continuation, list_pending_continuations
from daimon.core.turn_origin import turn_origin
from daimon.testing.connect_contract import AGENT, ANSWER, SOURCE, Who
from daimon.testing.factories import (
    make_github_account_access,
    make_github_repo_facts,
    make_tenant_github_repo,
)
from daimon.testing.sim.slack import SlackAPI
from mux.errors import ProviderError, ScopeViolation
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from pydantic import HttpUrl, SecretStr
from slack_sdk.http_retry import async_handler, builtin_async_handlers
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text

from .conftest import CHAT_OK_PAYLOAD, shown_text
from .credential_helpers import _EPHEMERAL_URL
from .test_connection_cards import _CARD_TS, _TEAM, _USERS_INFO, ADMIN, MEMBER, Scene, _Private
from .test_connection_cards import scene as scene

SITE = "acme/site"


@pytest.fixture(autouse=True)
def one_listing_settles(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reply ends without the 2 and 4 s it gives the service to list a late output file."""
    monkeypatch.setattr(output_delivery, "_POLL_DELAYS_S", (0.0,))


def private_posts(scene: Scene) -> list[dict[str, Any]]:
    posts: list[Any] = scene.slack.mock.requests.get(("POST", _EPHEMERAL_URL), [])
    return [post.kwargs["json"] for post in posts]


def _answer(scene: Scene, method: str, bad: object) -> None:
    """Every call of `method` fails in transport, or gets this 200; bytes are a file."""
    if isinstance(bad, Exception):
        scene.slack.fail(method, bad)
    elif isinstance(bad, bytes):
        scene.slack.answer(method, bad.decode(), content_type="application/gzip")
    else:
        scene.slack.answer(method, bad)


def _name_lookups(scene: Scene) -> int:
    calls: list[Any] = scene.slack.mock.requests.get(
        ("POST", yarl.URL("https://slack.com/api/auth.test")), []
    )
    return len(calls)


def reached(scene: Scene, channel: str) -> list[str]:
    """What was said since the last look, all of it in the direct message `channel`."""
    said = [*private_posts(scene), *scene.posted()]
    assert said and all(p["channel"] == channel and not p.get("thread_ts") for p in said), said
    scene.clear()
    return [shown_text(post) for post in said]


async def ask(chat: _Private, who: Who, *, person_wait: bool = False) -> AccessRequest:
    """The agent asked for `SITE` in this person's direct message, and its card is there."""
    person, row = chat.person(who), chat.rooms.chats[who]
    async with chat.scene.runtime.sessionmaker.begin() as session:
        request = await request_access(
            session, tenant_id=person.tenant_id, requester_account_id=person.account_id,
            requester_platform_user_id=person.platform_user_id, platform="slack",
            parent_channel_id=row.channel_id, thread_id=row.scope_id,
            agent_id=derive_agent_uuid(tenant_id=person.tenant_id, ma_agent_id=AGENT),
            ma_agent_id=AGENT, agent_name="helper", repo_name=SITE,
            requested_work="fix the footer", is_admin=who == "admin",
            waits_for="person" if person_wait else None,
        )  # fmt: skip
        await record_delivery(
            session, tenant_id=person.tenant_id, request_id=request.id,
            recipient_account_id=person.account_id, platform_user_id=person.platform_user_id,
            message_id=_CARD_TS,
        )  # fmt: skip
        await github_app_installations.upsert(
            session, installation_id=701, account_login="acme", repo_full_names=[SITE]
        )
        await make_tenant_github_repo(
            session, tenant_id=person.tenant_id, repo_id=701, full_name=SITE, installation_id=701
        )
    return request


async def press(chat: _Private, who: Who, request: AccessRequest, choice: str) -> list[str]:
    channel = chat.rooms.chats[who].channel_id
    action = {"action_id": "github_request__decision", "value": f"{request.id}:{choice}"}
    user = ADMIN if who == "admin" else MEMBER
    await handle_action(chat.scene.runtime, chat.scene.click(user, action, channel=channel))
    return reached(chat.scene, channel)


async def grants(chat: _Private) -> int:
    async with chat.scene.runtime.sessionmaker() as session:
        found = await session.scalar(text("SELECT count(*) FROM agent_github_grants"))
    return found or 0


async def replaced(chat: _Private, who: Who) -> None:
    """The person starts a new conversation in the same direct message."""
    new = chat.rooms.chats[who].model_copy(update={"scope_id": f"dm:{uuid.uuid4()}"})
    async with chat.scene.runtime.sessionmaker.begin() as session:
        await start_conversation(session, conversation=new)


async def queued(
    chat: _Private,
    reason: ContinuationReason,
    *,
    key: uuid.UUID | None = None,
    agent: str = AGENT,
) -> None:
    person, row = chat.person("member"), chat.rooms.chats["member"]
    async with chat.scene.runtime.sessionmaker.begin() as session:
        await enqueue_wake(
            session,
            ContinuationRequest(
                tenant_id=person.tenant_id,
                platform="slack",
                parent_channel_id=row.channel_id,
                thread_id=row.scope_id,
                requester_account_id=person.account_id,
                requester_external_user_id=MEMBER,
                target_ma_agent_id=agent,
                target_name="helper",
                requested_work="fix the footer",
                reason=reason,
                idempotency_key=key or uuid.uuid4(),
            ),  # fmt: skip
            available_at=datetime.now(UTC) - timedelta(seconds=1),
        )


async def only_staff(chat: _Private, members: Callable[[], Awaitable[list[str] | None]]) -> None:
    """The agent answers the Slack group S_STAFF only. None: Slack could not say who is in it."""
    scene = chat.scene
    async with scene.runtime.sessionmaker.begin() as session:
        await set_grant(
            session, tenant_id=scene.tenant_id, agent_name=DEFAULT_AGENT_NAME, who="listed",
            user_ids=[], group_ids=["S_STAFF"], set_by=None, now=datetime.now(UTC),
        )  # fmt: skip

    async def groups(request: httpx.Request) -> httpx.Response:
        assert request.url.params["usergroup"] == "S_STAFF"
        if (users := await members()) is None:
            return httpx.Response(200, json={"ok": False, "error": "fatal_error"})
        return httpx.Response(200, json={"ok": True, "users": users})

    http = httpx.AsyncClient(transport=httpx.MockTransport(groups))
    # Each lookup that fails is asked again at once.
    cache = GroupMembersCache(failure_ttl_s=0)
    scene.runtime = chat.app.runtime = replace(scene.runtime, http_client=http, group_members=cache)


async def cache_says(chat: _Private, members: list[str]) -> None:
    """An earlier lookup left this in the cache, which keeps it for a minute."""

    async def earlier() -> frozenset[str]:
        return frozenset(members)

    await chat.scene.runtime.group_members.members(("slack", _TEAM, "S_STAFF"), earlier)


async def due_again(chat: _Private) -> None:
    """The wait of the work that went back to the queue is over."""
    async with chat.scene.runtime.sessionmaker.begin() as session:
        await session.execute(text("UPDATE task_continuations SET available_at = now()"))


async def waiting(chat: _Private) -> int:
    person, row = chat.person("member"), chat.rooms.chats["member"]
    async with chat.scene.runtime.sessionmaker() as session:
        return len(
            await list_pending_continuations(
                session, tenant_id=person.tenant_id, platform="slack", thread_id=row.scope_id
            )
        )


async def ended(chat: _Private) -> list[tuple[str, str | None]]:
    """How each piece of queued work ended: its stored status, and why it was skipped."""
    async with chat.scene.runtime.sessionmaker() as session:
        rows = await session.execute(
            text("SELECT status, skip_reason FROM task_continuations ORDER BY created_at")
        )
        return [(status, reason) for status, reason in rows]


async def test_an_admin_adds_the_repo_and_reads_it_in_the_direct_message(scene: Scene) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "admin")
    assert any("Added" in said for said in await press(chat, "admin", request, "approve"))
    assert await grants(chat) == 1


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
async def test_granted_dm_wake_card_says_only_what_the_wake_did(
    scene: Scene, mode: str, linked: bool, adder: str, sentence: str
) -> None:
    chat = await _Private.of(scene)
    if mode != "on":
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        app_settings = GithubAppSettings(
            app_id="1",
            private_key=SecretStr(
                key.private_bytes(
                    serialization.Encoding.PEM,
                    serialization.PrivateFormat.PKCS8,
                    serialization.NoEncryption(),
                ).decode()
            ),
        )
        settings = scene.runtime.settings.model_copy(update={"github_app": app_settings})
        turns = replace(scene.runtime.turn_deps, settings=settings, agent_github_app=app_settings)
        scene.runtime = replace(scene.runtime, settings=settings, turn_deps=turns)
        chat.app.runtime = scene.runtime
    request = await ask(chat, "member")
    if linked:
        async with scene.runtime.sessionmaker.begin() as session:
            await save_verified_link(
                session, intent_account_id=request.requester_account_id,
                platform="slack", platform_user_id=MEMBER,
                github_user_id=2211, login="member", access_token="a", refresh_token="r",
                expires_in=3600, refresh_expires_in=7200,
                fernet=scene.deps.upstream.fernet,
            )  # fmt: skip
    async with scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        if adder == "owner":
            # The agent's owner, no admin, connected it for this agent alone.
            await session.execute(
                text("UPDATE tenant_github_repos SET scope_agent_id = :agent WHERE repo_id = 701"),
                {"agent": request.agent_id},
            )
        await github_access.stage_grant(
            session, tenant_id=scene.tenant_id, agent_id=request.agent_id, repo_id=701,
            baseline_access="none", ceiling_access="write",
            granted_by_account_id=scene.accounts[ADMIN if adder == "admin" else MEMBER],
        )  # fmt: skip
    async with scene.runtime.sessionmaker.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=scene.tenant_id) == 1
    async with scene.runtime.sessionmaker() as session:
        after = await lookup_request(session, request_id=request.id)
        wake = await get_continuation(session, idempotency_key=request.id)
    assert after is not None and after.status == "ready", after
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
            said = await chat.poll()
    else:
        said = await chat.poll()
    assert ANSWER in "\n".join(said), "the continued turn ran"
    card = "\n".join(reached(scene, "D_MEMBER"))
    assert sentence in card, card
    assert await grants(chat) == 1, "the turn kept the grant"


@pytest.mark.parametrize("mode", ["on", "off"])
async def test_personal_wait_wake_in_dm_names_only_the_continuing_agent(
    scene: Scene, mode: str
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member", person_wait=True)
    async with scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value=mode, set_by=None, surface="cli",
        )  # fmt: skip
        assert await ready_and_continue(session, tenant_id=scene.tenant_id, request_id=request.id)
    assert ANSWER in "\n".join(await chat.poll())
    card = "\n".join(reached(scene, "D_MEMBER"))
    assert "✓ helper is continuing." in card
    assert "An admin added" not in card and "access is ready" not in card


@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        aiohttp.ClientError("connection lost"),
        ["malformed"],
        b"malformed",
        ZeroDivisionError("a bug of ours"),  # nothing Slack or its SDK raises
    ],
    ids=["timeout", "disconnected", "not_an_object", "binary", "bug"],
)
async def test_the_queued_work_runs_once_when_its_card_cannot_be_shown(
    scene: Scene, failure: Exception | list[str] | bytes
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    async with scene.runtime.sessionmaker.begin() as session:
        assert await ready_and_continue(session, tenant_id=scene.tenant_id, request_id=request.id)
    _answer(scene, "chat.postEphemeral", failure)
    said = await chat.poll()
    assert len(private_posts(scene)) == 1, "the card was tried"
    async with scene.runtime.sessionmaker() as session:
        wake = await get_continuation(session, idempotency_key=request.id)
    assert wake is not None
    assert (len(said), wake.status, wake.skip_reason, wake.attempts) == (1, "delivered", None, 1)
    assert ANSWER in said[0]
    assert await chat.poll() == []


@pytest.mark.parametrize(
    ("lookup", "card"),
    [
        ("Acme", "✓ helper is continuing.\nServer: Acme\nRepo: acme/site"),
        (None, "✓ helper is continuing.\nRepo: acme/site"),
        (TimeoutError(), "✓ helper is continuing.\nRepo: acme/site"),
        (aiohttp.ClientError("connection lost"), "✓ helper is continuing.\nRepo: acme/site"),
        ({"ok": True, "team": ["Acme"]}, "✓ helper is continuing.\nRepo: acme/site"),
        ({"ok": True, "team": {"name": "Acme"}}, "✓ helper is continuing.\nRepo: acme/site"),
        # A 200 that is no JSON object, and one that is a file: the SDK raises neither as its own.
        (["malformed"], "✓ helper is continuing.\nRepo: acme/site"),
        (b"malformed", "✓ helper is continuing.\nRepo: acme/site"),
    ],
    ids=[
        "named",
        "refused",
        "timeout",
        "disconnected",
        "team_list",
        "team_object",
        "not_an_object",
        "binary",
    ],
)
async def test_a_card_after_a_restart_names_the_workspace_or_leaves_the_line_out(
    scene: Scene, lookup: str | Exception | dict[str, Any] | list[str] | bytes | None, card: str
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member", person_wait=True)
    async with scene.runtime.sessionmaker.begin() as session:
        assert await ready_and_continue(session, tenant_id=scene.tenant_id, request_id=request.id)
    assert chat.app._workspace_names == {}, "no event since the start"  # pyright: ignore[reportPrivateUsage]
    if isinstance(lookup, Exception | dict | list | bytes):
        _answer(scene, "auth.test", lookup)
    else:
        scene.slack.answer(
            "auth.test",
            {"ok": True, "team": lookup, "user_id": "UBOT"}
            if lookup
            else {"ok": False, "error": "ratelimited"},
        )
    assert ANSWER in "\n".join(await chat.poll()), "the queued work ran"
    [post] = private_posts(scene)
    assert post["text"] == card
    assert _name_lookups(scene) == 1


async def test_no_name_is_looked_up_when_the_person_has_no_card(scene: Scene) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member", person_wait=True)
    async with scene.runtime.sessionmaker.begin() as session:
        # The first card could not be posted: the request waits without a delivery row.
        await session.execute(text("DELETE FROM github_access_request_deliveries"))
        assert await ready_and_continue(session, tenant_id=scene.tenant_id, request_id=request.id)
    assert ANSWER in "\n".join(await chat.poll()), "the queued work ran"
    assert private_posts(scene) == [] and _name_lookups(scene) == 0


async def test_sign_in_wake_does_not_become_an_admin_action_after_mode_changes(
    scene: Scene,
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    async with scene.runtime.sessionmaker.begin() as session:
        assert await ready_and_continue(session, tenant_id=scene.tenant_id, request_id=request.id)
    async with scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
    assert ANSWER in "\n".join(await chat.poll())
    card = "\n".join(reached(scene, "D_MEMBER"))
    assert "✓ helper is continuing." in card
    assert "An admin added" not in card and "access is ready" not in card


@pytest.mark.parametrize(
    ("own_level", "expected"),
    [("write", "ready"), ("read", "unavailable"), (None, "waiting"), ("unsettled", "waiting")],
)
async def test_continued_private_turn_calls_the_request_tool(
    scene: Scene, own_level: str | None, expected: str
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    app_settings = GithubAppSettings(
        app_id="1",
        private_key=SecretStr(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ).decode()
        ),
        app_slug="sample-app",
        client_id="client",
        client_secret=SecretStr("secret"),
    )
    mcp_settings = McpSettings(
        public_url=HttpUrl("https://mcp.test/mcp"),
        app_root_url=HttpUrl("https://mcp.test"),
    )
    settings = scene.runtime.settings.model_copy(
        update={"github_app": app_settings, "mcp": mcp_settings}
    )
    turns = replace(scene.runtime.turn_deps, settings=settings, agent_github_app=app_settings)
    scene.runtime = replace(scene.runtime, settings=settings, turn_deps=turns)
    chat.app.runtime = scene.runtime
    async with scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await github_access.stage_grant(
            session, tenant_id=scene.tenant_id, agent_id=request.agent_id,
            repo_id=701, baseline_access="write", ceiling_access="write",
            granted_by_account_id=scene.accounts[ADMIN],
        )  # fmt: skip
        if own_level is not None:
            await pair(
                session, tenant_id=scene.tenant_id, account_id=request.requester_account_id,
                platform=None, platform_user_id=None, github_user_id=2211,
                login="member", made_by=request.requester_account_id,
            )  # fmt: skip
            now = datetime.now(UTC)
            await make_github_repo_facts(
                session, tenant_id=scene.tenant_id, repo_id=701, checked_at=now
            )
            if own_level != "unsettled":
                await make_github_account_access(
                    session, tenant_id=scene.tenant_id, account_id=request.requester_account_id,
                    repo_id=701, level=own_level, github_user_id=2211,
                    checked_at=now, fresh_until=now + timedelta(hours=1),
                )  # fmt: skip
    async with scene.runtime.sessionmaker.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=scene.tenant_id) == 1

    results: list[Any] = []
    slack_api = SlackAPI(team=_TEAM)
    runtime = McpRuntime(
        session_factory=scene.runtime.sessionmaker,
        client=chat.rooms.turns.anthropic,
        settings=settings,
        deployment_default=scene.runtime.deployment_default,
        fernet=scene.deps.upstream.fernet,
    )
    member = chat.person("member")
    conversation = chat.rooms.chats["member"]
    auth = AuthIdentity(
        account_id=member.account_id, tenant_id=scene.tenant_id,
        role=Role.USER, platform="slack", external_id=_TEAM,
        platform_user_id=MEMBER, chat_session_id="scripted-private-turn",
    )  # fmt: skip

    async def call_tool() -> None:
        async with turn_origin(
            scene.runtime.sessionmaker, tenant_id=scene.tenant_id,
            account_id=member.account_id, platform="slack",
            parent_channel_id=conversation.channel_id, thread_id=conversation.scope_id,
            responder_ma_agent_id=AGENT, responder_name="helper", role=Role.USER,
            sender_foreign=False, shared_channel=False,
            chat_session_id="scripted-private-turn",
        ) as origin:  # fmt: skip

            async def slack_call(
                _client: AsyncWebClient, api_method: str, **kwargs: Any
            ) -> dict[str, Any]:
                answer = await slack_api.handle(
                    httpx.Request(
                        "POST", f"https://slack.com/api/{api_method}", json=kwargs.get("json") or {}
                    )
                )
                return answer.json()

            with patch.object(AsyncWebClient, "api_call", slack_call):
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

    transport = chat.rooms.turns.anthropic._client._transport  # type: ignore[attr-defined]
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

    real_send = httpx.AsyncHTTPTransport.handle_async_request

    async def app_request(
        app_transport: httpx.AsyncHTTPTransport, request: httpx.Request
    ) -> httpx.Response:
        if request.url.host == "api.github.com":
            return httpx.Response(201, json={"token": "installation-token"}, request=request)
        return await real_send(app_transport, request)

    with (
        patch.object(transport, "handle_async_request", scripted),
        patch.object(httpx.AsyncHTTPTransport, "handle_async_request", app_request),
    ):
        assert ANSWER in "\n".join(await chat.poll())
    assert slack_api.violations == []
    sent = [post for _, post in slack_api.posts]
    assert len(results) == 1 and results[0].status == expected
    assert "✓ An admin added this repo. helper is continuing." in "\n".join(
        reached(scene, "D_MEMBER")
    )
    assert await grants(chat) == 1
    async with scene.runtime.sessionmaker.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=scene.tenant_id) == 0
    assert all("D_MEMBER" in str(post) for post in sent), sent
    async with scene.runtime.sessionmaker() as session:
        original_request = await lookup_request(session, request_id=request.id)
        wake = await get_continuation(session, idempotency_key=request.id)
        open_rows = await list_asker_requests(
            session, tenant_id=scene.tenant_id, account_id=member.account_id
        )
    assert original_request is not None and original_request.status == "ready" and wake is not None
    assert not any(row.waits_for is None for row in open_rows)
    if own_level == "read":
        assert any("Use another GitHub account" in str(post) for post in sent)
        assert all("Cancel request" not in str(post) for post in sent)
        assert open_rows == []
    elif own_level is None:
        assert any("Link GitHub" in str(post) for post in sent)
        assert any("Cancel request" in str(post) for post in sent)
        assert len(open_rows) == 1 and open_rows[0].waits_for == "person"
    elif own_level == "unsettled":
        assert any("checking your GitHub access" in str(post) for post in sent)
        assert all("Link GitHub" not in str(post) for post in sent)
        assert len(open_rows) == 1 and open_rows[0].waits_for == "person"
    else:
        assert sent == [] and open_rows == []
    assert all("Server: Sim" in str(post) and f"Repo: {SITE}" in str(post) for post in sent), sent


async def test_what_happens_to_a_request_reaches_the_requesters_direct_message(
    scene: Scene,
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    await update_requester_card(
        scene.runtime, scene.slack.client, tenant_id=scene.tenant_id, request_id=request.id,
        text="Declined.", can_cancel=False,
    )  # fmt: skip
    assert any("Declined." in said for said in reached(scene, "D_MEMBER"))


async def test_a_request_of_a_replaced_conversation_can_only_be_cancelled(scene: Scene) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "admin")
    await replaced(chat, "admin")
    told = await press(chat, "admin", request, "approve")
    assert any("This private conversation is over" in said for said in told), told
    assert await grants(chat) == 0
    assert any("Request cancelled." in s for s in await press(chat, "admin", request, "cancel"))
    async with scene.runtime.sessionmaker() as session:
        row = await lookup_request(session, request_id=request.id)
    assert row is not None and row.status == "cancelled"


async def test_an_expired_request_and_a_connected_repo_are_told_in_the_direct_message(
    scene: Scene,
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(
            text(
                "UPDATE github_access_requests SET expires_at = now() - interval '1 minute' "
                "WHERE id = :id"
            ),
            {"id": request.id},
        )
    await poll_expired_requests_once(
        scene.runtime.sessionmaker,
        platform="slack",
        post=chat.app._post_github_request_expiry,
    )
    [said] = reached(scene, "D_MEMBER")
    assert "Stopped waiting for GitHub access. Ask again any time." in said
    assert f"Repo: {SITE}" in said
    notice = ConnectNotice(
        token_hash="abc", tenant_id=scene.tenant_id, requester_platform_user_id=MEMBER,
        agent_name="helper", origin_parent_channel_id="D_MEMBER",
        origin_thread_id=chat.rooms.chats["member"].scope_id,
        connected_repos=[{"name": SITE, "access": "read"}], notice_claimed_at=datetime.now(UTC),
    )  # fmt: skip
    assert await chat.app._send_connect_notice(notice)
    assert any(f"Connected {SITE}. Ready." in said for said in reached(scene, "D_MEMBER"))


def _can_connect(chat: _Private) -> None:
    """A GitHub app and a page for its links."""
    scene = chat.scene
    settings = scene.runtime.settings.model_copy(
        update={
            "github_app": GithubAppSettings(
                app_id="1", app_slug="app", private_key=SecretStr("key"),
                client_id="client", client_secret=SecretStr("secret"),
            ),
            "mcp": scene.runtime.settings.mcp.model_copy(
                update={"public_url": HttpUrl("https://mcp.test/mcp")}
            ),
        }
    )  # fmt: skip
    chat.app.runtime = scene.runtime = replace(scene.runtime, settings=settings)


@pytest.mark.parametrize(
    ("failure", "named"),
    [
        (TimeoutError(), True),
        (["malformed"], True),
        (ZeroDivisionError("a bug of ours"), True),
        (ZeroDivisionError("a bug of ours"), False),
    ],
    ids=["timeout", "unreadable", "bug", "bug in every name lookup"],
)
async def test_the_connect_link_is_sent_once_when_the_card_before_it_cannot_be_shown(
    scene: Scene, failure: Exception | list[str], named: bool
) -> None:
    """The workspace's name is asked for once, as part of the card; the link shows what it got."""
    chat = await _Private.of(scene)
    _can_connect(chat)
    request = await ask(chat, "admin")
    answers: Any = scene.slack.mock
    if named:
        scene.slack.answer("auth.test", {"ok": True, "team": "Acme", "user_id": "UBOT"})
    else:
        lookup = scene.slack._forget("auth.test")  # pyright: ignore[reportPrivateUsage]
        answers.post(lookup, exception=failure, repeat=True)
    looked = _name_lookups(scene)
    url = scene.slack._forget("chat.postEphemeral")  # pyright: ignore[reportPrivateUsage]
    bad = {"exception": failure} if isinstance(failure, Exception) else {"payload": failure}
    if named:
        answers.post(url, **bad)
    answers.post(url, payload={"ok": True, "message_ts": "9.9"}, repeat=True)
    action = {"action_id": "github_request__decision", "value": f"{request.id}:connect"}
    await handle_action(scene.runtime, scene.click(ADMIN, action, channel="D_ADMIN"))
    posts = private_posts(scene)
    links = [post for post in posts if "/oauth/github/connect/" in json.dumps(post)]
    # Without a name that could be asked for, the card itself was never sent.
    assert (len(posts), len(links)) == (1 + named, 1) and links == posts[-1:]
    assert _name_lookups(scene) == looked + 1
    [attachment] = links[0]["attachments"]
    facts = f"Server: Acme\nRepo: {SITE}" if named else f"Repo: {SITE}"
    assert [b["text"]["text"] for b in attachment["blocks"] if b["type"] == "section"] == [
        f"Nothing is connected yet.\n{facts}\n\nTap the button and tick the repos to connect."
    ]
    async with scene.runtime.sessionmaker() as session:
        saved = await lookup_request(session, request_id=request.id)
    assert saved is not None and saved.status == "waiting_github"


async def test_a_card_that_is_written_twice_asks_for_the_workspaces_name_once(scene: Scene) -> None:
    """Maya cancels while the card says that it waits."""
    chat = await _Private.of(scene)
    _can_connect(chat)
    request = await ask(chat, "admin")
    scene.slack.answer("auth.test", {"ok": True, "team": "Acme", "user_id": "UBOT"})
    looked = _name_lookups(scene)
    url = scene.slack._forget("chat.postEphemeral")  # pyright: ignore[reportPrivateUsage]

    async def posted(_url: object, **_sent: Any) -> CallbackResult:
        async with scene.runtime.sessionmaker.begin() as session:
            await session.execute(text("UPDATE github_access_requests SET status = 'cancelled'"))
        return CallbackResult(payload={"ok": True, "message_ts": "9.9"})

    answers: Any = scene.slack.mock
    answers.post(url, callback=posted, repeat=True)
    action = {"action_id": "github_request__decision", "value": f"{request.id}:connect"}
    await handle_action(scene.runtime, scene.click(ADMIN, action, channel="D_ADMIN"))
    facts = f"Server: Acme\nRepo: {SITE}"
    assert [shown_text(post).strip() for post in private_posts(scene)[:2]] == [
        f"Waiting for GitHub confirmation.\n{facts}",
        f"Request cancelled.\n{facts}",
    ]
    assert _name_lookups(scene) == looked + 1


@pytest.mark.parametrize("named", [True, False], ids=["server and repo", "repo only"])
async def test_the_connect_link_and_its_confirmation_say_what_they_are_for(
    scene: Scene, named: bool
) -> None:
    chat = await _Private.of(scene)
    _can_connect(chat)
    request = await ask(chat, "admin")
    if named:
        scene.slack.answer("auth.test", {"ok": True, "team": "Acme", "user_id": "UBOT"})
    else:
        _answer(scene, "auth.test", ["malformed"])
    facts = f"Server: Acme\nRepo: {SITE}" if named else f"Repo: {SITE}"
    action = {"action_id": "github_request__decision", "value": f"{request.id}:connect"}
    await handle_action(scene.runtime, scene.click(ADMIN, action, channel="D_ADMIN"))
    waiting_card, connect_card = private_posts(scene)
    assert shown_text(waiting_card).strip() == f"Waiting for GitHub confirmation.\n{facts}"
    [attachment] = connect_card["attachments"]
    assert [b["text"]["text"] for b in attachment["blocks"] if b["type"] == "section"] == [
        f"Nothing is connected yet.\n{facts}\n\nTap the button and tick the repos to connect."
    ]
    scene.clear()
    server = "\nServer: Acme" if named else ""
    scope = chat.rooms.chats["admin"].scope_id
    for origin, asked, repo, expected in (
        (scope, None, SITE, f"Connected {SITE}. Ready.{server}"),
        # Her request for `SITE` waits here; this link was not made for it.
        (scope, None, "acme/docs", f"Connected acme/docs. Ready.{server}"),
        (scope, "acme/new", "acme/docs", f"Connected acme/docs. Ready.{server}\nRepo: acme/new"),
        (scope, SITE, SITE, f"Connected {SITE}. Ready.{server}"),
        (scope, SITE, "Acme/Site", f"Connected Acme/Site. Ready.{server}"),
        (scope, SITE, f"{SITE}-docs", f"Connected {SITE}-docs. Ready.{server}\nRepo: {SITE}"),
        (scope, SITE, f"{SITE}.-docs", f"Connected {SITE}.-docs. Ready.{server}\nRepo: {SITE}"),
        (None, None, SITE, f"Connected {SITE}. Ready."),
    ):
        notice = ConnectNotice(
            token_hash="abc", tenant_id=scene.tenant_id, requester_platform_user_id=ADMIN,
            agent_name="helper", origin_parent_channel_id="D_ADMIN", origin_thread_id=origin,
            requested_repo=asked, connected_repos=[{"name": repo, "access": "read"}],
            notice_claimed_at=datetime.now(UTC),
        )  # fmt: skip
        assert await chat.app._send_connect_notice(notice)  # pyright: ignore[reportPrivateUsage]
        assert [words.strip() for words in reached(scene, "D_ADMIN")] == [expected]


async def test_a_refused_key_form_says_so_in_the_direct_message(scene: Scene) -> None:
    chat = await _Private.of(scene)
    person, row = chat.person("member"), chat.rooms.chats["member"]
    token = mint_request_token()
    async with scene.runtime.sessionmaker.begin() as session:
        await create_credential_request(
            session, token=token, kind="env", tenant_id=person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=person.tenant_id, ma_agent_id=AGENT),
            account_id=person.account_id, target="OPENAI_API_KEY", mcp_server_url=None,
            requester_platform_user_id=MEMBER, channel_id=row.channel_id, platform="slack",
            parent_channel_id=row.channel_id, origin_thread_id=row.scope_id,
            posted_message_id=_CARD_TS, expires_at=datetime.now(UTC) - timedelta(minutes=1),
            idempotency_key=uuid.uuid4(), target_ma_agent_id=AGENT, target_name="helper",
            requested_work=None,
        )  # fmt: skip

    async def no_dispatch(**_: object) -> None: ...

    await run_env_credential_submission(
        scene.runtime, team_id=_TEAM, user_id=MEMBER, channel_id=row.channel_id,
        message_ts=_CARD_TS, token=token, value="s3cr3t", dispatch_continuations=no_dispatch,
    )  # fmt: skip
    assert any("no longer valid" in said for said in reached(scene, "D_MEMBER"))


async def approved_github(chat: _Private) -> None:
    """An admin adds the repo in the server, and the scheduled pass goes on."""
    scene = chat.scene
    request = await ask(chat, "member")
    async with scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
            key="github_user_access", value="on", set_by=None, surface="cli",
        )  # fmt: skip
        await github_access.stage_grant(
            session, tenant_id=scene.tenant_id, agent_id=request.agent_id, repo_id=701,
            baseline_access="none", ceiling_access="write",
            granted_by_account_id=scene.accounts[ADMIN],
        )  # fmt: skip
    async with scene.runtime.sessionmaker.begin() as session:
        assert await go_on_with_granted_dms(session, tenant_id=scene.tenant_id) == 1


async def saved_input(chat: _Private) -> None:
    """The person types the value a form asked for."""
    scene, person, row = chat.scene, chat.person("member"), chat.rooms.chats["member"]
    token = mint_request_token()
    async with scene.runtime.sessionmaker.begin() as session:
        await create_credential_request(
            session, token=token, kind="env", tenant_id=person.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=person.tenant_id, ma_agent_id=AGENT),
            account_id=person.account_id, target="TOGGL_TOKEN", mcp_server_url=None,
            requester_platform_user_id=MEMBER, channel_id=row.channel_id, platform="slack",
            parent_channel_id=row.channel_id, origin_thread_id=row.scope_id,
            posted_message_id=_CARD_TS, expires_at=datetime.now(UTC) + timedelta(minutes=10),
            idempotency_key=uuid.uuid4(), target_ma_agent_id=AGENT, target_name="helper",
            requested_work="fix the footer",
        )  # fmt: skip

    async def later(**_: object) -> None:
        """The wake poller picks the work up."""

    await run_env_credential_submission(
        scene.runtime, team_id=_TEAM, user_id=MEMBER, channel_id=row.channel_id,
        message_ts=_CARD_TS, token=token, value="s3cr3t", dispatch_continuations=later,
    )  # fmt: skip


async def writes(chat: _Private, *, ago: float = 0) -> list[str]:
    """The person writes to the agent; what they get back."""
    async with chat.scene.runtime.sessionmaker.begin() as session:
        await set_feature_value(
            session, tenant_id=chat.scene.tenant_id, target=FeatureTarget("workspace"),
            key="dm_debounce_seconds", value="0", set_by=None, surface="cli",
        )  # fmt: skip
    before = len(chat.scene.posted())
    message = {
        "type": "message", "channel_type": "im", "channel": "D_MEMBER", "user": MEMBER,
        "ts": f"{time.time() - ago:.6f}", "text": "Good morning",
    }  # fmt: skip
    await handle_direct_message(chat.scene.runtime, message, team_id=_TEAM)
    return [shown_text(post).split("\n\n_Ref ")[0] for post in chat.scene.posted()[before:]]


async def wrote(chat: _Private) -> None:
    """The person wrote a minute ago and has the answer."""
    assert await writes(chat, ago=60) == [ANSWER]
    assert len(chat.rooms.asked()) == 1, "the earlier turn ran"
    chat.rooms.sent.clear()


@pytest.mark.parametrize("before", [False, True], ids=["first turn", "later turn"])
@pytest.mark.parametrize("start", [approved_github, saved_input], ids=lambda start: start.__name__)
async def test_queued_work_starts_in_a_direct_message_opened_from_a_channel(
    scene: Scene, start: Callable[[_Private], Awaitable[None]], before: bool
) -> None:
    """The conversation is billed to that channel, but it runs in the direct message."""
    chat = await _Private.of(scene)
    if before:
        await wrote(chat)
    await start(chat)
    assert await chat.poll() == [ANSWER]
    [asked] = chat.rooms.asked()
    assert "fix the footer" in asked and await waiting(chat) == 0


@pytest.mark.parametrize("start", [approved_github, saved_input], ids=lambda start: start.__name__)
@pytest.mark.parametrize("limit", [5, 0], ids=["has room", "used up"])
async def test_queued_work_is_paid_by_the_channel_the_direct_message_came_from(
    scene: Scene, start: Callable[[_Private], Awaitable[None]], limit: int
) -> None:
    chat = await _Private.of(scene)
    async with scene.runtime.sessionmaker.begin() as session:
        await set_channel_budget(
            session, tenant_id=scene.tenant_id, platform="slack", channel_id=SOURCE,
            limit_usd=Decimal(limit), window="monthly", starts_at=None, ends_at=None,
            set_by_account_id=None,
        )  # fmt: skip
    await start(chat)
    said = "\n".join(await chat.poll())
    async with scene.runtime.sessionmaker() as session:
        paid = (await session.scalars(text("SELECT channel_id FROM usage_events"))).all()
    if limit:
        assert ANSWER in said and paid == [SOURCE], (said, paid)
        assert await ended(chat) == [("delivered", None)]
    else:
        assert said.count("The channel budget for this conversation is used up.") == 1, said
        assert chat.rooms.asked() == [] and paid == [], "no turn runs"
        assert await ended(chat) == [("skipped", "admission_denied:channel_budget_exceeded")]
    assert await chat.poll() == [], "and hears it once"


@pytest.mark.parametrize("reason", ["github_access_ready", "task_handoff"])
async def test_queued_work_runs_as_the_next_turn_of_the_direct_message(
    scene: Scene, reason: ContinuationReason
) -> None:
    chat = await _Private.of(scene)
    await queued(chat, reason)
    assert await chat.poll() == [ANSWER]
    [asked] = chat.rooms.asked()
    assert "fix the footer" in asked and await waiting(chat) == 0


@pytest.mark.parametrize("reason", ["github_access_ready", "timer"])
async def test_a_process_that_lost_its_messages_leaves_the_work_of_a_direct_message(
    scene: Scene, monkeypatch: pytest.MonkeyPatch, reason: ContinuationReason
) -> None:
    chat = await _Private.of(scene)
    await opened_by_itself(chat)  # A timer runs only there.
    await queued(chat, reason)
    messages = chat.app._messages  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(messages, "queue", object())  # It records how its messages end.
    monkeypatch.setattr(messages, "still_ours", lambda: False)
    assert await chat.poll() == [] and chat.rooms.asked() == []
    assert await waiting(chat) == 1, "another process may take it at once"
    monkeypatch.undo()
    assert ANSWER in "\n".join(await chat.poll()) and await waiting(chat) == 0


@pytest.mark.parametrize(
    "when", ["the chat is read", "Slack puts the notice off", "the connection breaks"]
)
async def test_a_notice_in_a_direct_message_is_left_to_another_process_after_a_loss(
    scene: Scene, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """The work goes back, and the other process says why it can't go on."""
    chat = await _Private.of(scene)
    await queued(chat, "github_access_ready", agent="agent_before")
    messages = chat.app._messages  # pyright: ignore[reportPrivateUsage]
    lost, reads, real = asyncio.Event(), count(1), private_chats.private_chat_over

    async def over(*given: Any, **named: Any) -> Any:
        found = await real(*given, **named)
        if next(reads) == 3:  # Before the decision, before the turn, and before the post.
            lost.set()
        return found

    async def waits(_: float) -> None:
        lost.set()

    async def later(_url: object, **_: object) -> CallbackResult:
        if when == "the connection breaks":
            raise aiohttp.ServerDisconnectedError
        body = {"ok": False, "error": "ratelimited"}
        return CallbackResult(status=429, payload=body, headers={"Retry-After": "0"}, reason="No")

    with monkeypatch.context() as broken:
        broken.setattr(messages, "queue", object())  # It records how its messages end.
        broken.setattr(messages, "still_ours", lambda: not lost.is_set())
        if when == "the chat is read":
            broken.setattr(private_chats, "private_chat_over", over)  # patch-ok: a slow read
        else:
            scene.slack.answer_with("chat.postMessage", later)
            # patch-ok: the seconds that Slack's client waits
            for module in (builtin_async_handlers, async_handler):
                broken.setattr(module, "asyncio", SimpleNamespace(sleep=waits))
        sent = await chat.poll()
    assert lost.is_set() and len(sent) == (0 if when == "the chat is read" else 1)
    assert await ended(chat) == [("pending", None)]
    scene.slack.answer("chat.postMessage", CHAT_OK_PAYLOAD)
    [told] = await chat.poll()
    assert told.startswith("Work here was queued for helper, but ")
    assert await ended(chat) == [("skipped", "skip_target_changed")]


async def test_queued_work_waits_for_the_reply_that_runs_and_then_runs_once(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "github_access_ready")

    async def nothing() -> None: ...

    assert await chat.rooms.while_it_waits("member", chat.poll, nothing) == [ANSWER]
    assert len(chat.rooms.asked()) == 1 and await ended(chat) == [("delivered", None)]
    assert await chat.poll() == []


@pytest.mark.parametrize("by", ["a message", "queued work"])
async def test_a_person_who_leaves_the_group_while_their_turn_waits_gets_none(
    scene: Scene, by: str
) -> None:
    chat = await _Private.of(scene)
    staff = [MEMBER]

    async def members() -> list[str]:
        return list(staff)

    async def leaves() -> None:
        staff.clear()

    await only_staff(chat, members)
    if by == "a message":
        assert await chat.rooms.while_it_waits("member", lambda: writes(chat), leaves) == [
            "You can't have a private conversation with this agent here.\n\n"
            "Ask an admin if you think you should have access."
        ]
    else:
        await cache_says(chat, [MEMBER])
        await queued(chat, "github_access_ready")
        assert await chat.rooms.while_it_waits("member", chat.poll, leaves) == []
        assert await ended(chat) == [("skipped", "dispatch_failed")]
    assert chat.rooms.asked() == [], "the agent is not asked"


async def test_queued_work_of_a_person_who_just_joined_the_group_runs(scene: Scene) -> None:
    chat = await _Private.of(scene)

    async def members() -> list[str]:
        return [MEMBER]

    await only_staff(chat, members)
    await cache_says(chat, [])
    await queued(chat, "github_access_ready")
    assert await chat.poll() == [ANSWER]
    assert await ended(chat) == [("delivered", None)]


async def test_a_first_message_is_answered_on_the_fresh_look_that_let_it_start(
    scene: Scene,
) -> None:
    """The cache still says the person is not in the group."""
    chat = await _Private.of(scene)

    async def members() -> list[str]:
        return [MEMBER]

    await only_staff(chat, members)
    await cache_says(chat, [])
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(text("DELETE FROM direct_message_conversations"))
    assert await writes(chat) == [ANSWER]


async def test_a_message_in_an_open_conversation_reads_the_group_from_the_cache(
    scene: Scene,
) -> None:
    chat = await _Private.of(scene)
    lookups: list[str] = []

    async def members() -> list[str]:
        lookups.append("S_STAFF")
        return [MEMBER]

    await only_staff(chat, members)
    await cache_says(chat, [MEMBER])
    slack_says_of_the_person(scene, lambda: lookups.append("the person"))
    assert await writes(chat) == [ANSWER]
    assert lookups == ["the person"]


def slack_says_of_the_person(scene: Scene, answer: Callable[[], Any]) -> None:
    """What `users.info` answers: an exception is raised, None is Slack's usual answer."""
    [info] = [m for m in scene.slack.mock._matches.values() if m.url_or_pattern == _USERS_INFO]
    usual = info.callback

    def asked(url: yarl.URL, **_: object) -> Any:
        said = answer()
        if isinstance(said, Exception):
            raise said
        return usual(url) if said is None else said

    info.callback = asked


@pytest.mark.parametrize(
    "unread",
    [
        "the group",
        CallbackResult(payload={"ok": False, "error": "internal_error"}),
        aiohttp.ClientError("no answer"),
        TimeoutError(),
    ],
    ids=["the group", "Slack's error", "the network", "a timeout"],
)
async def test_queued_work_waits_while_slack_cannot_say_who_the_person_is(
    scene: Scene, unread: Any
) -> None:
    chat = await _Private.of(scene)
    down = True

    async def members() -> list[str] | None:
        return None if down and unread == "the group" else [MEMBER]

    await only_staff(chat, members)
    slack_says_of_the_person(scene, lambda: unread if down and unread != "the group" else None)
    await queued(chat, "github_access_ready")
    assert await chat.poll() == [] and chat.rooms.asked() == [], "nothing is said"
    assert await ended(chat) == [("pending", None)], "it goes back to the queue"
    down = False
    await due_again(chat)
    assert await chat.poll() == [ANSWER]
    assert len(chat.rooms.asked()) == 1 and await ended(chat) == [("delivered", None)]


async def test_queued_work_put_back_before_it_was_sent_runs_later_once(scene: Scene) -> None:
    """The first try had the conversation already, which answers each message id only once."""
    chat = await _Private.of(scene)
    await queued(chat, "github_access_ready")
    service = scene.runtime.turn_deps.anthropic._client  # pyright: ignore[reportPrivateUsage]

    async def an_admin_makes_memory_read_only(request: httpx.Request) -> None:
        if (request.method, request.url.path) == ("POST", "/v1/sessions"):
            async with scene.runtime.sessionmaker.begin() as session:
                await set_feature_value(
                    session, tenant_id=scene.tenant_id, target=FeatureTarget("workspace"),
                    key="dm_memory_read_only", value="on", set_by=None, surface="cli",
                )  # fmt: skip

    service.event_hooks = {"request": [an_admin_makes_memory_read_only]}
    assert await chat.poll() == [] and chat.rooms.asked() == []
    assert await ended(chat) == [("pending", None)], "it goes back to the queue"
    await due_again(chat)
    assert await chat.poll() == [ANSWER]
    assert len(chat.rooms.asked()) == 1 and await ended(chat) == [("delivered", None)]
    assert await chat.poll() == []


async def test_work_that_comes_due_during_another_turn_runs_through_the_conversation_too(
    scene: Scene,
) -> None:
    chat = await _Private.of(scene)
    first, second = uuid.uuid4(), uuid.uuid4()
    await queued(chat, "github_access_ready", key=first)

    async def members() -> list[str]:
        if len(await ended(chat)) == 1:
            await queued(chat, "private_input_applied", key=second)
        return [MEMBER]

    await only_staff(chat, members)
    assert await chat.poll() == [ANSWER]
    assert await ended(chat) == [("delivered", None), ("pending", None)]
    assert await chat.poll() == [ANSWER]
    assert len(chat.rooms.asked()) == 2 and await ended(chat) == [("delivered", None)] * 2
    async with scene.runtime.sessionmaker() as session:
        row = chat.rooms.chats["member"]
        now = await get_conversation_by_scope(
            session, tenant_id=row.tenant_id, account_id=row.account_id, scope_id=row.scope_id
        )
    assert now is not None
    assert [i.partition(":")[0] for i in now.recent_message_ids] == [str(first), str(second)]
    assert await chat.poll() == []


async def test_queued_work_for_another_agent_says_who_answers_now(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "github_access_ready", agent="agent_before")
    [told] = await chat.poll()
    assert told.startswith("Work here was queued for helper, but ")
    assert "Ask again and the current agent will pick it up." in told
    assert chat.rooms.asked() == []
    assert await ended(chat) == [("skipped", "skip_target_changed")]
    assert await chat.poll() == []


async def set_timer(chat: _Private) -> None:
    """The agent sets a timer in this conversation, as its timer tool does."""
    person, row = chat.person("member"), chat.rooms.chats["member"]
    await schedule_timer(
        chat.scene.runtime.sessionmaker, tenant_id=person.tenant_id, platform="slack",
        parent_channel_id=row.channel_id, thread_id=row.scope_id,
        requester_account_id=person.account_id, requester_external_user_id=MEMBER,
        target_ma_agent_id=AGENT, target_name="helper", note="fix the footer",
        fire_at=datetime.now(UTC) + timedelta(hours=1),
    )  # fmt: skip


def while_looked_up(scene: Scene, happens: Callable[[], Awaitable[None]]) -> None:
    """`happens` once while Slack is asked who the person is."""
    found = scene.slack.mock._matches.values()
    [info] = [each for each in found if each.url_or_pattern == _USERS_INFO]
    answer, left = info.callback, [happens]

    async def asked(url: yarl.URL, **_: object) -> Any:
        if left:
            await left.pop()()
        return answer(url)

    info.callback = asked


async def opened_by_itself(chat: _Private) -> None:
    """The person wrote to the app directly, from no channel."""
    async with chat.scene.runtime.sessionmaker.begin() as session:
        await session.execute(
            text(
                "UPDATE direct_message_conversations SET source_channel_id = NULL, "
                "source_url = 'Private conversation'"
            )
        )


@pytest.mark.parametrize("by", ["the person", "Daimon, about a machine"])
async def test_no_timer_is_set_or_runs_where_a_channel_would_have_to_pay(
    scene: Scene, by: str
) -> None:
    """It does not know its conversation yet, so nobody would be charged for it."""
    chat = await _Private.of(scene)
    await wrote(chat)
    with pytest.raises(TimerError) as refused:
        await set_timer(chat)
    assert str(refused.value) == (
        "A timer can't run in this conversation. Nothing was saved. Tell the person to start "
        "a new conversation and ask for it there."
    )
    assert await ended(chat) == [], "nothing was saved"
    # One that waits already stays in the queue until the person starts a new conversation.
    key = uuid.uuid4() if by == "the person" else uuid.uuid5(uuid.NAMESPACE_URL, "a machine")
    await queued(chat, "timer", key=key)
    count = text("SELECT count(*) FROM usage_events")
    async with scene.runtime.sessionmaker() as session:
        paid = await session.scalar(count)
    before = len(scene.posted())
    with pytest.raises(ScopeViolation, match="session history differs from authorized channel"):
        await chat.poll()
    async with scene.runtime.sessionmaker() as session:
        assert await session.scalar(count) == paid, "nothing is charged"
    assert len(scene.posted()) == before and chat.rooms.asked() == []
    assert await ended(chat) == [("pending", None)]

    await replaced(chat, "member")
    [told] = await chat.poll()
    assert "A reminder from an earlier conversation is due:\n“fix the footer”" in told
    assert await ended(chat) == [("skipped", "thread_unavailable")]
    assert await chat.poll() == [] and chat.rooms.asked() == [], "told once"


@pytest.mark.parametrize("gone", [False, True], ids=["still there", "replaced while it starts"])
async def test_a_timer_answers_in_a_direct_message_of_its_own(scene: Scene, gone: bool) -> None:
    chat = await _Private.of(scene)
    await opened_by_itself(chat)
    await wrote(chat)
    await set_timer(chat)
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(text("UPDATE task_continuations SET available_at = now()"))
    if gone:
        while_looked_up(scene, lambda: replaced(chat, "member"))
    said = "\n".join([*await chat.poll(), scene.card_now()])
    assert (ANSWER in said) is not gone, said
    assert len(chat.rooms.asked()) == (0 if gone else 1)
    assert await ended(chat) == [("skipped", "dispatch_failed") if gone else ("delivered", None)]


async def test_queued_work_the_ai_service_refuses_is_told_once_and_settled(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "task_handoff")
    busy = AsyncMock(side_effect=ProviderError("overloaded", retryable=True))
    with patch("daimon.core.direct_messages.bind_session", busy):
        [told] = await chat.poll()
    assert told.startswith("Daimon's AI service is busy.\n\nTry again in a minute.")
    assert await waiting(chat) == 0
    assert await chat.poll() == [] and chat.rooms.asked() == []


@pytest.mark.parametrize(
    ("reason", "waits", "why"),
    [
        ("github_access_ready", False, "admission_denied:invoker_not_allowed"),
        ("github_access_ready", True, "admission_denied:invoker_not_allowed"),
        ("timer", False, "thread_unavailable"),
    ],
    ids=["a repo", "a repo whose turn waits", "a reminder"],
)
async def test_queued_work_of_a_replaced_conversation_never_runs(
    scene: Scene,
    reason: ContinuationReason,
    waits: bool,
    why: str,
) -> None:
    chat = await _Private.of(scene)
    await queued(chat, reason)
    if waits:
        said = await chat.rooms.while_it_waits(
            "member", chat.poll, lambda: replaced(chat, "member")
        )
    else:
        await replaced(chat, "member")
        said = await chat.poll()
    assert chat.rooms.asked() == []
    if reason == "timer":
        [told] = said
        assert "A reminder from an earlier conversation is due:\n“fix the footer”" in told
        [card] = scene.posted()[-1]["attachments"]
        assert card["color"] == NEUTRAL_COLOR, "news, not an error"
    else:
        assert said == []
    assert await ended(chat) == [("skipped", why)]
    assert await chat.poll() == [], "told once"


async def test_a_reminder_stays_silent_while_direct_messages_are_off(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "timer")
    async with scene.runtime.sessionmaker.begin() as session:
        await set_dm_enabled(session, tenant_id=scene.tenant_id, enabled=False)
    assert await chat.poll() == [] and chat.rooms.asked() == []
    assert await waiting(chat) == 0
