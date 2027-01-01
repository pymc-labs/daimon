"""GitHub access requests, notices and queued work in a Slack direct message.

Its conversation is no Slack thread, so nothing sent there may name one. The rows and the
agent's turns are real.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import aiohttp
import httpx
import pytest
import yarl
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.github_requests import request_github_access_impl
from daimon.adapters.slack.agent_setup.github_requests import handle_action, update_requester_card
from daimon.adapters.slack.blockkit import NEUTRAL_COLOR
from daimon.adapters.slack.credential_submissions import run_env_credential_submission
from daimon.core.config import GithubAppSettings, McpSettings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.credential_requests import mint_request_token
from daimon.core.github_request_expiry import poll_expired_requests_once
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_access, github_app_installations
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import set_dm_enabled, start_conversation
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
from daimon.testing.connect_contract import AGENT, ANSWER, Who
from daimon.testing.factories import (
    make_github_account_access,
    make_github_repo_facts,
    make_tenant_github_repo,
)
from daimon.testing.sim.slack import SlackAPI
from mux.errors import ProviderError
from pydantic import HttpUrl, SecretStr
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text

from .conftest import shown_text
from .credential_helpers import _EPHEMERAL_URL
from .test_connection_cards import _CARD_TS, _TEAM, ADMIN, MEMBER, Scene, _Private
from .test_connection_cards import scene as scene

SITE = "acme/site"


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


async def queued(chat: _Private, reason: ContinuationReason) -> None:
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
                target_ma_agent_id=AGENT,
                target_name="helper",
                requested_work="fix the footer",
                reason=reason,
                idempotency_key=uuid.uuid4(),
            ),  # fmt: skip
            available_at=datetime.now(UTC) - timedelta(seconds=1),
        )


async def waiting(chat: _Private) -> int:
    person, row = chat.person("member"), chat.rooms.chats["member"]
    async with chat.scene.runtime.sessionmaker() as session:
        return len(
            await list_pending_continuations(
                session, tenant_id=person.tenant_id, platform="slack", thread_id=row.scope_id
            )
        )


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


@pytest.mark.parametrize("reason", ["github_access_ready", "task_handoff"])
async def test_queued_work_runs_as_the_next_turn_of_the_direct_message(
    scene: Scene, reason: ContinuationReason
) -> None:
    chat = await _Private.of(scene)
    await queued(chat, reason)
    assert await chat.poll() == [ANSWER]
    [asked] = chat.rooms.asked()
    assert "fix the footer" in asked and await waiting(chat) == 0


async def test_a_timer_answers_in_the_direct_message(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "timer")
    said = "\n".join([*await chat.poll(), scene.card_now()])
    assert ANSWER in said
    assert len(chat.rooms.asked()) == 1 and await waiting(chat) == 0


async def test_queued_work_the_ai_service_refuses_is_told_once_and_settled(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "task_handoff")
    busy = AsyncMock(side_effect=ProviderError("overloaded", retryable=True))
    with patch("daimon.core.direct_messages.bind_session", busy):
        [told] = await chat.poll()
    assert told.startswith("Daimon's AI service is busy.\n\nTry again in a minute.")
    assert await waiting(chat) == 0
    assert await chat.poll() == [] and chat.rooms.asked() == []


@pytest.mark.parametrize("reason", ["github_access_ready", "timer"])
async def test_queued_work_of_a_replaced_conversation_never_runs(
    scene: Scene, reason: ContinuationReason
) -> None:
    chat = await _Private.of(scene)
    await queued(chat, reason)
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
    assert await waiting(chat) == 0, "and nothing waits for it to come back"
    assert await chat.poll() == [], "told once"


async def test_a_reminder_stays_silent_while_direct_messages_are_off(scene: Scene) -> None:
    chat = await _Private.of(scene)
    await queued(chat, "timer")
    async with scene.runtime.sessionmaker.begin() as session:
        await set_dm_enabled(session, tenant_id=scene.tenant_id, enabled=False)
    assert await chat.poll() == [] and chat.rooms.asked() == []
    assert await waiting(chat) == 0
