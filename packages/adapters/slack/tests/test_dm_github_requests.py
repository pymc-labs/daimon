"""GitHub access requests, notices and queued work in a Slack direct message.

Its conversation is no Slack thread, so nothing sent there may name one. The rows and the
agent's turns are real.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.slack.agent_setup.github_requests import handle_action, update_requester_card
from daimon.adapters.slack.blockkit import NEUTRAL_COLOR
from daimon.adapters.slack.credential_submissions import run_env_credential_submission
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.credential_requests import mint_request_token
from daimon.core.github_request_expiry import (
    poll_expired_requests_once,
    poll_settled_dm_requests_once,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import github_app_installations
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import set_dm_enabled, start_conversation
from daimon.core.stores.domain import ContinuationReason
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    lookup_request,
    record_delivery,
    request_access,
)
from daimon.core.stores.github_connect_notices import ConnectNotice
from daimon.core.stores.task_continuations import list_pending_continuations
from daimon.testing.connect_contract import AGENT, ANSWER, Who
from daimon.testing.factories import make_tenant_github_repo
from mux.errors import ProviderError
from sqlalchemy import text

from .conftest import shown_text
from .credential_helpers import _EPHEMERAL_URL
from .test_connection_cards import _CARD_TS, _TEAM, ADMIN, MEMBER, Scene, _Private
from .test_connection_cards import scene as scene

SITE = "acme/site"


def private_posts(scene: Scene) -> list[dict[str, Any]]:
    posts: list[Any] = scene.slack.mock.requests.get(("POST", _EPHEMERAL_URL), [])
    return [post.kwargs["json"] for post in posts]


def reached(scene: Scene, channel: str) -> list[str]:
    """What was said since the last look, all of it in the direct message `channel`."""
    said = [*private_posts(scene), *scene.posted()]
    assert said and all(p["channel"] == channel and not p.get("thread_ts") for p in said), said
    scene.clear()
    return [shown_text(post) for post in said]


async def ask(chat: _Private, who: Who) -> AccessRequest:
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


@pytest.mark.parametrize(
    ("outcome", "word", "button"),
    [
        ("refused", "doesn't have access", "Use another GitHub account"),
        ("limit", "team's limit", None),
    ],
)
async def test_committed_person_outcome_reaches_private_card(
    scene: Scene, outcome: str, word: str, button: str | None
) -> None:
    chat = await _Private.of(scene)
    request = await ask(chat, "member")
    async with scene.runtime.sessionmaker.begin() as session:
        await session.execute(
            text(
                "UPDATE github_access_requests SET status = 'cancelled', "
                "dm_settled_outcome = :outcome WHERE id = :id"
            ),
            {"outcome": outcome, "id": request.id},
        )

    async def unavailable(_request: AccessRequest) -> bool:
        return False

    assert (
        await poll_settled_dm_requests_once(
            scene.runtime.sessionmaker, platform="slack", post=unavailable
        )
        == 0
    )
    async with scene.runtime.sessionmaker() as session:
        pending = await lookup_request(session, request_id=request.id)
    assert pending is not None and pending.status == "cancelled"
    assert pending.dm_settled_delivered_at is None
    assert (
        await poll_settled_dm_requests_once(
            scene.runtime.sessionmaker, platform="slack", post=chat.app._post_github_dm_settlement
        )
        == 1
    )
    async with scene.runtime.sessionmaker() as session:
        saved = await lookup_request(session, request_id=request.id)
    assert saved is not None and saved.status == "cancelled"
    assert saved.dm_settled_outcome == outcome and saved.dm_settled_delivered_at is not None
    blocks = str(private_posts(scene)[-1]["blocks"])
    said = reached(scene, "D_MEMBER")
    assert any(word in line and "Repo: acme/site" in line for line in said)
    assert (button in blocks) if button else "Use another GitHub account" not in blocks
    assert "Cancel request" not in blocks
    assert (
        await poll_settled_dm_requests_once(
            scene.runtime.sessionmaker, platform="slack", post=chat.app._post_github_dm_settlement
        )
        == 0
    )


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
    assert any("Stopped waiting" in said for said in reached(scene, "D_MEMBER"))
    notice = ConnectNotice(
        token_hash="abc", tenant_id=scene.tenant_id, requester_platform_user_id=MEMBER,
        agent_name="helper", origin_parent_channel_id="D_MEMBER",
        origin_thread_id=chat.rooms.chats["member"].scope_id,
        connected_repos=[{"name": SITE, "access": "read"}], notice_claimed_at=datetime.now(UTC),
    )  # fmt: skip
    assert await chat.app._send_connect_notice(notice)
    assert any(f"Connected {SITE}. Ready." in said for said in reached(scene, "D_MEMBER"))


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
