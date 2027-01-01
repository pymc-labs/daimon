"""What an approved turn has of the messages its asker wrote between the ask and the approval.

The thread, the approval, the queue and the turn are real; only the AI service, Discord and Slack
are stand-ins.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from aioresponses import CallbackResult
from aioresponses import aioresponses as AioResponsesMock
from cryptography.fernet import Fernet
from daimon.adapters.slack.app import SlackApp
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import Membership
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.github_access_requests import request_access
from daimon.core.stores.github_app_installations import upsert
from daimon.core.stores.github_request_actions import approve_connected_request
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account, make_tenant_github_repo
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import AGENT_ID, build_turn_router
from .drivers import slack_driver
from .drivers.discord_driver import DiscordDriver
from .drivers.slack_driver import SlackDriver
from .test_private_input_dispatch import (
    _DISCORD,  # pyright: ignore[reportPrivateUsage]
    _SLACK,  # pyright: ignore[reportPrivateUsage]
    _mention,  # pyright: ignore[reportPrivateUsage]
    _seed_funded_tenant,  # pyright: ignore[reportPrivateUsage]
    _Thread,  # pyright: ignore[reportPrivateUsage]
)

pytestmark = pytest.mark.usefixtures("plain_cards")

WORK = "Fix the footer of the site"
MENTIONED = "Use the blue logo."
PLAIN = "Leave the footer alone."


async def _dispatch(
    place: _Thread, sessions: async_sessionmaker[AsyncSession], router: Any, *,
    tenant_id: Any, account_id: Any, plain_at: datetime,
) -> None:  # fmt: skip
    """The queue's pass over the thread, whose newest message is `PLAIN`, without a mention."""
    if place.platform == "discord":
        discord = DiscordDriver()
        bot = discord._make_bot(discord._make_runtime(sessions, router))  # pyright: ignore[reportPrivateUsage]
        cast(Any, bot.membership_resolver).members[place.user_id] = Membership(is_member=True)
        thread = cast(
            Any,
            discord._make_message(  # pyright: ignore[reportPrivateUsage]
                workspace_id=place.workspace_id, channel_id=place.thread_id,
                user_id=place.user_id, text="",
            ).channel,
        )  # fmt: skip

        async def history(**_: object) -> AsyncIterator[Any]:
            message = MagicMock(content=PLAIN, created_at=plain_at)
            message.author.bot, message.author.id = False, int(place.user_id)
            yield message

        thread.history = history
        await bot.dispatch_continuations_in_thread(
            tenant_id=tenant_id, thread=thread, guild_id=place.workspace_id
        )
        return

    def replies(url: Any, **_: object) -> CallbackResult:
        newer = plain_at.timestamp() > float(url.query.get("oldest") or 0)
        message = {"type": "message", "user": place.user_id, "text": PLAIN}
        message["ts"] = f"{plain_at.timestamp():.6f}"
        return CallbackResult(
            payload={"ok": True, "has_more": False, "messages": [message] if newer else []}
        )

    app = SlackApp(
        runtime=SlackDriver()._make_runtime(  # pyright: ignore[reportPrivateUsage]
            sessions, router, fernet_key=Fernet.generate_key().decode()
        )
    )
    with AioResponsesMock() as mock:
        mock.get(  # pyright: ignore[reportUnknownMemberType]
            slack_driver._CONVERSATIONS_REPLIES_PATTERN,  # pyright: ignore[reportPrivateUsage]
            callback=replies, repeat=True,
        )  # fmt: skip
        slack_driver._register_slack_defaults(mock, team_id=place.workspace_id)  # pyright: ignore[reportPrivateUsage]
        await app.dispatch_continuations_in_thread(
            web_client=AsyncWebClient(token="xoxb-test"), tenant_id=tenant_id,
            channel=place.parent_channel_id, thread_id=place.thread_id, account_id=account_id,
            team_id=place.workspace_id,
        )  # fmt: skip


def _said_to_the_model(bodies: list[dict[str, Any]]) -> list[str]:
    return [
        "".join(block.get("text", "") for block in event["content"])
        for body in bodies
        for event in body["events"]
        if event["type"] == "user.message"
    ]


async def _asked_then_approved(
    place: _Thread, sessions: async_sessionmaker[AsyncSession], db_session: AsyncSession, *,
    plain_after: timedelta,
) -> tuple[list[str], tuple[str, str | None]]:  # fmt: skip
    """What the model was told, and how the approved work ended."""
    tenant_id, account_id = await _seed_funded_tenant(db_session, place)
    bodies: list[dict[str, Any]] = []
    # The routes serve one session only, so every turn here runs in that one.
    router = build_turn_router(
        str(tenant_id), fresh_event_ids=True, session_id="sess_parity_test",
        sent_event_bodies=bodies,
    )  # fmt: skip
    await _mention(place, sessionmaker=sessions, router=router, tenant_id=tenant_id, text="Hello")
    async with sessions.begin() as session:
        tenant = await get_tenant(session, tenant_id)
        assert tenant is not None
        admin = await make_account(session, tenant=tenant)
        await set_role(session, admin.id, Role.ADMIN)
        await upsert(
            session, installation_id=71, account_login="acme", repo_full_names=["acme/site"]
        )
        await make_tenant_github_repo(
            session, tenant_id=tenant_id, repo_id=101, full_name="acme/site", installation_id=71
        )
        request = await request_access(
            session, tenant_id=tenant_id, requester_account_id=account_id,
            requester_platform_user_id=place.user_id, platform=cast(Any, place.platform),
            parent_channel_id=place.parent_channel_id, thread_id=place.thread_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT_ID),
            ma_agent_id=AGENT_ID, agent_name="test-agent", repo_name="acme/site",
            requested_work=WORK, required_ability="write", is_admin=False,
        )  # fmt: skip
    await _mention(place, sessionmaker=sessions, router=router, tenant_id=tenant_id, text=MENTIONED)
    async with sessions.begin() as session:
        assert await approve_connected_request(
            session, tenant_id=tenant_id, request_id=request.id, account_id=admin.id
        )
    async with sessions.begin() as session:
        # The grant goes, so that the turn asks GitHub for nothing: tested elsewhere.
        await session.execute(text("DELETE FROM agent_github_grants"))
        entry = await get_continuation(session, idempotency_key=request.id)
    assert entry is not None
    await _dispatch(
        place, sessions, router, tenant_id=tenant_id, account_id=account_id,
        plain_at=entry.created_at + plain_after,
    )  # fmt: skip
    async with sessions() as session:
        ended = await get_continuation(session, idempotency_key=request.id)
    assert ended is not None
    return _said_to_the_model(bodies), (ended.status, ended.skip_reason)


@pytest.mark.parametrize("place", [_DISCORD, _SLACK], ids=lambda place: place.platform)
async def test_known_limit_an_approved_turn_is_not_sent_a_plain_message_written_before_it(
    place: _Thread,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The work starts, as it should after an "ok, thanks". The limit: the model is not told it.

    What the person said in a mention is in the session, as a turn of its own.
    """
    told, ended = await _asked_then_approved(
        place, db_session_factory, db_session, plain_after=-timedelta(milliseconds=1)
    )
    assert ended == ("delivered", None)
    _hello, mention, work = told
    assert MENTIONED in mention
    assert work.rpartition("</turn_controls>\n")[2] == "Fix the footer of the site"
    assert PLAIN not in json.dumps(told)


@pytest.mark.parametrize("place", [_DISCORD, _SLACK], ids=lambda place: place.platform)
async def test_a_plain_message_after_the_approval_replaces_the_approved_work(
    place: _Thread,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    told, ended = await _asked_then_approved(
        place, db_session_factory, db_session, plain_after=timedelta(milliseconds=1)
    )
    assert ended == ("skipped", "skip_superseded")
    assert len(told) == 2 and WORK not in json.dumps(told)
