"""Slack I/O ports for the shared continuation and wake dispatcher."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import UTC, datetime
from typing import Any, cast

import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.slack.blockkit import notice_fields
from daimon.adapters.slack.context import DEFAULT_PAGE_LIMIT
from daimon.adapters.slack.repeats import CALL_ERRORS, only_while
from daimon.core.access_policy import DM_SCOPE_PREFIX, real_thread_id
from daimon.core.continuity.continuation import (
    ContinuationContextUnavailable,
    HumanMessage,
    RecentMessages,
)
from daimon.core.continuity.dispatch import dispatch_pending_continuations as dispatch_core
from daimon.core.stores.domain import ContinuationReason, TaskContinuationRow
from daimon.core.turn.protection import protection_state
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)
__all__ = ["RunFollowUp", "dispatch_pending_continuations"]

_NO_HISTORY: frozenset[str] = frozenset({"timer", "watch_fired", "job_finished", "confirmed_call"})
_HISTORY_MAX_PAGES = 20
RunFollowUp = Callable[[TaskContinuationRow, str], Awaitable[None]]


async def _latest_human_message_at(
    web_client: AsyncWebClient,
    *,
    channel: str,
    thread_ts: str,
    after: datetime,
    page_limit: int = DEFAULT_PAGE_LIMIT,
) -> RecentMessages:
    """Human posts after `after`, through at most 20 pages; core matches the requester."""
    recent: list[HumanMessage] = []
    cursor: str | None = None
    seen: set[str] = set()
    for _ in range(_HISTORY_MAX_PAGES):
        response = await web_client.conversations_replies(  # pyright: ignore[reportUnknownMemberType]
            channel=channel,
            ts=thread_ts,
            oldest=f"{after.timestamp():.6f}",
            inclusive=False,
            limit=page_limit,
            cursor=cursor,
        )
        messages = cast(list[dict[str, Any]], response["messages"])  # pyright: ignore[reportUnknownVariableType]
        for msg in messages:
            if "bot_id" in msg or not msg.get("user"):
                continue
            ts_value = cast(str | None, msg.get("ts"))
            if not ts_value:
                continue
            recent.append(
                HumanMessage(str(msg["user"]), datetime.fromtimestamp(float(ts_value), tz=UTC))
            )
        if not response.get("has_more"):
            return RecentMessages(tuple(recent))
        metadata = cast(dict[str, Any], response.get("response_metadata") or {})
        next_cursor = str(metadata.get("next_cursor") or "")
        if not next_cursor or next_cursor in seen:
            raise ContinuationContextUnavailable("Slack history cursor unavailable")
        seen.add(next_cursor)
        cursor = next_cursor
    log.warning("continuation.history_cap_reached", thread_id=thread_ts)
    return RecentMessages(tuple(recent), cap_reached=True)


async def dispatch_pending_continuations(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    web_client: AsyncWebClient,
    *,
    tenant_id: uuid.UUID,
    channel: str,
    thread_id: str,
    active_turn: bool,
    run_follow_up: RunFollowUp,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    only: Collection[ContinuationReason] | None = None,
    may_start: Callable[[], bool] | None = None,
    before_notice: Callable[[], None] = lambda: None,
    still_ours: Callable[[], bool] = lambda: True,
) -> None:
    """Dispatch under the caller's guard, preserving its active-turn check.

    With `only`, the thread's other rows are left as they are. `may_start` is the shared
    dispatcher's; None asks nothing. `before_notice` is asked right before each post, and
    `still_ours` before Slack's client repeats one; the `TurnNotStarted` of the first gives the row
    back, and another process tells.
    """

    async def latest(row: TaskContinuationRow) -> RecentMessages:
        return await _latest_human_message_at(
            web_client,
            channel=channel,
            thread_ts=thread_id,
            after=row.created_at,
            page_limit=page_limit,
        )

    async def context(row: TaskContinuationRow) -> tuple[RecentMessages, bool]:
        # A wake Daimon scheduled answers no human message, so a later one supersedes nothing.
        if row.reason in _NO_HISTORY:
            return RecentMessages(), active_turn
        return await latest(row), active_turn

    async def post(row: TaskContinuationRow, text: str, reason: str) -> None:
        # The access policy's may-post decision, asked right before each post:
        # a protected thread, or one whose protection can't be read, gets
        # nothing; the caller still settles the row.
        state = await protection_state(
            sessionmaker, tenant_id=tenant_id, channel_id=channel, thread_id=thread_id
        )
        if not state.may_post:
            log.info(
                "slack.continuation.notice_withheld",
                thread_id=thread_id,
                reason=reason,
                state=state.value,
            )
            return
        before_notice()
        try:
            with only_while(still_ours):
                await web_client.chat_postMessage(  # pyright: ignore[reportUnknownMemberType]
                    channel=channel, thread_ts=real_thread_id(thread_id), **notice_fields(text)
                )
        except CALL_ERRORS:
            before_notice()  # It was not repeated once it was not ours any more.
            raise

    await dispatch_core(
        sessionmaker,
        anthropic,
        tenant_id=tenant_id,
        platform="slack",
        thread_id=thread_id,
        run_follow_up=run_follow_up,
        decision_context=context,
        notice=post,
        settle_before_notice=False,
        notify_missing_seed=False,
        dispatch_errors=(SlackApiError,),
        now=now,
        only=only,
        # What is left here in a private chat names no channel that pays, as a timer there.
        billed_here=thread_id.startswith(DM_SCOPE_PREFIX),
        may_start=may_start,
    )
