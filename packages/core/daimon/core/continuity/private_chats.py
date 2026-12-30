"""Go on with work queued for a private chat: a card was answered, a long job finished.

A channel's thread runs what is queued for it as a turn of that thread. A private chat has no
thread: its scope (`dm:<uuid>`) names a conversation of one person, so the work goes on as the
next turn of that conversation (`direct_messages.reply_to_dm_result` with `continues`), which
admits the person again and runs under their fence. Timers of a private scope keep their own
path (`scope_timers`). A Teams 1:1 chat is a thread of its own and has no such scope: its work
goes on as a channel's does.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import datetime
from typing import Final, get_args

from anthropic import AsyncAnthropic
from daimon.core.continuity.continuation import WATCH_REASONS, HumanMessage, RecentMessages
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.dm_access import private_chat_over
from daimon.core.stores.direct_messages import DirectMessageRow, get_conversation_by_scope
from daimon.core.stores.domain import ChatPlatform, ContinuationReason, TaskContinuationRow
from daimon.core.turn.errors import AdmissionDenied
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["PRIVATE_REASONS", "dispatch_private_continuations"]

#: Every reason this dispatcher answers for: all but a timer, which has its own path.
PRIVATE_REASONS: Final[frozenset[ContinuationReason]] = frozenset(get_args(ContinuationReason)) - {
    "timer"
}

#: A watch reports in a private chat by its own path (`watch_report`), never as its next turn.
_WATCH_ELSEWHERE: Final = "A watch can't report in this chat.\n\nAsk Daimon to set it up again."

#: Runs one turn of the conversation with the work as its text, and delivers the answer.
RunPrivateTurn = Callable[[TaskContinuationRow, DirectMessageRow, str], Awaitable[None]]


async def dispatch_private_continuations(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    platform: ChatPlatform,
    scope_id: str,
    run_turn: RunPrivateTurn,
    sent_at: Callable[[str], datetime | None],
    tell: Callable[[TaskContinuationRow, str], Awaitable[None]],
    dispatch_errors: tuple[type[Exception], ...] = (),
    reasons: Collection[ContinuationReason] = ("private_input_applied",),
) -> None:
    """Run the work queued for the private chat `scope_id`, once.

    Nothing runs or is said where the chat was deleted or replaced, DMs are off or its source is
    sealed. `sent_at` reads when a message was sent from its id, None for an id that is no
    message: a person who wrote since the card was answered is answered there instead. `tell`
    posts why the work could not go on. Without `reasons` only an answered request card goes on,
    and the caller runs the rest itself.
    """

    async def still_open(row: TaskContinuationRow) -> DirectMessageRow | None:
        async with sessionmaker() as session:
            place = {"tenant_id": row.tenant_id, "account_id": row.requester_account_id}
            over = await private_chat_over(session, **place, platform=platform, scope_id=scope_id)
            if over is not None:
                return None
            return await get_conversation_by_scope(session, **place, scope_id=scope_id)

    async def context(row: TaskContinuationRow) -> tuple[RecentMessages, bool]:
        chat = await still_open(row)
        times = [] if chat is None else [sent_at(i) for i in chat.recent_message_ids]
        # A turn that runs in the chat now is waited for under its person's fence.
        return RecentMessages(
            tuple(HumanMessage(row.requester_external_user_id, t) for t in times if t is not None)
        ), False

    async def run(row: TaskContinuationRow, seed: str) -> None:
        chat = await still_open(row)
        if chat is None:
            raise AdmissionDenied(reason="invoker_not_allowed")
        if row.reason in WATCH_REASONS:
            await tell(row, _WATCH_ELSEWHERE)
            raise AdmissionDenied(reason="runs_elsewhere")
        await run_turn(row, chat, seed)

    async def notice(row: TaskContinuationRow, text: str, reason: str) -> None:
        if await still_open(row) is not None:
            await tell(row, text)

    await dispatch_pending_continuations(
        sessionmaker,
        anthropic,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=scope_id,
        run_follow_up=run,
        decision_context=context,
        notice=notice,
        dispatch_errors=dispatch_errors,
        only=reasons,
    )
