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
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.continuity.continuation import (
    WATCH_REASONS,
    HumanMessage,
    NothingLeftToRun,
    RecentMessages,
    ResponderChanged,
)
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.continuity.wakes import is_transient_denial
from daimon.core.direct_messages import DirectMessageAccessRevoked
from daimon.core.dm_access import private_chat_over
from daimon.core.stores.direct_messages import (
    ConversationReplaced,
    DirectMessageRow,
    get_conversation_by_scope,
)
from daimon.core.stores.domain import ChatPlatform, ContinuationReason, TaskContinuationRow
from daimon.core.turn.errors import (
    AdmissionDenialReason,
    AdmissionDenied,
    SessionBusyError,
    TurnNotStarted,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "ACCESS_DENIALS",
    "PRIVATE_REASONS",
    "access_lost",
    "dispatch_private_continuations",
    "queue_has_the_word",
]

#: Admission refusals that say the person may not have this private chat.
ACCESS_DENIALS: Final[frozenset[AdmissionDenialReason]] = frozenset(
    {
        "invoker_not_allowed",
        "writers_none",
        "runs_elsewhere",
        "own_agents_only",
        # A person with no internal role has room turns only (`audience_hold` on).
        "client_requester",
    }
)
#: Lost access a person is told about even for work they did not just ask for.
_TOLD_ACCESS: Final = ("source_sealed", "claim_superseded", "delivery_membership_unknown")

#: Every reason this dispatcher answers for: all but a timer, which has its own path.
PRIVATE_REASONS: Final[frozenset[ContinuationReason]] = frozenset(get_args(ContinuationReason)) - {
    "timer"
}

#: A watch reports in a private chat by its own path (`watch_report`), never as its next turn.
_WATCH_ELSEWHERE: Final = "A watch can't report in this chat.\n\nAsk Daimon to set it up again."

#: Runs one turn of the conversation with the work as its text, and delivers the answer.
RunPrivateTurn = Callable[[TaskContinuationRow, DirectMessageRow, str], Awaitable[None]]


def access_lost(exc: Exception) -> str | None:
    """Why the person may no longer be answered, when that is what `exc` says."""
    if isinstance(exc, DirectMessageAccessRevoked) or (
        isinstance(exc, AdmissionDenied) and exc.reason in ACCESS_DENIALS
    ):
        return exc.reason
    return None


def queue_has_the_word(exc: Exception) -> bool:
    """Whether the platform says nothing about queued work that ended with `exc`.

    The dispatcher offers such work again, tells the person itself or ends it in silence. Every
    other failure the platform shows. It raises both, so that none counts as delivered.
    """
    if (lost := access_lost(exc)) is not None:
        return lost not in _TOLD_ACCESS
    if isinstance(exc, AdmissionDenied):
        return is_transient_denial(exc) and not exc.send_attempted
    return isinstance(
        exc,
        (
            AnthropicDisabled,
            ConversationReplaced,
            NothingLeftToRun,
            ResponderChanged,
            SessionBusyError,
            TurnNotStarted,
        ),
    )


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
    may_start: Callable[[], bool] | None = None,
    before_notice: Callable[[], None] | None = None,
) -> None:
    """Run the work queued for the private chat `scope_id`, once.

    Nothing runs or is said where the chat was deleted or replaced, DMs are off or its source is
    sealed. `sent_at` reads when a message was sent from its id, None for an id that is no
    message: a person who wrote since the card was answered is answered there instead. `tell`
    posts why the work could not go on. Without `reasons` only an answered request card goes on,
    and the caller runs the rest itself. `run_turn` raises whatever kept its answer from the
    person, after telling them unless `queue_has_the_word`. `may_start` is the shared
    dispatcher's. `before_notice` is asked right before each `tell`, and the work is then
    settled after it: its `TurnNotStarted` gives the row back, for another process.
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
            if before_notice is not None:
                before_notice()
            await tell(row, _WATCH_ELSEWHERE)
            raise AdmissionDenied(reason="runs_elsewhere")
        try:
            await run_turn(row, chat, seed)
        except ConversationReplaced:
            raise AdmissionDenied(reason="invoker_not_allowed") from None

    async def notice(row: TaskContinuationRow, text: str, reason: str) -> None:
        if await still_open(row) is not None:
            if before_notice is not None:
                before_notice()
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
        settle_before_notice=before_notice is None,
        dispatch_errors=dispatch_errors,
        only=reasons,
        tells_provider_denials=True,
        may_start=may_start,
    )
