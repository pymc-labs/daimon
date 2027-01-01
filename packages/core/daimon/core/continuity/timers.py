"""One-shot timers: the first source on the wake queue.

"Remind me in two hours", "check back tomorrow at nine": the agent leaves
itself a note, and at the given instant a turn runs in the same thread with
that note as its message. A timer is nothing but a wake
(`daimon.core.continuity.wakes`) with `reason='timer'` and
`available_at = fire_at`, so it inherits the queue's guarantees — it survives
restarts, runs at most once, goes through the same admission as a mention —
and resumes the thread's bound session, so the conversation's context carries
over. Creation counts and inserts under a per-person advisory lock, so the
pending cap holds under concurrent calls. Cancelling is `cancel_wake`: a
status flip, so a cancelled timer can never be claimed.

Recurring asks are routines, not timers.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from typing import Final, Literal

from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.continuity.wakes import cancel_wake
from daimon.core.errors import DaimonError
from daimon.core.stores.direct_messages import get_conversation_in_scope
from daimon.core.stores.domain import ChatPlatform, TaskContinuationRow
from daimon.core.stores.task_continuations import (
    count_pending_timer_rows,
    get_continuation,
    list_pending_timer_rows,
    lock_timer_quota,
    record_continuation,
)
from mux.contracts.ids import Provider
from mux.errors import ScopeViolation
from mux.profiles import backend_profile
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "MAX_PENDING_TIMERS",
    "MAX_TIMER_NOTE",
    "TIMER_MAX_DELAY",
    "TIMER_MIN_DELAY",
    "TimerError",
    "can_fire_on",
    "cancel_timer",
    "find_timer",
    "list_timers",
    "parse_fire_at",
    "provider_at_fire",
    "schedule_timer",
    "set_by_person",
    "timer_dispatch_scope",
]

#: Nearer than this is not a timer, it is the current turn.
TIMER_MIN_DELAY: Final[timedelta] = timedelta(minutes=1)

#: Further out than this, the conversation it resumes is unlikely to matter.
TIMER_MAX_DELAY: Final[timedelta] = timedelta(days=90)

#: The note is the whole brief the future turn gets besides the thread.
MAX_TIMER_NOTE: Final[int] = 2000

#: Pending timers one person may hold in one workspace. Stops a looping agent
#: from filling the queue; nobody needs more reminders than this at once.
MAX_PENDING_TIMERS: Final[int] = 25


class TimerError(DaimonError):
    """A timer request that cannot be scheduled; the message is model-facing."""


def parse_fire_at(value: str, *, now: datetime) -> datetime:
    """An ISO 8601 instant with an explicit UTC offset, inside the allowed window.

    A naive time is refused rather than guessed: "9am" means a different
    instant for every person, and the offset is what the agent must settle.
    """
    try:
        fire_at = datetime.fromisoformat(value)
    except ValueError as exc:
        raise TimerError(
            f"fire_at {value!r} is not an ISO 8601 time; use e.g. 2026-09-29T09:00:00+02:00."
        ) from exc
    if fire_at.tzinfo is None or fire_at.utcoffset() is None:
        raise TimerError(
            "fire_at needs a UTC offset (e.g. +00:00); work out the person's timezone first."
        )
    fire_at = fire_at.astimezone(UTC)
    if fire_at < now + TIMER_MIN_DELAY:
        raise TimerError("fire_at must be at least one minute from now.")
    if fire_at > now + TIMER_MAX_DELAY:
        raise TimerError("fire_at must be within 90 days.")
    return fire_at


async def provider_at_fire(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str,
    caller_id: str,
    target_ma_agent_id: str,
) -> Provider | None:
    """The provider a timer's turn would run on, as its admission decides
    (`effective_thread_backend`); None where admission would refuse the conversation. In a Discord
    private chat the turn opens a scope of its own, so what was picked in that chat does not
    count and the agent's own provider does."""
    from daimon.core.channel_backend import (
        AnsweringAgent,
        BackendUnsupported,
        effective_thread_backend,
    )

    agent = AnsweringAgent.of(tenant_id, target_ma_agent_id)
    if in_own_scope(platform, thread_id):
        channel_id = thread_id = f"{DM_SCOPE_PREFIX}{uuid.uuid4()}"
    try:
        return await effective_thread_backend(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            thread_id=thread_id,
            caller_id=caller_id,
            agent_id=agent.agent_id,
            daimon_record=agent.daimon_record,
            # Main's present limit, kept on purpose until a timer stores its conversation: it
            # does not know the channel a private chat was opened from, which pays for it, so
            # nobody would be charged. Only an agent on Claude is refused: the other providers
            # keep a record of their own, which was always asked first, and their timers run.
            billed_here=thread_id.startswith(DM_SCOPE_PREFIX),
        )
    except (ScopeViolation, BackendUnsupported):
        return None


def in_own_scope(platform: str, thread_id: str) -> bool:
    """Whether a timer set in `thread_id` fires in a new scope (`run_dm_timer`)."""
    return platform == "discord" and thread_id.startswith(DM_SCOPE_PREFIX)


def timer_dispatch_scope(platform: str, thread_id: str) -> Literal["dm", "channel", "thread"]:
    """The same path the Discord dispatcher takes for a due timer."""
    if in_own_scope(platform, thread_id):
        return "dm"
    if platform == "discord" and thread_id.startswith(CHANNEL_SCOPE_PREFIX):
        return "channel"
    return "thread"


def can_fire_on(provider: Provider) -> bool:
    """Whether `provider` runs a turn nobody waits on (`runs_scope_timers`)."""
    from daimon.core.provider_switch_rules import wake_profile_supported

    return wake_profile_supported(backend_profile(provider), "timer")


async def _require_can_fire(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: ChatPlatform,
    channel_id: str,
    thread_id: str,
    caller_id: str,
    target_ma_agent_id: str,
) -> None:
    """Refuse a timer whose turn could never run (`provider_at_fire`), or whose private chat is
    gone."""
    from daimon.core.turn.notices import provider_name

    provider = await provider_at_fire(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        caller_id=caller_id,
        target_ma_agent_id=target_ma_agent_id,
    )
    gone = (
        thread_id.startswith(DM_SCOPE_PREFIX)
        and not in_own_scope(platform, thread_id)
        and await get_conversation_in_scope(session, tenant_id=tenant_id, scope_id=thread_id)
        is None
    )
    if provider is None or gone:
        raise TimerError(
            "A timer can't run in this conversation. Nothing was saved. Tell the person to start "
            "a new conversation and ask for it there."
        )
    if can_fire_on(provider):
        return
    name = provider_name(provider)
    if in_own_scope(platform, thread_id):
        raise TimerError(
            f"This agent runs on {name}, where a reply can't start by itself, so a timer can't "
            "run in a private chat with it. Nothing was saved. Tell the person. They can ask "
            "again here when it's time, or ask an agent on another provider."
        )
    raise TimerError(
        f"This conversation runs on {name}, where a reply can't start by "
        "itself, so a timer can't run here. Nothing was saved. Tell the person. They can ask "
        "again here when it's time, or pick a model from another provider for this "
        "conversation and set the timer again. If they can't pick one, an admin can."
    )


async def schedule_timer(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: ChatPlatform,
    parent_channel_id: str,
    thread_id: str,
    requester_account_id: uuid.UUID,
    requester_external_user_id: str,
    target_ma_agent_id: str,
    target_name: str,
    note: str,
    fire_at: datetime,
) -> uuid.UUID:
    """Queue a timer; its id (the wake's idempotency key) is what cancels it."""
    note = note.strip()
    if not note:
        raise TimerError("note is empty; say what to do when the timer fires.")
    if len(note) > MAX_TIMER_NOTE:
        raise TimerError(f"note is longer than {MAX_TIMER_NOTE} characters; shorten it.")
    async with sessionmaker() as session:
        await _require_can_fire(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=parent_channel_id,
            thread_id=thread_id,
            caller_id=requester_external_user_id,
            target_ma_agent_id=target_ma_agent_id,
        )
    timer_id = uuid.uuid4()
    # Count and insert under one per-person lock, so two concurrent creators
    # cannot both see room for the last timer.
    async with sessionmaker.begin() as session:
        await lock_timer_quota(session, tenant_id=tenant_id, account_id=requester_account_id)
        pending = await count_pending_timer_rows(
            session, tenant_id=tenant_id, requester_account_id=requester_account_id
        )
        if pending >= MAX_PENDING_TIMERS:
            raise TimerError(
                f"This person already has {MAX_PENDING_TIMERS} pending timers; cancel one first."
            )
        await record_continuation(
            session,
            tenant_id=tenant_id,
            platform=platform,
            parent_channel_id=parent_channel_id,
            thread_id=thread_id,
            requester_account_id=requester_account_id,
            requester_external_user_id=requester_external_user_id,
            target_ma_agent_id=target_ma_agent_id,
            target_name=target_name,
            reason="timer",
            idempotency_key=timer_id,
            requested_work=note,
            available_at=fire_at,
        )
    return timer_id


def set_by_person(row: TaskContinuationRow) -> bool:
    """Whether the wake is a timer its person set. Daimon queues its own notices about a machine
    with the same reason, under a key made from the machine's (uuid5), never a random one."""
    return row.reason == "timer" and row.idempotency_key.version == 4


async def list_timers(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> list[TaskContinuationRow]:
    """This person's timers that have not fired or been cancelled, soonest first."""
    async with sessionmaker() as session:
        return await list_pending_timer_rows(
            session, tenant_id=tenant_id, requester_account_id=account_id
        )


async def find_timer(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    timer_id: uuid.UUID,
    account_id: uuid.UUID,
    is_admin: bool,
) -> TaskContinuationRow | None:
    """The pending timer `timer_id` if this caller set it (any, for an admin), else None.

    Unknown, another person's, already fired and already cancelled look the same, so a
    probe learns nothing about other people's timers.
    """
    async with sessionmaker() as session:
        row = await get_continuation(session, idempotency_key=timer_id)
    if row is None or row.tenant_id != tenant_id or row.reason != "timer":
        return None
    if row.status != "pending" or (not is_admin and row.requester_account_id != account_id):
        return None
    return row


async def cancel_timer(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    timer_id: uuid.UUID,
    account_id: uuid.UUID,
    is_admin: bool,
) -> bool:
    """Cancel a pending timer this caller set (or any, for an admin); False when
    `find_timer` finds none for the caller."""
    found = await find_timer(
        sessionmaker,
        tenant_id=tenant_id,
        timer_id=timer_id,
        account_id=account_id,
        is_admin=is_admin,
    )
    if found is None:
        return False
    return await cancel_wake(sessionmaker, tenant_id=tenant_id, idempotency_key=timer_id)
