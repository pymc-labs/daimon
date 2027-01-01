"""Run a thread's queued continuations and due wakes: claim, decide, then dispatch or settle.

The platform-neutral half of a continuation dispatcher, on the lease-based
wake queue (`daimon.core.continuity.wakes`). The adapter supplies the I/O as
callables: running the receiving agent's turn, posting a notice, and when a
person last spoke in the thread. A claim this process takes is settled or
released by it on every handled path; one it dies holding is left to the lease.
Notices go out only where the access policy lets the agent post.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import UTC, datetime
from typing import Literal

import anthropic as anthropic_pkg
import structlog
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import (
    AnthropicDisabled,
    guard_selfhosted_channel,
    independent_wake_provider_context,
)
from daimon.core.bot_access import BOT_ACCESS_RETRY_DELAY, BotAccessUnavailable
from daimon.core.channel_backend import AnsweringAgent, backend_refusal_causes
from daimon.core.continuity.continuation import (
    ContinuationContextUnavailable,
    ContinuationDecision,
    ContinuationRequest,
    NothingLeftToRun,
    RecentMessages,
    ResponderChanged,
    decide_continuation,
)
from daimon.core.continuity.wakes import (
    WAKE_RETRY_DELAY,
    WakeClaim,
    busy_retry_at,
    claim_wake,
    is_transient_denial,
    keep_wake,
    list_dispatchable_wakes,
    release_wake,
    retry_admission_denial,
    settle_wake,
    start_wake,
)
from daimon.core.errors import DaimonError, WatchFeatureUnreadable
from daimon.core.stores.domain import ChatPlatform, ContinuationReason, TaskContinuationRow
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.turn.errors import (
    AdmissionDenied,
    SessionBusyError,
    SessionPreparationFailed,
    TurnNotStarted,
)
from daimon.core.turn.notices import RefusalNouns, admission_refusal_text
from daimon.core.turn.protection import protection_state
from mux.errors import MuxError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

PROVIDER_REFUSED = (
    "This follow-up can't run: its agent runs on Claude, and Claude isn't available "
    "in this conversation."
)


__all__ = [
    "ContinuationContextUnavailable",
    "LatestMessageAt",
    "PostNotice",
    "RunFollowUp",
    "dispatch_pending_continuations",
]

#: Runs the receiving agent's turn seeded with the requested work; raises on failure.
RunFollowUp = Callable[[TaskContinuationRow, str], Awaitable[None]]
#: When a person last posted in the row's thread, or None when unknown.
LatestMessageAt = Callable[[TaskContinuationRow], Awaitable[RecentMessages]]
#: Posts a notice (a decision's skip copy, a changed responder) into the thread.
PostNotice = Callable[[str], Awaitable[None]]
DecisionContext = Callable[[TaskContinuationRow], Awaitable[tuple[RecentMessages, bool]]]
Notice = Callable[[TaskContinuationRow, str, str], Awaitable[None]]
RunDecision = Callable[[TaskContinuationRow, ContinuationDecision], Awaitable[None]]


def _again_at(row: TaskContinuationRow, now: datetime) -> datetime | None:
    """When a row that was not used is offered again: a wake at once, a handoff as before."""
    return None if row.available_at is None else now


async def _settle(
    sessionmaker: async_sessionmaker[AsyncSession],
    claim: WakeClaim,
    skip_reason: str | None,
    now: Callable[[], datetime],
    *,
    row: TaskContinuationRow,
    error_class: str | None = None,
) -> None:
    await settle_wake(
        sessionmaker,
        claim,
        status="delivered" if skip_reason is None else "skipped",
        now=now(),
        skip_reason=skip_reason,
        row=row,
        error_class=error_class,
    )


async def dispatch_pending_continuations(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    platform: ChatPlatform | Literal["web"],
    thread_id: str,
    run_follow_up: RunFollowUp | None = None,
    post_notice: PostNotice | None = None,
    latest_user_message_at: LatestMessageAt | None = None,
    dispatch_errors: tuple[type[Exception], ...] = (),
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    decision_context: DecisionContext | None = None,
    notice: Notice | None = None,
    settle_before_notice: bool = True,
    run_decision: RunDecision | None = None,
    notify_missing_seed: bool = True,
    only: Collection[ContinuationReason] | None = None,
    billed_here: bool = False,
    tells_provider_denials: bool = False,
    may_start: Callable[[], bool] | None = None,
) -> None:
    """Claim and settle every continuation or due wake this thread may run now, oldest first.

    Call while holding the adapter's per-thread guard. Each row is fenced
    (`start_wake`) before `run_follow_up`. A preparation failure settles
    `blocked_preparation_failed`; a changed timer responder posts its notice
    and settles `skip_target_changed`; an admission denial settles
    `admission_denied:<reason>`; a busy thread releases the row (claim
    refunded) for the next turn tail or, for a wake, a later poll; a
    `DaimonError`, `MuxError`, `anthropic.APIError` or one of `dispatch_errors`
    settles `dispatch_failed`. Provider guard denials release the claim for retry;
    they never mean that a target is missing. Each wake resolves its own guard
    outside the originating turn's provider context, under the same thread lock.

    Adapter ports preserve their history/active-turn read order and may-post
    checks. Discord runs the full decision; Slack and Teams run its seed.
    Teams settles before notices; Discord and Slack settle after them.
    The clock is read afresh at each queue transition.
    With `only`, the thread's other rows are left as they are.
    With `billed_here`, a conversation billed to another channel raises before the claim, and its
    rows keep waiting (`provider_at_fire` says why).
    With `tells_provider_denials`, a provider that stayed busy, cooling or out of reach until the
    retries ended is told here. Threads leave it out: the turn's card may have told each try.
    `may_start` says whether this process may still take and run work. It is asked under the
    lock of each claim and of each start; after a no nothing more is claimed, and a claim
    that was not used goes back for another process.
    A notice port that may not tell any more raises `TurnNotStarted("owner_lost")`, which ends
    this. Where the row is settled after its notice, it goes back too: its turn did not run.
    Worker completion uses the injected host decision, never the legacy agent
    lookup or human-message supersession rule. An absent/unready decision defers
    the existing row; it cannot authorize a turn by falling back to that lookup.
    """

    if run_follow_up is None and run_decision is None:
        raise ValueError("A follow-up runner is required")

    if notice is None and post_notice is None:
        raise ValueError("A notice port is required")
    if decision_context is None and latest_user_message_at is None:
        raise ValueError("A history port is required")

    async def notify(row: TaskContinuationRow, claim: WakeClaim, text: str, *, reason: str) -> None:
        try:
            await say(row, text, reason=reason)
        except TurnNotStarted:  # Not its to tell any more, and the turn did not run.
            await release_wake(sessionmaker, claim, retry_at=_again_at(row, now()))
            raise

    async def say(row: TaskContinuationRow, text: str, *, reason: str) -> None:
        if row.reason == "job_finished":
            # Completion delivery is read-and-report only after native owner
            # access proof. Refusal/target-change notices must not bypass it.
            return
        if notice is not None:
            await notice(row, text, reason)
            return
        # Posted outside any gated turn (wake poller, saved input), so may-post is
        # asked right before each post; the row settles either way.
        state = await protection_state(
            sessionmaker,
            tenant_id=row.tenant_id,
            channel_id=row.parent_channel_id,
            thread_id=row.thread_id,
        )
        if state.may_post:
            assert post_notice is not None
            await post_notice(text)
            return
        log.info(
            "continuation.notice_withheld", row_id=str(row.id), reason=reason, state=state.value
        )

    async def refused(row: TaskContinuationRow, claim: WakeClaim) -> None:
        """Anthropic is off for this wake for good: settle it and say so, never retry."""
        log.warning("continuation.provider_guard_denied", row_id=str(row.id))
        if settle_before_notice:
            await _settle(sessionmaker, claim, "provider_guard_denied", now, row=row)
        await notify(row, claim, PROVIDER_REFUSED, reason="provider_guard_denied")
        if not settle_before_notice:
            await _settle(sessionmaker, claim, "provider_guard_denied", now, row=row)

    rows = await list_dispatchable_wakes(
        sessionmaker,
        tenant_id=tenant_id,
        platform=platform,
        thread_id=thread_id,
        now=now(),
    )
    for row in rows:
        if only is not None and row.reason not in only:
            continue
        async with (
            independent_wake_provider_context(),
            guard_selfhosted_channel(
                sessionmaker,
                tenant_id=row.tenant_id,
                platform=platform,
                channel_id=row.parent_channel_id,
                thread_id=row.thread_id,
                caller_id=row.requester_external_user_id,
                force=row.target_ma_agent_id.startswith("sh_agent_"),
                agent=AnsweringAgent.of(row.tenant_id, row.target_ma_agent_id),
                billed_here=billed_here,
            ),
        ):
            claim = await claim_wake(
                sessionmaker, idempotency_key=row.idempotency_key, now=now(), may_start=may_start
            )
            if claim is None:
                if may_start is not None and not may_start():
                    return
                continue
            request = ContinuationRequest(
                tenant_id=row.tenant_id,
                platform=platform,
                parent_channel_id=row.parent_channel_id,
                thread_id=row.thread_id,
                requester_account_id=row.requester_account_id,
                requester_external_user_id=row.requester_external_user_id,
                target_ma_agent_id=row.target_ma_agent_id,
                target_name=row.target_name,
                requested_work=row.requested_work,
                reason=row.reason,
                idempotency_key=row.idempotency_key,
            )
            decision: ContinuationDecision | None = None
            decision_now: datetime | None = None
            recent = RecentMessages()
            active_turn = False
            try:
                if decision_context is None:
                    async with sessionmaker() as session:
                        live = await get_live_thread_session(
                            session,
                            tenant_id=row.tenant_id,
                            platform=platform,
                            thread_id=row.thread_id,
                            account_id=row.requester_account_id,
                        )
                    # Preserve core's clock read before the history callback.
                    decision_now = now()
                    assert latest_user_message_at is not None
                    recent = await latest_user_message_at(row)
                    active_turn = live is not None and live.active_turn_message_id is not None
                else:
                    recent, active_turn = await decision_context(row)
                    decision_now = now()
                if decision is None:
                    assert decision_now is not None
                    decision = await decide_continuation(
                        sessionmaker,
                        anthropic,
                        request=request,
                        now=decision_now,
                        recent_messages=recent,
                        active_turn=active_turn,
                    )
            except AnthropicDisabled:
                await refused(row, claim)
                continue
            except WatchFeatureUnreadable:
                # Unread, not Off: the wake stays pending and is offered again.
                log.warning("continuation.watch_feature_unreadable", row_id=str(row.id))
                await release_wake(sessionmaker, claim, retry_at=now() + WAKE_RETRY_DELAY)
                continue
            except ContinuationContextUnavailable as exc:
                # A failed history read cannot decide whether this follow-up is current.
                log.warning("continuation.context_unavailable", row_id=str(row.id), reason=str(exc))
                await release_wake(sessionmaker, claim, retry_at=now() + WAKE_RETRY_DELAY)
                continue
            if may_start is not None and not may_start():
                # Said before anything is settled or told: whoever runs it decides again.
                await release_wake(sessionmaker, claim, retry_at=_again_at(row, now()))
                return
            if decision.action == "skip_turn_running" and row.available_at is not None:
                # A wake has nobody waiting to be told; it runs after the turn in progress.
                await release_wake(sessionmaker, claim, retry_at=now() + WAKE_RETRY_DELAY)
                continue
            seed = decision.seed_user_message
            if decision.action != "dispatch" or (seed is None and run_decision is None):
                reason = decision.action if decision.action != "dispatch" else "missing_seed"
                if settle_before_notice:
                    await _settle(sessionmaker, claim, reason, now, row=row)
                if decision.message is not None and (
                    reason != "missing_seed" or notify_missing_seed
                ):
                    await notify(row, claim, decision.message, reason=reason)
                if not settle_before_notice:
                    await _settle(sessionmaker, claim, reason, now, row=row)
                continue
            if not await start_wake(sessionmaker, claim, now=now(), may_start=may_start):
                if may_start is not None and not may_start():
                    await release_wake(sessionmaker, claim, retry_at=_again_at(row, now()))
                    return
                continue  # Another dispatcher took the row over while this one decided.
            try:
                async with keep_wake(
                    sessionmaker, claim, now=now, tenant_id=row.tenant_id, kind=row.reason
                ):
                    if run_decision is not None:
                        await run_decision(row, decision)
                    else:
                        assert run_follow_up is not None and seed is not None
                        await run_follow_up(row, seed)
            except AnthropicDisabled:
                await refused(row, claim)
            except BotAccessUnavailable:
                # The bot cannot reach the thread's channel yet; nothing ran, nothing is paused.
                log.info("continuation.bot_access_unavailable", row_id=str(row.id))
                retry_at = busy_retry_at(row, now=now(), delay=BOT_ACCESS_RETRY_DELAY)
                await release_wake(sessionmaker, claim, retry_at=retry_at)
            except NothingLeftToRun:
                await _settle(sessionmaker, claim, "skip_superseded", now, row=row)
            except SessionPreparationFailed:
                await _settle(sessionmaker, claim, "blocked_preparation_failed", now, row=row)
            except ResponderChanged as exc:
                # A wake whose thread another agent answers now; the turn never started.
                if settle_before_notice:
                    await _settle(sessionmaker, claim, "skip_target_changed", now, row=row)
                await notify(row, claim, exc.message, reason="skip_target_changed")
                if not settle_before_notice:
                    await _settle(sessionmaker, claim, "skip_target_changed", now, row=row)
            except TurnNotStarted as exc:
                # The turn never got a slot. A capacity miss goes back to pending,
                # like a busy thread; a Stop settles it, not delivered.
                if exc.capacity:
                    await release_wake(sessionmaker, claim, retry_at=busy_retry_at(row, now=now()))
                else:
                    await _settle(sessionmaker, claim, f"not_started:{exc.result}", now, row=row)
            except AdmissionDenied as exc:
                if await retry_admission_denial(sessionmaker, claim, row, exc, now=now):
                    continue
                reason = f"admission_denied:{exc.reason}"
                if not exc.send_attempted and (
                    exc.reason == "membership_unavailable"
                    or (tells_provider_denials and is_transient_denial(exc))
                ):
                    if settle_before_notice:
                        await _settle(sessionmaker, claim, reason, now, row=row)
                    await notify(
                        row,
                        claim,
                        admission_refusal_text(
                            exc.reason,
                            RefusalNouns.for_caller(platform),
                            cause=exc.cause,
                            provider=exc.provider,
                        ),
                        reason=reason,
                    )
                    if not settle_before_notice:
                        await _settle(sessionmaker, claim, reason, now, row=row)
                else:
                    await _settle(sessionmaker, claim, reason, now, row=row)
            except SessionBusyError as busy:
                # Nothing ran: the same row goes back to pending with its claim refunded.
                retry_at = busy_retry_at(row, now=now(), not_before=busy.retry_after)
                await release_wake(sessionmaker, claim, retry_at=retry_at)
            except (DaimonError, MuxError, anthropic_pkg.APIError, *dispatch_errors) as exc:
                log.warning(
                    "continuation.dispatch_failed",
                    row_id=str(row.id),
                    tenant_id=str(row.tenant_id),
                    kind=row.reason,
                    error_type=type(exc).__name__,
                    causes=backend_refusal_causes(exc),
                )
                await _settle(
                    sessionmaker,
                    claim,
                    "dispatch_failed",
                    now,
                    row=row,
                    error_class=type(exc).__name__,
                )
            else:
                await _settle(sessionmaker, claim, None, now, row=row)
