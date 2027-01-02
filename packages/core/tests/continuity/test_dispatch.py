"""The platform-neutral continuation loop: every claimed row settles or is released."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from anthropic import AsyncAnthropic
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.anthropic_guard import AnthropicDisabled, anthropic_disabled
from daimon.core.continuity.continuation import (
    ContinuationRequest,
    HumanMessage,
    NothingLeftToRun,
    RecentMessages,
    ResponderChanged,
    record_continuation,
)
from daimon.core.continuity.dispatch import PROVIDER_REFUSED, dispatch_pending_continuations
from daimon.core.continuity.private_chats import (
    dispatch_private_continuations,
    queue_has_the_word,
)
from daimon.core.continuity.wakes import WAKE_MAX_ATTEMPTS, WAKE_RETRY_DELAY, enqueue_wake
from daimon.core.direct_messages import (
    DirectMessageAccessRevoked,
    DirectMessageMembershipUnknown,
)
from daimon.core.errors import TurnError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends
from daimon.core.stores.direct_messages import ConversationReplaced, DirectMessageRow
from daimon.core.stores.domain import ContinuationReason, TaskContinuationRow
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import mark_turn_active
from daimon.core.turn.errors import (
    AdmissionDenied,
    BackendRefusalCause,
    SessionBusyError,
    SessionPreparationFailed,
    TurnNotStarted,
)
from daimon.core.turn_origin import build_handoff_notice
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_tenant,
    make_thread_session,
)
from daimon.testing.ma_models import ma_agent
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..shared_fakes import wake_origin

_TARGET = "agt_stats"
_THREAD = "19:abc@thread.tacv2;messageid=1"
_SOON = datetime.now(UTC) + timedelta(minutes=1)


@pytest_asyncio.fixture
async def caller(db_session: AsyncSession) -> tuple[uuid.UUID, uuid.UUID]:
    tenant = await make_tenant(db_session, platform="teams")
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    return tenant.id, account.id


def _anthropic(tenant_id: uuid.UUID) -> AsyncAnthropic:
    router = MARouter()
    router.add_agent(
        ma_agent(
            id=_TARGET,
            name="stats-bot",
            model="m",
            tenant_id=tenant_id,
            created_at=datetime.now(UTC),
        )
    )
    return build_fake_anthropic(router.dispatch)


async def _queue(
    factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    work: str | None,
    *,
    reason: ContinuationReason = "task_handoff",
    available_at: datetime | None = None,
) -> uuid.UUID:
    """A handoff, or with `available_at` a due wake."""
    key = uuid.uuid4()
    request = ContinuationRequest(
        tenant_id=caller[0],
        platform="teams",
        parent_channel_id="19:abc@thread.tacv2",
        thread_id=_THREAD,
        requester_account_id=caller[1],
        requester_external_user_id="entra-oid",
        target_ma_agent_id=_TARGET,
        target_name="stats-bot",
        requested_work=work,
        reason=reason,
        idempotency_key=key,
    )
    if available_at is None:
        await record_continuation(factory, request)
    else:
        await enqueue_wake(factory, request, available_at=available_at)
    return key


async def _dispatch(
    factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    *,
    run: Exception | None = None,
    latest: datetime | None = None,
    target_tenant: uuid.UUID | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    may_start: Callable[[], bool] | None = None,
    notice_fails: Exception | None = None,
) -> tuple[list[str], list[str]]:
    """`target_tenant` owns the target agent: another tenant's means it is gone."""
    seeds: list[str] = []
    notices: list[str] = []

    async def run_follow_up(_row: TaskContinuationRow, seed: str) -> None:
        seeds.append(seed)
        if run is not None:
            raise run

    async def post_notice(text: str) -> None:
        if notice_fails is not None:
            raise notice_fails
        notices.append(text)

    async def latest_user_message_at(_row: TaskContinuationRow) -> RecentMessages:
        return RecentMessages(() if latest is None else (HumanMessage("entra-oid", latest),))

    await dispatch_pending_continuations(
        factory,
        _anthropic(target_tenant or caller[0]),
        tenant_id=caller[0],
        platform="teams",
        thread_id=_THREAD,
        run_follow_up=run_follow_up,
        post_notice=post_notice,
        latest_user_message_at=latest_user_message_at,
        dispatch_errors=(RuntimeError,),
        now=now,
        may_start=may_start,
        settle_before_notice=notice_fails is None,
    )
    return seeds, notices


@pytest.mark.parametrize("kind", ["wake", "handoff"])
@pytest.mark.parametrize("asked_before", [0, 1, 2, 3])
async def test_a_process_that_may_start_nothing_gives_its_claim_back(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    asked_before: int,
    kind: str,
) -> None:
    """It is asked at the claim, after the decision and at the start. After a no the row waits
    unused for another process, and the next row is not looked at."""
    due = datetime.now(UTC) - timedelta(seconds=1) if kind == "wake" else None
    reason: ContinuationReason = "timer" if kind == "wake" else "task_handoff"
    keys = [
        await _queue(db_session_factory, caller, work, reason=reason, available_at=due)
        for work in ("the first", "the second")
    ]
    answers = iter([True] * asked_before)
    seeds, notices = await _dispatch(
        db_session_factory, caller, may_start=lambda: next(answers, False)
    )
    rows = [await _row(db_session_factory, key) for key in keys]
    assert notices == [] and len(seeds) == (1 if asked_before == 3 else 0)
    first, second = rows
    assert (second.status, second.attempts, second.lease_owner) == ("pending", 0, None)
    if asked_before == 3:
        assert first.status == "delivered"
    else:
        assert (first.status, first.attempts, first.lease_owner) == ("pending", 0, None)
        assert first.started_at is None
    seeds, _ = await _dispatch(db_session_factory, caller, may_start=lambda: True)
    assert len(seeds) == (1 if asked_before == 3 else 2), "another process may use them at once"


@pytest.mark.parametrize("why", ["nothing to do", "its agent is gone"])
async def test_a_decision_against_a_run_is_not_kept_once_nothing_may_start(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    why: str,
) -> None:
    """Neither settled nor told: whoever runs it decides again."""
    gone = why == "its agent is gone"
    key = await _queue(db_session_factory, caller, "report it" if gone else None)
    answers = iter([True])  # At the claim, and not after the decision.
    did = await _dispatch(
        db_session_factory,
        caller,
        target_tenant=uuid.uuid4() if gone else None,
        may_start=lambda: next(answers, False),
    )
    assert did == ([], [])
    row = await _row(db_session_factory, key)
    assert (row.status, row.attempts, row.lease_owner) == ("pending", 0, None)


@pytest.mark.parametrize("found", ["by the decision", "by the turn"])
async def test_work_whose_notice_may_not_go_out_any_more_goes_back(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    found: str,
) -> None:
    """Also after its start: the turn did not run, and another process says why."""
    due = datetime.now(UTC) - timedelta(seconds=1)
    key = await _queue(db_session_factory, caller, "report it", reason="timer", available_at=due)
    ways: dict[str, Any] = (
        {"target_tenant": uuid.uuid4()}
        if found == "by the decision"
        else {"run": ResponderChanged(target_name="Ada", current_name="Bo")}
    )
    with pytest.raises(TurnNotStarted):
        await _dispatch(
            db_session_factory, caller, notice_fails=TurnNotStarted("owner_lost"), **ways
        )
    row = await _row(db_session_factory, key)
    assert (row.status, row.attempts, row.lease_owner) == ("pending", 0, None)
    assert row.started_at is None
    _, notices = await _dispatch(db_session_factory, caller, **ways)
    assert len(notices) == 1
    assert await _status(db_session_factory, key) == ("skipped", "skip_target_changed")


async def test_work_that_never_reached_its_provider_is_offered_again(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    due = datetime.now(UTC) - timedelta(seconds=1)
    key = await _queue(db_session_factory, caller, "report it", reason="timer", available_at=due)
    _, notices = await _dispatch(db_session_factory, caller, run=TurnNotStarted("owner_lost"))
    assert notices == [] and await _status(db_session_factory, key) == ("pending", None)


async def test_a_dispatched_wake_names_the_turn_it_starts(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    """The turn's origin id is the running row's `lease_owner`: the binding a wake-only
    read checks (`stores.compute_tasks.wake_turn_of`)."""
    due = datetime.now(UTC) - timedelta(seconds=1)
    key = await _queue(db_session_factory, caller, "report it", reason="timer", available_at=due)
    bound: list[tuple[str, str | None]] = []

    async def run_follow_up(row: TaskContinuationRow, _seed: str) -> None:
        async with wake_origin(db_session_factory, row, caller[1]) as origin:
            bound.append((origin.id.hex, (await _row(db_session_factory, key)).lease_owner))

    async def post_notice(_text: str) -> None:
        raise AssertionError("no notice")

    async def latest_user_message_at(_row: TaskContinuationRow) -> RecentMessages:
        return RecentMessages()

    await dispatch_pending_continuations(
        db_session_factory,
        _anthropic(caller[0]),
        tenant_id=caller[0],
        platform="teams",
        thread_id=_THREAD,
        run_follow_up=run_follow_up,
        post_notice=post_notice,
        latest_user_message_at=latest_user_message_at,
    )
    assert len(bound) == 1 and bound[0][0] == bound[0][1]


async def _row(factory: async_sessionmaker[AsyncSession], key: uuid.UUID) -> TaskContinuationRow:
    async with factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None, "the continuation row should exist"
    return row


async def _status(
    factory: async_sessionmaker[AsyncSession], key: uuid.UUID
) -> tuple[str, str | None]:
    row = await _row(factory, key)
    return row.status, row.skip_reason


async def test_dispatches_once_and_settles_delivered(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(db_session_factory, caller, "finish the writeup")
    assert await _dispatch(db_session_factory, caller) == (["finish the writeup"], [])
    assert await _status(db_session_factory, key) == ("delivered", None)
    assert await _dispatch(db_session_factory, caller) == ([], []), "a settled row never reruns"


@pytest.mark.parametrize(
    ("work", "latest", "reason"),
    [
        (None, None, "skip_save_only"),
        ("w", datetime.now(UTC) + timedelta(days=1), "skip_superseded"),
    ],
)
async def test_skips_settle_without_running(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    work: str | None,
    latest: datetime | None,
    reason: str,
) -> None:
    key = await _queue(db_session_factory, caller, work)
    assert await _dispatch(db_session_factory, caller, latest=latest) == ([], [])
    assert await _status(db_session_factory, key) == ("skipped", reason)


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (
            SessionPreparationFailed(reasons=("x",), stage="bind", retry_after=_SOON),
            "blocked_preparation_failed",
        ),
        (RuntimeError("card post failed"), "dispatch_failed"),
        (ProviderError("overloaded", retryable=True), "dispatch_failed"),
        (AdmissionDenied(reason="balance_depleted"), "admission_denied:balance_depleted"),
    ],
)
async def test_run_failures_settle(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    error: Exception,
    reason: str,
) -> None:
    key = await _queue(db_session_factory, caller, "w")
    await _dispatch(db_session_factory, caller, run=error)
    assert await _status(db_session_factory, key) == ("skipped", reason)


async def test_a_wake_refused_by_a_cooling_provider_is_offered_again(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(
        db_session_factory, caller, "w", reason="timer", available_at=datetime.now(UTC)
    )
    cooling = AdmissionDenied(reason="backend_unsupported", cause="provider_cooling")
    await _dispatch(db_session_factory, caller, run=cooling)
    row = await _row(db_session_factory, key)
    assert (row.status, row.attempts) == ("pending", 0), "a cooling provider must not drop the wake"


async def test_a_handoff_notifies_once_when_membership_attempts_are_exhausted(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(db_session_factory, caller, "w")
    denial = AdmissionDenied(reason="membership_unavailable")
    for attempt in range(1, WAKE_MAX_ATTEMPTS + 1):
        seeds, notices = await _dispatch(db_session_factory, caller, run=denial)
        assert seeds == ["w"]
        row = await _row(db_session_factory, key)
        assert row.attempts == attempt
        if attempt < WAKE_MAX_ATTEMPTS:
            assert notices == []
            assert (row.status, row.available_at) == ("pending", None)
        else:
            assert notices == ["I couldn't check your access just now.\n\nTry again in a minute."]
    assert (row.status, row.skip_reason) == ("skipped", "admission_denied:membership_unavailable")
    assert await _dispatch(db_session_factory, caller, run=denial) == ([], [])


@pytest.mark.parametrize(
    ("cause", "provider", "told"),
    [
        (
            "provider_busy",
            "openai",
            "OpenAI is busy with other conversations right now.\n\nTry again in a minute.",
        ),
        (
            "harness_unreachable",
            "selfhosted",
            "Daimon's agent server isn't available right now.\n\nTry again in a minute.",
        ),
    ],
)
async def test_a_provider_refusal_is_told_in_a_private_chat_once_its_retries_end(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    cause: BackendRefusalCause,
    provider: str,
    told: str,
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await get_tenant(session, caller[0])
        assert tenant is not None
        await make_dm_conversation(
            session, tenant=tenant, account_id=caller[1], scope_id=_THREAD, source_channel_id=None
        )
    key = await _queue(
        db_session_factory, caller, "w", reason="timer", available_at=datetime.now(UTC)
    )
    tries: list[str] = []
    notices: list[str] = []

    async def run_turn(_row: TaskContinuationRow, _chat: DirectMessageRow, seed: str) -> None:
        tries.append(seed)
        raise AdmissionDenied(reason="backend_unsupported", cause=cause, provider=provider)

    async def tell(_row: TaskContinuationRow, words: str) -> None:
        notices.append(words)

    async def poll() -> None:
        await dispatch_private_continuations(
            db_session_factory,
            _anthropic(caller[0]),
            tenant_id=caller[0],
            platform="teams",
            scope_id=_THREAD,
            run_turn=run_turn,
            sent_at=lambda _id: None,
            tell=tell,
            reasons=("timer",),
        )

    await poll()
    assert await _status(db_session_factory, key) == ("pending", None)
    assert (len(tries), notices) == (1, []), "it is tried again, so nothing is said"
    async with db_session_factory.begin() as session:
        await session.execute(
            text("UPDATE task_continuations SET available_at = now(), claimed_at = :first"),
            {"first": datetime.now(UTC) - timedelta(days=1)},
        )
    await poll()
    await poll()
    assert (len(tries), notices) == (2, [told])
    assert await _status(db_session_factory, key) == (
        "skipped",
        "admission_denied:backend_unsupported",
    )


async def test_a_handoff_refused_after_sending_is_settled_without_another_turn_or_notice(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(db_session_factory, caller, "w")
    denial = AdmissionDenied(reason="membership_unavailable")
    denial.send_attempted = True
    assert await _dispatch(db_session_factory, caller, run=denial) == (["w"], [])
    assert await _status(db_session_factory, key) == (
        "skipped",
        "admission_denied:membership_unavailable",
    )
    assert await _dispatch(db_session_factory, caller, run=denial) == ([], [])


async def test_a_busy_handoff_is_released_for_the_next_turn_tail(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(db_session_factory, caller, "w")
    busy = SessionBusyError(pending_reasons=("x",), retry_after=_SOON)
    await _dispatch(db_session_factory, caller, run=busy)
    row = await _row(db_session_factory, key)
    assert (row.status, row.attempts, row.available_at) == ("pending", 0, None), (
        "the same row waits again, claim refunded, still a handoff"
    )
    assert await _dispatch(db_session_factory, caller) == (["w"], []), "the next tail runs it"
    assert await _status(db_session_factory, key) == ("delivered", None)


async def test_a_busy_wake_is_released_until_the_session_frees(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(
        db_session_factory, caller, "w", reason="timer", available_at=datetime.now(UTC)
    )
    later = datetime.now(UTC) + timedelta(minutes=10)
    await _dispatch(
        db_session_factory, caller, run=SessionBusyError(pending_reasons=("x",), retry_after=later)
    )
    row = await _row(db_session_factory, key)
    assert (row.status, row.attempts, row.available_at) == ("pending", 0, later), (
        "a wake is retried no earlier than the busy session's retry_after"
    )


async def test_a_wake_behind_a_running_turn_is_released_without_a_notice(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await get_tenant(session, caller[0])
        assert tenant is not None
        account = await make_account(session, tenant=tenant)
        live = await make_thread_session(
            session, tenant=tenant, account=account, platform="teams", thread_id=_THREAD
        )
        await mark_turn_active(session, id=live.id, active_turn_message_id="m-1", now=_SOON)
    caller = (caller[0], account.id)
    key = await _queue(
        db_session_factory, caller, "w", reason="timer", available_at=datetime.now(UTC)
    )
    before = datetime.now(UTC)
    assert await _dispatch(db_session_factory, caller) == ([], []), "nobody is told"
    row = await _row(db_session_factory, key)
    assert row.status == "pending" and row.available_at is not None
    assert row.available_at >= before + WAKE_RETRY_DELAY, "retried after the turn in progress"


@pytest.mark.parametrize("path", ["responder_changed", "target_gone"])
@pytest.mark.parametrize("target", ["protected", "unknown", "open"])
async def test_notices_reach_only_a_thread_the_agent_may_post_in(
    db_session_factory: async_sessionmaker[AsyncSession],
    caller: tuple[uuid.UUID, uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    target: str,
) -> None:
    """SYS-048: a protected thread, or one whose protection can't be read, gets
    no skip or responder-changed notice; the row settles either way."""
    if target == "protected":
        policy = TenantAccessPolicy(protected_channel_ids=("19:abc@thread.tacv2",))
        async with db_session_factory.begin() as session:
            await seed_access_policy(session, tenant_id=caller[0], policy=policy)
    if target == "unknown":

        async def _policy_read_fails(*_args: object, **_kwargs: object) -> object:
            raise OperationalError("SELECT", {}, Exception("pool gone"))

        monkeypatch.setattr("daimon.core.turn.protection.load_access_policy", _policy_read_fails)
    key = await _queue(
        db_session_factory, caller, "w", reason="timer", available_at=datetime.now(UTC)
    )
    if path == "responder_changed":
        run = ResponderChanged(target_name="stats-bot", current_name="daimon")
        _, notices = await _dispatch(db_session_factory, caller, run=run)
    else:
        _, notices = await _dispatch(db_session_factory, caller, target_tenant=uuid.uuid4())
    assert await _status(db_session_factory, key) == ("skipped", "skip_target_changed")
    assert bool(notices) is (target == "open"), f"{target} thread: notices {notices}"


@pytest.mark.parametrize(
    ("kind", "workspace", "not_carried"),
    [
        ("full", "transferred", ()),
        ("transcript", "transcript_only", ("working files",)),
        (None, "history_only", ("working files", "earlier conversation")),
    ],
)
def test_handoff_notice_claims_only_what_carried(
    kind: str | None, workspace: str, not_carried: tuple[str, ...]
) -> None:
    notice = build_handoff_notice(
        from_name=None,
        from_ma_agent_id=None,
        requested_by="the requester",
        requested_work="w",
        transfer_kind=kind,  # type: ignore[arg-type]
    )
    assert (notice.workspace, notice.not_carried) == (workspace, not_carried)
    assert (notice.from_name, notice.from_ma_agent_id) == ("the previous agent", "")


async def test_job_target_change_settles_silently_without_notice(db_session_factory, caller):
    key = await _queue(db_session_factory, caller, "private job summary", reason="job_finished")
    seeds, notices = await _dispatch(db_session_factory, caller, target_tenant=uuid.uuid4())
    assert seeds == [] and notices == []
    status, _ = await _status(db_session_factory, key)
    assert status in {"cancelled", "skipped"}


async def test_a_wake_anthropic_refuses_settles_and_says_so(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    key = await _queue(db_session_factory, caller, "w")
    _, notices = await _dispatch(db_session_factory, caller, run=AnthropicDisabled("off"))
    assert await _status(db_session_factory, key) == ("skipped", "provider_guard_denied")
    assert notices == [PROVIDER_REFUSED], "the person is told, and the wake is never retried"


async def test_a_claude_agent_on_a_self_hosted_model_gets_its_follow_up(
    db_session_factory: async_sessionmaker[AsyncSession], caller: tuple[uuid.UUID, uuid.UUID]
) -> None:
    """Its record is read on Anthropic, where it lives; its reply runs under the guard."""
    async with db_session_factory.begin() as session:
        await agent_backends.put_revision(
            session,
            tenant_id=caller[0],
            agent_id=derive_agent_uuid(tenant_id=caller[0], ma_agent_id=_TARGET),
            local=1,
            backend="selfhosted",
            digest="d",
            previous_local=None,
            agent_name="stats-bot",
            preview_digest="d",
        )
    key = await _queue(db_session_factory, caller, "w")
    guarded: list[bool] = []

    async def run_follow_up(_row: TaskContinuationRow, _seed: str) -> None:
        guarded.append(anthropic_disabled())

    await dispatch_pending_continuations(
        db_session_factory,
        _anthropic(caller[0]),
        tenant_id=caller[0],
        platform="teams",
        thread_id=_THREAD,
        run_follow_up=run_follow_up,
        post_notice=AsyncMock(),
        latest_user_message_at=AsyncMock(return_value=RecentMessages()),
    )
    assert await _status(db_session_factory, key) == ("delivered", None)
    assert guarded == [True], "no side call of a self-hosted reply reaches Anthropic"


def _after_a_send() -> AdmissionDenied:
    refused = AdmissionDenied(reason="membership_unavailable")
    refused.send_attempted = True
    return refused


@pytest.mark.parametrize(
    ("ended", "silent"),
    [
        (AnthropicDisabled("Claude is off here"), True),
        (ConversationReplaced("gone"), True),
        (NothingLeftToRun("ran before"), True),
        (ResponderChanged(target_name="a", current_name="b"), True),
        (
            SessionBusyError(
                pending_reasons=("agent",), retry_after=datetime(2027, 1, 1, tzinfo=UTC)
            ),
            True,
        ),
        (TurnNotStarted("queue_full"), True),
        (TurnNotStarted("stopped"), True),
        (AdmissionDenied(reason="membership_unavailable"), True),
        (_after_a_send(), False),
        (AdmissionDenied(reason="invoker_not_allowed"), True),
        (AdmissionDenied(reason="channel_budget_exceeded"), False),
        (AdmissionDenied(reason="backend_unsupported"), False),
        (DirectMessageAccessRevoked("dm_grant", message="no"), True),
        (DirectMessageAccessRevoked("source_sealed", message="sealed"), False),
        (DirectMessageAccessRevoked("claim_superseded", message="replaced"), False),
        (DirectMessageMembershipUnknown(), False),
        (
            SessionPreparationFailed(
                reasons=("agent",), stage="bind", retry_after=datetime(2027, 1, 1, tzinfo=UTC)
            ),
            False,
        ),
        (ProviderError("overloaded", retryable=True), False),
        # The server went away after the turn was prepared: told once, not tried again.
        (
            TurnError(
                kind="upstream",
                cause=ProviderError("upstream", retryable=True, native_code="harness_unreachable"),
            ),
            False,
        ),
    ],
    ids=lambda value: type(value).__name__ if isinstance(value, Exception) else str(value),
)
def test_a_platform_is_silent_about_queued_work_only_where_the_queue_answers(
    ended: Exception, silent: bool
) -> None:
    """Discord and Slack ask this one rule, so nobody is told twice or not at all."""
    assert queue_has_the_word(ended) is silent
