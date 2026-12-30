"""A failed routine's owner is told by DM on every chat platform: the agent's words, written
with no tools, or the plain card; and why not, where DMs are closed."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import structlog
from daimon.core import owner_notices
from daimon.core._models import Routine
from daimon.core.auxiliary_calls import AuxiliaryCompletion
from daimon.core.config import DirectMessagePolicy, Settings
from daimon.core.fire.store import FireResult
from daimon.core.ops_catalog import CATALOG
from daimon.core.ops_events import OpsEvent
from daimon.core.owner_notices import (
    OwnerNotice,
    build_owner_notifier,
    held_discord_dm,
    poll_owner_notices_once,
)
from daimon.core.routine_delivery import record_failure
from daimon.core.routine_owner_notice import problem_reason
from daimon.core.scheduler import RoutineFireStore, drain_owner_notices
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import (
    create_routine,
    get_routine,
    pause_routine,
    record_result,
    update_routine,
)
from daimon.core.turn.termination import TerminationReason
from daimon.testing.factories import make_tenant
from daimon.testing.turn_fakes import data_retention_refusal
from mux.contracts.completions import CompletionUsage
from pydantic import SecretStr
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def _routine(
    db_session: AsyncSession, platform: str, *, owner: str | None = "123", dms: bool = True
) -> RoutineRow:
    tenant = await make_tenant(db_session, platform=platform, workspace_id=f"{platform}-1")
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id=owner,
        agent_id="ag_1",
        agent_name="analyst",
        name="Weekly readout",
        cron_expr="0 9 * * 1",
        timezone_="UTC",
        trigger_message="summarise",
        next_fire_at=datetime.now(UTC),
        destination_kind="channel",
        destination_id="456",
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=dms)
    await db_session.commit()
    return row


def _readout(prompt: str) -> str:
    """What an agent writes: it names the server when the facts it was given do."""
    return (
        "Your weekly readout in Acme failed." if "Acme" in prompt else "Your weekly readout failed."
    )


class _World:
    """The notifier's calls out, recorded: the agent call, metering, DMs and issues."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        write_fails: bool = False,
        blank: bool = False,
        written: str | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.metered: list[str] = []
        self.sent: list[OwnerNotice] = []
        self.events: list[OpsEvent] = []
        self.send_fails = False
        self.guilds: list[str] = []

        async def complete(*_args: Any, **kwargs: Any) -> AuxiliaryCompletion:
            self.calls.append(kwargs)
            if write_fails:
                raise RuntimeError("provider down")
            # A blank answer is a refused one (`auxiliary_complete`), its usage still spent.
            return AuxiliaryCompletion(
                "" if blank else written or _readout(kwargs["prompt"]),
                CompletionUsage(input_tokens=10, output_tokens=5),
                blank,
                "anthropic",
                "claude-opus-5-5",
            )

        async def meter(**kwargs: Any) -> None:
            self.metered.append(kwargs["purpose"])

        async def agent(*_args: Any, **_kwargs: Any) -> SimpleNamespace:
            return SimpleNamespace(system="You are Analyst.", model=SimpleNamespace(id="claude-x"))

        async def no_links(*_args: Any) -> None:
            return None

        async def open_gate(*_args: Any, **_kwargs: Any) -> None:
            return None

        for name, fake in {
            "auxiliary_complete": complete,
            "record_auxiliary_usage": meter,
            "retrieve_agent": agent,
            "routine_links": no_links,
            "spend_gate_in_new_session": open_gate,
            "report_ops_event": lambda _sm, event, **_kw: self.events.append(event),
        }.items():
            monkeypatch.setattr(owner_notices, name, fake)

    async def dm(self, row: RoutineRow, notice: OwnerNotice) -> str | None:
        self.sent.append(notice)
        if self.send_fails:
            raise httpx.ConnectError("down")
        return None

    async def server_name(self, _token: SecretStr, guild_id: str) -> str | None:
        self.guilds.append(guild_id)
        return "Acme"

    def settings(self, row: RoutineRow) -> Settings:
        settings = SimpleNamespace(
            discord=SimpleNamespace(bot_token=SecretStr("token")),
            direct_message_policies={row.tenant_id: DirectMessagePolicy(mode="members")},
            billing=SimpleNamespace(markup=Decimal("1.0")),
            channel_openai_project=None,
        )
        return cast(Settings, settings)

    def notifier(self, sm: async_sessionmaker[AsyncSession], row: RoutineRow) -> Any:
        return build_owner_notifier(
            sm=sm,
            settings=self.settings(row),
            anthropic=cast(Any, None),
            discord_dm=self.dm,
            server_name=self.server_name,
        )


@pytest.mark.parametrize(
    ("case", "reason", "written"),
    [
        ("agent", TerminationReason.UPSTREAM, "agent"),
        ("write_fails", TerminationReason.UPSTREAM, "plain"),
        ("answers_blank", TerminationReason.UPSTREAM, "plain"),
        ("budget_refused", TerminationReason.ADMISSION_CHANNEL_BUDGET_EXCEEDED, "plain"),
        ("refused_fire", "owner_not_allowed", "plain"),
        ("cut_by_update", TerminationReason.INTERRUPTED, "plain"),
        ("reported_problem", "problem:blocked_access", "plain"),
        ("send_fails", TerminationReason.UPSTREAM, None),
    ],
)
async def test_the_owner_gets_the_agents_words_or_the_plain_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    reason: str,
    written: str | None,
) -> None:
    """A refusal, a run an update cut short and a reported problem get the card with no
    call; a failed send is an issue, never resent."""
    row = await _routine(db_session, "discord")
    world = _World(monkeypatch, write_fails=case == "write_fails", blank=case == "answers_blank")
    world.send_fails = case == "send_fails"

    await world.notifier(db_session_factory, row)(row, reason, True)
    if case == "cut_by_update":
        assert world.sent == [], "held for the next scheduler: the stopping one may not finish"
        held = [
            await poll_owner_notices_once(db_session_factory, platform="discord", send=world.dm)
            for _ in range(2)
        ]
        assert held == [1, 0], "sent once"

    calls = 1 if case in ("agent", "write_fails", "send_fails", "answers_blank") else 0
    assert len(world.calls) == calls, "the agent writes only for a run that failed"
    if calls:
        call = world.calls[0]
        assert call["system"] == "You are Analyst." and "tools" not in call, "its own, no tools"
        assert "Weekly readout" in call["prompt"], "from the facts"
        assert "Acme" in call["prompt"], "the server is among the facts"
    metered = case in ("agent", "send_fails", "answers_blank")
    assert world.metered == (["owner_notice"] if metered else []), "a blank answer is paid"
    [notice] = world.sent
    assert (notice.text is not None) == (case in ("agent", "send_fails")), "the card otherwise"
    assert notice.title == {
        "cut_by_update": 'Your routine "Weekly readout" in Acme did not finish',
        "reported_problem": 'Your routine "Weekly readout" in Acme could not finish its task',
    }.get(case, 'Your routine "Weekly readout" in Acme failed')
    assert world.guilds == ["discord-1"], "the server is named from the routine's own server"
    codes = [(e.code, e.reason) for e in world.events]
    if written is None:
        assert codes == [("routine.owner_notice_failed", "ConnectError")]
    else:
        assert codes == [], "a told owner is a log line, not an issue"
    assert "routine.owner_notified" not in CATALOG, "no catalog code for a sent notice"
    assert "routine.owner_notice_failed" in CATALOG, "a notice that failed stays an issue"


async def test_agent_words_that_leave_out_the_server_are_replaced_by_the_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owner may be in several servers: words that never say which one send the card."""
    row = await _routine(db_session, "discord")
    world = _World(monkeypatch, written="Your weekly readout failed.")

    await world.notifier(db_session_factory, row)(row, TerminationReason.UPSTREAM, True)

    [notice] = world.sent
    assert notice.text is None and "Acme" in notice.title, "the card names the server"


async def test_the_owners_card_names_a_model_the_account_may_not_use(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The notifier gets the row as claimed, so the reason is read from the failed run."""
    row = await _routine(db_session, "discord")
    world = _World(monkeypatch, write_fails=True)
    async with db_session_factory() as s, s.begin():
        await record_failure(
            s, row.id, error=str(data_retention_refusal()), reason=TerminationReason.UPSTREAM
        )
    await world.notifier(db_session_factory, row)(row, TerminationReason.UPSTREAM, True)

    [notice] = world.sent
    assert "Daimon's Anthropic account can't use this model." in notice.body
    assert "Pick another model, like Opus 5.5." in notice.body
    assert "data retention" not in notice.body, "never the raw error"


async def test_a_slack_owners_notice_waits_for_the_slack_adapter_and_goes_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = await _routine(db_session, "slack")
    world = _World(monkeypatch)

    await world.notifier(db_session_factory, row)(row, TerminationReason.UPSTREAM, False)
    assert world.sent == [], "the scheduler cannot reach a Slack person"

    sent = await poll_owner_notices_once(db_session_factory, platform="slack", send=world.dm)
    again = await poll_owner_notices_once(db_session_factory, platform="slack", send=world.dm)

    assert (sent, again) == (1, 0), "taken once"
    assert [n.text for n in world.sent] == ["Your weekly readout failed."]
    assert world.events == [], "a sent notice records no issue"


@pytest.mark.parametrize(
    ("change", "skipped"),
    [
        ("none", None),
        ("dms_off", "dms_off"),
        ("owner_changed", "routine_changed"),
        ("paused", "routine_changed"),
    ],
)
async def test_a_held_notice_is_sent_only_while_it_still_applies(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    skipped: str | None,
) -> None:
    """A cut-short notice held for the next scheduler is checked again as it is sent. DMs
    turned off, or the routine paused or moved to someone else, drop it: the new owner does not
    get it either, as the cut is old news to them; admins see it on Issues."""
    row = await _routine(db_session, "discord")
    world = _World(monkeypatch)
    await world.notifier(db_session_factory, row)(row, TerminationReason.INTERRUPTED, False)
    async with db_session_factory() as s, s.begin():
        if change == "dms_off":
            await set_dm_enabled(s, tenant_id=row.tenant_id, enabled=False)
        elif change == "owner_changed":
            moved = await update_routine(
                s, row.id, tenant_id=row.tenant_id, trigger_message="sum up", edited_by="789"
            )
            assert moved is not None and moved.created_by_user_id == "789"
        elif change == "paused":
            await pause_routine(s, row.id, tenant_id=row.tenant_id)
    send = held_discord_dm(db_session_factory, world.settings(row), world.dm)

    with structlog.testing.capture_logs() as logs:
        taken = [
            await poll_owner_notices_once(db_session_factory, platform="discord", send=send)
            for _ in range(2)
        ]

    assert taken == [1, 0], "taken once, sent or not: at most once"
    assert len(world.sent) == (1 if skipped is None else 0)
    dropped = [log["reason"] for log in logs if log["event"] == "routine.owner_notice_skipped"]
    assert dropped == ([] if skipped is None else [skipped])


async def test_a_routine_moved_while_the_batch_is_sent_does_not_reach_its_former_owner(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Held notices are taken as a batch and sent one by one; each is checked against its
    routine as read just before its own send, not as the batch found it."""
    first = await _routine(db_session, "discord")
    second = await create_routine(
        db_session,
        tenant_id=first.tenant_id,
        created_by_user_id="123",
        agent_id="ag_1",
        agent_name="analyst",
        name="Daily digest",
        cron_expr="0 8 * * *",
        timezone_="UTC",
        trigger_message="digest",
        next_fire_at=datetime.now(UTC),
        destination_kind="channel",
        destination_id="456",
    )
    await db_session.commit()
    world = _World(monkeypatch)
    for row in (first, second):
        await world.notifier(db_session_factory, first)(row, TerminationReason.INTERRUPTED, False)

    async def send(row: RoutineRow, notice: OwnerNotice) -> str | None:
        if not world.sent:  # while this send waits, the batch's other routine changes hands
            other = second if row.id == first.id else first
            async with db_session_factory() as s, s.begin():
                await update_routine(
                    s, other.id, tenant_id=other.tenant_id, trigger_message="new", edited_by="789"
                )
        return await world.dm(row, notice)

    taken = await poll_owner_notices_once(db_session_factory, platform="discord", send=send)

    assert taken == 2
    assert len(world.sent) == 1, "the moved routine's notice goes to nobody"


@pytest.mark.parametrize("first", ["problem", "cut"])
async def test_a_problem_and_a_failure_waiting_in_one_slot_leave_no_stretch_untold(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    first: str,
) -> None:
    """A Slack or Teams owner's notices wait in one slot. A failure keeps it over a problem,
    in either order, and the problem left out clears `last_problem`: the next one is told."""
    row = await _routine(db_session, "slack")
    world = _World(monkeypatch)
    problem, cut = problem_reason("blocked_access"), TerminationReason.INTERRUPTED
    async with db_session_factory() as s, s.begin():  # as the blocked run recorded it
        await s.execute(
            update(Routine).where(Routine.id == row.id).values(last_problem="blocked_access")
        )
    for reason in (problem, cut) if first == "problem" else (cut, problem):
        await world.notifier(db_session_factory, row)(row, reason, False)

    sent = await poll_owner_notices_once(db_session_factory, platform="slack", send=world.dm)

    assert sent == 1 and [n.title for n in world.sent] == [
        'Your routine "Weekly readout" did not finish'
    ]
    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=row.tenant_id)
    assert after is not None and after.last_problem is None, "the next problem is told"


async def _claim(sm: async_sessionmaker[AsyncSession], row: RoutineRow, *, hour: int) -> RoutineRow:
    """`row` as the scheduler claims it at `hour` o'clock."""
    at = datetime(2026, 12, 1, hour, tzinfo=UTC)
    async with sm() as s, s.begin():
        await s.execute(
            update(Routine)
            .where(Routine.id == row.id)
            .values(last_fired_at=at, last_finished_at=None, last_finished_claim_at=None)
        )
    async with sm() as s:
        claimed = await get_routine(s, row.id, tenant_id=row.tenant_id)
    assert claimed is not None
    return claimed


async def test_a_problem_notice_dropped_unsent_lets_the_next_reach_the_current_owner(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A routine moved to another owner before its problem notice went: the notice is
    dropped, and the next blocked run tells the new owner, once, though it was claimed
    before the drop."""
    row = await _routine(db_session, "slack")
    notify = _World(monkeypatch).notifier(db_session_factory, row)
    sent_to: list[str | None] = []

    async def send(to: RoutineRow, _notice: OwnerNotice) -> str | None:
        sent_to.append(to.created_by_user_id)
        return None

    async def blocked(claimed: RoutineRow) -> None:
        store = RoutineFireStore(db_session_factory, claimed, notify)
        await store.finish(FireResult(tail="Could not.", problem="blocked_access"))
        await drain_owner_notices(timeout_s=5)

    await blocked(await _claim(db_session_factory, row, hour=9))
    async with db_session_factory() as s, s.begin():
        await update_routine(
            s, row.id, tenant_id=row.tenant_id, trigger_message="sum up", edited_by="789"
        )
    running = await _claim(db_session_factory, row, hour=10)
    await poll_owner_notices_once(db_session_factory, platform="slack", send=send)
    await blocked(running)
    await blocked(await _claim(db_session_factory, row, hour=11))
    await poll_owner_notices_once(db_session_factory, platform="slack", send=send)

    assert sent_to == ["789"]


async def test_a_dropped_problem_notice_keeps_a_streak_a_newer_run_started(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dropped notice ends only the streak of the run it recorded: after a clean run, a
    newer blocked run whose own notice is not held yet keeps its `last_problem`."""
    row = await _routine(db_session, "slack")
    world = _World(monkeypatch)
    first = await _claim(db_session_factory, row, hour=9)
    store = RoutineFireStore(db_session_factory, first, world.notifier(db_session_factory, row))
    await store.finish(FireResult(tail="Could not.", problem="blocked_access"))
    await drain_owner_notices(timeout_s=5)
    async with db_session_factory() as s, s.begin():
        await update_routine(s, row.id, tenant_id=row.tenant_id, name="Renamed")
    for hour, problem in ((10, None), (11, "blocked_access")):
        claimed = await _claim(db_session_factory, row, hour=hour)
        async with db_session_factory() as s, s.begin():
            await record_result(
                s, row.id, tail="Done.", error=None, problem=problem, expected_row=claimed
            )

    assert await poll_owner_notices_once(db_session_factory, platform="slack", send=world.dm) == 1

    async with db_session_factory() as s:
        after = await get_routine(s, row.id, tenant_id=row.tenant_id)
    assert world.sent == [] and after is not None and after.last_problem == "blocked_access"


@pytest.mark.parametrize(
    ("owner", "dms", "policy", "skipped"),
    [
        (None, True, "members", "no_owner"),
        ("123", False, "members", "dms_off"),
        ("123", True, "disabled", "dm_policy_denies"),
    ],
)
async def test_where_dms_are_closed_the_owner_is_not_told_and_the_reason_is_logged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    owner: str | None,
    dms: bool,
    policy: str,
    skipped: str,
) -> None:
    row = await _routine(db_session, "slack", owner=owner, dms=dms)
    world = _World(monkeypatch)
    notify = world.notifier(db_session_factory, row)
    if policy == "disabled":
        settings = SimpleNamespace(
            discord=None,
            direct_message_policies={row.tenant_id: DirectMessagePolicy(mode="disabled")},
            billing=SimpleNamespace(markup=Decimal("1.0")),
            channel_openai_project=None,
        )
        notify = build_owner_notifier(
            sm=db_session_factory,
            settings=cast(Settings, settings),
            anthropic=cast(Any, None),
            discord_dm=world.dm,
        )

    with structlog.testing.capture_logs() as logs:
        await notify(row, TerminationReason.UPSTREAM, False)
    sent = await poll_owner_notices_once(db_session_factory, platform="slack", send=world.dm)

    assert (sent, world.sent, world.calls) == (0, [], []), "nothing written or sent"
    assert [log["reason"] for log in logs if log["event"] == "routine.owner_notice_skipped"] == [
        skipped
    ]


async def test_an_owner_the_agent_no_longer_admits_gets_the_card_and_no_paid_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The access gate runs before the model call, so nothing is billed or written for them."""
    row = await _routine(db_session, "discord")
    await set_grant(
        db_session,
        tenant_id=row.tenant_id,
        agent_name="analyst",
        who="listed",
        user_ids=["999"],
        group_ids=[],
        set_by=None,
        now=datetime.now(UTC),
    )
    await db_session.commit()
    world = _World(monkeypatch)

    await world.notifier(db_session_factory, row)(row, TerminationReason.UPSTREAM, True)

    assert (world.calls, world.metered) == ([], []), "no model call for a closed owner"
    assert [n.text for n in world.sent] == [None], "the plain card goes, never agent text"


async def test_a_notice_that_hangs_is_skipped_once_and_the_next_still_goes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung chat API stalls the poll loop for the timeout only, and is never retried."""
    first = await _routine(db_session, "slack")
    world = _World(monkeypatch)
    second = await create_routine(
        db_session,
        tenant_id=first.tenant_id,
        created_by_user_id="123",
        agent_id="ag_1",
        agent_name="analyst",
        name="Daily digest",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="digest",
        next_fire_at=datetime.now(UTC),
        destination_kind="channel",
        destination_id="456",
    )
    await db_session.commit()
    notify = world.notifier(db_session_factory, first)
    await notify(first, TerminationReason.UPSTREAM, False)
    await notify(second, TerminationReason.UPSTREAM, False)
    normal_send_timeout = owner_notices._SEND_TIMEOUT_S
    monkeypatch.setattr(owner_notices, "_SEND_TIMEOUT_S", 0.05)
    hung = [True, False]

    async def send(row: RoutineRow, notice: OwnerNotice) -> str | None:
        if hung.pop(0):
            try:
                await asyncio.Event().wait()
            finally:
                monkeypatch.setattr(owner_notices, "_SEND_TIMEOUT_S", normal_send_timeout)
        return await world.dm(row, notice)

    with structlog.testing.capture_logs() as logs:
        taken = await poll_owner_notices_once(db_session_factory, platform="slack", send=send)
        again = await poll_owner_notices_once(db_session_factory, platform="slack", send=send)

    assert (taken, again) == (2, 0), "both notices were taken once and none is resent"
    assert len(world.sent) == 1, "the second notice still went after the first hung"
    assert [log["reason"] for log in logs if log["event"] == "routine.owner_notice_skipped"] == [
        "timeout"
    ], "the timed-out notice counts as sent and logs why"
    assert world.events == [], "a timeout is no issue"
