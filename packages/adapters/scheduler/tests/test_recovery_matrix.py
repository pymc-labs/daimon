"""A scheduler routine fire interrupted at each recovery point, then restarted.

The real `run_one_tick` claims the slot and the real `_build_fire` runs the
fire against a provider that outlives the process (`daimon.testing.recovery`).
`kill` is SIGKILL (the process's database handle dies with it); `cancel` is the
scheduler's graceful shutdown (`RoutineDispatcher.close`). After the
interruption a fresh process ticks again: the same slot first, then the next.
"""

from __future__ import annotations

import asyncio
import os
import unittest.mock
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import pytest
from daimon.adapters.scheduler.main import (
    _build_fire,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import Settings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.routine_delivery import DeliveryOutcome, poll_deliveries_once
from daimon.core.scheduler import RoutineDispatcher, run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import tenant_ledger
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import claim_routine_deliveries, create_routine, get_routine
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.recovery import (
    KillableSessionmaker,
    ProviderWorld,
    ledger,
    record,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from .test_step_boundary import (
    _main_source,  # pyright: ignore[reportPrivateUsage]
    tick_step_names,
)

Mode = Literal["kill", "cancel"]
MODES: tuple[Mode, ...] = ("kill", "cancel")
NOW = datetime(2026, 10, 26, 12, 0, 0, tzinfo=UTC)
TICK = dict(max_age=timedelta(minutes=15), max_concurrent_fires=4, dispatch_timeout_s=60.0)

# Routine fires collect generated files; skip the real 6 s settle wait.
pytestmark = pytest.mark.usefixtures("instant_routine_file_settle")


def make_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    for name in list(os.environ):
        if name.startswith("DAIMON_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


@dataclass
class Fleet:
    """The scheduler service across restarts: one provider, one database, many processes."""

    world: ProviderWorld
    engine: AsyncEngine
    settings: Settings
    tenant_id: Any
    routine: RoutineRow
    sessionmaker: KillableSessionmaker | None = None
    dispatcher: RoutineDispatcher | None = None

    async def tick(self, at: datetime) -> RoutineDispatcher:
        """Tick on this process (starting it on first use); the fire runs in the background."""
        if self.sessionmaker is None:
            self.sessionmaker = KillableSessionmaker(self.engine, expire_on_commit=False)
        sm = self.sessionmaker
        fire = await _build_fire(
            client=self.world.client(),
            sm=sm,
            settings=self.settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
        )
        self.dispatcher = await run_one_tick(
            now=at,
            sm=sm,
            fire=fire,
            dispatcher=self.dispatcher,
            **TICK,  # type: ignore[arg-type]
        )
        return self.dispatcher

    async def interrupt(self, mode: Mode) -> None:
        assert self.dispatcher is not None and self.sessionmaker is not None
        if mode == "kill":
            self.sessionmaker.dead = True
            tasks = list(self.dispatcher._tasks.values())  # pyright: ignore[reportPrivateUsage]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        else:
            await self.dispatcher.close()

    def restart(self) -> None:
        """A new scheduler process: new session factory, client, dispatcher and caches."""
        self.sessionmaker = None
        self.dispatcher = None

    async def drain(self) -> None:
        if self.dispatcher is not None:
            await asyncio.wait_for(self.dispatcher.drain(), timeout=30)

    async def row(self) -> RoutineRow:
        sm = KillableSessionmaker(self.engine, expire_on_commit=False)
        async with sm() as s:
            row = await get_routine(s, self.routine.id, tenant_id=self.tenant_id)
        assert row is not None
        return row


@pytest.fixture
async def fleet(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
):
    tenant = await make_tenant(db_session)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("10.00"),
        reason="trial_credit",
        idempotency_key=f"trial:{tenant.id}",
    )
    routine = await create_routine(
        db_session,
        created_by_user_id="U_OWNER",
        agent_id="ag_recovery",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="weekly digest",
        next_fire_at=NOW - timedelta(minutes=1),
        tenant_id=tenant.id,
        destination_kind="channel",
        destination_id="111222333",
    )
    await db_session.commit()
    world = ProviderWorld(
        agent=ma_agent(id="ag_recovery", name="daimon", tenant_id=tenant.id),
        environment=ma_environment(id="env_recovery", name="default", tenant_id=tenant.id),
        tenant_id=tenant.id,
    )
    settings = make_settings(monkeypatch)

    async def resolved(*_args: object, **_kwargs: object) -> str:
        return "ag_recovery"

    async def resolved_env(*_args: object, **_kwargs: object) -> str:
        return "env_recovery"

    with (
        unittest.mock.patch("daimon.adapters.scheduler.main.resolve_agent", side_effect=resolved),
        unittest.mock.patch(
            "daimon.adapters.scheduler.main.resolve_environment", side_effect=resolved_env
        ),
    ):
        yield Fleet(
            world=world,
            engine=db_committing_engine,
            settings=settings,
            tenant_id=tenant.id,
            routine=routine,
        )


def routine_state(row: RoutineRow) -> dict[str, object]:
    return {
        "last_error": row.last_error,
        "has_result": row.last_result_tail is not None,
        "delivery_status": row.delivery_status,
        "delivery_note": row.delivery_note,
        "next_fire_at": row.next_fire_at.isoformat() if row.next_fire_at else None,
    }


async def run_to(fleet: Fleet, reached: asyncio.Event, mode: Mode, *, settle_s: float = 0.0):
    """Tick, wait for the fire to reach the fault, interrupt, and read what it left."""
    await fleet.tick(NOW)
    try:
        await asyncio.wait_for(reached.wait(), timeout=20)
    except TimeoutError:
        row = await fleet.row()
        raise AssertionError(f"the fire never reached the fault: {routine_state(row)}") from None
    await asyncio.sleep(settle_s)
    await fleet.interrupt(mode)
    return await fleet.row(), await ledger(fleet.engine, fleet.tenant_id)


async def restart_and_tick_twice(fleet: Fleet):
    """New process: the same slot (already claimed), then the next slot."""
    fleet.restart()
    await fleet.tick(NOW + timedelta(seconds=30))
    await fleet.drain()
    same_slot_inputs = [t for _, t in fleet.world.accepted_inputs]
    await fleet.tick(NOW + timedelta(minutes=2))
    await fleet.drain()
    return same_slot_inputs, await fleet.row(), await ledger(fleet.engine, fleet.tenant_id)


def summarize(
    fleet, dead_row, dead_ledger, same_slot_inputs, after_row, after
) -> dict[str, object]:
    world = fleet.world
    calls = world.model_calls
    return {
        "after_death_routine": routine_state(dead_row),
        "provider_inputs_after_restart_same_slot": same_slot_inputs,
        "provider_inputs_accepted": [
            t.split("</turn_controls>\n")[-1] for _, t in world.accepted_inputs
        ],
        "provider_sessions_created": len(world.created_sessions),
        "provider_model_calls": len(calls),
        "debits": after.debits,
        "billed_model_calls": sum(1 for c in calls if after.usage_events.get(c, 0) >= 1),
        "max_debit_rows_per_call": max(after.usage_events.values(), default=0),
        "leases_held_after_death": dead_ledger.live_leases,
        "operations_after_death": dead_ledger.operations_by_status,
        "after_next_slot_routine": routine_state(after_row),
    }


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("create_fault", ["hang", "accept_hang"])
async def test_r1_before_session_creation(
    fleet: Fleet, mode: Mode, create_fault: Literal["hang", "accept_hang"]
) -> None:
    fleet.world.create_faults.append(create_fault)
    dead_row, dead = await run_to(fleet, fleet.world.reached_create.event, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    if mode == "cancel":
        # The shutdown came before the session was bound, so the agent received nothing.
        assert dead_row.last_error is None, "no error left to mute a later failure's notice"
        assert dead_row.next_fire_at == NOW - timedelta(minutes=1), "the slot was given back"
        assert len(same) == 1, "the restarted process fires the claimed slot, once"
        assert len(fleet.world.accepted_inputs) == 2, "that slot and the next, each once"
    else:
        assert same == [], "a killed process gives nothing back: the claimed slot is lost"
        assert len(fleet.world.accepted_inputs) == 1, "only the next slot reached the provider"
    assert after_row.last_error is None and after_row.delivery_status == "pending"
    point = "R1 before session creation" + (
        " (request lost)" if create_fault == "hang" else " (session created, response lost)"
    )
    record(
        "routine",
        point,
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r2_input_accepted_but_receipt_never_arrives(fleet: Fleet, mode: Mode) -> None:
    fleet.world.send_faults.append("accept_hang")
    dead_row, dead = await run_to(fleet, fleet.world.reached_send.event, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert same == ["weekly digest"] or len(same) == 1, "only the interrupted fire's own input"
    assert len(fleet.world.accepted_inputs) == 2, "one per slot: the lost one is never resent"
    if mode == "cancel":
        assert dead_row.last_error == "scheduler_shutdown", "a started run is a failure"
        assert dead_row.delivery_status is None, "its owner is told, its room is not"
    record(
        "routine",
        "R2 input accepted, receipt lost",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r3_interrupted_while_waiting_out_a_retryable_refusal(
    fleet: Fleet, mode: Mode
) -> None:
    fleet.world.send_faults.append("refuse_429")
    dead_row, dead = await run_to(fleet, fleet.world.reached_refusal.event, mode, settle_s=0.4)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert same == [], "a refused input never ran"
    assert len(fleet.world.accepted_inputs) == 1
    record(
        "routine",
        "R3 during retryable refusal",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r4_provider_finished_but_process_never_saw_it(fleet: Fleet, mode: Mode) -> None:
    fleet.world.stream_faults.append("hang_before_span")
    dead_row, dead = await run_to(fleet, fleet.world.reached_stream_hang.event, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert len(same) == 1 and len(fleet.world.accepted_inputs) == 2
    record(
        "routine",
        "R4 completed at provider, unseen",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r5_answer_in_hand_before_the_result_is_committed(
    fleet: Fleet, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    reached = asyncio.Event()
    from daimon.adapters.scheduler import main as scheduler_main

    real_record = scheduler_main.record_result
    stalled = False

    async def stalling_record(*args: Any, **kwargs: Any) -> None:
        nonlocal stalled
        if not stalled and kwargs.get("tail"):
            stalled = True
            reached.set()
            await asyncio.Event().wait()
        await real_record(*args, **kwargs)

    monkeypatch.setattr(scheduler_main, "record_result", stalling_record)
    dead_row, dead = await run_to(fleet, reached, mode)
    same, after_row, after = await restart_and_tick_twice(fleet)
    assert len(same) == 1 and len(fleet.world.accepted_inputs) == 2
    assert dead.usage_events == {fleet.world.model_calls[0]: 1}, "billed as it streamed"
    record(
        "routine",
        "R5a answer in hand, before result commit",
        mode,
        **summarize(fleet, dead_row, dead, same, after_row, after),
    )


class Poster:
    """A platform poster that records every post."""

    def __init__(self) -> None:
        self.posted: list[str] = []

    async def __call__(self, row: RoutineRow) -> DeliveryOutcome:
        self.posted.append(row.delivery_payload or "")
        return DeliveryOutcome(status="delivered")


@pytest.mark.parametrize("mode", MODES)
async def test_r5b_result_committed_process_dies_before_delivery(fleet: Fleet, mode: Mode) -> None:
    await fleet.tick(NOW)
    await fleet.drain()
    committed = await fleet.row()
    assert committed.delivery_status == "pending"
    await fleet.interrupt(mode)
    poster = Poster()
    fleet.restart()
    sm = KillableSessionmaker(fleet.engine, expire_on_commit=False)
    delivered = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    again = await poll_deliveries_once(sm, platform="discord", post=poster, now=NOW)
    row = await fleet.row()
    assert (delivered, again, len(poster.posted)) == (1, 0, 1)
    assert row.delivery_status == "delivered"
    record(
        "routine",
        "R5b committed, died before delivery",
        mode,
        after_death_routine=routine_state(committed),
        deliveries_posted=len(poster.posted),
        after_restart_routine=routine_state(row),
        provider_model_calls=len(fleet.world.model_calls),
        provider_inputs_accepted=[t for _, t in fleet.world.accepted_inputs][:1],
    )


@pytest.mark.parametrize("mode", MODES)
async def test_r5c_died_mid_delivery_is_skipped_not_reposted(fleet: Fleet, mode: Mode) -> None:
    await fleet.tick(NOW)
    await fleet.drain()
    sm = KillableSessionmaker(fleet.engine, expire_on_commit=False)
    async with sm.begin() as s:
        claimed = await claim_routine_deliveries(
            s, platform="discord", owner="dead-owner", now=NOW, lease=timedelta(seconds=30)
        )
    assert len(claimed) == 1
    await fleet.interrupt(mode)  # the poster may have posted; the process died before settling
    fleet.restart()
    poster = Poster()
    handled = await poll_deliveries_once(
        sm, platform="discord", post=poster, now=NOW + timedelta(minutes=5)
    )
    row = await fleet.row()
    assert handled == 0 and poster.posted == []
    assert (row.delivery_status, row.delivery_note) == ("skipped", "interrupted")
    record(
        "routine",
        "R5c died mid-delivery (claim held)",
        mode,
        deliveries_posted=len(poster.posted),
        after_restart_routine=routine_state(row),
    )


async def test_r2x_connection_drop_after_acceptance_no_restart(fleet: Fleet) -> None:
    fleet.world.send_faults.append("accept_drop")
    await fleet.tick(NOW)
    await fleet.drain()
    row = await fleet.row()
    after = await ledger(fleet.engine, fleet.tenant_id)
    inputs = [t for _, t in fleet.world.accepted_inputs]
    assert len(inputs) == 1, "a send is one attempt"
    record(
        "routine",
        "R2x connection drop after acceptance (no restart)",
        "none",
        provider_inputs_count=len(inputs),
        provider_model_calls=len(fleet.world.model_calls),
        debits=after.debits,
        routine=routine_state(row),
    )


#: Each scheduler step that runs an agent unattended, what a release that stops the
#: scheduler mid-run does to its work, and the test named to show it. The contract below
#: checks this list and that each test exists; the tests show the rules. One rule: work
#: the agent never received runs again; work it received is never sent again. Routines
#: follow it in `fire` (R1, R2 above), workflow steps by their lease, long jobs by theirs.
#: A slot given back keeps its catch-up policy: past the freshness window, `skip` rolls it
#: forward as it does any slot missed while the scheduler was down.
SHUTDOWN_LANES: dict[str, tuple[str, str]] = {
    "_run_one_tick_step": (
        "a routine's slot goes back while no session is bound; after, it is an interrupted "
        "failure, told to its owner once",
        "packages/adapters/scheduler/tests/test_recovery_matrix.py"
        "::test_r1_before_session_creation",
    ),
    "_workflow_loops": (
        "a step's lease runs out; `runs.reclaim` runs again a step that sent nothing, "
        "reattaches a saved session, or holds a sent one as unknown for its owner",
        "packages/core/tests/workflows/test_runs.py::test_lost_worker_before_a_send_runs_again",
    ),
    "_workflows_once": (
        "the same engine, one pass (`--once`)",
        "packages/core/tests/workflows/test_runs.py"
        "::test_lost_worker_after_a_send_is_unknown_until_the_owner_decides",
    ),
    "_reattach_agent_chats": (
        "a turn whose runner stops beating is claimed by the next pass: a self-hosted one "
        "goes on under its own key, any other ends as restarted, and its queued message runs",
        "packages/core/tests/test_agent_chat_turns.py"
        "::test_a_stale_turn_and_its_follow_up_go_on_with_no_reader",
    ),
    "_sweep_long_jobs": (
        "the job keeps its lease; once it lapses, the next scheduler resumes the same worker "
        "and never sends its task twice",
        "packages/core/tests/test_long_jobs.py::test_restart_reclaims_without_second_user_message",
    ),
}
#: Steps that run no agent: they sweep, settle, refresh or archive stored records, send a
#: held notice, or queue a wake that a chat adapter runs (`OTHER_SHUTDOWN_LANES`).
RUNS_NO_AGENT = frozenset(
    {
        "_archive_idle_relay_vaults",
        "_close_github_app_sessions",
        "_drain_github_installation_reconciliations",
        "_drain_github_push_resync",
        "_drain_pending_usage",
        "_poll_compute_tasks",
        "_refresh_github_app_sessions",
        "_send_held_owner_notices",
        "_settle_promo_credit",
        "_sweep_compute",
        "_sweep_erasure",
        "_sweep_github_app_tokens",
        "_sweep_github_connect_flows",
        "_sweep_github_issued_tokens",
        "_sweep_headless_usage",
        "_sweep_hub_oauth_kv",
        "_sweep_lead_intake",
        "_sweep_mcp_tokens",
        "_sweep_pending_carry_overs",
        "_sweep_pending_files",
        "_sweep_privacy_deletes",
        "_sweep_retention",
        "_sweep_retired_turn_card_intents",
        "_sweep_routine_outputs",
        "_sweep_secret_shares",
        "_sweep_selfhosted_catalogs",
        "_sweep_slack_event_dedup",
        "_sweep_wizard_sessions",
        "_sweep_write_proofs",
        "_usage_sweep_once",
        # Every staged loop: each is a background refresh behind its switch, never a turn.
        "staged.run_staged_loop",
    }
)
#: Lanes outside the scheduler's steps that run an agent unattended, kept as they were.
OTHER_SHUTDOWN_LANES: dict[str, tuple[str, str]] = {
    "watches, timers and follow-ups": (
        "the chat adapter's own lease: a claim that never started is offered again; a started "
        "one settles `interrupted` and is raised as an issue (`wake.failed`). Its person gets "
        "no message: wakes have no owner notice, and adding one is outside this rule's change",
        "packages/core/tests/continuity/test_wakes.py"
        "::test_an_expired_unstarted_claim_is_retried_and_a_started_one_is_not",
    ),
}
_REPO = Path(__file__).resolve().parents[4]


def unsorted_steps(source: str) -> set[str]:
    """Steps the scheduler runs (found as `test_step_boundary` finds them) that say neither
    their shutdown rule nor that they run no agent."""
    return tick_step_names(source) - set(SHUTDOWN_LANES) - RUNS_NO_AGENT


def test_every_scheduler_step_is_classified_and_each_agent_lane_names_an_existing_test() -> None:
    """Finds every step; each is listed as running an agent or not, and one that does names
    its rule and a test. The named tests show the rules hold: this one checks they exist."""
    steps = tick_step_names(_main_source())
    assert not set(SHUTDOWN_LANES) & RUNS_NO_AGENT
    assert unsorted_steps(_main_source()) == set(), "a new step says which it is"
    assert set(SHUTDOWN_LANES) | RUNS_NO_AGENT == steps, "no step listed that is gone"
    for _, proof in (*SHUTDOWN_LANES.values(), *OTHER_SHUTDOWN_LANES.values()):
        path, name = proof.split("::")
        assert f"def {name}(" in (_REPO / path).read_text(), f"{proof} proves the rule"


def test_a_new_step_fails_until_it_says_whether_it_runs_an_agent() -> None:
    marker = "            await _sweep_long_jobs(long_jobs)\n"
    source = _main_source()
    assert source.count(marker) == 2, "the --once sequence and housekeeping"
    added = source.replace(marker, marker + "            await _drive_new_worker(sm)\n")
    added += (
        "\n\n@scheduler_step\nasync def _drive_new_worker(sm: object) -> None:\n    return None\n"
    )
    assert unsorted_steps(added) == {"_drive_new_worker"}
