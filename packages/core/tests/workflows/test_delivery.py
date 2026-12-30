"""Workflow posts: what a run queues, the shared poller settling them, the rules at post time."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import timedelta
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pytest
from cryptography.fernet import Fernet
from daimon.core._models import WorkflowDelivery
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.config import DirectMessagePolicy, WebSettings
from daimon.core.delivery import DeliveryOutcome, JobPoster, poll_once, run_poller
from daimon.core.errors import UserFacingError
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import IntakeConfig, IntakePolicy
from daimon.core.outbound.reach import ReachPlan
from daimon.core.output_delivery import MAX_BYTES_CEILING
from daimon.core.routine_service import PlacementUnchecked
from daimon.core.stores import accounts, platform_names, tenants, workflow_deliveries, workflow_runs
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.web_links import WebLinks
from daimon.core.workflows import delivery, run_views
from daimon.core.workflows.delivery import (
    DM_OFF,
    DestinationProblems,
    WorkflowPost,
    clear_post,
    destination_problems,
    post_refusal,
    queue_finish,
    target_for,
)
from daimon.core.workflows.engine import RunFacts
from daimon.core.workflows.spec import parse_spec
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.hang_limit import hang_limit
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

DIGEST: dict[str, Any] = {
    "t": {"kind": "transform", "set": {"n": "${{ inputs.n }}"}, "next": "f"},
    "f": {
        "kind": "finish",
        "output": "${{ steps.t.output }}",
        "deliver": {"to": "home", "message": "Count: ${{ steps.t.output.n }}"},
    },
}
FLAKY: dict[str, Any] = {
    "b": {"kind": "branch", "cases": [{"when": "${{ inputs.ok }}", "to": "good"}], "else": "bad"},
    "good": {"kind": "finish"},
    "bad": {"kind": "finish", "outcome": "failed"},
}


def _digest(to: str) -> dict[str, Any]:
    finish = DIGEST["f"] | {"deliver": DIGEST["f"]["deliver"] | {"to": to}}
    return DIGEST | {"f": finish}


async def _rows(world: World) -> list[DeliveryRow]:
    async with world.sm() as s:
        found = await s.scalars(select(WorkflowDelivery).order_by(WorkflowDelivery.created_at))
        return [DeliveryRow.model_validate(r) for r in found]


async def test_a_finish_queues_its_post_and_the_shared_poller_settles_it(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")
    run = await world.run(inputs={"n": 3})
    [row] = await _rows(world)
    assert (row.kind, row.target, row.payload["text"]) == (
        "finish",
        {"kind": "channel", "channel_id": "C0HOME", "thread_id": None, "home": True},
        "Count: 3",
    ), "the Finish queues its rendered message for the home channel"
    await world.run(inputs={"n": 4})
    _, second = await _rows(world)
    posted: list[DeliveryRow] = []
    now = NOW

    def clock():
        return now

    async def routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def workflow(row: DeliveryRow) -> DeliveryOutcome:
        nonlocal now
        assert row.lease_owner is not None
        async with world.sm() as session:
            if not await workflow_deliveries.still_claimed(
                session, row.id, owner=row.lease_owner, now=clock()
            ):
                return DeliveryOutcome(status="skipped", note="interrupted")
        posted.append(row)
        if len(posted) == 1:
            now += timedelta(minutes=3)
        return DeliveryOutcome(status="delivered")

    poster = JobPoster(routine, workflow)
    assert await poll_once(world.sm, platform="slack", post=poster, now=NOW, clock=clock) == 2
    assert [p.id for p in posted] == [row.id, second.id]
    assert await poll_once(world.sm, platform="slack", post=poster, now=clock(), clock=clock) == 0
    assert [settled.status for settled in await _rows(world)] == ["sent", "sent"]
    types = await world.verified(run.id)
    assert "delivery.queued" in types and types[-1] == "delivery.sent", types
    assert await poll_once(world.sm, platform="slack", post=JobPoster(routine), now=NOW) == 0, (
        "an adapter without a workflow poster leaves workflow posts alone"
    )


async def test_a_queued_post_wakes_the_poller(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")
    world.sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    posted: asyncio.Queue[str] = asyncio.Queue()

    async def routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def workflow(row: DeliveryRow) -> DeliveryOutcome:
        posted.put_nowait(row.payload["text"])
        return DeliveryOutcome(status="delivered")

    poster = JobPoster(routine, workflow)
    # An interval no test waits out: only the queued post can start the next round.
    poller = asyncio.create_task(
        run_poller(
            world.sm, platform="slack", post=poster, should_stop=lambda: False, interval_s=3600
        )
    )
    try:
        async with hang_limit("the queued posts"):
            while not await _listens(world):
                await asyncio.sleep(0)
            for n in (1, 2):
                await world.run(inputs={"n": n})
                assert await posted.get() == f"Count: {n}"
    finally:
        poller.cancel()
        await asyncio.gather(poller, return_exceptions=True)


async def _listens(world: World) -> bool:
    async with world.sm() as s:
        found = await s.scalar(
            text(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                " AND query LIKE 'LISTEN%workflow_posts%'"
            )
        )
        return bool(found)


async def test_lost_results_of_message_runs_tell_the_owner_once_a_day_and_others_each_time(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")

    async def routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    async def lost(row: DeliveryRow) -> DeliveryOutcome:
        return DeliveryOutcome(status="skipped", note="channel_archived")

    async def told(kind: str) -> int:
        """The notices two more runs of a `kind` trigger add when their results are lost."""
        before = len(await world.delivery_notes("notice"))
        for n in (1, 2):
            await world.run(inputs={"n": n}, trigger_kind=kind)
        await poll_once(world.sm, platform="slack", post=JobPoster(routine, lost))
        return len(await world.delivery_notes("notice")) - before

    assert await told("message") == 1, "one a day, however many messages"
    assert await told("message") == 0, "still the same day"
    for kind in ("schedule", "webhook", "event", "poll", "manual"):
        assert await told(kind) == 2, f"each lost result of a {kind} run"
    async with world.sm.begin() as s:
        a_day_older = WorkflowDelivery.created_at - timedelta(days=1)
        await s.execute(update(WorkflowDelivery).values(created_at=a_day_older))
    assert await told("message") == 1, "again a day later"


async def test_a_reaction_with_no_message_to_go_on_skips(db_session: AsyncSession) -> None:
    deliver = {"to": "origin", "react": "🐢"}
    world = await make_world(db_session, {"f": {"kind": "finish", "deliver": deliver}}, "f")
    origin = {"platform": "discord", "channel": "1", "thread": None, "message": "2"}
    said: dict[str, Any] = {"origin": origin, "trigger_kind": "message"}
    # Started from a card, `origin` names Daimon's own card: no person wrote it.
    for kw in ({"trigger_kind": "schedule"}, said | {"mode": "test"}, {"origin": origin}):
        await world.run(**kw)
    for kind in ("mention", "message"):
        await world.run(**said | {"trigger_kind": kind})
    assert [(r.status, r.note) for r in await _rows(world)] == [
        *[("skipped", "nothing_to_post")] * 3,
        *[("pending", None)] * 2,
    ], "only a live run that a message started reacts"


@pytest.mark.fresh_schema
async def test_workflow_delivery_claim_leaves_the_next_post_pending(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, DIGEST, "t", home="555")
    await world.run(inputs={"n": 1})
    await db_session.execute(text("ANALYZE workflow_deliveries, tenants"))
    await db_session.commit()
    await world.run(inputs={"n": 2})

    claim = partial(
        workflow_deliveries.claim_deliveries,
        db_session,
        platform="discord",
        now=NOW,
        lease=timedelta(minutes=2),
        limit=1,
    )
    [first] = await claim(owner="a")
    [second] = await claim(owner="b")
    assert first.id != second.id


async def test_the_owner_is_told_once_per_streak_of_failures(db_session: AsyncSession) -> None:
    world = await make_world(db_session, FLAKY, "b", home="555")
    for ok in (False, False, True, False):
        await world.run(inputs={"ok": ok})
    notices = [r for r in await _rows(world) if r.kind == "notice"]
    assert [n.payload["run_number"] for n in notices] == [1, 4], (
        "the first failure and the first after a success"
    )
    assert notices[0].target["channel_id"] == "555", "the notice goes to the home channel"

    # Bound to lead intake, the same notice goes to the people lead intake's policy names,
    # by DM, never the home channel or the owner; with none of them here, as before.
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(world.sm, fernet, world.tenant_id)
    config = IntakeConfig(
        agent_id=world.workflow_id,
        guild_id="1",
        channel_id="2",
        source_connection_id="gmail-1",
        gmail_mailbox="owner@example.test",
        crm_connection_id="hubspot-1",
        portal_id="3",
        recipients=("intake@example.test",),
        workflow_id=world.workflow_id,
        reconciliation_start=NOW - timedelta(days=1),
    )
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(owner_user_ids=("400",)))
    for ok in (True, False):  # a new streak, but "400" has no account here: as before
        await world.run(inputs={"ok": ok})
    async with world.sm.begin() as s:
        told = await get_or_create_platform_principal(
            s, tenant_id=world.tenant_id, platform="discord", external_id="400"
        )
    for ok in (True, False, False):  # another streak: to "400" alone, once
        await world.run(inputs={"ok": ok})
    after = [r for r in await _rows(world) if r.kind == "notice"]
    assert [n.payload["run_number"] for n in after] == [1, 4, 6, 8]
    assert after[2].target["channel_id"] == "555", "no one of the policy's here: home"
    assert after[3].target == {"kind": "dm", "account_id": str(told.account_id), "via": "555"}
    # A DM that `clear_post` would refuse is no notice, and neither is a policy that cannot
    # be read: in each case the card goes home again.
    from daimon.core._models import LeadIntakeConfig, Workflow
    from daimon.core.config import DirectMessagePolicy
    from sqlalchemy import update

    async def dms(on: bool) -> None:
        await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=on)

    async def env(on: bool) -> None:
        policies = {} if on else {world.tenant_id: DirectMessagePolicy(mode="disabled")}
        world.settings = world.settings.model_copy(update={"direct_message_policies": policies})

    async def made_open(on: bool) -> None:
        made = None if on else {"known": False, "channel_id": "555", "thread_id": None}
        await db_session.execute(
            update(Workflow).where(Workflow.id == world.workflow_id).values(made_in=made)
        )

    async def readable(on: bool) -> None:
        if not on:
            await db_session.execute(
                update(LeadIntakeConfig)
                .where(LeadIntakeConfig.tenant_id == world.tenant_id)
                .values(policy={"owner_user_ids": 5})
            )

    number = 9
    for case in (dms, env, made_open, readable):
        await case(False)
        await db_session.commit()
        for ok in (True, False):
            await world.run(inputs={"ok": ok})
        number += 2
        last = [r for r in await _rows(world) if r.kind == "notice"][-1]
        assert (last.payload["run_number"], last.target["channel_id"]) == (number, "555"), case
        await case(True)
        await db_session.commit()


async def test_a_run_by_hand_sends_its_result_to_who_started_it_unless_it_is_the_publishers_own(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _digest("run_as"), "t", platform="slack", home="C0HOME")
    async with world.sm.begin() as s:
        tenant = await tenants.get_tenant(s, world.tenant_id)
        starter = (await make_account(s, tenant=tenant)).id
    by_hand = await world.run_by(starter, inputs={"n": 1})
    scheduled = await world.run_by(starter, trigger_kind="schedule", inputs={"n": 2})
    told = [row.target["account_id"] for row in await _rows(world)]
    assert told == [str(starter), str(world.owner)], "a hand start answers its starter"
    private = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "T"}
        | {
            "start": "a",
            "nodes": {
                "a": {"kind": "agent", "instructions": "x", "memory": "personal", "next": "f"},
                "f": {"kind": "finish"},
            },
        }
    )
    assert delivery.recipient(by_hand, private) == world.owner, "their memory reaches them alone"
    assert scheduled.run_as_account_id == world.owner


async def test_post_time_rules_and_dms(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _digest("owner"), "t", platform="slack", home="C0HOME")
    await world.run(inputs={"n": 1})
    [dm] = await _rows(world)
    assert dm.target["kind"] == "dm", "owner and run_as deliver by DM"
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=False)
    await db_session.commit()
    assert await clear_post(world.sm, dm, platform="slack", dm_policies={}) == DM_OFF, (
        "Slack DMs turned off refuse"
    )
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    await db_session.commit()
    assert (
        await clear_post(world.sm, dm, platform="slack", dm_policies={})
        == "recipient_not_on_platform"
    )
    home = dm.model_copy(
        update={"target": {"kind": "channel", "channel_id": "C0HOME", "home": True}}
    )
    assert (
        await clear_post(world.sm, home, platform="slack", dm_policies={})
        == "speaker_not_on_platform"
    )
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    await db_session.commit()
    to_owner = await clear_post(world.sm, dm, platform="slack", dm_policies={})
    assert isinstance(to_owner, WorkflowPost) and to_owner.dm_to == "U1", to_owner
    assert await post_refusal(to_owner, place_id="", limits=ReachPlan(places=0, people=0)) is None
    shut = {world.tenant_id: DirectMessagePolicy(mode="disabled")}
    assert await clear_post(world.sm, dm, platform="slack", dm_policies=shut) == DM_OFF, (
        "the deprecated env DM policy still decides who may be sent a private message"
    )
    post = await clear_post(world.sm, home, platform="slack", dm_policies={})
    assert isinstance(post, WorkflowPost) and post.speaker == "U1", post
    asked: list[tuple[str | None, str | None]] = []
    on = WebLinks.from_settings(WebSettings(public_url="https://app.example.com"))  # type: ignore[call-arg]
    assert on is not None

    async def links_on(tenant: Any, channel: str | None, thread: str | None) -> Any:
        asked.append((channel, thread))
        return on.for_tenant(tenant, admin=False)

    async def links_off(*_: Any) -> None:
        return None

    linked = await clear_post(world.sm, home, platform="slack", dm_policies={}, links=links_on)
    assert isinstance(linked, WorkflowPost) and linked.link is not None, linked
    assert linked.link.endswith(f"/workflows/{home.workflow_id}/runs/1"), linked.link
    assert asked == [("C0HOME", None)], "the link is asked at the channel the post goes to"
    muted = await clear_post(world.sm, home, platform="slack", dm_policies={}, links=links_off)
    assert isinstance(muted, WorkflowPost) and muted.link is None, "Off at the place: no link"
    tight = ReachPlan(places=0, people=1)
    assert await post_refusal(post, place_id="C0HOME", limits=tight) is None, "home is no reach"
    away = replace(post, row=dm.model_copy(update={"target": {}}))
    assert await post_refusal(away, place_id="C0OTHER", limits=tight) == "reach"
    assert await post_refusal(post, place_id="C0HOME", limits=tight, mentioned=("U2", "U3")) == (
        "reach"
    ), "tagging more people than the limit refuses"
    ask = replace(post, row=post.row.model_copy(update={"kind": "ask"}))
    assert (
        await post_refusal(ask, place_id="C0HOME", limits=tight, mentioned=("U2", "U3")) is None
    ), "a thread ask tags only the people its wait asks, which the reach limit does not count"


def test_targets_name_threads_on_every_platform() -> None:
    run: dict[str, Any] = {"mode": "live", "run_as": None, "owner": None}
    assert target_for("C01:1717.5", home=None, **run)["thread_id"] == "1717.5"
    teams = target_for("19:a@thread.tacv2;messageid=42", home=None, **run)
    assert (teams["channel_id"], teams["thread_id"]) == ("19:a@thread.tacv2", "42")
    assert target_for("home", home="555", **run)["home"] is True


async def test_a_workflow_made_where_content_stays_posts_nothing_by_dm(
    db_session: AsyncSession,
) -> None:
    """The routine rule (`keeps_routine_inside`) on the workflow's `made_in`, for every DM."""
    from daimon.core._models import Workflow
    from sqlalchemy import update

    world = await make_world(db_session, _digest("owner"), "t", platform="slack", home="C0HOME")
    await world.run(inputs={"n": 1})
    [dm] = await _rows(world)
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform="slack", external_id="U1", tenant=tenant, account=owner
    )
    for known, cleared in ((False, "restricted_source"), (True, WorkflowPost)):
        made = {"known": known, "channel_id": "C0HOME", "thread_id": None}
        await db_session.execute(
            update(Workflow).where(Workflow.id == world.workflow_id).values(made_in=made)
        )
        await db_session.commit()
        got = await clear_post(world.sm, dm, platform="slack", dm_policies={})
        assert got == cleared if isinstance(cleared, str) else isinstance(got, cleared), got
    # A known source whose channel keeps its content inside refuses too.
    await set_access_policy(
        db_session,
        tenant_id=world.tenant_id,
        policy=TenantAccessPolicy(channel_rules={"C0HOME": ChannelRule(readers="inside")}),
    )
    await db_session.commit()
    assert await clear_post(world.sm, dm, platform="slack", dm_policies={}) == "restricted_source"


FILES_IN = {"inputs": {"type": "object", "properties": {"files": {}, "title": {"type": "string"}}}}


def _with(deliver: dict[str, Any]) -> dict[str, Any]:
    return {
        "f": {"kind": "finish", "output": "x", "deliver": {"to": "home", "message": "m"} | deliver}
    }


async def test_a_forged_file_id_is_never_posted(db_session: AsyncSession) -> None:
    world = await make_world(
        db_session,
        _with({"files": "${{ inputs.files }}"}),
        "f",
        home="C0HOME",
        spec_fields=FILES_IN,
    )
    with capture_logs() as logs:
        await world.run(inputs={"files": [{"file_id": "file_forged", "filename": "x.txt"}]})
    [row] = await _rows(world)
    assert row.payload["files"] == [], "a file id no step of the run holds names nothing"
    assert any(e["event"] == "workflow_post.cut" and e["what"] == "files" for e in logs), logs


async def test_an_empty_thread_title_falls_back_to_the_run_label(db_session: AsyncSession) -> None:
    world = await make_world(
        db_session, _with({"thread": "${{ inputs.title }}"}), "f", home="C0HOME",
        spec_fields=FILES_IN | {"label": "Weekly digest"},
    )  # fmt: skip
    await world.run(inputs={"title": ""})
    [row] = await _rows(world)
    assert row.target["title"] == "Weekly digest", "an empty title must not post at the root"


async def test_a_title_over_the_cap_is_cut_and_logged(db_session: AsyncSession) -> None:
    world = await make_world(
        db_session, _with({"thread": "${{ inputs.title }}"}), "f", home="C0HOME",
        spec_fields=FILES_IN,
    )  # fmt: skip
    with capture_logs() as logs:
        await world.run(inputs={"title": "t" * 150})
    [row] = await _rows(world)
    assert len(row.target["title"]) == 100, "the platforms take 100 characters"
    assert any(e["event"] == "workflow_post.cut" and e["what"] == "title" for e in logs), logs


async def test_a_finish_whose_post_cannot_render_says_so(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _digest("home"), "t", home="C0HOME")
    run = await world.run(inputs={"n": 1})
    async with world.sm() as session:
        workflow = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert workflow is not None
        spec = parse_spec(workflow.draft_spec)
        facts = RunFacts({"n": 1}, {}, {}, {}, NOW)
        with capture_logs() as logs:
            # Without the step the template reads, rendering the post fails.
            events = await queue_finish(
                session, run=run, workflow=workflow, spec=spec, steps=[], facts=facts, node_id="f"
            )
    assert [e.type for e in events] == ["delivery.finish_not_posted"], events
    assert any(e["event"] == "workflow_finish.not_posted" for e in logs), logs


async def _problems(world: World, db_session: AsyncSession, **kw: Any) -> DestinationProblems:
    async with world.sm() as session:
        flow = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None
        spec = parse_spec(flow.draft_spec)
    return await destination_problems(
        world.sm, spec, tenant_id=world.tenant_id, publisher_id=world.owner, **kw
    )


async def _linked(db_session: AsyncSession, world: World, platform: str) -> None:
    tenant = await tenants.get_tenant(db_session, world.tenant_id)
    owner = await accounts.get_account(db_session, world.owner)
    assert tenant is not None and owner is not None
    await make_platform_principal(
        db_session, platform=platform, external_id="U1", tenant=tenant, account=owner
    )
    await db_session.commit()


async def test_a_new_channel_is_a_warning_and_an_error_only_when_the_surface_says_it_is_gone(
    db_session: AsyncSession,
) -> None:
    """L17: a channel Daimon's directory has not seen may be new; only a resolver can refuse it."""
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")
    await _linked(db_session, world, "slack")
    unseen = await _problems(world, db_session)
    assert unseen.errors == [], "a channel Daimon has not seen yet may be new"
    assert [w.split(":")[0] for w in unseen.warnings] == ["C0HOME"], unseen

    asked: list[tuple[object, str]] = []

    async def takes(kind: object, place: str) -> object:
        asked.append((kind, place))
        return None

    assert await _problems(world, db_session, resolve=takes) == DestinationProblems([], []), (
        "the surface found it, so nothing to say"
    )
    assert asked == [("channel", "C0HOME")], asked

    async def gone(kind: object, place: str) -> object:
        raise UserFacingError("Daimon isn't in C0HOME, so a routine can't deliver there.")

    closed = await _problems(world, db_session, resolve=gone)
    assert closed.errors == ["C0HOME: Daimon isn't in C0HOME, so the workflow can't deliver there."]
    await platform_names.upsert_channel_names(
        db_session, tenant_id=world.tenant_id, platform="slack", names={"C0HOME": "ops"}
    )
    await db_session.commit()
    assert await _problems(world, db_session) == DestinationProblems([], []), "seen, may post"
    assert (await _problems(world, db_session, resolve=gone)).errors == closed.errors, (
        "seen once is not proof it is still there"
    )


async def test_a_place_the_surface_could_not_answer_for_warns_and_is_logged(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """X07: only a definite gone or closed is an error; a timeout or an error status, or a
    probe past the overall bound, leaves the place unchecked, a warning, with its rule logged."""
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")
    await _linked(db_session, world, "slack")

    async def down(kind: object, place: str) -> object:
        raise PlacementUnchecked("Slack couldn't check it just now.")

    async def slow(kind: object, place: str) -> object:
        await asyncio.sleep(5)
        return None

    monkeypatch.setattr(delivery, "PROBE_BUDGET_S", 0.05)
    for resolve, rule in ((down, "destination_resolver"), (slow, "probe_budget")):
        with capture_logs() as logs:
            found = await _problems(world, db_session, resolve=resolve)
        assert found == DestinationProblems([], [], ["C0HOME"]), (rule, found)
        assert [(e["reason"], e["rule"]) for e in logs if "rule" in e] == [
            ("destination_unchecked", rule)
        ], logs


async def test_a_malformed_id_is_not_asked_about(db_session: AsyncSession) -> None:
    """A home or mention channel that fails the static id check (`bad_channel`) is not probed."""
    world = await make_world(
        db_session,
        _digest("not-a-channel"),
        "t",
        platform="slack",
        home="not-a-channel",
        spec_fields={"triggers": [{"id": "m", "kind": "mention", "channels": ["nope"]}]},
    )
    await _linked(db_session, world, "slack")
    asked: list[str] = []

    async def record(kind: object, place: str) -> object:
        asked.append(place)

    found = await _problems(world, db_session, resolve=record)
    assert asked == [] and found == DestinationProblems([], []), (asked, found)


async def test_threads_and_mention_channels_are_asked_about_as_they_run(
    db_session: AsyncSession,
) -> None:
    """X20: a literal Slack thread is checked as a thread; C1: a mention channel is asked
    about too, and a refusal there is a warning (who posts there is each author)."""
    world = await make_world(
        db_session,
        _digest("C0HOME:1700000000.000100"),
        "t",
        platform="slack",
        home="C0HOME",
        spec_fields={"triggers": [{"id": "m", "kind": "mention", "channels": ["C0LISTEN"]}]},
    )
    await _linked(db_session, world, "slack")
    asked: list[tuple[object, str]] = []

    async def closed_to_listen(kind: object, place: str) -> object:
        asked.append((kind, place))
        if place == "C0LISTEN":
            raise UserFacingError("Daimon isn't in C0LISTEN. Nothing was saved.")
        return None

    found = await _problems(world, db_session, resolve=closed_to_listen)
    assert sorted(asked, key=str) == sorted(
        [("channel", "C0HOME"), ("thread", "C0HOME:1700000000.000100"), ("channel", "C0LISTEN")],
        key=str,
    )
    assert found.errors == [], found
    assert found.warnings == [
        "Messages in C0LISTEN may not reach Daimon: Daimon isn't in C0LISTEN."
    ]


async def test_discord_publisher_membership_is_left_to_the_run(db_session: AsyncSession) -> None:
    """Deliberate gap (L13): on Discord, whether the publisher may post needs their live
    membership, which only the surface reads; the run checks it per post."""
    world = await make_world(db_session, _digest("home"), "t", platform="discord", home="111")
    await _linked(db_session, world, "discord")
    await platform_names.upsert_channel_names(
        db_session, tenant_id=world.tenant_id, platform="discord", names={"111": "ops"}
    )
    await db_session.commit()
    row = DeliveryRow(
        id=uuid.uuid4(), tenant_id=world.tenant_id, workflow_id=world.workflow_id, run_id=None,
        wait_id=None, step_id=None, kind="post", target={"kind": "channel", "channel_id": "111"},
        payload={"speaker": str(world.owner)}, status="pending", lease_owner=None,
        lease_expires_at=None, note=None, created_at=NOW, sent_at=None,
    )  # fmt: skip
    assert await clear_post(world.sm, row, platform="discord", dm_policies={}) == (
        "creator_access_unavailable"
    ), "a post checks membership it has not read"
    assert await _problems(world, db_session) == DestinationProblems([], []), "publish leaves it"


async def test_a_finish_that_could_not_post_tells_the_owner_by_dm_when_home_is_where_it_failed(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _digest("home"), "t", platform="slack", home="C0HOME")
    run = await world.run(inputs={"n": 3})

    async def workflow(row: DeliveryRow) -> DeliveryOutcome:
        return DeliveryOutcome(status="skipped", note="bot_not_in_channel")

    async def routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    assert await poll_once(world.sm, platform="slack", post=JobPoster(routine, workflow), now=NOW)
    [finish, notice] = [r for r in await _rows(world) if r.kind in ("finish", "notice")]
    assert finish.status == "skipped", finish
    assert notice.target["kind"] == "dm", "the home channel is not where to say it failed"
    assert notice.payload["title"] == "T: result not posted", notice.payload
    assert notice.payload["text"].startswith("Run: 1\nTried: <!date^"), notice.payload
    assert notice.payload["text"].endswith("\nCause: Daimon is not in that channel."), (
        "in words, not the code"
    )
    async with world.sm() as session:
        fresh = await workflow_runs.get_run(session, run.id)
        assert fresh is not None
        shown = await run_views.detail(session, fresh, "T", private=False)
    assert shown.delivery == "The post did not go: Daimon is not in that channel.", shown.delivery


async def test_a_post_that_went_without_a_file_leaves_one_warning_on_its_run(
    db_session: AsyncSession,
    apart_sm: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its `also` direct message cut the same file, so the run says it once, even when two
    service processes settle the post and the direct message at the same moment."""
    nodes = _digest("home")
    nodes["f"]["deliver"] |= {"also": ["owner"]}
    world = await make_world(db_session, nodes, "t", platform="slack", home="C0HOME")
    run = await world.run(inputs={"n": 3})
    assert len(await _rows(world)) == 2, "the post and its direct message"
    claim = workflow_deliveries.claim_deliveries
    monkeypatch.setattr(workflow_deliveries, "claim_deliveries", partial(claim, limit=1))
    both_posted = asyncio.Barrier(2)

    async def workflow(row: DeliveryRow) -> DeliveryOutcome:
        await both_posted.wait()  # neither settles before the other has posted
        return DeliveryOutcome(status="delivered", warnings=("`big.zip` was left out.",))

    async def routine(row: RoutineRow) -> DeliveryOutcome:
        raise AssertionError("no routine is due")

    poster = JobPoster(routine, workflow)
    polled = await asyncio.gather(
        *(poll_once(apart_sm, platform="slack", post=poster, now=NOW) for _ in range(2))
    )
    assert polled == [1, 1], "each process settles one row"
    async with world.sm() as s:
        [warned] = await list_events(s, run.id, types=["step.warning"])
    assert warned.data == {"warning": "post_cut", "message": "`big.zip` was left out."}
    assert "delivery.sent" in await world.verified(run.id)


def test_a_post_file_over_daimons_own_ceiling_is_cut_with_the_same_warning() -> None:
    def ref(name: str, size: int) -> dict[str, object]:
        return {"file_id": name, "filename": name, "mime_type": "text/plain", "size_bytes": size}

    big = ref("big.zip", MAX_BYTES_CEILING + 1)
    post = cast(
        "Any",
        SimpleNamespace(row=SimpleNamespace(id="d", payload={"files": [big, ref("a.txt", 5)]})),
    )

    files = delivery.prepare_files(post, per_file=MAX_BYTES_CEILING, per_message=MAX_BYTES_CEILING)

    assert [f.filename for f in files.attach] == ["a.txt"]
    assert files.cut == (
        "`big.zip` (200 MB) was too large to attach, so the post went without it.",
    )
