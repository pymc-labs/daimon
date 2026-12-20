"""Every view of spend marks an amount that holds an estimate, and no other."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from daimon.core import agent_view
from daimon.core.agent_view import AgentViewDeps
from daimon.core.billing_panel import (
    caller_line,
    fmt_usd,
    load_billing_snapshot,
    lookup_line,
    member_spend,
    spender_line,
)
from daimon.core.channel_directory import fold_web_spend
from daimon.core.channel_reads import channel_spend
from daimon.core.stores import spend_allowances, turn_outcomes, usage_events
from daimon.core.stores.domain import TenantRow
from daimon.core.turn.termination import TerminationReason
from daimon.testing.factories import make_account, make_tenant, make_usage_event
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SINCE = datetime(2000, 1, 1, tzinfo=UTC)
MARKUP = Decimal("2")


async def _two_users(db_session: AsyncSession) -> TenantRow:
    """Ann on agent ag_a in channel c1, with one estimated request; Bob on ag_b in c2, none."""
    tenant = await make_tenant(db_session)
    for user, agent, channel, n in (("ann", "ag_a", "c1", 1), ("bob", "ag_b", "c2", 2)):
        await make_usage_event(
            db_session, tenant=tenant, platform_user_id=user, agent_id=agent,
            channel_id=channel, managed_session_id=f"s{n}", event_id=f"e{n}",
        )  # fmt: skip
    await db_session.execute(text("update usage_events set estimated = true where event_id = 'e1'"))
    await db_session.commit()
    return tenant


async def test_the_agent_list_marks_the_agent_whose_spend_holds_an_estimate(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _two_users(db_session)
    router = MARouter()
    agents = [ma_agent(id=i, name=i, tenant_id=tenant.id) for i in ("ag_a", "ag_b")]
    for agent in agents:
        router.add_agent(agent)
    deps = AgentViewDeps(
        client=build_fake_anthropic(router.dispatch),
        session_factory=db_session_factory,
        markup=MARKUP,
    )

    facts = await agent_view.load_agent_facts(
        deps, tenant_id=tenant.id, agents=agents, spend_since=SINCE
    )

    assert {f.agent.id: f.spend_estimated for f in facts} == {"ag_a": True, "ag_b": False}


async def test_channel_spend_and_the_directory_mark_the_channel_that_holds_an_estimate(
    db_session: AsyncSession,
) -> None:
    tenant = await _two_users(db_session)

    def spend(channel: str):
        return channel_spend(
            db_session, tenant_id=tenant.id, channel_id=channel, since=SINCE, markup=MARKUP
        )

    marked, exact = await spend("c1"), await spend("c2")
    assert (marked.estimated_agents, marked.estimated_people) == ({"ag_a"}, {"ann"})
    assert len(marked.estimated_days) == 1, "the day of the estimated request"
    assert not (exact.estimated_days or exact.estimated_agents or exact.estimated_people)

    totals = await usage_events.channel_cost_totals(
        db_session, tenant_id=tenant.id, month_start=SINCE, days_start=SINCE
    )
    rows = fold_web_spend(totals, MARKUP)
    assert (rows["c1"].month_estimated, rows["c1"].recent_estimated) == (True, True)
    assert (rows["c2"].month_estimated, rows["c2"].recent_estimated) == (False, False)
    old = datetime.now(UTC) + timedelta(days=1)
    later = await usage_events.channel_cost_totals(
        db_session, tenant_id=tenant.id, month_start=old, days_start=SINCE
    )
    assert (later["c1"].month_estimated, later["c1"].days_estimated) == (False, True), (
        "the month's amount holds no estimate when the estimated request is before it"
    )


async def test_the_chat_billing_panel_marks_a_spend_that_holds_an_estimate(
    db_session: AsyncSession,
) -> None:
    tenant = await _two_users(db_session)
    now = datetime.now(UTC)

    def load(user: str, *, admin: bool):
        return load_billing_snapshot(
            db_session, tenant_id=tenant.id, platform_user_id=user, is_admin=admin,
            since=SINCE, now=now,
        )  # fmt: skip

    admin = await load("bob", admin=True)
    assert {r.platform_user_id: r.estimated for r in admin.member_rows} == {
        "ann": True,
        "bob": False,
    }
    assert admin.guild_estimated, "the workspace total holds Ann's estimate"
    assert not (await load("bob", admin=False)).caller_estimated
    assert (await load("ann", admin=False)).caller_estimated
    assert (
        await member_spend(db_session, tenant_id=tenant.id, platform_user_id="ann", since=SINCE)
    )[1]
    assert fmt_usd(1.5, estimated=True) == "$1.50 (estimate)"
    assert fmt_usd(1.5) == "$1.50"
    assert caller_line(1.5, None, 1, estimated=True) == "$1.50 (estimate) used this month"
    assert lookup_line(1.5, 1, estimated=True) == "$1.50 (estimate) this month"
    assert spender_line(1, "Ann", cost=1.5, is_caller=False, estimated=True).endswith(
        "$1.50 (estimate)"
    )


async def test_an_allowance_marks_the_use_that_holds_an_estimate(db_session: AsyncSession) -> None:
    tenant = await _two_users(db_session)

    async def estimated(user: str) -> bool:
        return await spend_allowances.used_estimated_since(
            db_session, tenant_id=tenant.id, platform_user_ids=[user], agent_id=None, since=SINCE
        )

    assert await estimated("ann") and not await estimated("bob")


async def test_the_ops_cost_per_answer_marks_an_estimate(db_session: AsyncSession) -> None:
    tenant = await _two_users(db_session)
    account = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    for n in (1, 2):
        await turn_outcomes.record(
            db_session,
            turn_outcomes.OutcomeRecord(
                id=uuid.uuid4(), tenant_id=tenant.id, account_id=account.id, platform="discord",
                channel_id=f"c{n}", thread_id=None, agent_id=f"ag_{n}", session_id=f"s{n}",
                origin="chat", reason=TerminationReason.COMPLETED, started_at=now - timedelta(minutes=5), ended_at=now,
                duration_ms=1, recovered=False, error_class=None, release="test",
                usage_refs=[{"session_id": f"s{n}", "event_id": f"e{n}"}], model_calls=1,
                cost_usd=Decimal(1),
            ),
        )  # fmt: skip
    since, until = now - timedelta(hours=1), now

    def stats():
        return turn_outcomes.answer_stats(db_session, tenant_id=tenant.id, since=since, until=until)

    assert (await stats()).estimated
    await db_session.execute(text("update usage_events set estimated = false"))
    assert not (await stats()).estimated
