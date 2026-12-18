"""A new conversation that cannot attach every channel skill tells its agent which it left out."""

from __future__ import annotations

import dataclasses
import datetime as dt

from anthropic.types.beta import BetaManagedAgentsCustomSkill
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.stores.agent_notices import take_agent_notices
from daimon.core.turn.agent_notices import missing_skills_notice
from daimon.core.turn.prepare import create_fresh_session
from daimon.testing.ma_models import ma_agent, ma_environment
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_create_ma_session_cleanup import _Upstream  # pyright: ignore[reportPrivateUsage]
from .test_run_prepared_turn import _admission  # pyright: ignore[reportPrivateUsage]

from daimon.testing.factories import make_account, make_tenant  # isort: skip

_SINCE = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)


async def _notices(
    db_session_factory: async_sessionmaker[AsyncSession], count: int
) -> tuple[list[str], list[dict[str, object]]]:
    """The notices the agent hears after a new conversation is built with `count` channel
    skills, and the skills the provider was sent."""
    async with db_session_factory() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await db.commit()
    upstream = _Upstream()
    agent = ma_agent(id="ag_1", tenant_id=tenant.id)
    admission = dataclasses.replace(
        _admission(
            account_id=account.id,
            agent=agent,
            env=ma_environment(id="env_1", tenant_id=tenant.id),
        ),
        channel_skills=tuple(
            BetaManagedAgentsCustomSkill(type="custom", skill_id=f"skill_{i}", version="1")
            for i in range(count)
        ),
    )
    await create_fresh_session(
        upstream.deps(db_session_factory),
        admission,
        tenant_id=tenant.id,
        platform="slack",
        thread_id="C1:1",
        session_account_id=account.id,
    )
    async with db_session_factory.begin() as db:
        heard = await take_agent_notices(
            db,
            tenant_id=tenant.id,
            platform="slack",
            thread_id="C1:1",
            agent_id=agent.id,
            since=_SINCE,
        )
    return heard, upstream.session_bodies


async def test_skills_past_the_attached_limit_are_told_to_the_agent_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    heard, _ = await _notices(db_session_factory, AGENT_SKILL_CAP + 3)

    (notice,) = heard
    assert notice.startswith("These skills could not be added to this conversation")
    assert f"only {AGENT_SKILL_CAP} skills attached" in notice, "it says why"
    for left_out in range(AGENT_SKILL_CAP, AGENT_SKILL_CAP + 3):
        assert f"skill_{left_out}" in notice, "each skill left out is named"
    assert f"skill_{AGENT_SKILL_CAP - 1}" not in notice, "an attached skill is not"


async def test_a_conversation_that_drops_nothing_sends_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    heard, _ = await _notices(db_session_factory, AGENT_SKILL_CAP)

    assert heard == [], "with every skill attached there is nothing to tell"


def test_the_existing_missing_skills_notice_is_unchanged() -> None:
    assert missing_skills_notice(["a", "b"]) == (
        "These skills could not be added to this conversation, so they are missing: "
        "`a`, `b`. An admin can check them."
    )
