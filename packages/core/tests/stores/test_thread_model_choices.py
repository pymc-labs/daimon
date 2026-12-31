"""One read answers which conversations of a page have picked a model."""

from __future__ import annotations

import uuid

from daimon.core._models import ThreadModelSetting
from daimon.core.stores.thread_models import get_thread_choice, get_thread_choices, set_thread_model
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ModelRef
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession


async def test_choices_for_a_page_match_one_by_one(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    t = tenant.id
    await set_thread_model(
        db_session,
        tenant_id=t,
        platform="web",
        thread_id="a",
        model="gpt-6-luna",
        provider="openai",
        agent_id=t,
    )
    await set_thread_model(
        db_session, tenant_id=t, platform="web", thread_id="b", model="claude-opus-5-5", agent_id=t
    )
    await set_thread_model(
        db_session, tenant_id=t, platform="web", thread_id="c", effort="low", agent_id=t
    )

    got = await get_thread_choices(
        db_session, tenant_id=t, platform="web", thread_ids=["a", "b", "c", "d"]
    )

    assert got == {
        "a": ModelRef(provider="openai", id="gpt-6-luna"),
        "b": ModelRef(provider="anthropic", id="claude-opus-5-5"),
    }, "an effort-only or unset chat has no pick"
    for thread_id, ref in got.items():
        assert (
            await get_thread_choice(db_session, tenant_id=t, platform="web", thread_id=thread_id)
            == ref
        )
    assert await get_thread_choices(db_session, tenant_id=t, platform="web", thread_ids=[]) == {}


async def test_effort_change_keeps_the_models_agent(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    await set_thread_model(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread",
        model="claude-opus-5-5",
        agent_id=agent_id,
    )
    await set_thread_model(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread",
        effort="high",
        agent_id=uuid.uuid4(),
    )
    stored = await db_session.scalar(
        select(ThreadModelSetting).where(ThreadModelSetting.tenant_id == tenant.id)
    )
    assert stored is not None and stored.agent_id == agent_id
