"""Drafting bills the person who asked: the usage row carries their key."""

from __future__ import annotations

from decimal import Decimal

import pytest
from daimon.core.auxiliary_calls import AuxiliaryCompletion
from daimon.core.evals import draft
from daimon.core.stores import usage_events
from daimon.testing.factories import make_tenant
from mux.contracts.completions import CompletionUsage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_auxiliary_completer_when_a_person_drafts_then_their_key_pays(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, platform="web", workspace_id="team-a")
    await db_session.commit()

    async def reply(*args: object, **kwargs: object) -> AuxiliaryCompletion:
        usage = CompletionUsage(input_tokens=100, output_tokens=8, cache_read_input_tokens=0)
        return AuxiliaryCompletion("{}", usage, False, "anthropic", "claude-haiku-4-5")

    async def open_gate(*args: object, **kwargs: object) -> None:
        return None

    monkeypatch.setattr(draft, "auxiliary_complete", reply)
    monkeypatch.setattr(draft, "spend_gate_in_new_session", open_gate)
    complete = draft.auxiliary_completer(
        object(),  # type: ignore[arg-type]
        db_session_factory,
        tenant_id=tenant.id,
        platform="web",
        user_id="alex",
        model=None,
        markup=Decimal(1),
    )
    await complete("system", "prompt", 100)
    rows = await usage_events.list_for_tenant(db_session, tenant_id=tenant.id)
    assert [r.platform_user_id for r in rows] == ["alex"], "the draft is one row under the asker"
