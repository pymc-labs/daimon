"""What a Teams turn settles at its end when one of its two store writes fails, and what the
next start then does with what is left."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from functools import partial
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from daimon.adapters.teams import app as teams_app
from daimon.adapters.teams.boot_sweep import retire_orphaned_turns
from daimon.adapters.teams.lifecycle import TeamsSender
from daimon.core.stores.agent_posts import record_post
from daimon.core.stores.thread_sessions import get_thread_session_by_id, mark_turn_active
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    get_turn_card_intent,
    record_turn_card_message,
)
from daimon.core.turn.bookkeeping import TurnMarker
from daimon.core.turn.running import RunningTurns
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.db_faults import MARK_TURN, connection_refused, database_refuses
from daimon.testing.factories import make_tenant, make_thread_session
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_RETIRE = "UPDATE turn_card_intents"


@pytest.mark.parametrize(
    ("fault", "failing", "left"),
    [
        (partial(database_refuses, _RETIRE), _RETIRE, ("posted", None)),
        (partial(database_refuses, MARK_TURN), MARK_TURN, ("retired", "card-1")),
        (connection_refused, "connection", ("posted", None)),
    ],
    ids=["retire", "release", "retire-connection"],
)
async def test_teams_settlement_rolls_back_and_logs_the_write_that_fails(
    monkeypatch: pytest.MonkeyPatch,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fault: Callable[[], AbstractContextManager[list[str]]],
    failing: str,
    left: tuple[str, str | None],
) -> None:
    """The other write still lands, so a card that cannot be retired does not hold the thread,
    and the next start clears what is left without editing the answered card."""
    tenant = await make_tenant(db_session, platform="teams")
    record = await make_thread_session(db_session, tenant=tenant, platform="teams")
    await mark_turn_active(
        db_session,
        id=record.id,
        active_turn_message_id="card-1",
        active_turn_channel_id="channel",
        now=datetime.now(UTC),
    )
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="teams",
        thread_id=record.thread_id,
        turn_token=uuid4(),
        channel_id="channel",
    )
    await record_turn_card_message(db_session, id=intent.id, message_id="card-1")
    await record_post(
        db_session,
        tenant_id=tenant.id,
        platform="teams",
        channel_id="channel",
        message_id="card-1",
        agent_id=uuid4(),
        source="turn",
        turn_card_intent_id=intent.id,
        role="answer",
    )
    await db_session.commit()
    log_exception = MagicMock()
    monkeypatch.setattr(teams_app, "log", SimpleNamespace(exception=log_exception))
    runtime = SimpleNamespace(
        sessionmaker=db_session_factory, turn_deps=SimpleNamespace(running_turns=RunningTurns())
    )
    owner = cast(teams_app.TeamsApp, SimpleNamespace(runtime=runtime))

    with fault() as refused:
        await teams_app.TeamsApp._settle(  # pyright: ignore[reportPrivateUsage]
            owner, intent.id, "card-1", True, True, TurnMarker("card-1", {record.id})
        )

    assert refused == [failing]
    log_exception.assert_called_once_with("teams.turn.settle_failed", intent_id=str(intent.id))

    async def state() -> tuple[str, str | None]:
        async with db_session_factory() as session:
            card = await get_turn_card_intent(session, id=intent.id)
            after = await get_thread_session_by_id(session, id=record.id)
        assert card is not None and after is not None
        return card.status, after.active_turn_message_id

    assert await state() == left

    sender = AsyncMock(spec=TeamsSender)
    await retire_orphaned_turns(
        anthropic=build_fake_anthropic(build_turn_router(str(tenant.id)).dispatch),
        sessionmaker=db_session_factory,
        sender=sender,
        now=datetime.now(UTC),
    )
    sender.send.assert_not_awaited()
    assert await state() == ("retired", None)
