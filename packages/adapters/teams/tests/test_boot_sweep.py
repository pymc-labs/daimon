"""Boot sweep: cards a restart cut off are marked interrupted, never resumed."""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from daimon.adapters.teams.boot_sweep import retire_orphaned_turns
from daimon.adapters.teams.lifecycle import TeamsTurnLifecycle
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import get_thread_session_by_id, mark_turn_active
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    list_recoverable_turn_card_intents,
    record_turn_card_message,
    retire_turn_card_intent,
)
from daimon.core.turn.state import TextBlock, TurnState
from daimon.testing.factories import make_thread_session
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, send_events_response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import AAD_OBJECT_ID, CONVERSATION_ID, ENTRA_TENANT_ID, THREAD_ID, FakeSender

TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)


async def _intent(session: AsyncSession, *, thread_id: str, message_id: str | None) -> uuid.UUID:
    intent = await create_turn_card_intent(
        session,
        tenant_id=TENANT,
        platform="teams",
        thread_id=thread_id,
        turn_token=uuid.uuid4(),
        channel_id=thread_id,
    )
    if message_id is not None:
        await record_turn_card_message(session, id=intent.id, message_id=message_id)
    await session.commit()
    return intent.id


@pytest.mark.usefixtures("provisioned_tenant")
async def test_markers_and_intents_are_interrupted_cleared_and_retired(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    row = await make_thread_session(db_session, platform="teams", thread_id=CONVERSATION_ID)
    await mark_turn_active(
        db_session,
        id=row.id,
        active_turn_message_id="m-dm",
        active_turn_channel_id=CONVERSATION_ID,
        now=datetime.now(UTC),
    )
    await db_session.commit()
    await _intent(db_session, thread_id=CONVERSATION_ID, message_id="m-dm")
    await _intent(db_session, thread_id=THREAD_ID, message_id="m-channel")
    await _intent(db_session, thread_id=THREAD_ID, message_id=None)
    sender = FakeSender(fail_on={1})

    with patch(
        "daimon.core.turn.bookkeeping.interrupt_orphaned_session", new_callable=AsyncMock
    ) as interrupt:
        await retire_orphaned_turns(
            anthropic=AsyncMock(),
            sessionmaker=db_session_factory,
            sender=sender,
            now=datetime.now(UTC),
        )

    edits = [(conversation, activity.id) for conversation, activity, _ in sender.sent]
    assert edits == [(CONVERSATION_ID, "m-dm"), (THREAD_ID, "m-channel")], "one edit per card"
    assert all(
        "Daimon restarted before this request finished." in a.model_dump_json()
        for a in sender.activities
    )
    interrupt.assert_awaited_once()
    assert interrupt.await_args is not None
    assert interrupt.await_args.kwargs["session_id"] == row.ma_session_id

    async with db_session_factory() as session:
        cleared = await get_thread_session_by_id(session, id=row.id)
        open_intents = await list_recoverable_turn_card_intents(session, platform="teams")
    assert cleared is not None and cleared.active_turn_message_id is None, "marker cleared"
    assert open_intents == [], "every intent retires, failed edits and unposted cards too"


@pytest.mark.usefixtures("provisioned_tenant")
async def test_a_card_whose_post_lost_its_id_is_found_and_interrupted(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    lost = await _intent(db_session, thread_id=THREAD_ID, message_id=None)
    sender = FakeSender()
    looked_up: list[uuid.UUID] = []

    async def find_card(intent: TurnCardIntentRow) -> str | None:
        looked_up.append(intent.id)
        return "m-found"

    await retire_orphaned_turns(
        anthropic=AsyncMock(),
        sessionmaker=db_session_factory,
        sender=sender,
        now=datetime.now(UTC),
        find_card=find_card,
    )
    assert looked_up == [lost]
    assert [(c, a.id) for c, a, _ in sender.sent] == [(THREAD_ID, "m-found")]
    async with db_session_factory() as session:
        assert await list_recoverable_turn_card_intents(session, platform="teams") == []


@pytest.mark.usefixtures("provisioned_tenant")
async def test_failed_orphan_interrupt_detaches_busy_session_and_retires_card(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    row = await make_thread_session(db_session, platform="teams", thread_id=CONVERSATION_ID)
    await mark_turn_active(
        db_session,
        id=row.id,
        active_turn_message_id="m-orphan",
        active_turn_channel_id=CONVERSATION_ID,
        now=datetime.now(UTC),
    )
    await db_session.commit()
    sender = FakeSender()
    with patch(
        "daimon.core.turn.bookkeeping.interrupt_orphaned_session",
        new_callable=AsyncMock,
        return_value=False,
    ) as interrupt:
        await retire_orphaned_turns(
            anthropic=AsyncMock(),
            sessionmaker=db_session_factory,
            sender=sender,
            now=datetime.now(UTC),
        )
    interrupt.assert_awaited_once()
    async with db_session_factory() as session:
        recovered = await get_thread_session_by_id(session, id=row.id)
    assert recovered is not None and recovered.status == "dead"
    assert recovered.active_turn_message_id is None
    assert (
        "Daimon restarted before this request finished." in sender.activities[0].model_dump_json()
    )


@pytest.mark.usefixtures("provisioned_tenant")
@pytest.mark.parametrize("left", ["marker", "intent"])
@pytest.mark.parametrize("shows", ["live", "answer", "answer-below", "notice"])
async def test_only_a_card_that_still_shows_a_live_turn_is_edited(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    shows: str,
    left: str,
) -> None:
    """A turn whose card ended can leave its marker or its intent when that write fails."""
    tenant = await get_tenant(db_session, TENANT)
    row = await make_thread_session(
        db_session, tenant=tenant, platform="teams", thread_id=THREAD_ID
    )
    intent = await _intent(db_session, thread_id=THREAD_ID, message_id="m-1")
    turn = TeamsTurnLifecycle(
        sender=FakeSender(),
        conversation_id=THREAD_ID,
        service_url=None,
        cancel_key=intent.hex,
        tenant_id=TENANT,
        sessionmaker=db_session_factory,
        requester_user_id=AAD_OBJECT_ID,
        ma_agent_id="ag-1",
        turn_card_intent_id=intent,
        completion_ping=shows == "answer-below",
    )
    await turn.post_initial()
    assert turn.message_id == "m-1"
    if shows.startswith("answer"):
        answer = TurnState(content=[TextBlock(kind="text", text="The posterior mean is 3.")])
        await turn.on_terminal_success(answer)
    elif shows == "notice":
        await turn.close_with_notice("Something went wrong.")
    assert turn.card_closed is (shows != "live")
    if left == "marker":
        await mark_turn_active(
            db_session,
            id=row.id,
            active_turn_message_id="m-1",
            active_turn_channel_id=THREAD_ID,
            now=datetime.now(UTC),
        )
        await retire_turn_card_intent(db_session, id=intent, expected_message_id="m-1")
        await db_session.commit()

    next_process = FakeSender()
    interrupted: list[str] = []

    def take(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        events = json.loads(request.content)["events"]
        interrupted.extend(match["id"] for e in events if e["type"] == "user.interrupt")
        return send_events_response()

    router = MARouter()
    router.add("POST", r"/v1/sessions/(?P<id>[^/]+)/events", take)
    await retire_orphaned_turns(
        anthropic=build_fake_anthropic(router.dispatch),
        sessionmaker=db_session_factory,
        sender=next_process,
        now=datetime.now(UTC),
    )

    assert [a.id for a in next_process.activities] == (["m-1"] if shows == "live" else [])
    assert interrupted == ([row.ma_session_id] if left == "marker" else [])
    async with db_session_factory() as session:
        after = await get_thread_session_by_id(session, id=row.id)
        intents = await list_recoverable_turn_card_intents(session, platform="teams")
    assert after is not None and after.active_turn_message_id is None
    assert intents == []
