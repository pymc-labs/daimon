"""A turn releases its own marker, wherever it is, and never another turn's.

The marker on a session record names the message of the turn that runs there. Two turns can
meet on one record: a Discord form does not queue behind a mention, and a recovery can
adopt the replacement another turn made. Real entry points, real rows.
"""

from __future__ import annotations

import re
import uuid
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from daimon.core.session_snapshot import SessionSnapshot, desired_snapshot
from daimon.core.stores import tenant_ledger
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.thread_sessions import (
    create_thread_session,
    list_orphaned_turns,
    mark_dead,
    mark_turn_active,
)
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.bookkeeping import TurnMarker, release_turn_marker
from daimon.core.turn.running import RunningTurns
from daimon.testing.db_faults import MARK_TURN, commit_reply_lost, database_refuses
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_router import act_before_answer
from mux.testing.drivers.anthropic.ma import MARouter, not_found_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import AGENT_ID, AGENT_TEXT, ENV_ID, MODEL_ID, build_turn_router
from .drivers.discord_driver import DiscordDriver
from .drivers.protocol import thread_ids
from .drivers.slack_driver import SlackDriver
from .drivers.teams_driver import TeamsDriver

pytestmark = pytest.mark.usefixtures("plain_cards")

#: What each driver's `create_session` stand-in returns.
_REPLACEMENT = "sess_parity_test"
_FIRST = "sess_first"
_OTHER_TURN = "the-other-turns-card"

#: Each also as a process that records how its messages end.
_DISCORD_RECORDED = "discord, messages recorded"
_SLACK_RECORDED = "slack, messages recorded"
_TEAMS_RECORDED = "teams, messages recorded"

_platforms = pytest.mark.parametrize(
    "platform",
    ["discord", _DISCORD_RECORDED, "slack", _SLACK_RECORDED, "teams", _TEAMS_RECORDED],
)


@dataclass
class _Room:
    """One conversation with a live session, on one platform."""

    platform: str
    factory: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    record_id: uuid.UUID
    workspace_id: str
    user_id: str
    parent_id: str
    thread_id: str
    router: MARouter
    records_messages: bool = False

    async def marked(self) -> list[tuple[str, str | None]]:
        async with self.factory() as session:
            rows = await list_orphaned_turns(session, platform=self.platform)
        return [(row.ma_session_id, row.active_turn_message_id) for row in rows]

    async def other_turn_marks(self, record_id: uuid.UUID) -> None:
        async with self.factory.begin() as session:
            await mark_turn_active(
                session, id=record_id, active_turn_message_id=_OTHER_TURN, now=datetime.now(UTC)
            )

    async def other_turn_replaces(self) -> uuid.UUID:
        """Another turn recovers the dead session first, and runs on its replacement."""
        snapshot = desired_snapshot(
            ma_agent(id=AGENT_ID, model=MODEL_ID),
            hidden_mcp_server_names=frozenset(),
            environment_id=ENV_ID,
            env_sha256=None,
            repo_url=None,
            repo_branch=None,
            memory_store_id=None,
            vault_id=None,
            chat_session_id=None,
            tool_safety=OPEN_TOOL_SAFETY,
        )
        async with self.factory.begin() as session:
            await mark_dead(session, id=self.record_id)
            replacement = await self.record(session, _REPLACEMENT, snapshot)
        await self.other_turn_marks(replacement)
        return replacement

    async def record(
        self, session: AsyncSession, ma_session_id: str, snapshot: SessionSnapshot | None = None
    ) -> uuid.UUID:
        row = await create_thread_session(
            session,
            tenant_id=self.tenant_id,
            platform=self.platform,
            thread_id=self.thread_id,
            account_id=self.account_id,
            ma_session_id=ma_session_id,
            ma_agent_id=AGENT_ID,
            budget_channel_id=self.parent_id,
            watermark_message_id="100",
            effective_config=snapshot,
        )
        return row.id

    async def mention(self) -> list[str]:
        """What the person reads after one message in the conversation."""
        common = {
            "sessionmaker": self.factory,
            "router": self.router,
            "tenant_id": self.tenant_id,
            "workspace_id": self.workspace_id,
            "user_id": self.user_id,
            "text": "hello",
        }
        if self.platform == "slack":
            return await SlackDriver().dispatch_turn(
                **common,
                channel_id=self.parent_id,
                thread_ts=self.thread_id,
                records=self.records_messages,
            )
        driver = (
            DiscordDriver(message_mode="writer" if self.records_messages else "reader")
            if self.platform == "discord"
            else TeamsDriver(writes_messages=self.records_messages)
        )
        return await driver.dispatch_turn(**common, channel_id=self.thread_id)


def _stream(session_id: str) -> str:
    return f"/v1/sessions/{session_id}/events/stream"


async def _room(
    platform: str, db_session: AsyncSession, factory: async_sessionmaker[AsyncSession]
) -> _Room:
    records_messages = platform in (_DISCORD_RECORDED, _SLACK_RECORDED, _TEAMS_RECORDED)
    platform = platform.partition(",")[0]
    if platform == "slack":
        workspace, user, parent, thread = "T_MARKER", "U_MARKER", "C_MARKER", "9000006000.000001"
    else:
        workspace, user, parent, thread = thread_ids(
            platform, workspace=900003001, user=555000333, thread=300000
        )
    tenant = await make_tenant(db_session, platform=platform, workspace_id=workspace)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform=platform, external_id=user
    )
    room = _Room(
        platform,
        factory,
        tenant.id,
        principal.account_id,
        uuid.uuid4(),
        workspace,
        user,
        parent,
        thread,
        build_turn_router(str(tenant.id)),
        records_messages,
    )
    room.router.add_session(
        ma_session(id=_FIRST, agent_id=AGENT_ID, model=MODEL_ID, environment_id=ENV_ID)
    )
    room.record_id = await room.record(db_session, _FIRST)
    await db_session.commit()
    return room


def _first_session_is_gone(room: _Room) -> None:
    gone = re.compile(rf"/v1/sessions/{_FIRST}(/events/stream)?")
    room.router.routes.insert(0, ("GET", gone, lambda _r, _m: not_found_response("session gone")))


@_platforms
async def test_an_answered_turn_leaves_the_marker_another_turn_wrote_meanwhile(
    platform: str, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    room = await _room(platform, db_session, db_session_factory)
    before: list[tuple[str, str | None]] = []

    async def form_submitted() -> None:
        before.extend(await room.marked())
        await room.other_turn_marks(room.record_id)

    act_before_answer(room.router, _stream(_FIRST), form_submitted)
    posted = await room.mention()

    assert AGENT_TEXT in posted
    assert [session_id for session_id, _ in before] == [_FIRST], "the turn had marked its record"
    assert await room.marked() == [(_FIRST, _OTHER_TURN)]


@_platforms
async def test_a_turn_that_adopts_another_turns_replacement_leaves_its_marker(
    platform: str, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    room = await _room(platform, db_session, db_session_factory)
    _first_session_is_gone(room)

    act_before_answer(room.router, _stream(_FIRST), room.other_turn_replaces)
    posted = await room.mention()

    assert AGENT_TEXT in posted, "the turn answered on the other turn's replacement"
    assert (_REPLACEMENT, _OTHER_TURN) in await room.marked()


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="one marker slot per record",
)
async def test_a_recovered_turn_stays_marked_when_the_turn_whose_replacement_it_adopted_ends(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    room = await _room("discord", db_session, db_session_factory)
    _first_session_is_gone(room)
    other = TurnMarker(_OTHER_TURN)
    before: list[tuple[str, str | None]] = []
    after: list[tuple[str, str | None]] = []

    async def other_turn_recovers_first() -> None:
        other.records.add(await room.other_turn_replaces())

    async def other_turn_ends() -> None:
        before.extend(await room.marked())
        await release_turn_marker(room.factory, RunningTurns(), other, turn_finished=False)
        after.extend(await room.marked())

    act_before_answer(room.router, _stream(_FIRST), other_turn_recovers_first)
    act_before_answer(room.router, _stream(_REPLACEMENT), other_turn_ends)
    posted = await room.mention()

    if AGENT_TEXT not in posted or (_REPLACEMENT, _OTHER_TURN) not in before:
        pytest.fail("the turn did not run on the other turn's marked replacement")
    assert _REPLACEMENT in [session_id for session_id, _ in after]


@_platforms
async def test_a_turn_whose_marker_was_never_written_leaves_another_turns(
    platform: str, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    room = await _room(platform, db_session, db_session_factory)
    refused: list[list[str]] = []

    with ExitStack() as faults, suppress(OperationalError):

        async def other_turn_starts() -> None:
            await room.other_turn_marks(room.record_id)
            refused.append(faults.enter_context(database_refuses(MARK_TURN)))

        act_before_answer(room.router, "/v1/agents", other_turn_starts)
        await room.mention()

    assert refused == [[MARK_TURN]]
    assert await room.marked() == [(_FIRST, _OTHER_TURN)]


@_platforms
async def test_a_marker_whose_commit_reply_was_lost_is_released(
    platform: str, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    room = await _room(platform, db_session, db_session_factory)

    with commit_reply_lost(MARK_TURN) as lost, suppress(OperationalError):
        await room.mention()

    assert lost == [MARK_TURN], "the marker was written, and the turn failed there"
    assert await room.marked() == []


@pytest.mark.parametrize("ending", ["answered", "origin-delete-failed"])
@_platforms
async def test_a_recovered_turn_marks_its_replacement_only_while_it_runs(
    platform: str,
    ending: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The turn answers on its replacement; its caller ends cleanly, or fails after that."""
    room = await _room(platform, db_session, db_session_factory)
    _first_session_is_gone(room)
    before: list[tuple[str, str | None]] = []

    async def note() -> None:
        before.extend(await room.marked())

    act_before_answer(room.router, _stream(_REPLACEMENT), note)
    if ending == "answered":
        assert AGENT_TEXT in await room.mention()
    else:
        fails = database_refuses("DELETE FROM turn_origins", after="INSERT INTO turn_origins")
        with fails as refused, suppress(OperationalError):
            await room.mention()
        assert refused == ["DELETE FROM turn_origins"]

    assert [session_id for session_id, _ in before] == [_REPLACEMENT]
    assert await room.marked() == []
