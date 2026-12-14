"""The history store's notes of what a room's answer left out for its asker.

A note says where and for whom, never what: one held-back read gives one offer, a note
older than an hour gives none, a chat app with no offer keeps none, and erasure removes the
person's notes. The store is the copied chat corpus's, as the chat search's tests use it.
"""

from __future__ import annotations

import uuid

import pytest
from daimon.core.private_answer import HistoryNotes, Withheld
from daimon.core.stores import history
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from . import test_history_search as chat
from .stores.test_discord_raw_facts import GENERAL
from .test_history_search import ANA, BEN, MIGRATIONS, Copy
from .test_history_store import _one, _run

copy = chat.copy  # the copied chat corpus, as the chat search's tests use it


async def _notes(copy: Copy) -> list[tuple[str, str]]:
    async with copy.engine.begin() as conn:
        await conn.execute(
            text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(copy.tenant)}
        )
        rows = await conn.execute(text(f"SELECT room, asker FROM {copy.schema}.withheld"))
        return sorted((row.room, row.asker) for row in rows)


async def test_a_note_gives_one_offer_within_the_hour_and_erasure_removes_it(
    copy: Copy,
) -> None:
    notes = HistoryNotes(copy.schema)
    ana, ben = (Withheld(copy.tenant, "discord", GENERAL, who) for who in (ANA, BEN))
    async with copy.sessions.begin() as session:
        await notes.record(session, ana)
        await notes.record(session, ana)
        await notes.record(session, Withheld(copy.tenant, "slack", GENERAL, ANA))
    assert await _notes(copy) == [(f"discord:{GENERAL}", f"discord::{ANA}")], "where and whom"
    async with copy.sessions() as session:
        assert await notes.withheld(session, ana)
        assert not await notes.withheld(session, ana), "taken once"
        assert not await notes.withheld(session, ben), "another asker's"

    async with copy.sessions.begin() as session:
        await notes.record(session, ana)
        await notes.record(session, ben)
    async with copy.engine.begin() as conn:
        await conn.execute(
            text("SELECT set_config('daimon.tenant_id', :t, true)"), {"t": str(copy.tenant)}
        )
        await conn.execute(
            text(
                f"UPDATE {copy.schema}.withheld SET noted_at = now() - interval '2 hours'"
                " WHERE asker = :a"
            ),
            {"a": f"discord::{BEN}"},
        )
    async with copy.sessions() as session:
        assert not await notes.withheld(session, ben), "older than an hour"

    async with copy.sessions.begin() as session:
        await history.erase_person(
            session,
            account_id=uuid.uuid4(),
            chat_users=[(copy.tenant, "discord", ANA)],
            external=(),
            schema=copy.schema,
        )
    assert await _notes(copy) == [], "erased with the person"


async def test_the_notes_migration_undoes_and_redoes_cleanly(db_session: AsyncSession) -> None:
    if await _one(db_session, "SELECT to_regproc('history.take_withheld') IS NULL"):
        pytest.skip("the test database is not at this migration")
    connection = await db_session.connection()
    callers = await _one(db_session, "SELECT count(*) FROM history.callers")
    await connection.run_sync(_run(MIGRATIONS[9].downgrade))
    assert await _one(db_session, "SELECT to_regclass('history.withheld')") is None
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers - 2
    await connection.run_sync(_run(MIGRATIONS[9].upgrade))
    assert await _one(db_session, "SELECT count(*) FROM history.callers") == callers
