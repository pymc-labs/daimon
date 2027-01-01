"""The index the recovery of Slack messages reads: a build cut off, and the query that uses it."""

from __future__ import annotations

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core._models import Base
from daimon.core.stores.message_endings import scan
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.slack_event_dedup import SLACK_ROWS, slack_events_in_scope
from daimon.testing.factories import make_tenant
from daimon.testing.message_processes import new_owner_key, register_process
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession


@pytest.mark.fresh_schema
async def test_a_build_that_was_cut_off_is_built_again(db_session: AsyncSession) -> None:
    migration = load_migration("slack_open_messages_idx")

    def index(sync: Connection) -> tuple[str, bool] | None:
        with sync.begin():
            found = sync.execute(
                text(
                    "SELECT pg_get_indexdef(oid), indisvalid FROM pg_class"
                    " JOIN pg_index ON indexrelid = oid"
                    " WHERE relnamespace = current_schema()::regnamespace AND relname = :name"
                ),
                {"name": migration.INDEX},
            ).one_or_none()
        return None if found is None else (found[0], found[1])

    def cycle(sync: Connection) -> None:
        sync.commit()
        context = MigrationContext.configure(sync)
        with Operations.context(context):
            model = index(sync)
            assert model is not None and model[1]
            migration.downgrade()
            assert index(sync) is None
            with (
                context.autocommit_block(),
                pytest.raises(IntegrityError, match="could not create unique index"),
            ):
                sync.execute(
                    text(
                        f"CREATE UNIQUE INDEX CONCURRENTLY {migration.INDEX}"
                        " ON slack_event_dedup (team_id)"
                    )
                )
            broken = index(sync)
            assert broken is not None and not broken[1]
            migration.upgrade()
            assert index(sync) == model
            migration.upgrade()
            assert index(sync) == model
            with sync.begin():
                differences = compare_metadata(context, Base.metadata)
            assert not [d for d in differences if "slack_event_dedup" in str(d)], differences

    await db_session.execute(
        text(
            "INSERT INTO slack_event_dedup (team_id, channel, event_ts)"
            " VALUES ('T1', 'C1', '1.1'), ('T1', 'C1', '1.2')"
        )
    )
    await db_session.commit()
    connection = await db_session.connection()
    await connection.run_sync(cycle)


async def test_the_recovery_finds_the_open_messages_by_their_index(
    db_session: AsyncSession,
) -> None:
    """One waiting and one unshown message among 20,000 that owe nothing, in a workspace that
    still has the app."""
    await make_tenant(db_session, platform="slack", workspace_id="T1")
    await upsert_slack_bot_token(db_session, team_id="T1", encrypted_token=b"sealed")
    dead = await register_process(db_session, platform="slack", mode="writer", silent_for_s=None)
    await db_session.execute(
        text(
            "INSERT INTO slack_event_dedup"
            " (team_id, channel, event_ts, thread_ts, owner_key, handled, ending)"
            " SELECT 'T1', 'C1', n::text, n::text, CAST(:owner AS bigint), n <> 1,"
            " CASE n WHEN 1 THEN NULL WHEN 2 THEN 'failed' ELSE 'card' END"
            " FROM generate_series(1, 20000) AS n"
        ),
        {"owner": dead},
    )
    await db_session.execute(text("ANALYZE slack_event_dedup"))
    sent: list[tuple[str, tuple[object, ...]]] = []
    connection = await db_session.connection()

    def keep(_c: object, _k: object, sql: str, given: tuple[object, ...], *_: object) -> None:
        sent.append((sql, given))

    event.listen(connection.sync_connection, "before_cursor_execute", keep)
    try:
        found = await scan(
            db_session,
            SLACK_ROWS,
            me=new_owner_key(),
            scope=slack_events_in_scope(),
            window_s=600,
        )
    finally:
        event.remove(connection.sync_connection, "before_cursor_execute", keep)
    assert sorted(str(row.key[2]) for row in found) == ["1", "2"]
    (read,) = [one for one in sent if "FROM slack_event_dedup" in one[0]]
    plan = "\n".join((await connection.exec_driver_sql(f"EXPLAIN {read[0]}", read[1])).scalars())
    assert "ix_slack_event_dedup_open" in plan, plan
    assert "Seq Scan on slack_event_dedup" not in plan, plan
