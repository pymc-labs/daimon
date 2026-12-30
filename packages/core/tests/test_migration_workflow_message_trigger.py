"""The `message` trigger kind comes and goes with its migration: a downgrade drops the triggers
of that kind, which the older check would refuse, and keeps the rest."""

from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.migrations import load_migration
from daimon.testing.workflows import make_world
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


def _run(step: str) -> Callable[[Connection], None]:
    migration = load_migration("workflow_message_trigger")

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


@pytest.mark.fresh_schema
async def test_a_downgrade_drops_the_message_triggers_and_an_upgrade_takes_them_again(
    db_session: AsyncSession,
) -> None:
    triggers = [
        {"id": "hook", "kind": "webhook"},
        {"id": "seen", "kind": "message", "channels": ["111"]},
    ]
    finish = {"f": {"kind": "finish"}}
    await make_world(db_session, finish, "f", spec_fields={"triggers": triggers})
    kinds = text("SELECT kind FROM workflow_triggers ORDER BY kind")
    connection = await db_session.connection()
    assert list(await db_session.scalars(kinds)) == ["message", "webhook"]
    await connection.run_sync(_run("downgrade"))
    assert list(await db_session.scalars(kinds)) == ["webhook"], "the rest stay"
    as_message = text("UPDATE workflow_triggers SET kind = 'message'")
    with pytest.raises(Exception, match="ck_workflow_triggers_kind"):
        async with db_session.begin_nested():
            await db_session.execute(as_message)
    await connection.run_sync(_run("upgrade"))
    await db_session.execute(as_message)
    assert list(await db_session.scalars(kinds)) == ["message"], "taken again"
