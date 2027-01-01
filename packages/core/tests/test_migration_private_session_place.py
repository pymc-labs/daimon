"""Migration 0322 says where the sessions of an open private chat run."""

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores.direct_messages import DirectMessageRow, start_conversation
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


async def _run(db: AsyncSession, step: str) -> None:
    migration = load_migration("private_session_place")
    conn = await db.connection()

    def run(sync_conn: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync_conn)):
            getattr(migration, step)()

    await conn.run_sync(run)


@pytest.mark.fresh_schema
async def test_only_the_sessions_of_an_open_private_chat_learn_where_they_run(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    maya, other = [await make_account(db_session, tenant=tenant) for _ in range(2)]
    for scope, channel in (("dm:open", "D9"), ("dm:told", "D8")):
        await start_conversation(
            db_session,
            conversation=DirectMessageRow(
                platform="discord", route_key=channel, external_user_id="maya",
                tenant_id=tenant.id, account_id=maya.id, workspace_id="g1", channel_id=channel,
                scope_id=scope, source_url="https://chat.example.com/source",
                source_channel_id="C1", context="", history=[], recent_message_ids=[],
                claimed_at=None,
            ),
        )  # fmt: skip
    rows = {
        "open, ended": (maya, "dm:open", None),
        "open": (maya, "dm:open", None),
        "told already": (maya, "dm:told", "D_TOLD"),
        "closed, ended": (maya, "dm:closed", None),
        "closed": (maya, "dm:closed", None),
        "another account": (other, "dm:open", None),
        "ordinary thread": (maya, "777", None),
    }
    made = {}
    for name, (account, thread, origin) in rows.items():
        row = await make_thread_session(
            db_session, tenant=tenant, account=account, platform="discord",
            thread_id=thread, channel_id="C1",
        )  # fmt: skip
        made[row.id] = name
        await db_session.execute(
            text(
                "UPDATE thread_sessions SET origin_channel_id = :origin, "
                "origin_platform = :platform, status = :status WHERE id = :id"
            ),
            {
                "origin": origin,
                "platform": "discord" if origin else None,
                "id": row.id,
                "status": "dead" if "ended" in name else "live",
            },
        )

    async def places() -> dict[str, tuple[str | None, ...]]:
        found = await db_session.execute(
            text(
                "SELECT id, origin_platform, origin_channel_id, origin_thread_id, public_thread, "
                "channel_id FROM thread_sessions"
            )
        )
        return {made[row.id]: tuple(row)[1:] for row in found}

    nowhere = (None, None, None, False, "C1")
    before = {
        "open": nowhere,
        "open, ended": nowhere,
        "told already": ("discord", "D_TOLD", None, False, "C1"),
        "closed": nowhere,
        "closed, ended": nowhere,
        "another account": nowhere,
        "ordinary thread": nowhere,
    }
    there = ("discord", "D9", "dm:open", False, "C1")
    after = {**before, "open": there, "open, ended": there}
    assert await places() == before
    for step in ("upgrade", "upgrade", "downgrade"):  # only the first changes anything
        await _run(db_session, step)
        assert await places() == after, step
