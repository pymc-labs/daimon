"""Migration 0273 deletes the hand-offs routing ignored: a helper's, in its agent's thread."""

import importlib.util
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.testing.factories import make_tenant, make_thread_session
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


async def _upgrade(db: AsyncSession) -> None:
    path = Path(__file__).parents[1] / "alembic/versions/0273_drop_helper_handoffs.py"
    spec = importlib.util.spec_from_file_location("migration_0273", path)
    assert spec and spec.loader
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    conn = await db.connection()

    def run(sync_conn: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync_conn)):
            migration.upgrade()

    await conn.run_sync(run)


async def test_upgrade_deletes_only_a_helpers_hand_off_in_its_agents_thread(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    t = tenant.id
    # Threads where the agent answered, each handed to an agent; one where another answered.
    for thread in ("helper", "plain", "earlier", "gone"):
        await make_thread_session(db_session, tenant=tenant, thread_id=thread, ma_agent_id="ag")
    await make_thread_session(db_session, tenant=tenant, thread_id="other", ma_agent_id="ag_x")
    for thread, to in (
        ("helper", "ag_h"),
        ("plain", "ag_c"),
        ("earlier", "ag_h"),
        ("gone", "ag_h"),
        ("other", "ag_h"),
    ):
        await create_binding(
            db_session,
            tenant_id=t,
            platform="discord",
            parent_channel_id="c1",
            thread_id=thread,
            responder_ma_agent_id=to,
            responder_name=to,
            kind="handoff",
        )
    await db_session.execute(
        text(
            "UPDATE thread_agent_bindings SET updated_at = now() - interval '1 hour' "
            "WHERE thread_id = 'earlier'"
        )
    )
    await db_session.execute(
        text("UPDATE thread_agent_bindings SET deleted = true WHERE thread_id = 'gone'")
    )
    await db_session.execute(
        text(
            "INSERT INTO agent_helpers (tenant_id, agent_id, helper_agent_id, created_at) "
            "VALUES (:t, 'ag', 'ag_h', now() - interval '1 minute')"
        ),
        {"t": t},
    )
    await _upgrade(db_session)
    left = (
        await db_session.scalars(
            text("SELECT thread_id FROM thread_agent_bindings WHERE tenant_id = :t"), {"t": t}
        )
    ).all()
    assert sorted(left) == ["earlier", "gone", "other", "plain"], (
        "a copy nobody listed, a hand-off made before the listing, a deleted conversation "
        "and another agent's thread keep their rows"
    )
