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
    prefixed = f"{str(t)[:8]}-main"
    # thread, channel, the agent its sessions ran (name), handed to. Channel c1's agent is
    # "main"; c2 has no agent of its own and the workspace none either.
    threads = (
        ("helper", "c1", "ag", "main", "ag_h"),
        ("native", "c1", "ag", prefixed, "ag_h"),
        ("plain", "c1", "ag", "main", "ag_c"),
        ("earlier", "c1", "ag", "main", "ag_h"),
        ("gone", "c1", "ag", "main", "ag_h"),
        ("other", "c1", "ag_x", "main", "ag_h"),
        ("someone", "c1", "ag", "someone-else", "ag_h"),
        ("nowhere", "c2", "ag", "main", "ag_h"),
    )
    for thread, channel, agent, name, to in threads:
        await make_thread_session(db_session, tenant=tenant, thread_id=thread, ma_agent_id=agent)
        await db_session.execute(
            text(
                "UPDATE thread_sessions SET effective_config = jsonb_build_object("
                "'agent_name', CAST(:n AS text)) WHERE tenant_id = :t AND thread_id = :th"
            ),
            {"n": name, "t": t, "th": thread},
        )
        await create_binding(
            db_session,
            tenant_id=t,
            platform="discord",
            parent_channel_id=channel,
            thread_id=thread,
            responder_ma_agent_id=to,
            responder_name=to,
            kind="handoff",
        )
    await db_session.execute(
        text(
            "INSERT INTO channel_config (tenant_id, channel_id, agent_name, mode) "
            "VALUES (:t, 'c1', 'main', 'agent')"
        ),
        {"t": t},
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
    assert sorted(left) == ["earlier", "gone", "nowhere", "other", "plain", "someone"], (
        "a copy nobody listed, a hand-off made before the listing, a deleted conversation, "
        "another agent's thread, a thread whose sessions ran another agent than the place's, "
        "and a place with no agent of its own keep their rows"
    )
