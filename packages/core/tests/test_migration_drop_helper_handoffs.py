"""Migration 0273 deletes the hand-offs routing ignored: a helper's, in its agent's thread."""

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.testing.factories import make_tenant, make_thread_session
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession


async def _run(db: AsyncSession, step: str, slug: str) -> None:
    migration = load_migration(slug)
    conn = await db.connection()

    def run(sync_conn: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync_conn)):
            getattr(migration, step)()

    await conn.run_sync(run)


@pytest.mark.fresh_schema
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
    # The fixture schema no longer has the table; the later drop's downgrade brings it back.
    await _run(db_session, "downgrade", "drop_agent_helpers")
    await db_session.execute(
        text(
            "INSERT INTO agent_helpers (tenant_id, agent_id, helper_agent_id, created_at) "
            "VALUES (:t, 'ag', 'ag_h', now() - interval '1 minute')"
        ),
        {"t": t},
    )
    await _run(db_session, "upgrade", "drop_helper_handoffs")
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
