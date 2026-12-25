"""An update or delete returns the column it asked for, also after its first run failed."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import (
    FileUpload,
    NeutralAgentRevision,
    NeutralSkillVersion,
    WebAudit,
)
from daimon.core.stores import file_uploads, neutral_catalog, retention, routines
from daimon.testing.factories import make_tenant
from sqlalchemy import Connection, event, select
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 5, 8, 12, 0, tzinfo=UTC)
OLD = NOW - timedelta(days=900)


class _FirstRunFailed(Exception):
    pass


@pytest.mark.parametrize("call", ["routine", "retention", "upload", "agent_copy"])
async def test_the_asked_column_comes_back_when_the_first_run_failed(
    db_session: AsyncSession, call: str
) -> None:
    """A failed first run leaves the statement cached before it has read a row. Two first runs
    at once do the same: the second can finish first."""
    tenant = await make_tenant(db_session)
    cursor = retention.Position()
    agent, owner = uuid.uuid4(), uuid.uuid4()
    fired = None
    if call == "routine":
        saved = await routines.create_routine(
            db_session,
            tenant_id=tenant.id,
            created_by_user_id="1",
            agent_id="agent",
            agent_name="daimon",
            cron_expr="* * * * *",
            timezone_="UTC",
            trigger_message="go",
            next_fire_at=NOW,
        )
        [fired] = await routines.claim_due_fireable(db_session, now=NOW)
        await routines.mark_due(
            db_session, saved.id, tenant_id=tenant.id, now=NOW + timedelta(seconds=10)
        )
    elif call == "retention":
        db_session.add(WebAudit(tenant_id=tenant.id, at=OLD, action="a", target="t"))
    elif call == "upload":
        db_session.add(
            FileUpload(
                id="f_old",
                tenant_id=tenant.id,
                title="tool",
                display_filename="a.txt",
                content_type="text/plain",
                created_at=OLD,
            )
        )
    else:
        key = {
            "tenant_id": tenant.id,
            "account_id": owner,
            "provider": "openai",
            "account_scope_id": "scope",
            "principal_id": "1",
        }
        db_session.add(
            NeutralAgentRevision(
                **key, catalog_id=f"root:{agent}:1", local_revision=1, agent={"name": "a"}
            )
        )
        db_session.add(
            NeutralSkillVersion(
                **key,
                skill_id="skill",
                version="1",
                agent_name="a",
                display_title="a",
                preview={},
                zip_bytes=b"",
            )
        )
    await db_session.flush()

    async def run() -> object:
        if fired is not None:
            await routines.record_result(
                db_session,
                fired.id,
                tail="ready",
                error=None,
                expected_row=fired,
                finished_at=NOW + timedelta(minutes=2),
            )
            after = await routines.get_routine(db_session, fired.id, tenant_id=tenant.id)
            return after and after.next_fire_at
        if call == "retention":
            await retention.delete_web_audit(db_session, before=NOW, limit=10, cursor=cursor)
            return cursor.after
        if call == "upload":
            await file_uploads.delete_stale_unowned_uploads(
                db_session, created_before=NOW, limit=10, cursor=cursor
            )
            return cursor.after
        await neutral_catalog.delete_shared_agent_copies(
            db_session, tenant_id=tenant.id, agent_id=agent
        )
        return (await db_session.scalars(select(NeutralSkillVersion.account_id))).all()

    connection = await db_session.connection()
    connection.engine.clear_compiled_cache()

    def fail_first(
        conn: Connection,
        cursor: object,
        statement: str,
        params: object,
        context: object,
        many: bool,
    ) -> None:
        if statement.startswith(("UPDATE", "DELETE")) and "RETURNING" in statement:
            event.remove(connection.sync_connection, "before_cursor_execute", fail_first)
            raise _FirstRunFailed

    event.listen(connection.sync_connection, "before_cursor_execute", fail_first)
    with pytest.raises(_FirstRunFailed):
        await run()
    expected: dict[str, object] = {
        "routine": NOW + timedelta(minutes=3),
        "retention": OLD,
        "upload": OLD,
        "agent_copy": [],
    }
    assert await run() == expected[call]
