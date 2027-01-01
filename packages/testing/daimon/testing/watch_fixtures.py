"""Install the frozen ingress ports into a process-owned throwaway schema."""

from __future__ import annotations

import runpy
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

from daimon.core._models import TaskContinuation, Watch, WatchFiring
from daimon.core.stores.domain import TaskContinuationRow, WatchDelivery, WatchRow
from daimon.core.stores.watches import (
    WatchEdit,
    get_firing,
    get_watch,
    pause_watch,
    set_watch_control,
    update_watch,
)
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


def watch_migration() -> dict[str, object]:
    return runpy.run_path(
        str(Path(__file__).resolve().parents[3] / "core/alembic/versions/0142_watches.py")
    )


async def install_watch_ports(session: AsyncSession) -> None:
    """Install 0142's ingress ports; ``install_poll_ports`` builds on them.

    Call ``install_poll_ports`` from a test: a ``fresh_schema`` baseline already
    holds these functions, and 0142 creates them without ``OR REPLACE``.
    """
    schema = await session.scalar(text("SELECT current_schema()"))
    if not isinstance(schema, str) or not schema.startswith("test_"):
        raise ValueError("Watch fixtures require an owned test schema")
    quoted = '"' + schema + '"'
    migration = watch_migration()
    for key in ("ACCEPT_SQL", "PRUNE_SQL"):
        await session.execute(text(cast(str, migration[key]).format(schema=quoted)))
    await session.execute(
        text(f"GRANT USAGE,CREATE ON SCHEMA {quoted} TO daimon_watch_ingress_owner")
    )
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM PUBLIC,daimon_sidecar"))
    for table in (
        "watches",
        "watch_capabilities",
        "watch_controls",
        "accounts",
        "tenants",
        "platform_principals",
        "thread_sessions",
    ):
        await session.execute(
            text(f"GRANT SELECT ON {quoted}.{table} TO daimon_watch_ingress_owner")
        )
    await session.execute(
        text(f"GRANT UPDATE(fire_count) ON {quoted}.watches TO daimon_watch_ingress_owner")
    )
    for table in ("watch_inbox", "watch_firings"):
        await session.execute(
            text(
                f"GRANT SELECT,INSERT,UPDATE,DELETE ON {quoted}.{table} "
                "TO daimon_watch_ingress_owner"
            )
        )
    await session.execute(
        text(
            f"GRANT SELECT,INSERT,UPDATE(status) ON {quoted}.task_continuations "
            "TO daimon_watch_ingress_owner"
        )
    )
    for signature in (
        "accept_watch_page_event(uuid,uuid,text,bigint,uuid,text,text,text)",
        "prune_watch_evidence()",
    ):
        await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.{signature} FROM PUBLIC"))
        await session.execute(
            text(f"ALTER FUNCTION {quoted}.{signature} OWNER TO daimon_watch_ingress_owner")
        )
        await session.execute(
            text(f"GRANT EXECUTE ON FUNCTION {quoted}.{signature} TO daimon_sidecar")
        )
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM daimon_watch_ingress_owner"))
    await session.execute(text(f"GRANT USAGE ON SCHEMA {quoted} TO daimon_sidecar"))


async def install_poll_ports(session: AsyncSession) -> None:
    """Install the successor polling ports into the same owned throwaway schema.

    A ``fresh_schema`` baseline already holds them (``daimon.testing.db``), so
    this returns at once there. Its catalog fingerprint covers their bodies,
    owners and grants: a test that committed a change to them forces a rebuild
    before the next test runs, so a present port is the one built here. Call it
    before the test changes any port or grant: after such a change, finding
    ``claim_watch_polls`` present does not prove the rest is the baseline.
    """
    schema = await session.scalar(text("SELECT current_schema()"))
    if not isinstance(schema, str) or not schema.startswith("test_"):
        raise ValueError("Watch fixtures require an owned test schema")
    quoted = '"' + schema + '"'
    claim = f"{quoted}.claim_watch_polls()"
    if await session.scalar(text("SELECT to_regprocedure(:claim)"), {"claim": claim}):
        return
    await install_watch_ports(session)
    migration = runpy.run_path(
        str(Path(__file__).resolve().parents[3] / "core/alembic/versions/0143_watch_polling.py")
    )
    for key in ("PROJECT_SQL", "PAGE_SQL", "POLL_SQL", "CLAIM_SQL"):
        await session.execute(text(migration[key].format(schema=quoted)))
    # 0156 replaces the firing transaction with the larger kept bounds.
    bounds = runpy.run_path(
        str(Path(__file__).resolve().parents[3] / "core/alembic/versions/0156_watch_mcp_sources.py")
    )
    await session.execute(text(cast(str, bounds["POLL_SQL"]).format(schema=quoted)))
    # 0163 replaces it again: the live-session check applies to thread delivery only.
    delivery = runpy.run_path(
        str(Path(__file__).resolve().parents[3] / "core/alembic/versions/0163_watch_delivery.py")
    )
    await session.execute(text(cast(str, delivery["POLL_SQL"]).format(schema=quoted)))
    await session.execute(
        text(f"REVOKE ALL ON FUNCTION {quoted}.project_watch_document(jsonb,text) FROM PUBLIC")
    )
    await session.execute(
        text(
            f"GRANT EXECUTE ON FUNCTION {quoted}.project_watch_document(jsonb,text) "
            "TO daimon_watch_ingress_owner"
        )
    )
    await session.execute(
        text(
            f"REVOKE ALL ON FUNCTION {quoted}.accept_watch_poll_result(uuid,text,jsonb,text) "
            "FROM PUBLIC,daimon_sidecar,daimon_watch_ingress_owner"
        )
    )
    await session.execute(
        text(
            f"GRANT UPDATE(status,revision,lease_owner,lease_expires_at) "
            f"ON {quoted}.watches TO daimon_watch_ingress_owner"
        )
    )
    await session.execute(text(f"GRANT CREATE ON SCHEMA {quoted} TO daimon_watch_ingress_owner"))
    await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.claim_watch_polls() FROM PUBLIC"))
    await session.execute(
        text(f"ALTER FUNCTION {quoted}.claim_watch_polls() OWNER TO daimon_watch_ingress_owner")
    )
    await session.execute(
        text(f"GRANT EXECUTE ON FUNCTION {quoted}.claim_watch_polls() TO daimon_sidecar")
    )
    # 0158 replaces the ingress-owned claim so it also leases mcp_poll watches,
    # then restates the ownership and grants, as the migration does.
    claim = runpy.run_path(
        str(Path(__file__).resolve().parents[3] / "core/alembic/versions/0158_watch_mcp_claim.py")
    )
    await session.execute(text(cast(str, claim["CLAIM_SQL"]).format(schema=quoted)))
    await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.claim_watch_polls() FROM PUBLIC"))
    await session.execute(
        text(f"ALTER FUNCTION {quoted}.claim_watch_polls() OWNER TO daimon_watch_ingress_owner")
    )
    await session.execute(
        text(f"GRANT EXECUTE ON FUNCTION {quoted}.claim_watch_polls() TO daimon_sidecar")
    )
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM daimon_watch_ingress_owner"))
    # 0164 replaces all three with NULL (permanent) expiry and the stored daily ceilings.
    lifetime = runpy.run_path(
        str(
            Path(__file__).resolve().parents[3]
            / "core/alembic/versions/0164_watch_lifetime_caps.py"
        )
    )
    for key in ("POLL_SQL", "CLAIM_SQL", "PAGE_SQL"):
        await session.execute(text(cast(str, lifetime[key]).format(schema=quoted)))
    await session.execute(
        text(
            f"REVOKE ALL ON FUNCTION {quoted}.accept_watch_poll_result(uuid,text,jsonb,text) "
            "FROM PUBLIC,daimon_sidecar,daimon_watch_ingress_owner"
        )
    )
    await session.execute(text(f"GRANT CREATE ON SCHEMA {quoted} TO daimon_watch_ingress_owner"))
    for signature in (
        "claim_watch_polls()",
        "accept_watch_page_event(uuid,uuid,text,bigint,uuid,text,text,text)",
    ):
        await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.{signature} FROM PUBLIC"))
        await session.execute(
            text(f"ALTER FUNCTION {quoted}.{signature} OWNER TO daimon_watch_ingress_owner")
        )
        await session.execute(
            text(f"GRANT EXECUTE ON FUNCTION {quoted}.{signature} TO daimon_sidecar")
        )
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM daimon_watch_ingress_owner"))
    # 0211 adds the token-link callback port, installed and owned like the page port.
    callback = runpy.run_path(
        str(
            Path(__file__).resolve().parents[3]
            / "core/alembic/versions/0211_callback_watch_imports.py"
        )
    )
    signature = cast(str, callback["SIGNATURE"])
    await session.execute(text(cast(str, callback["CALLBACK_SQL"]).format(schema=quoted)))
    await session.execute(text(f"GRANT CREATE ON SCHEMA {quoted} TO daimon_watch_ingress_owner"))
    await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.{signature} FROM PUBLIC"))
    await session.execute(
        text(f"ALTER FUNCTION {quoted}.{signature} OWNER TO daimon_watch_ingress_owner")
    )
    await session.execute(text(f"GRANT EXECUTE ON FUNCTION {quoted}.{signature} TO daimon_sidecar"))
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM daimon_watch_ingress_owner"))
    # page_watch_platforms replaces the page and poll ports: principal platform,
    # non-thread page delivery.
    platforms = load_migration("page_watch_platforms")
    for sql in (platforms.PAGE_SQL, platforms.POLL_SQL):
        await session.execute(text(cast(str, sql).format(schema=quoted)))
    await session.execute(
        text(
            f"REVOKE ALL ON FUNCTION {quoted}.accept_watch_poll_result(uuid,text,jsonb,text) "
            "FROM PUBLIC,daimon_sidecar,daimon_watch_ingress_owner"
        )
    )
    page = "accept_watch_page_event(uuid,uuid,text,bigint,uuid,text,text,text)"
    await session.execute(text(f"GRANT CREATE ON SCHEMA {quoted} TO daimon_watch_ingress_owner"))
    await session.execute(text(f"REVOKE ALL ON FUNCTION {quoted}.{page} FROM PUBLIC"))
    await session.execute(
        text(f"ALTER FUNCTION {quoted}.{page} OWNER TO daimon_watch_ingress_owner")
    )
    await session.execute(text(f"GRANT EXECUTE ON FUNCTION {quoted}.{page} TO daimon_sidecar"))
    await session.execute(text(f"REVOKE CREATE ON SCHEMA {quoted} FROM daimon_watch_ingress_owner"))
    await install_firing_trigger(session)


async def install_firing_trigger(session: AsyncSession) -> None:
    """Install 0237's trigger that stamps a watch with its latest firing time.

    ``install_poll_ports`` calls it, so every watch test keeps ``last_fired_at`` current.
    """
    schema = await session.scalar(text("SELECT current_schema()"))
    if not isinstance(schema, str) or not schema.startswith("test_"):
        raise ValueError("Watch fixtures require an owned test schema")
    quoted = '"' + schema + '"'
    function = cast(str, load_migration("audit_clocks").FUNCTION)
    await session.execute(text(function.format(schema=quoted)))
    await session.execute(
        text(
            f"REVOKE ALL ON FUNCTION {quoted}.note_watch_firing() "
            "FROM PUBLIC,daimon_sidecar,daimon_watch_ingress_owner"
        )
    )
    await session.execute(
        text(
            f"CREATE OR REPLACE TRIGGER note_watch_firing AFTER INSERT ON {quoted}.watch_firings "
            f"FOR EACH ROW EXECUTE FUNCTION {quoted}.note_watch_firing()"
        )
    )


def add_firing(
    session: AsyncSession,
    wake_key: uuid.UUID,
    watch: WatchRow,
    events: list[dict[str, Any]],
    *,
    generation: int = 1,
) -> None:
    """The firing the ingress port records for wake `wake_key`, without the port: the
    `generation` of the key that signed it, 0 for a poll."""
    session.add(
        WatchFiring(
            wake_key=wake_key,
            watch_id=watch.id,
            revision=watch.revision,
            generation=generation,
            events=events,
        )
    )


async def add_due_report(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    owner_account_id: uuid.UUID,
    owner_external_id: str,
    platform: str,
    parent_channel_id: str,
    thread_id: str,
    agent_id: str,
    agent_name: str,
    delivery: WatchDelivery,
) -> TaskContinuationRow:
    """A polled watch made in `thread_id`, with one report due."""
    await install_poll_ports(session)
    await set_watch_control(session, scope="global", enabled=True)
    watch = Watch(
        tenant_id=tenant_id,
        owner_account_id=owner_account_id,
        owner_external_id=owner_external_id,
        platform=platform,
        parent_channel_id=parent_channel_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_name=agent_name,
        session_id=None,
        delivery=delivery,
        instructions="Report changes.",
        producer=f"poll:{uuid.uuid4()}",
        page_id=uuid.uuid4(),
        source="poll",
        source_state={"tool": "read_thread", "arguments": {"thread_id": "4243"}, "interval": 3600},
        rule={"projection": ".rows", "kind": "change"},
        expires_at=datetime.now(UTC) + timedelta(days=1),
    )
    session.add(watch)
    await session.flush()
    await session.refresh(watch)
    return await _add_report(session, WatchRow.model_validate(watch))


async def add_next_report(session: AsyncSession, row: TaskContinuationRow) -> TaskContinuationRow:
    """The next report of the watch `row` fired for, as that watch is now."""
    return await _add_report(session, await _watch_of(session, row))


async def _watch_of(session: AsyncSession, row: TaskContinuationRow) -> WatchRow:
    firing = await get_firing(session, row.idempotency_key)
    assert firing is not None
    watch = await get_watch(session, firing.watch_id)
    assert watch is not None
    return watch


async def _add_report(session: AsyncSession, watch: WatchRow) -> TaskContinuationRow:
    wake = TaskContinuation(
        tenant_id=watch.tenant_id,
        attended=False,
        platform=watch.platform,
        parent_channel_id=watch.parent_channel_id,
        thread_id=watch.thread_id,
        requester_account_id=watch.owner_account_id,
        requester_external_user_id=watch.owner_external_id,
        target_ma_agent_id=watch.agent_id,
        target_name=watch.agent_name,
        requested_work=None,
        reason="watch_report",
        idempotency_key=uuid.uuid4(),
        available_at=datetime.now(UTC),
    )
    session.add(wake)
    await session.flush()
    await session.refresh(wake)
    add_firing(session, wake.idempotency_key, watch, [], generation=0)
    await session.flush()
    return TaskContinuationRow.model_validate(wake)


async def owner_acts(
    session: AsyncSession, row: TaskContinuationRow, act: Literal["pauses", "edits"]
) -> None:
    """The owner pauses the watch `row` fired for, or gives it other instructions."""
    watch = await _watch_of(session, row)
    if act == "pauses":
        return await pause_watch(session, watch.id)
    await update_watch(
        session,
        watch.id,
        tenant_id=watch.tenant_id,
        owner_account_id=watch.owner_account_id,
        expected_revision=watch.revision,
        edit=WatchEdit(instructions="Report deletions."),
        now=datetime.now(UTC),
    )


async def watch_as_seen(
    session: AsyncSession, row: TaskContinuationRow
) -> tuple[str, str | None, str, int]:
    """The watch `row` fired for: its status, the reason its owner is told, its instructions
    and its revision."""
    watch = await _watch_of(session, row)
    told = watch.source_state.get("reason")
    return watch.status, None if told is None else str(told), watch.instructions, watch.revision


async def make_unreadable(session: AsyncSession, table: str) -> None:
    """Every read of `table` fails from here on, until `make_readable`."""
    # A table with no columns in its place: with none, reads would find the `public` one.
    await session.execute(text(f"ALTER TABLE {table} RENAME TO {table}_away"))
    await session.execute(text(f"CREATE TABLE {table} ()"))


async def make_readable(session: AsyncSession, table: str) -> None:
    """Undo `make_unreadable`, if it ran."""
    if await session.scalar(text("SELECT to_regclass(:away)"), {"away": f"{table}_away"}):
        await session.execute(text(f"DROP TABLE {table}"))
        await session.execute(text(f"ALTER TABLE {table}_away RENAME TO {table}"))
