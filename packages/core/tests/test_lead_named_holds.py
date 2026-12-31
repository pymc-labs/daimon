"""Private named holds stay invisible to the existing intake paths."""

from __future__ import annotations

import ast
import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from alembic.migration import MigrationContext
from alembic.operations import Operations
from cryptography.fernet import Fernet
from daimon.core._models import (
    LeadIntakeConfig,
    LeadIntakeFailure,
    LeadIntakeRecord,
    LeadMailboxMessageRecord,
    LeadNamedHold,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    IntakeConfig,
    IntakePolicy,
    IntakeRecord,
    LeadDraft,
    LeadEvidence,
    LeadSource,
    LeadSourceKind,
    LeadSubmission,
    NamedHoldReceipt,
)
from daimon.core.lead_intake_access import LeadReadTarget
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.lead_intake_notices import due_lead_notices
from daimon.core.lead_intake_service import (
    IntakeAccess,
    IntakePorts,
    IntakeService,
    SubmitRefused,
    VerifiedSource,
)
from daimon.core.lead_intake_workflow import MailboxClaim
from daimon.core.stores import workflow_runs
from daimon.core.stores.lead_intake import (
    DecidedElsewhere,
    IntakeStore,
    PolicyChanged,
    SettledElsewhere,
    count_named_holds_for_user,
    erase_named_holds_for_user,
)
from daimon.testing.db import (
    DatabasePreflight,
    _create_schema_with_tables,  # pyright: ignore[reportPrivateUsage]
    _drop_schema,  # pyright: ignore[reportPrivateUsage]
    _new_schema_name,  # pyright: ignore[reportPrivateUsage]
    build_test_engine,
    isolated_test_schema,
)
from daimon.testing.eventually import eventually
from daimon.testing.factories import make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.migrations import load_migration
from daimon.testing.workflows import make_world
from sqlalchemy import Connection, and_, case, delete, event, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool

from .conftest import wait_for_pg_blocker


@pytest_asyncio.fixture(scope="module")
async def ddl_schema_engine(db_preflight: DatabasePreflight) -> AsyncIterator[AsyncEngine]:
    """Build this file's private DDL schema once per worker."""
    schema = _new_schema_name("f")  # pyright: ignore[reportPrivateUsage]
    engine = build_test_engine(db_preflight.url, schema, poolclass=NullPool)

    @event.listens_for(engine.sync_engine, "do_connect")
    def private_search_path(
        _dialect: object, _record: object, _args: object, params: dict[str, object]
    ) -> None:
        """Keep even future bare-name migration DDL inside the owned schema."""
        settings = cast("dict[str, str]", params["server_settings"])
        settings["search_path"] = schema

    try:
        await _create_schema_with_tables(engine, schema)  # pyright: ignore[reportPrivateUsage]
        async with engine.connect() as connection:
            assert await connection.scalar(text("SHOW search_path")) == schema
        try:
            yield engine
        finally:
            await _drop_schema(engine, schema)  # pyright: ignore[reportPrivateUsage]
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def ddl_engine(ddl_schema_engine: AsyncEngine) -> AsyncEngine:
    """Restore the migration table after a downgrade, then clear committed rows."""
    schema = isolated_test_schema(ddl_schema_engine)
    assert schema is not None
    async with ddl_schema_engine.begin() as connection:
        present = await connection.scalar(
            text("SELECT to_regclass(CAST(:name AS text))"),
            {"name": f"{schema}.lead_named_holds"},
        )
        if present is None:
            await connection.run_sync(_install_named_hold_migration)
        # All rows these cases create belong to their test tenant. Its foreign
        # keys clear the lead and workflow children without scanning every table.
        await connection.execute(text("SET LOCAL daimon.workflow_ledger_maintenance = 'on'"))
        await connection.execute(text("DELETE FROM tenants"))
    return ddl_schema_engine


async def _catalog(engine: AsyncEngine, schema: str) -> tuple[tuple[str, ...], ...]:
    """Names and definitions of the shared schema's tables, triggers, and functions."""
    statements = (
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') ORDER BY c.relname",
        "SELECT c.relname || '.' || t.tgname || ':' || pg_get_triggerdef(t.oid) "
        "FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = :schema AND NOT t.tgisinternal ORDER BY c.relname, t.tgname",
        "SELECT p.proname || ':' || pg_get_functiondef(p.oid) "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = :schema ORDER BY p.proname, p.oid",
    )
    async with engine.connect() as connection:
        listings = []
        for sql in statements:
            listings.append(
                tuple((await connection.execute(text(sql), {"schema": schema})).scalars())
            )
        return tuple(listings)


@pytest_asyncio.fixture(scope="module", autouse=True)
async def shared_schema_unchanged(db_engine: AsyncEngine, db_schema: str) -> AsyncIterator[None]:
    """This file leaves both unowned schemas' DDL catalogs untouched."""
    async with db_engine.connect() as connection:
        assert await connection.scalar(text("SELECT to_regclass('public.lead_named_holds')"))
    before = (await _catalog(db_engine, db_schema), await _catalog(db_engine, "public"))
    yield
    assert (await _catalog(db_engine, db_schema), await _catalog(db_engine, "public")) == before


def _decision_entrances(tree: ast.AST, path: str) -> list[tuple[str, str, str]]:
    """Count member references as well as calls, so getting an alias cannot evade the table."""
    entries: list[tuple[str, str, str]] = []
    members = {
        "capture_named_hold",
        "named_receipt",
        "resume_batch",
        "seen_source",
        "decide_in_step",
        "_decide_mail",
        "settled_without_record",
        "update_policy",
    }
    service_calls = {"decide", "submit", "resume", "decided"}
    scope = ["<module>"]

    class Entrances(ast.NodeVisitor):
        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            scope.append(node.name)
            self.generic_visit(node)
            scope.pop()

        def visit_Attribute(self, node: ast.Attribute) -> None:
            receiver = ast.unparse(node.value)
            if node.attr in members or (
                node.attr in service_calls
                and (
                    "lead_intake" in path
                    or receiver.endswith((".service", ".store"))
                    and "intake" in receiver
                )
            ):
                entries.append((path, scope[-1], node.attr))
            self.generic_visit(node)

        def visit_Name(self, node: ast.Name) -> None:
            if node.id == "purge_auxiliary":
                entries.append((path, scope[-1], node.id))

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            for imported in node.names:
                if imported.name in members | {"purge_auxiliary"}:
                    entries.append((path, scope[-1], imported.name))

    Entrances().visit(tree)
    return entries


def _expected_decision_entrances() -> dict[tuple[str, str, str], str]:
    service = "core/daimon/core/lead_intake_service.py"
    store = "core/daimon/core/stores/lead_intake.py"
    workflow = "core/daimon/core/lead_intake_workflow.py"
    mcp = "adapters/mcp/daimon/adapters/mcp/tools/lead_intake.py"
    cli = "adapters/cli/daimon/adapters/cli/commands/leads.py"
    return {
        (mcp, "lead_intake_decide", "decide_in_step"): "the step can request a named hold",
        (mcp, "lead_intake_decide", "decided"): "the step can finish from a receipt",
        (mcp, "_submit", "submit"): "a routine submits ordinary records",
        (mcp, "lead_intake_resume", "resume"): "deliver an existing record",
        (mcp, "lead_intake_resume", "resume_batch"): "deliver existing records",
        (workflow, "deliver", "resume_batch"): "deliver existing records",
        (service, "submit", "decide"): "a routine uses ordinary decisions",
        (service, "submit", "resume"): "deliver an existing record",
        (service, "resolve", "resume"): "deliver the record a person reviewed",
        (service, "decide", "_decide_mail"): "ordinary decisions",
        (service, "decide_in_step", "_decide_mail"): "workflow decisions",
        (service, "_decide_mail", "capture_named_hold"): "the only capture path",
        (service, "_decide_mail", "settled_without_record"): "one lookup before accepting a draft",
        (store, "set_policy", "update_policy"): "replace policy under the row lock",
        (cli, "run", "update_policy"): "merge the command options under the row lock",
        (service, "scan", "seen_source"): "skip the hold's settled mail",
        (store, "_purge", "purge_auxiliary"): "expire holds with the mailbox ledger",
        (store, "decided", "named_receipt"): "find the receipt when the intake record is absent",
    }


def test_only_the_deciding_step_can_capture_a_named_hold() -> None:
    root = Path(__file__).parents[3] / "packages"
    service = "core/daimon/core/lead_intake_service.py"
    store = "core/daimon/core/stores/lead_intake.py"
    mcp = "adapters/mcp/daimon/adapters/mcp/tools/lead_intake.py"
    expected = _expected_decision_entrances()
    relevant = (
        "decide_in_step",
        "_decide_mail",
        "settled_without_record",
        "update_policy",
        "capture_named_hold",
        "named_receipt",
        "resume_batch",
        "seen_source",
        "purge_auxiliary",
        ".decide",
        ".submit",
        ".resume",
    )
    actual: list[tuple[str, str, str]] = []
    step_names: set[str] = set()
    capture_names: set[str] = set()
    for path in root.rglob("*.py"):
        if "tests" in path.parts:
            continue
        source = path.read_text()
        relative = path.relative_to(root).as_posix()
        if "decide_in_step" in source:
            step_names.add(relative)
        if "capture_named_hold" in source:
            capture_names.add(relative)
        if any(name in source for name in relevant):
            actual.extend(_decision_entrances(ast.parse(source), relative))
    assert set(actual) == expected.keys()
    assert actual.count((service, "_decide_mail", "capture_named_hold")) == 1
    assert actual.count((mcp, "lead_intake_decide", "decide_in_step")) == 1
    assert step_names == {service, mcp}
    assert capture_names == {service, store}


@pytest.mark.parametrize(
    "source",
    [
        "async def other():\n    await store.capture_named_hold(config, source, kind, people)",
        "async def other():\n    capture = store.capture_named_hold\n    await capture()",
        "async def helper():\n    return store.capture_named_hold",
    ],
)
def test_the_entrance_table_detects_new_capture_references(source: str) -> None:
    assert {entry[2] for entry in _decision_entrances(ast.parse(source), "new.py")} == {
        "capture_named_hold",
    }


@pytest.mark.parametrize(
    ("path", "source", "expected"),
    [
        (
            "x.py",
            "async def other(svc): await svc.decide_in_step(d, a, None)",
            ("x.py", "other", "decide_in_step"),
        ),
        (
            "alias.py",
            "go = intake.service.decide_in_step",
            ("alias.py", "<module>", "decide_in_step"),
        ),
        (
            "y.py",
            "async def helper(anything): return anything.decide_in_step",
            ("y.py", "helper", "decide_in_step"),
        ),
    ],
)
def test_step_entrance_table_detects_new_callers(
    path: str, source: str, expected: tuple[str, str, str]
) -> None:
    assert _decision_entrances(ast.parse(source), path) == [expected]
    assert expected not in _expected_decision_entrances()


def _config() -> IntakeConfig:
    return IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("sales@example.test",),
        notifier_user_ids=("7",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )


def _install_named_hold_migration(connection: Connection) -> None:
    migration = load_migration("named_mail_holds")
    connection.execute(
        text("DROP TRIGGER IF EXISTS lead_failure_settled_mail ON lead_intake_failures")
    )
    connection.execute(text("DROP TRIGGER IF EXISTS lead_intake_settled_mail ON lead_intakes"))
    connection.execute(text("DROP TABLE IF EXISTS lead_named_holds"))
    with Operations.context(MigrationContext.configure(connection)):
        migration.upgrade()


@asynccontextmanager
async def _guard_test_clock(
    sessions: async_sessionmaker[AsyncSession], initial: datetime
) -> AsyncIterator[tuple[str, str]]:
    """Shadow the guard's clock in a disposable schema, even on a reused worker database."""
    clock_schema = f"lead_clock_{uuid4().hex}"
    async with sessions.begin() as session:
        data_schema = await session.scalar(text("SELECT current_schema()"))
        assert data_schema is not None
        await session.execute(text(f'CREATE SCHEMA "{clock_schema}"'))
        await session.execute(
            text(f'CREATE TABLE "{clock_schema}".lead_test_clock (instant timestamptz NOT NULL)')
        )
        await session.execute(
            text(f'INSERT INTO "{clock_schema}".lead_test_clock (instant) VALUES (:instant)'),
            {"instant": initial},
        )
        await session.execute(
            text(f'''
                CREATE FUNCTION "{clock_schema}".clock_timestamp() RETURNS timestamptz
                LANGUAGE sql VOLATILE AS $$
                    SELECT instant FROM "{clock_schema}".lead_test_clock
                $$
            ''')
        )
    try:
        yield clock_schema, f'"{clock_schema}","{data_schema}",pg_catalog'
    finally:
        async with sessions.begin() as session:
            await session.execute(text(f'DROP SCHEMA IF EXISTS "{clock_schema}" CASCADE'))


# Frozen selection from main 266ea6b29c832820a0a0a5d2c6243f5c7a900268,
# stores/lead_intake.py. An old scanner must skip the expired tombstone before
# adding the unread id to its result; even a stale conflict update cannot reopen it.
async def _main_seen_source(store: IntakeStore, config: IntakeConfig, message_id: str) -> bool:
    digest = store.source_digest(config, message_id)
    async with store.sessions() as session:
        accepted = await session.scalar(
            select(LeadIntakeRecord.id).where(
                LeadIntakeRecord.tenant_id == store.tenant_id,
                LeadIntakeRecord.source_digest == digest,
            )
        )
        expired_discovery = await session.scalar(
            select(LeadMailboxMessageRecord.source_digest).where(
                LeadMailboxMessageRecord.tenant_id == store.tenant_id,
                LeadMailboxMessageRecord.source_digest == digest,
                LeadMailboxMessageRecord.expires_at <= datetime.now(UTC),
            )
        )
        return accepted is not None or expired_discovery is not None


async def _main_record_discovered(
    store: IntakeStore, config: IntakeConfig, message_id: str
) -> None:
    async with store.sessions() as session, session.begin():
        await session.execute(
            insert(LeadMailboxMessageRecord)
            .values(
                tenant_id=store.tenant_id,
                source_digest=store.source_digest(config, message_id),
                mailbox_key=store.mailbox_key(config),
                encrypted_message_id=store.seal(message_id),
                disposition="discovered",
                discovered_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=config.retention_days),
            )
            .on_conflict_do_update(
                index_elements=["tenant_id", "source_digest"],
                set_={
                    "discovered_at": func.coalesce(
                        LeadMailboxMessageRecord.discovered_at, datetime.now(UTC)
                    )
                },
            )
        )


async def _main_public_selection(
    store: IntakeStore,
) -> tuple[dict[str, int], int, int, int, int, int]:
    """Frozen main 266ea6 queries: health, notifier candidates and archiver selection."""
    now = datetime.now(UTC)
    async with store.sessions() as session:
        status = case(
            (LeadIntakeRecord.expires_at <= now, "expired"),
            ((LeadIntakeRecord.status == "rejected") & LeadIntakeRecord.needs_person, "held"),
            else_=LeadIntakeRecord.status,
        )
        counts = dict(
            (
                await session.execute(
                    select(status, func.count())
                    .where(LeadIntakeRecord.tenant_id == store.tenant_id)
                    .group_by(status)
                )
            )
            .tuples()
            .all()
        )
        unclassified = int(
            await session.scalar(
                select(func.count()).where(
                    LeadMailboxMessageRecord.tenant_id == store.tenant_id,
                    LeadMailboxMessageRecord.disposition == "discovered",
                    LeadMailboxMessageRecord.expires_at > now,
                )
            )
            or 0
        )
        failed = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeFailure.tenant_id == store.tenant_id,
                    LeadIntakeFailure.at > now - timedelta(days=1),
                )
            )
            or 0
        )
        notices = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                    LeadIntakeRecord.expires_at > now,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                    or_(
                        and_(LeadIntakeRecord.status == "rejected", LeadIntakeRecord.needs_person),
                        LeadIntakeRecord.status == "review",
                    ),
                )
            )
            or 0
        )
        archive = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                    LeadIntakeRecord.archive_due.is_(True),
                    LeadIntakeRecord.expires_at > now,
                )
            )
            or 0
        )
        decided = int(
            await session.scalar(
                select(func.count()).where(
                    LeadIntakeRecord.tenant_id == store.tenant_id,
                )
            )
            or 0
        )
    return counts, unclassified, failed, notices, archive, decided


async def test_final_capture_refusal_calls_the_hook_in_its_own_transaction(
    db_nullpool_engine: AsyncEngine,
    db_clean: None,
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
    pid: int | None = None
    codes: list[str] = []

    async def before_decision(session: AsyncSession) -> None:
        nonlocal pid
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert pid is not None

    async def decision_refused(session: AsyncSession, code: str) -> None:
        assert await session.scalar(text("SELECT pg_backend_pid()")) == pid
        codes.append(code)

    store = IntakeStore(
        sessions,
        build_multifernet((Fernet.generate_key().decode(),)),
        tenant.id,
        before_decision=before_decision,
        decision_refused=decision_refused,
    )
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="mail")
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("042",)}))
    with pytest.raises(ValueError, match="^mail_hold_undeliverable$"):
        await store.capture_named_hold(config, source, "legal")
    assert codes == ["mail_hold_undeliverable"]
    await store.set_policy(IntakePolicy())
    with pytest.raises(PolicyChanged):
        await store.capture_named_hold(config, source, "legal")
    assert codes == ["mail_hold_undeliverable"]


@pytest.mark.parametrize("prior_discovery", [False, True])
@pytest.mark.parametrize(
    "case",
    [
        "no_people",
        "blank_person",
        "mixed_people",
        "blank_kind",
        "manual",
        "blank_mailbox",
        "other_mailbox",
        "padded_person",
        "nonnumeric_person",
        "padded_duplicate",
        "padded_mailbox",
        "padded_message_id",
        "padded_guild_id",
        "nonnumeric_guild_id",
        "padded_kind",
        "leading_zero_person",
        "superscript_person",
        "arabic_indic_person",
        "zero_guild_id",
        "slash_message_id",
        "space_message_id",
        "changed_configuration",
    ],
)
async def test_capture_refuses_undeliverable_mail_without_changing_its_ledger(
    db_nullpool_engine: AsyncEngine, db_clean: None, prior_discovery: bool, case: str
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    if case == "padded_guild_id":
        config = config.model_copy(update={"guild_id": " 1 "})
    elif case == "nonnumeric_guild_id":
        config = config.model_copy(update={"guild_id": "guild"})
    elif case == "zero_guild_id":
        config = config.model_copy(update={"guild_id": "0"})
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.MANUAL if case == "manual" else LeadSourceKind.GMAIL,
        channel_id="2" if case == "manual" else None,
        mailbox=(
            " "
            if case == "blank_mailbox"
            else "other@example.test"
            if case == "other_mailbox"
            else f" {config.gmail_mailbox} "
            if case == "padded_mailbox"
            else config.gmail_mailbox
        )
        if case != "manual"
        else None,
        message_id=(
            " undeliverable "
            if case == "padded_message_id"
            else "bad/id"
            if case == "slash_message_id"
            else "bad id"
            if case == "space_message_id"
            else "undeliverable"
        ),
    )
    people = (
        ()
        if case == "no_people"
        else ("",)
        if case == "blank_person"
        else ("8", "")
        if case == "mixed_people"
        else (" 8 ",)
        if case == "padded_person"
        else ("not-a-user",)
        if case == "nonnumeric_person"
        else ("8", " 8 ")
        if case == "padded_duplicate"
        else ("08",)
        if case == "leading_zero_person"
        else ("²",)
        if case == "superscript_person"
        else ("٢",)
        if case == "arabic_indic_person"
        else ("8",)
    )
    kind = " " if case == "blank_kind" else " legal " if case == "padded_kind" else "legal"
    before: tuple[str, datetime, bytes | None, str, datetime | None, UUID | None] | None = None
    if prior_discovery:
        async with sessions() as session, session.begin():
            row = LeadMailboxMessageRecord(
                tenant_id=tenant.id,
                source_digest=store.digest_of(source),
                mailbox_key="original",
                encrypted_message_id=b"sealed-id",
                disposition="discovered",
                discovered_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
            )
            session.add(row)
            await session.flush()
            before = (
                row.disposition,
                row.expires_at,
                row.encrypted_message_id,
                row.mailbox_key,
                row.discovered_at,
                row.intake_id,
            )
    await store.set_policy(IntakePolicy(held_user_ids={kind: people}))
    if case == "changed_configuration":
        await store.configure(
            config.model_copy(
                update={"gmail_mailbox": "new@example.test", "revision": config.revision + 1}
            ),
            {"hubspot_access_token": "synthetic"},
        )
    if case in {"no_people", "changed_configuration"}:
        with pytest.raises(PolicyChanged):
            await store.capture_named_hold(config, source, kind)
    else:
        with pytest.raises(ValueError, match="mail_hold_undeliverable"):
            await store.capture_named_hold(config, source, kind)
    async with sessions() as session:
        row = await session.scalar(
            select(LeadMailboxMessageRecord).where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
        )
        assert (
            (
                row.disposition,
                row.expires_at,
                row.encrypted_message_id,
                row.mailbox_key,
                row.discovered_at,
                row.intake_id,
            )
            if row is not None
            else None
        ) == before
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0


async def test_named_hold_table_refuses_an_empty_recipient_list(ddl_engine: AsyncEngine) -> None:
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
        session.add(
            LeadMailboxMessageRecord(
                tenant_id=tenant.id,
                source_digest="mail",
                mailbox_key="mailbox",
                encrypted_message_id=b"id",
                disposition="discovered",
                discovered_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
            )
        )
    with pytest.raises(IntegrityError, match="ck_lead_named_holds_recipients"):
        async with sessions() as session, session.begin():
            session.add(
                LeadNamedHold(
                    tenant_id=tenant.id,
                    source_digest="mail",
                    encrypted_link=b"sealed",
                    guild_id="1",
                    kind="legal",
                    recipient_ids=[],
                    deliveries={},
                    created_at=datetime.now(UTC),
                    expires_at=datetime.now(UTC) + timedelta(days=1),
                )
            )


async def test_named_hold_erasure_belongs_to_recipients(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="shared"
    )
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8", "10")}))
    await store.capture_named_hold(config, source, "legal")
    await store.set_policy(IntakePolicy(held_user_ids={"other_kind": ("9",)}))
    await store.capture_named_hold(config, source, "other_kind")
    async with sessions() as session, session.begin():
        assert await count_named_holds_for_user(session, tenant.id, "9") == 0
        assert await count_named_holds_for_user(session, tenant.id, "8") == 1
        assert await erase_named_holds_for_user(session, tenant.id, "9") == 0
        assert await erase_named_holds_for_user(session, tenant.id, "8") == 1
    async with sessions() as session:
        row = await session.scalar(
            select(LeadNamedHold).where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert row is not None and row.recipient_ids == ["10"] and row.kind == "legal"
        assert set(LeadNamedHold.__table__.columns.keys()) == {
            "tenant_id",
            "source_digest",
            "encrypted_link",
            "guild_id",
            "kind",
            "recipient_ids",
            "deliveries",
            "created_at",
            "expires_at",
        }
        assert row.encrypted_link != b"shared"
        assert "shared" in store.open(row.encrypted_link)


@pytest.mark.parametrize("first", ["ordinary", "named"])
async def test_main_accept_and_named_capture_cannot_both_represent_a_source(
    ddl_engine: AsyncEngine, first: str
) -> None:
    """`IntakeStore.accept` is the real acceptance path, unchanged from main."""
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=first)
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )

    async def ordinary() -> object:
        return await store.accept(config, submission, "9")

    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))

    async def named() -> object:
        return await store.capture_named_hold(config, source, "legal")

    if first == "ordinary":
        await ordinary()
        async with sessions() as session, session.begin():
            await session.execute(
                delete(LeadMailboxMessageRecord).where(
                    LeadMailboxMessageRecord.tenant_id == tenant.id,
                    LeadMailboxMessageRecord.source_digest == store.digest_of(source),
                )
            )
        await named()
        async with sessions() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(LeadMailboxMessageRecord)
                    .where(
                        LeadMailboxMessageRecord.tenant_id == tenant.id,
                        LeadMailboxMessageRecord.source_digest == store.digest_of(source),
                    )
                )
                == 0
            )
    else:
        await named()
        with pytest.raises(SettledElsewhere) as settled:
            await ordinary()
        assert settled.value.how == "named"
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadIntakeRecord)
                .where(LeadIntakeRecord.tenant_id == tenant.id)
            )
        ) + (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
        ) == 1


@pytest.mark.parametrize("prior_discovery", [False, True])
@pytest.mark.parametrize("first", ["ordinary", "named"])
async def test_workflow_claim_keeps_opposite_mail_decisions_in_one_order(
    ddl_engine: AsyncEngine, prior_discovery: bool, first: str
) -> None:
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session:
        tenant = await make_tenant(session)
        world = await make_world(
            session,
            {
                "a": {"kind": "agent", "instructions": "Decide mail", "next": "f"},
                "f": {"kind": "finish"},
            },
            "a",
            tenant=tenant,
        )
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with sessions() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
    assert attempt is not None
    claim = MailboxClaim(claimed.step, attempt.id)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="race")
    if prior_discovery:
        await _main_record_discovered(store, config, source.message_id)
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )
    parked, release = asyncio.Event(), asyncio.Event()
    first_pid: int | None = None
    second_pid: int | None = None

    def admitted(role: str) -> Callable[[AsyncSession], Awaitable[None]]:
        async def before_decision(session: AsyncSession) -> None:
            nonlocal first_pid, second_pid
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert pid is not None
            if role == first:
                first_pid = pid
            else:
                second_pid = pid
            await claim.require(sessions, transaction=session)
            if role == first:
                parked.set()
                await release.wait()

        return before_decision

    ordinary_store = IntakeStore(sessions, fernet, tenant.id, before_decision=admitted("ordinary"))
    named_store = IntakeStore(sessions, fernet, tenant.id, before_decision=admitted("named"))
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    actions = {
        "ordinary": lambda: ordinary_store.accept(config, submission, "9"),
        "named": lambda: named_store.capture_named_hold(config, source, "legal"),
    }
    second = "named" if first == "ordinary" else "ordinary"
    first_work = asyncio.create_task(actions[first]())
    async with hang_limit("first mail decision holds the workflow claim"):
        await parked.wait()
    second_work = asyncio.create_task(actions[second]())

    async def workflow_blocked() -> bool:
        if first_pid is None or second_pid is None:
            return False
        async with sessions() as watcher:
            return bool(
                await watcher.scalar(
                    text("SELECT :first = ANY(pg_blocking_pids(:second))"),
                    {"first": first_pid, "second": second_pid},
                )
            )

    source_held = 0
    try:
        assert await eventually(workflow_blocked), "the second decision waits on the real claim"
        assert second_pid is not None
        async with sessions() as watcher:
            source_held = await watcher.scalar(
                text("""
                    SELECT count(*) FROM pg_locks
                    WHERE pid = :pid AND locktype = 'advisory' AND granted
                """),
                {"pid": second_pid},
            )
        assert source_held == 0, "a waiting claim must not hold the source lock"
    finally:
        if second_pid is not None and source_held:
            second_work.cancel()
            await asyncio.gather(second_work, return_exceptions=True)
        release.set()
    async with hang_limit("both mail decisions settle"):
        results = await asyncio.gather(first_work, second_work, return_exceptions=True)
    if first == "ordinary":
        assert all(isinstance(result, IntakeRecord) for result in results), results
    else:
        assert results[0] is None
        assert isinstance(results[1], SettledElsewhere) and results[1].how == "named", results
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadIntakeRecord)
                .where(LeadIntakeRecord.tenant_id == tenant.id)
            )
        ) + (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
        ) == 1


@pytest.mark.parametrize("prior_discovery", [False, True])
@pytest.mark.parametrize("first", ["ordinary", "named"])
async def test_source_lock_precedes_ledger_lock_without_a_workflow_claim(
    ddl_engine: AsyncEngine, prior_discovery: bool, first: str
) -> None:
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    store = IntakeStore(sessions, fernet, tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="race")
    digest = store.digest_of(source)
    if prior_discovery:
        await _main_record_discovered(store, config, source.message_id)
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="ordinary mail"),
        classification="other",
        opportunity_description="Ordinary",
        thread_title="Ordinary",
        thread_content="Ordinary",
        reason="other",
    )
    parked, release, second_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    first_pid: int | None = None
    second_pid: int | None = None

    async def hold_source(session: AsyncSession) -> None:
        nonlocal first_pid
        first_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        await store._lock_source(session, digest)
        parked.set()
        await release.wait()

    async def note_second(session: AsyncSession) -> None:
        nonlocal second_pid
        second_pid = await session.scalar(text("SELECT pg_backend_pid()"))
        second_started.set()

    first_store = IntakeStore(sessions, fernet, tenant.id, before_decision=hold_source)
    second_store = IntakeStore(sessions, fernet, tenant.id, before_decision=note_second)

    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))

    def run(role: str, decision_store: IntakeStore) -> Awaitable[object]:
        if role == "ordinary":
            return decision_store.accept(config, submission, "9")
        return decision_store.capture_named_hold(config, source, "legal")

    second = "named" if first == "ordinary" else "ordinary"
    first_work = asyncio.create_task(run(first, first_store))
    async with hang_limit("first mail decision holds the source lock"):
        await parked.wait()
    second_work = asyncio.create_task(run(second, second_store))
    try:
        async with hang_limit("second mail decision reaches the source lock"):
            await second_started.wait()
        assert first_pid is not None and second_pid is not None
        await wait_for_pg_blocker(
            sessions,
            blocker=first_pid,
            waiter=second_pid,
            work=second_work,
            boundary="second mail decision waits on the source lock",
        )
        async with sessions() as watcher:
            pending_source = await watcher.scalar(
                text("""
                    SELECT count(*) FROM pg_locks
                    WHERE pid = :pid AND locktype = 'advisory' AND NOT granted
                """),
                {"pid": second_pid},
            )
            assert pending_source == 1
            # NOWAIT also detects a row lock that pg_locks does not show directly.
            await watcher.scalar(
                select(LeadMailboxMessageRecord.source_digest)
                .where(
                    LeadMailboxMessageRecord.tenant_id == tenant.id,
                    LeadMailboxMessageRecord.source_digest == digest,
                )
                .with_for_update(nowait=True)
            )
    except BaseException:
        second_work.cancel()
        await asyncio.gather(second_work, return_exceptions=True)
        raise
    finally:
        release.set()
    async with hang_limit("both mail decisions settle"):
        results = await asyncio.gather(first_work, second_work, return_exceptions=True)
    if first == "ordinary":
        assert all(isinstance(result, IntakeRecord) for result in results), results
    else:
        assert results[0] is None
        assert isinstance(results[1], SettledElsewhere) and results[1].how == "named", results
    async with sessions() as session:
        ordinary_count = await session.scalar(
            select(func.count())
            .select_from(LeadIntakeRecord)
            .where(LeadIntakeRecord.tenant_id == tenant.id)
        )
        hold_count = await session.scalar(
            select(func.count())
            .select_from(LeadNamedHold)
            .where(LeadNamedHold.tenant_id == tenant.id)
        )
        assert ordinary_count + hold_count == 1


async def test_downgrade_refuses_undelivered_named_holds_before_dropping(
    ddl_engine: AsyncEngine,
) -> None:
    migration = load_migration("named_mail_holds")
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="downgrade"
    )

    # A fresh-schema test contains ORM tables but not migration triggers.
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, source, "legal")

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()

    with pytest.raises(RuntimeError, match="undelivered"):
        async with ddl_engine.begin() as connection:
            await connection.run_sync(downgrade)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 1


@pytest.mark.parametrize("last_state", ["sending", "refused"])
async def test_downgrade_checks_each_delivery_and_keeps_tombstones(
    ddl_engine: AsyncEngine, last_state: str
) -> None:
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="downgrade"
    )
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8", "10")}))
    await store.capture_named_hold(config, source, "legal")
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadNamedHold)
            .where(LeadNamedHold.tenant_id == tenant.id)
            .values(deliveries={"8": {"state": "sent"}, "10": {"state": last_state}})
        )

    def downgrade(connection: Connection) -> None:
        with Operations.context(MigrationContext.configure(connection)):
            load_migration("named_mail_holds").downgrade()

    if last_state == "sending":
        with pytest.raises(RuntimeError, match="undelivered"):
            async with ddl_engine.begin() as connection:
                await connection.run_sync(downgrade)
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 1
    else:
        async with ddl_engine.begin() as connection:
            await connection.run_sync(downgrade)
        async with sessions() as session:
            assert (
                await session.scalar(
                    text("SELECT to_regclass(current_schema() || '.lead_named_holds')")
                )
                is None
            )
            ledger = await session.scalar(
                select(LeadMailboxMessageRecord).where(
                    LeadMailboxMessageRecord.tenant_id == tenant.id,
                    LeadMailboxMessageRecord.source_digest == store.digest_of(source),
                )
            )
            assert (
                ledger is not None and ledger.disposition == "expired" and ledger.intake_id is None
            )


async def test_downgrade_waits_for_an_overlapping_capture(ddl_engine: AsyncEngine) -> None:
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    pause_name = f"pause_named_hold_{uuid4().hex}"
    pause_key = uuid4().int % (2**63 - 1)
    capture: asyncio.Task[object] | None = None
    rollback: asyncio.Task[None] | None = None
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
        await connection.execute(
            text(f"""
            CREATE FUNCTION "{pause_name}"() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              PERFORM pg_advisory_xact_lock({pause_key});
              RETURN NEW;
            END $$
        """)
        )
        await connection.execute(
            text(f"""
            CREATE TRIGGER "{pause_name}" BEFORE INSERT ON lead_named_holds
            FOR EACH ROW EXECUTE FUNCTION "{pause_name}"()
        """)
        )
    try:
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="race"
        )
        migration = load_migration("named_mail_holds")

        def downgrade(connection: Connection) -> None:
            with Operations.context(MigrationContext.configure(connection)):
                migration.downgrade()

        downgrade_ready = asyncio.Event()
        downgrade_pid: int | None = None

        async def run_downgrade() -> None:
            nonlocal downgrade_pid
            async with ddl_engine.begin() as connection:
                downgrade_pid = await connection.scalar(text("SELECT pg_backend_pid()"))
                downgrade_ready.set()
                await connection.run_sync(downgrade)

        async with sessions() as blocker, blocker.begin():
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            await blocker.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": pause_key})
            await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
            capture = asyncio.create_task(store.capture_named_hold(config, source, "legal"))
            assert blocker_pid is not None
            await wait_for_pg_blocker(
                sessions, blocker=blocker_pid, work=capture, boundary="capture insert"
            )
            rollback = asyncio.create_task(run_downgrade())
            async with hang_limit("downgrade connection starts"):
                await downgrade_ready.wait()
            assert downgrade_pid is not None
            waiting: str | None = None

            async def downgrade_waiting() -> bool:
                nonlocal waiting
                async with sessions() as watcher:
                    waiting = await watcher.scalar(
                        text("""
                            SELECT query FROM pg_stat_activity
                            WHERE pid = :pid AND datname = current_database()
                              AND application_name = current_schema()
                              AND wait_event_type = 'Lock'
                              AND (
                                query LIKE 'LOCK TABLE lead_named_holds%'
                                OR query LIKE 'DROP TRIGGER%'
                                OR query LIKE 'DROP INDEX%'
                                OR query LIKE 'DROP TABLE%'
                              )
                            LIMIT 1
                        """),
                        {"pid": downgrade_pid},
                    )
                return waiting is not None

            assert await eventually(downgrade_waiting)
        assert waiting is not None
        assert waiting.startswith("LOCK TABLE lead_named_holds"), waiting
        assert capture is not None and rollback is not None
        async with hang_limit("capture finishes before downgrade checks"):
            await capture
            with pytest.raises(RuntimeError, match="undelivered"):
                await rollback
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 1
    finally:
        tasks = [task for task in (capture, rollback) if task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        async with ddl_engine.begin() as connection:
            await connection.execute(text(f'DROP FUNCTION IF EXISTS "{pause_name}"() CASCADE'))


async def test_main_scanner_submit_and_health_cannot_expose_a_named_hold(
    ddl_engine: AsyncEngine,
) -> None:
    """Use main's selection and the migration guard against a captured row."""
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    before_public = await _main_public_selection(store)
    before_health = await store.health()
    before_list = await store.list(archive_due_only=True)
    before_notices = await due_lead_notices(sessions, store.fernet, now=datetime.now(UTC))
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="private-2"
    )
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
    await store.capture_named_hold(config, source, "legal")
    assert await _main_public_selection(store) == before_public
    assert await store.health() == before_health
    assert await store.list(archive_due_only=True) == before_list
    assert await due_lead_notices(sessions, store.fernet, now=datetime.now(UTC)) == before_notices
    digest = store.digest_of(source)

    assert await _main_seen_source(store, config, source.message_id), (
        "main must skip the unread mail before making a scan result"
    )
    new_ids = [
        message
        for message in [source.message_id]
        if not await _main_seen_source(store, config, message)
    ]
    assert new_ids == [], "main's scan result has no private message id or extra count"
    await _main_record_discovered(store, config, source.message_id)
    assert await store.waiting(config, [digest]) == set(), "main's next selection cannot decide it"
    assert await store.discovered_message(config, digest) is None
    assert await store.existing(source) is None, "main's decision retry has no ordinary record"
    assert not await store.list(archive_due_only=True), "main's archiver has no record"
    assert not await due_lead_notices(sessions, store.fernet, now=datetime.now(UTC))
    assert await _main_public_selection(store) == ({}, 0, 0, 0, 0, 0)
    health = await store.health()
    assert health["status_counts"] == {} and health["unclassified_count"] == 0
    assert health["failed_submits_last_day"] == 0
    async with sessions() as session, session.begin():
        inserted = await session.scalar(
            insert(LeadIntakeRecord)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                source_digest=digest,
                status="rejected",
                encrypted_payload=b"old release",
                created_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
                raw_expires_at=datetime.now(UTC) + timedelta(days=1),
                destination_guild_id="1",
                destination_channel_id="2",
            )
            .returning(LeadIntakeRecord.id)
        )
        assert inserted is None, "main's direct submit is stopped in the database"
        failed_insert = await session.scalar(
            insert(LeadIntakeFailure)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                at=datetime.now(UTC),
                source_digest=digest,
                reason="old_release_submit_refused",
            )
            .returning(LeadIntakeFailure.id)
        )
        assert failed_insert is None, "main's error path cannot put a reason in health"
    assert await store.health() == health, "the blocked old write leaves no public trace"
    await store.record_failure(source, "old_release_submit_refused")
    assert await store.health() == health, "main's ORM failure writer leaves no public trace"
    assert await _main_public_selection(store) == ({}, 0, 0, 0, 0, 0)
    await store.purge(datetime.now(UTC) + timedelta(days=91))
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        ledger = await session.scalar(
            select(LeadMailboxMessageRecord).where(LeadMailboxMessageRecord.tenant_id == tenant.id)
        )
        assert ledger is not None and ledger.disposition == "expired"


@pytest.mark.parametrize("disposition", ["expired", "discovered"])
async def test_guard_also_drops_a_direct_submit_of_ordinary_expired_undecided_mail(
    ddl_engine: AsyncEngine, disposition: str
) -> None:
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="old")
    await _main_record_discovered(store, config, source.message_id)
    digest = store.digest_of(source)
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == digest,
            )
            .values(
                disposition=disposition,
                encrypted_message_id=None,
                expires_at=datetime(1970, 1, 1, tzinfo=UTC),
            )
        )
    async with sessions() as session, session.begin():
        inserted = await session.scalar(
            insert(LeadIntakeRecord)
            .values(
                tenant_id=tenant.id,
                id=uuid4(),
                source_digest=digest,
                status="rejected",
                encrypted_payload=b"old",
                created_at=datetime.now(UTC),
                expires_at=datetime.now(UTC) + timedelta(days=1),
                raw_expires_at=datetime.now(UTC) + timedelta(days=1),
                destination_guild_id="1",
                destination_channel_id="2",
            )
            .returning(LeadIntakeRecord.id)
        )
        assert inserted is None
    async with sessions() as session:
        assert (
            await session.scalar(
                select(func.count())
                .select_from(LeadNamedHold)
                .where(LeadNamedHold.tenant_id == tenant.id)
            )
            == 0
        )


@pytest.mark.parametrize("entry", ["insert", "accept", "service"])
async def test_guard_checks_expiry_after_waiting_for_the_ledger_row(
    ddl_engine: AsyncEngine, entry: str
) -> None:
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="edge")
    await _main_record_discovered(store, config, source.message_id)
    digest = store.digest_of(source)
    # Ahead of this process's clock: only the guard's own clock passes the mail's expiry.
    early = datetime.now(UTC) + timedelta(hours=1)
    expiry = early + timedelta(microseconds=1)
    late = expiry + timedelta(microseconds=1)
    async with _guard_test_clock(sessions, early) as (clock_schema, clock_path):
        async with sessions() as session, session.begin():
            await session.execute(
                update(LeadMailboxMessageRecord)
                .where(
                    LeadMailboxMessageRecord.tenant_id == tenant.id,
                    LeadMailboxMessageRecord.source_digest == digest,
                )
                .values(expires_at=expiry)
            )

        async def database_clock() -> datetime:
            async with sessions() as watcher:
                await watcher.scalar(
                    text("SELECT set_config('search_path', :path, true)"),
                    {"path": clock_path},
                )
                instant = await watcher.scalar(text("SELECT clock_timestamp()"))
                assert instant is not None
                return instant

        waiter_ready = asyncio.Event()
        waiter_pid: int | None = None

        async def direct_submit() -> UUID | None:
            nonlocal waiter_pid
            async with sessions() as session, session.begin():
                await session.scalar(
                    text("SELECT set_config('search_path', :path, true)"),
                    {"path": clock_path},
                )
                waiter_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                waiter_ready.set()
                return await session.scalar(
                    insert(LeadIntakeRecord)
                    .values(
                        tenant_id=tenant.id,
                        id=uuid4(),
                        source_digest=digest,
                        status="rejected",
                        encrypted_payload=b"old",
                        created_at=datetime.now(UTC),
                        expires_at=datetime.now(UTC) + timedelta(days=1),
                        raw_expires_at=datetime.now(UTC) + timedelta(days=1),
                        destination_guild_id="1",
                        destination_channel_id="2",
                    )
                    .returning(LeadIntakeRecord.id)
                )

        async def before_decision(session: AsyncSession) -> None:
            nonlocal waiter_pid
            await session.scalar(
                text("SELECT set_config('search_path', :path, true)"), {"path": clock_path}
            )
            waiter_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            waiter_ready.set()

        async def submit() -> UUID | None:
            """The mail's record id; an entry that names its refusal raises it instead."""
            if entry == "insert":
                return await direct_submit()
            waiting = IntakeStore(
                sessions, store.fernet, store.tenant_id, before_decision=before_decision
            )
            if entry == "accept":
                submission = LeadSubmission(
                    source=source,
                    evidence=LeadEvidence(original_text="Please review this contract."),
                    classification="other",  # pyright: ignore[reportArgumentType]
                    opportunity_description="Review",
                    thread_title="Review",
                    thread_content="Review",
                    needs_person=True,
                )
                return (await waiting.accept(config, submission, "7")).id
            await store.configure(config, {"hubspot_access_token": "synthetic"})
            service = IntakeService(
                waiting,
                cast(IntakePorts, _DecisionPorts()),
                _allow_decision,
                authorize_read=_allow_read,
            )
            draft = LeadDraft(message_id=source.message_id, classification="needs_person")
            return (await service.decide(draft, "7")).id

        async with sessions() as blocker, blocker.begin():
            blocker_pid = await blocker.scalar(text("SELECT pg_backend_pid()"))
            locked = await blocker.scalar(
                select(LeadMailboxMessageRecord.source_digest)
                .where(
                    LeadMailboxMessageRecord.tenant_id == tenant.id,
                    LeadMailboxMessageRecord.source_digest == digest,
                )
                .with_for_update()
            )
            assert blocker_pid is not None and locked == digest
            work = asyncio.create_task(submit())
            try:
                async with hang_limit("submit reaches the ledger lock"):
                    await waiter_ready.wait()
                assert waiter_pid is not None
                await wait_for_pg_blocker(
                    sessions,
                    blocker=blocker_pid,
                    waiter=waiter_pid,
                    work=work,
                    boundary="the submit waits for the ledger lock",
                )
                assert await database_clock() < expiry, "the guard is blocked before retention ends"
                async with sessions() as session, session.begin():
                    await session.execute(
                        text(f'UPDATE "{clock_schema}".lead_test_clock SET instant = :instant'),
                        {"instant": late},
                    )
                assert await database_clock() > expiry, "retention ends before the lock is released"
            except BaseException:
                work.cancel()
                await asyncio.gather(work, return_exceptions=True)
                raise
        async with hang_limit("guard finishes after the ledger lock"):
            if entry == "insert":
                assert await work is None
            elif entry == "accept":
                with pytest.raises(SettledElsewhere) as settled:
                    await work
                assert settled.value.how == "other"
            else:
                with pytest.raises(SubmitRefused) as refused:
                    await work
                assert refused.value.code == "mail_already_settled"
                assert refused.value.passing is False
        async with sessions() as session:
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(LeadIntakeRecord)
                    .where(LeadIntakeRecord.tenant_id == tenant.id)
                )
                == 0
            )
    async with sessions() as session:
        assert (
            await session.scalar(
                text("SELECT 1 FROM pg_namespace WHERE nspname = :name"), {"name": clock_schema}
            )
            is None
        )


async def test_capture_refuses_expired_discovery_before_purge(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="old")
    await _main_record_discovered(store, config, source.message_id)
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
            .values(expires_at=datetime(1970, 1, 1, tzinfo=UTC))
        )
    async with sessions() as session:
        before = await session.scalar(
            select(LeadMailboxMessageRecord).where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
        )
        assert before is not None
        original = (
            before.disposition,
            before.expires_at,
            before.encrypted_message_id,
            before.mailbox_key,
        )
    with pytest.raises(ValueError, match="mail_already_settled"):
        await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
        await store.capture_named_hold(config, source, "legal")
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        after = await session.scalar(
            select(LeadMailboxMessageRecord).where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
        )
        assert after is not None
        assert (
            after.disposition,
            after.expires_at,
            after.encrypted_message_id,
            after.mailbox_key,
        ) == original


async def test_capture_checks_expiry_after_waiting_for_the_ledger_row(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    source = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="edge")
    await _main_record_discovered(store, config, source.message_id)
    instant = datetime.now(UTC)
    expiry = instant + timedelta(minutes=1)
    async with sessions() as session, session.begin():
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
            .values(expires_at=expiry)
        )
    async with sessions() as scanner, scanner.begin():
        blocker_pid = await scanner.scalar(text("SELECT pg_backend_pid()"))
        row = await scanner.scalar(
            select(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
            .with_for_update()
        )
        assert row is not None and blocker_pid is not None
        await store.set_policy(IntakePolicy(held_user_ids={"legal": ("8",)}))
        capture = asyncio.create_task(
            store.capture_named_hold(config, source, "legal", clock=lambda: instant)
        )

        async def waiting_on_scanner() -> bool:
            async with sessions() as watcher:
                return bool(
                    await watcher.scalar(
                        text("""
                            SELECT count(*) FROM pg_stat_activity
                            WHERE :pid = ANY(pg_blocking_pids(pid))
                        """),
                        {"pid": blocker_pid},
                    )
                )

        assert await eventually(waiting_on_scanner)
        assert instant < expiry
        instant += timedelta(minutes=2)
        assert instant > expiry
    with pytest.raises(ValueError, match="mail_already_settled"):
        await capture
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(LeadNamedHold)) == 0
        row = await session.scalar(
            select(LeadMailboxMessageRecord).where(
                LeadMailboxMessageRecord.tenant_id == tenant.id,
                LeadMailboxMessageRecord.source_digest == store.digest_of(source),
            )
        )
        assert row is not None and row.disposition == "discovered" and row.expires_at == expiry


class _DecisionPorts:
    """Only fetching is expected during these decisions."""

    def __init__(self) -> None:
        self.fetched: list[str] = []

    async def source(
        self, config: IntakeConfig, source: LeadSource, actor_id: str | None
    ) -> VerifiedSource:
        self.fetched.append(source.message_id)
        return VerifiedSource(source=source, text="Please review this contract.")


async def _allow_decision(access: IntakeAccess) -> None:
    pass


async def _allow_read(target: LeadReadTarget) -> None:
    pass


@pytest.fixture
async def decision_store(db_nullpool_engine: AsyncEngine, db_clean: None) -> IntakeStore:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    await store.configure(_config(), {"hubspot_access_token": "synthetic"})
    return store


@pytest.mark.parametrize(
    ("initial", "replacement", "expected_people"),
    [
        (("42",), ("43",), ["43"]),
        (("42",), (), []),
        ((), ("42",), []),
    ],
    ids=["replaced", "cleared", "named"],
)
async def test_policy_changes_while_a_workflow_decision_waits(
    decision_store: IntakeStore,
    initial: tuple[str, ...],
    replacement: tuple[str, ...],
    expected_people: list[str],
) -> None:
    store = decision_store
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": initial}))
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="contract"
    )
    await _main_record_discovered(store, config, source.message_id)
    before = await store.health()
    parked, release = asyncio.Event(), asyncio.Event()

    async def before_decision(_: AsyncSession) -> None:
        parked.set()
        await release.wait()

    guarded = IntakeStore(
        store.sessions, store.fernet, store.tenant_id, before_decision=before_decision
    )
    service = IntakeService(
        guarded, cast(IntakePorts, _DecisionPorts()), _allow_decision, authorize_read=_allow_read
    )
    draft = LeadDraft(source=source, classification="needs_person")
    async with asyncio.TaskGroup() as group:

        async def decide() -> IntakeRecord | NamedHoldReceipt | SubmitRefused:
            try:
                return await service.decide_in_step(draft, "7", "legal", config)
            except SubmitRefused as exc:
                return exc

        task = group.create_task(decide())
        try:
            async with hang_limit("decision reaches the write"):
                await parked.wait()
            await store.update_policy(
                lambda current: current.model_copy(update={"held_user_ids": {"legal": replacement}})
            )
        finally:
            release.set()
    outcome = task.result()
    assert await store.existing(source) is None
    async with store.sessions() as session:
        holds = list(await session.scalars(select(LeadNamedHold.recipient_ids)))
        disposition = await session.scalar(select(LeadMailboxMessageRecord.disposition))
    if expected_people:
        assert isinstance(outcome, NamedHoldReceipt)
        assert holds == [["43"]]
        assert disposition == "expired"
    else:
        assert isinstance(outcome, SubmitRefused)
        assert outcome.code == "policy_changed" and outcome.passing is True
        assert holds == []
        assert disposition == "discovered"
        assert await store.health() == before
        retried = await service.decide_in_step(draft, "7", "legal", config)
        if initial:
            assert isinstance(retried, IntakeRecord)
            assert retried.submission is not None and retried.submission.needs_person is True
            assert await store.existing(source) is not None
        else:
            assert isinstance(retried, NamedHoldReceipt)
            assert await store.existing(source) is None
            async with store.sessions() as session:
                assert list(await session.scalars(select(LeadNamedHold.recipient_ids))) == [["42"]]


async def test_accept_refuses_an_unnamed_hold_of_a_replaced_configuration(
    decision_store: IntakeStore,
) -> None:
    store = decision_store
    config, credentials = await store.configuration()
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="contract"
    )
    await store.configure(
        config.model_copy(
            update={"gmail_mailbox": "new@example.test", "revision": config.revision + 1}
        ),
        credentials,
    )
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="Please review this contract."),
        classification="other",  # pyright: ignore[reportArgumentType]
        opportunity_description="Review",
        thread_title="Review",
        thread_content="Review",
        needs_person=True,
    )
    with pytest.raises(PolicyChanged):
        await store.accept(config, submission, "7", unnamed_kind="legal")
    assert await store.existing(source) is None


async def test_accept_without_replay_names_the_record_another_call_stored(
    decision_store: IntakeStore,
) -> None:
    store = decision_store
    config, _ = await store.configuration()
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="contract"
    )
    submission = LeadSubmission(
        source=source,
        evidence=LeadEvidence(original_text="Please review this contract."),
        classification="other",  # pyright: ignore[reportArgumentType]
        opportunity_description="Review",
        thread_title="Review",
        thread_content="Review",
        needs_person=True,
    )
    first = await store.accept(config, submission, "7", replay=False)
    # A scan wrote the mail's ledger row late: the second call must still settle it.
    await _main_record_discovered(store, config, source.message_id)
    with pytest.raises(DecidedElsewhere) as elsewhere:
        await store.accept(config, submission, "8", replay=False)
    assert elsewhere.value.record.id == first.id
    async with store.sessions() as session:
        ledger = (
            await session.execute(
                select(LeadMailboxMessageRecord.intake_id, LeadMailboxMessageRecord.disposition)
            )
        ).one()
    assert ledger == (first.id, "rejected")
    assert (await store.accept(config, submission, "8")).id == first.id


@pytest.mark.parametrize("moment", ["before_service", "before_store"])
@pytest.mark.parametrize("change", ["workflow", "mailbox"])
@pytest.mark.parametrize(
    ("people", "kind"),
    [(("42",), "legal"), ((), "legal"), ((), None)],
    ids=["named", "unnamed", "ordinary"],
)
async def test_a_replaced_configuration_refuses_a_waiting_step_decision_for_now(
    decision_store: IntakeStore,
    people: tuple[str, ...],
    kind: str | None,
    change: str,
    moment: str,
) -> None:
    store = decision_store
    config, credentials = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": people}))
    source = LeadSource(
        kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="contract"
    )
    await _main_record_discovered(store, config, source.message_id)

    async def replace_configuration(_: AsyncSession | None = None) -> None:
        replaced = (
            {"workflow_id": uuid4()}
            if change == "workflow"
            else {"gmail_mailbox": "new@example.test"}
        )
        await store.configure(
            config.model_copy(update={**replaced, "revision": config.revision + 1}), credentials
        )

    if moment == "before_service":
        await replace_configuration()
    guarded = IntakeStore(
        store.sessions,
        store.fernet,
        store.tenant_id,
        before_decision=replace_configuration if moment == "before_store" else None,
    )
    service = IntakeService(
        guarded,
        cast(IntakePorts, _DecisionPorts()),
        _allow_decision,
        authorize_read=_allow_read,
        provenance=WorkflowExecution(uuid4(), uuid4()),
    )
    with pytest.raises(SubmitRefused) as refused:
        await service.decide_in_step(
            LeadDraft(source=source, classification="needs_person"), "7", kind, config
        )
    assert refused.value.code == "policy_changed" and refused.value.passing is True
    assert await store.existing(source) is None
    async with store.sessions() as session:
        assert list(await session.scalars(select(LeadNamedHold.recipient_ids))) == []
        assert await session.scalar(select(LeadMailboxMessageRecord.disposition)) == "discovered"


async def test_policy_update_waits_for_a_shared_row_lock(decision_store: IntakeStore) -> None:
    store = decision_store
    async with asyncio.TaskGroup() as group, store.sessions.begin() as session:
        await session.execute(select(LeadIntakeConfig.policy).with_for_update(read=True))
        holder = await session.scalar(text("SELECT pg_backend_pid()"))
        assert holder is not None
        task = group.create_task(
            store.update_policy(
                lambda current: current.model_copy(update={"owner_user_ids": ("400",)})
            )
        )
        await wait_for_pg_blocker(
            store.sessions, blocker=holder, work=task, boundary="policy edit waits for shared lock"
        )
    assert task.result().owner_user_ids == ("400",)


async def test_named_decision_waits_for_a_policy_write(decision_store: IntakeStore) -> None:
    store = decision_store
    config, _ = await store.configuration()
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("42",)}))
    draft = LeadDraft(message_id="contract", classification="needs_person")
    service = IntakeService(
        store, cast(IntakePorts, _DecisionPorts()), _allow_decision, authorize_read=_allow_read
    )
    async with asyncio.TaskGroup() as group, store.sessions.begin() as session:
        await session.execute(
            update(LeadIntakeConfig).values(policy={"held_user_ids": {"legal": ["43"]}})
        )
        holder = await session.scalar(text("SELECT pg_backend_pid()"))
        assert holder is not None
        task = group.create_task(service.decide_in_step(draft, "7", "legal", config))
        await wait_for_pg_blocker(
            store.sessions,
            blocker=holder,
            work=task,
            boundary="named decision waits for policy write",
        )
    assert isinstance(task.result(), NamedHoldReceipt)
    async with store.sessions() as session:
        assert list(await session.scalars(select(LeadNamedHold.recipient_ids))) == [["43"]]
    assert (
        await store.existing(
            LeadSource(
                kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="contract"
            )
        )
        is None
    )


async def test_overlapping_policy_edits_both_land(decision_store: IntakeStore) -> None:
    store = decision_store
    async with asyncio.TaskGroup() as group, store.sessions.begin() as session:
        await session.execute(select(LeadIntakeConfig.policy).with_for_update())
        holder = await session.scalar(text("SELECT pg_backend_pid()"))
        assert holder is not None
        first = group.create_task(
            store.update_policy(
                lambda current: current.model_copy(update={"owner_user_ids": ("400",)})
            )
        )
        second = group.create_task(
            store.update_policy(
                lambda current: current.model_copy(update={"held_user_ids": {"legal": ("42",)}})
            )
        )
        await wait_for_pg_blocker(
            store.sessions,
            blocker=holder,
            count=2,
            boundary="both policy edits wait for the policy lock",
        )
        assert not first.done() and not second.done()
    policy = await store.policy()
    assert policy.owner_user_ids == ("400",)
    assert policy.held_user_ids == {"legal": ("42",)}


async def test_settled_mail_without_a_record_has_one_submit_answer(
    ddl_engine: AsyncEngine,
) -> None:
    async with ddl_engine.begin() as connection:
        await connection.run_sync(_install_named_hold_migration)
    sessions = async_sessionmaker(ddl_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    config = _config()
    await store.configure(config, {"hubspot_access_token": "synthetic"})
    await store.set_policy(IntakePolicy(held_user_ids={"legal": ("42",)}))
    named = LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id="named")
    await store.capture_named_hold(config, named, "legal")
    await _main_record_discovered(store, config, "expired")
    async with store.sessions.begin() as session:
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(LeadMailboxMessageRecord.source_digest == store.source_digest(config, "expired"))
            .values(expires_at=datetime(1970, 1, 1, tzinfo=UTC))
        )
    before = await store.health()
    ports = _DecisionPorts()
    service = IntakeService(
        store, cast(IntakePorts, ports), _allow_decision, authorize_read=_allow_read
    )
    for message in ("named", "expired"):
        with pytest.raises(SubmitRefused) as refused:
            await service.submit(LeadDraft(message_id=message, classification="needs_person"), "7")
        assert refused.value.code == "mail_already_settled"
        assert refused.value.sentence == (
            "This mail has already been handled or has expired. Do not submit it again."
        )
        assert ports.fetched == []
        assert await store.health() == before
