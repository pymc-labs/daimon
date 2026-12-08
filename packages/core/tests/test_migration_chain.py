"""Exercise the canonical migration chain through real Alembic and PostgreSQL.

Main's branch (0132..0158) and the preview branch (0134..0167) both descend from
0131_usage_obs_tenant_idx; 0168 joins them and the last of the linear tail 0169.. is the
single head, read from the files. The ORM describes the head, so below the merge the
preview branch is compared without the objects main's branch changes.

An older head is compared without what later migrations added: the objects a fresh
database upgraded to HEAD has and one upgraded straight to the older head lacks
(`exempt_objects` over `reference_schemas`), never the database under test. A new
migration that only adds needs no entry here; one that drops or alters a compared object
still names it below.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import AsyncIterator, Collection, Mapping, Set
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from daimon.core._models import Base
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from sqlalchemy import (
    Column,
    Connection,
    ForeignKeyConstraint,
    Index,
    Text,
    UniqueConstraint,
    inspect,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

ROOT = Path(__file__).resolve().parents[3]


SCRIPTS = ROOT / "packages/core/alembic"


FORK = "0109_github_tokens_live_index"


MAIN = "0110_microsoft_accounts"


MAIN_HEAD = "0131_usage_obs_tenant_idx"


MAIN_SUCCESSORS = [
    "0111_turn_origin_foreign_sender",
    "0112_selfhosted_resources",
    "0113_selfhosted_skill_catalog",
    "0114_selfhosted_skill_pins",
    "0115_progress_plan_scopes",
    "0116_shared_channel_facts",
    "0117_agent_channel_memory_store",
    "0118_agent_backend_model",
    "0119_agent_owner_settings",
    "0120_mcp_token_surface",
    "0121_refused_turn_outcome",
    "0122_thread_provider_release",
    "0123_tenant_backends_explicit",
    "0128_fleet_run_end_notice",
    MAIN_HEAD,
]


PREVIOUS_HEAD = "0140_clear_legacy_routine_output"


LEAD_HEAD = "0141_lead_intake"


WATCH_HEAD = "0142_watches"


WATCH_POLLING = "0143_watch_polling"


SANDBOX_HEAD = "0144_routine_sandbox_tools"


RECRUITMENT_HEAD = "0145_recruitment"


REMOVAL_HEAD = "0146_remove_recruitment"


LONG_JOBS_HEAD = "0147_long_jobs"


ADMINS_HEAD = "0148_daimon_admins"


ROUTINES_HEAD = "0151_routine_claimed_slot"


COMPUTE_SESSIONS_HEAD = "0152_compute_sessions"


REPO_MEMORY_HEAD = "0154_repo_memory_state"


COMPUTE_TASKS_HEAD = "0155_compute_tasks"


WATCH_MCP_HEAD = "0156_watch_mcp_sources"


NOTICE_RECEIPTS_HEAD = "0157_watch_notice_receipts"


ROUTINE_SOURCE_HEAD = "0161_routine_source_id"


CREDENTIALS_HEAD = "0162_watch_credentials"


DELIVERY_HEAD = "0163_watch_delivery"


LIFETIME_CAPS_HEAD = "0164_watch_lifetime_caps"


AGENT_TOOLS_HEAD = "0165_agent_daimon_tools"


NOTICE_REFUSED_HEAD = "0166_watch_notice_refused"


PREVIEW_HEAD = "0167_cost_footer"


MERGE = "0168_merge_main_preview"


# Linear, oldest first, read from the files so a rechain never edits this test; the first
# sits on MERGE and the last is the single head.
SCRIPT = ScriptDirectory(str(SCRIPTS))
TAIL = tuple(r.revision for r in reversed(list(SCRIPT.iterate_revisions("heads", MERGE))))
HEAD = TAIL[-1]


# Main's branch after MAIN_HEAD, oldest first; it ends at one parent of MERGE.
MAIN_BRANCH = [
    "0132_thread_handoff_summary",
    "0133_backend_switch_cards",
    "0134_thread_binding_owner_kind",
    "0135_mcp_token_skill_bytes",
    "0139_tenant_ledger_estimate",
    "0140_fleet_run_cost_owed",
    "0141_remove_fleet",
    "0142_mux_account_erasure",
    "0143_agent_co_owners",
    "0144_mcp_token_purpose",
    "0145_turn_origin_message",
    "0146_isolated_fresh_start",
    "0147_agent_notices",
    "0148_web_people",
    "0149_web_chat",
    "0150_usage_agent_allowances",
    "0151_agent_drafts",
    "0152_web_invites",
    "0153_web_workspace_settings",
    "0154_web_audit_targets",
    "0155_web_oidc_tokens",
    "0156_workspace_members",
    "0157_web_node_tokens",
    "0158_usage_agent_backfill",
]


# Objects in the compared tables that main's branch adds or drops. The preview
# branch below MERGE has not run it, so its heads skip these.
MAIN_BRANCH_COLUMNS = {
    ("agent_backend_revision", "fleet_grant"),
    ("mcp_tokens", "skill_bytes_read"),
    ("mcp_tokens", "skill_calls"),
    ("mcp_tokens", "purpose"),
    ("turn_origins", "platform_channel_id"),
    ("turn_origins", "platform_message_id"),
}


MAIN_BRANCH_OBJECTS = {"ix_platform_principals_account_id", "usage_observation_binding_id_fkey"}


# The preview branch from FORK to PREVIEW_HEAD, the other parent of MERGE.
CHAIN = [
    MAIN,
    *MAIN_SUCCESSORS,
    "0134_cold_dm_agent",
    "0135_routine_dm_destination",
    "0136_unattended_turn_provenance",
    "0137_turn_attendance",
    "0138_origin_session_grants",
    "0139_thread_model_settings",
    PREVIOUS_HEAD,
    LEAD_HEAD,
    WATCH_HEAD,
    WATCH_POLLING,
    SANDBOX_HEAD,
    RECRUITMENT_HEAD,
    REMOVAL_HEAD,
    LONG_JOBS_HEAD,
    ADMINS_HEAD,
    "0149_context_provider_bindings",
    "0150_origin_human_invocation",
    ROUTINES_HEAD,
    COMPUTE_SESSIONS_HEAD,
    "0153_repo_memory",
    REPO_MEMORY_HEAD,
    COMPUTE_TASKS_HEAD,
    WATCH_MCP_HEAD,
    NOTICE_RECEIPTS_HEAD,
    "0158_watch_mcp_claim",
    ROUTINE_SOURCE_HEAD,
    CREDENTIALS_HEAD,
    DELIVERY_HEAD,
    LIFETIME_CAPS_HEAD,
    AGENT_TOOLS_HEAD,
    NOTICE_REFUSED_HEAD,
    PREVIEW_HEAD,
]


# Heads at which every compared table and column exists.
TOP = (PREVIEW_HEAD, *TAIL)


# Heads with the routine sandbox columns and history; from 0212 on they are unmapped, kept
# for the release still running during a deploy.
SANDBOX_HEADS = (SANDBOX_HEAD, RECRUITMENT_HEAD, REMOVAL_HEAD, LONG_JOBS_HEAD, ADMINS_HEAD, *TOP)


SANDBOX_COLUMNS = {
    "sandbox_tools_enabled",
    "sandbox_tools_set_by",
    "sandbox_tools_set_at",
    "sandbox_agent_id",
    "sandbox_agent_version",
    "sandbox_environment_id",
    "sandbox_environment_updated_at",
}


TABLES = {
    "agent_daimon_tool_allowlists",
    "compute_sessions",
    "repo_memory",
    "repo_memory_sessions",
    "compute_tasks",
    "watch_notice_receipts",
    "watch_credentials",
    "daimon_admins",
    "context_provider_bindings",
    "selfhosted_agents",
    "selfhosted_environments",
    "selfhosted_resource_operations",
    "thread_model_settings",
    "shared_channels",
    "agent_channel_memory_store",
    "agent_owner",
    "agent_backend_revision",
    "mcp_tokens",
    "turn_origins",
    "platform_principals",
    "tenant_access_policies",
    "usage_observation",
    "microsoft_user_tokens",
    "microsoft_sign_ins",
    "direct_message_policies",
    "routines",
    "lead_intake_configs",
    "lead_intakes",
    "lead_intake_effects",
    "lead_resolution_audit",
    "lead_mailbox_states",
    "lead_intake_executions",
    "lead_opportunities",
    "lead_mailbox_scans",
    "lead_mailbox_messages",
    "long_job",
    "long_job_policy",
    "long_job_policy_history",
    "long_job_cancel_audit",
    # Added by the web logins migration (0178).
    "web_logins",
    "web_login_accounts",
}


# The kinds compare_metadata reports that a migration adds to a table.
ObjectKind = Literal["column", "index", "unique_constraint", "foreign_key_constraint"]


# A reflected schema: table, then kind, then the names of that kind on the table. The ORM
# leaves unique constraints and foreign keys unnamed, so they are named as alembic matches
# them: a unique constraint by its sorted columns, a foreign key by its columns and its
# target's, paired in the constraint's order.
Schema = Mapping[str, Mapping[ObjectKind, Set[str]]]


# The older heads the tests compare, on the preview branch. Each is compared with what a
# fresh database upgraded to it has (`reference_schemas`), never with the database under
# test, so a path that loses an object HEAD still has cannot excuse the loss.
OLDER_HEADS = (
    PREVIOUS_HEAD,
    LEAD_HEAD,
    WATCH_POLLING,
    SANDBOX_HEAD,
    RECRUITMENT_HEAD,
    REMOVAL_HEAD,
    LONG_JOBS_HEAD,
    ADMINS_HEAD,
    PREVIEW_HEAD,
)


@dataclass(frozen=True, slots=True)
class SchemaObject:
    kind: ObjectKind
    table: str
    name: str


def exempt_objects(at_head: Schema, at_asserted: Schema) -> frozenset[SchemaObject]:
    """What the database at HEAD has and the database at the asserted head lacks."""
    return frozenset(
        SchemaObject(kind, table, name)
        for table, kinds in at_head.items()
        for kind, names in kinds.items()
        for name in names
        if name not in at_asserted.get(table, {}).get(kind, set())
    )


def _columns_name(columns: Collection[str]) -> str:
    return f"({', '.join(columns)})"


def _unique_name(columns: Collection[str]) -> str:
    return _columns_name(sorted(columns))


def _foreign_key_name(columns: Collection[str], target: str, targets: Collection[str]) -> str:
    return f"{_columns_name(columns)} -> {target}{_columns_name(targets)}"


def reflect_schema(connection: Connection) -> Schema:
    """The connected database's tables, as `exempt_objects` compares them."""
    inspector = inspect(connection)
    columns = inspector.get_multi_columns()
    indexes = inspector.get_multi_indexes()
    uniques = inspector.get_multi_unique_constraints()
    foreign_keys = inspector.get_multi_foreign_keys()
    return {
        key[1]: {
            "column": {column["name"] for column in columns[key]},
            "index": {index["name"] for index in indexes.get(key, []) if index["name"]},
            "unique_constraint": {
                _unique_name(unique["column_names"]) for unique in uniques.get(key, [])
            },
            "foreign_key_constraint": {
                _foreign_key_name(
                    fk["constrained_columns"], fk["referred_table"], fk["referred_columns"]
                )
                for fk in foreign_keys.get(key, [])
            },
        }
        for key in columns
    }


def schema_object(obj: object) -> SchemaObject | None:
    """An ORM object as `reflect_schema` names it; None for a kind no migration adds here."""
    if isinstance(obj, Column):
        return SchemaObject("column", obj.table.name, obj.name)
    if isinstance(obj, Index) and obj.table is not None and obj.name:
        return SchemaObject("index", obj.table.name, obj.name)
    if isinstance(obj, UniqueConstraint):
        columns = [column.name for column in obj.columns]
        return SchemaObject("unique_constraint", obj.table.name, _unique_name(columns))
    if isinstance(obj, ForeignKeyConstraint):
        name = _foreign_key_name(
            [element.parent.name for element in obj.elements],
            obj.referred_table.name,
            [element.column.name for element in obj.elements],
        )
        return SchemaObject("foreign_key_constraint", obj.table.name, name)
    return None


def is_added(
    added: frozenset[SchemaObject], obj: object, *, reflected: bool, compare_to: object
) -> bool:
    """Whether compare_metadata reports `obj` only because a later migration added it.

    alembic reports an addition with the ORM object and nothing to compare it to; an object
    it compares with an existing one is an alteration, which is never exempt.
    """
    return not reflected and compare_to is None and schema_object(obj) in added


def _config(scripts: Path, connection: Connection) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(scripts))
    config.set_main_option(
        "sqlalchemy.url",
        connection.engine.url.render_as_string(hide_password=False).replace("%", "%%"),
    )
    config.attributes["connection"] = connection
    return config


def _assert_head(
    connection: Connection,
    expected: str = HEAD,
    *,
    references: Mapping[str, Schema] | None = None,
) -> None:
    """Compare the database at `expected` with the ORM; an older head needs the references."""
    assert connection.scalar(text("SELECT version_num FROM alembic_version")) == expected
    added: frozenset[SchemaObject] = frozenset()
    if expected != HEAD:
        assert references is not None and expected in references, (
            f"{expected} is compared through its reference schema; list it in OLDER_HEADS"
        )
        added = exempt_objects(references[HEAD], references[expected])

    compared_tables = (
        TABLES
        if expected
        in (
            LEAD_HEAD,
            WATCH_HEAD,
            WATCH_POLLING,
            SANDBOX_HEAD,
            RECRUITMENT_HEAD,
            REMOVAL_HEAD,
            LONG_JOBS_HEAD,
            ADMINS_HEAD,
            *TOP,
        )
        else {name for name in TABLES if not name.startswith("lead_")}
    )
    if expected != HEAD:
        compared_tables = compared_tables - {"web_logins", "web_login_accounts"}
    else:
        # 0187 folds progress_plan_scopes (no longer modelled) into feature_values.
        compared_tables = compared_tables | {"feature_values"}
    if expected not in (LONG_JOBS_HEAD, ADMINS_HEAD, *TOP):
        compared_tables = {name for name in compared_tables if not name.startswith("long_job")}
    if expected not in TOP:
        compared_tables = compared_tables - {
            "agent_daimon_tool_allowlists",
            "context_provider_bindings",
            "compute_sessions",
            "repo_memory",
            "repo_memory_sessions",
            "compute_tasks",
            "watch_notice_receipts",
            "watch_credentials",
        }
    if expected not in (ADMINS_HEAD, *TOP):
        compared_tables = compared_tables - {"daimon_admins"}

    def include_name(name: str | None, kind: str, _parents: dict[str, str | None]) -> bool:
        return kind != "table" or name in compared_tables

    def include_object(
        obj: object,
        name: str | None,
        kind: str,
        reflected: bool,
        compare_to: object,
    ) -> bool:
        # Added since the asserted head: the older database has no such object to compare.
        if is_added(added, obj, reflected=reflected, compare_to=compare_to):
            return False
        if (
            kind == "column"
            and name
            in {
                "last_fired_slot",
                "last_finished_at",
                "last_finished_claim_at",
                "handback_paused_at",
                "handback_enabled",
                "handback_next_fire_at",
                "seeded_after",
                "source_routine_id",
                "internal_routine_id",
                "cost_footer",
            }
            and expected not in TOP
        ):
            return False
        # 0187: tenants loses cost_footer; the scope index goes.
        if kind == "index" and name == "ix_progress_plan_scopes_parent":
            return False
        if expected != HEAD and kind == "column" and name == "cost_footer":
            return False
        # Altered or dropped since the older heads, which the derived set does not cover:
        # 0209 and 0239 make these columns nullable; 0237 drops the cancel audit's cascade.
        if expected != HEAD and (
            (
                kind == "column"
                and (getattr(getattr(obj, "table", None), "name", None), name)
                in {("thread_model_settings", "model"), ("lead_intake_executions", "routine_id")}
            )
            or (kind == "foreign_key_constraint" and name == "long_job_cancel_audit_id_fkey")
        ):
            return False
        # Added by the channel settings migration (0173), after PREVIEW_HEAD.
        if expected not in TAIL and (
            (kind == "column" and name == "made_in_channel_id")
            or (kind == "index" and name == "ix_progress_plan_scopes_parent")
            or (
                kind == "column"
                and name == "parent_id"
                and getattr(getattr(obj, "table", None), "name", None) == "progress_plan_scopes"
            )
        ):
            return False
        if (
            kind == "unique_constraint"
            and name in {"uq_routines_tenant_source_id", "uq_routines_tenant_internal_id"}
            and expected not in TOP
        ):
            return False
        if expected != HEAD:
            table = getattr(getattr(obj, "table", None), "name", None)
            if kind == "column" and (table, name) in MAIN_BRANCH_COLUMNS:
                return False
            if name in MAIN_BRANCH_OBJECTS:
                return False
        # Historical main retains these two objects for older readers, while
        # its ORM intentionally omits them. These retained objects
        # are outside the ORM metadata comparison.
        if reflected and kind == "index" and name == "mcp_tokens_account_idx":
            return False
        if reflected and kind == "column" and name == "is_external":
            return getattr(getattr(obj, "table", None), "name", None) != "turn_origins"
        if (
            kind == "column"
            and name in {"human_invocation", "memory_read_only"}
            and getattr(getattr(obj, "table", None), "name", None) == "turn_origins"
            and expected not in TOP
        ):
            return False
        # Unmapped at HEAD; checked below instead.
        if kind == "column" and name in SANDBOX_COLUMNS:
            return False
        return kind != "table" or name in compared_tables

    migration_context = MigrationContext.configure(
        connection, opts={"include_name": include_name, "include_object": include_object}
    )
    assert not compare_metadata(migration_context, Base.metadata)
    inspector = inspect(connection)
    constraints = {c["name"] for c in inspector.get_check_constraints("routines")}
    assert {"ck_routines_destination_kind", "ck_routines_dm_owner"} <= constraints
    routine_columns = {c["name"] for c in inspector.get_columns("routines")}
    if expected in SANDBOX_HEADS:
        assert routine_columns >= SANDBOX_COLUMNS, f"{expected} keeps the routine sandbox columns"
        # compare_metadata does not compare CHECK constraints.
        [via] = [
            c
            for c in inspector.get_check_constraints("routine_sandbox_history")
            if c["name"] == "ck_routine_sandbox_history_via"
        ]
        assert all(f"'{name}'" in via["sqltext"] for name in ("mcp", "cli", "edit"))
    # The usage table retains legacy repair columns intentionally absent from
    # the ORM. Compare only the two columns introduced by this chain.
    usage_columns = {c["name"]: c for c in inspector.get_columns("usage_reconcile_progress")}
    for name in ("unattended_turn_event_id", "unattended_rules_channel_id"):
        assert isinstance(usage_columns[name]["type"], Text)
        assert usage_columns[name]["nullable"]
    connection.commit()


def test_authoritative_chain() -> None:
    assert SCRIPT.get_heads() == [HEAD]
    assert (SCRIPTS / "head.txt").read_text().strip() == HEAD, "head.txt names the head"
    for start, branch in ((FORK, CHAIN), (MAIN_HEAD, MAIN_BRANCH)):
        parent = start
        for revision in branch:
            node = SCRIPT.get_revision(revision)
            assert node is not None and node.down_revision == parent
            assert Path(node.path).stem == revision
            parent = revision
    parent = MERGE
    for revision in TAIL:
        node = SCRIPT.get_revision(revision)
        assert node is not None and node.down_revision == parent
        assert Path(node.path).stem == revision
        parent = revision
    merge = SCRIPT.get_revision(MERGE)
    assert merge is not None
    assert set(merge.down_revision or ()) == {MAIN_BRANCH[-1], PREVIEW_HEAD}
    # Both branches are whole and nothing else joins them.
    below = {revision.revision for revision in SCRIPT.iterate_revisions(MERGE, MAIN_HEAD)}
    preview = CHAIN[CHAIN.index(MAIN_HEAD) + 1 :]
    assert below == {MERGE, *MAIN_BRANCH, *preview}


@pytest.fixture
async def migration_database(db_preflight: DatabasePreflight) -> AsyncIterator[AsyncEngine]:
    """An owned empty database, independent of the ORM-based shared fixtures."""
    async with _owned_database(db_preflight) as engine:
        yield engine


@pytest.fixture(scope="module")
async def reference_schemas(db_preflight: DatabasePreflight) -> Mapping[str, Schema]:
    """Each older head's schema and HEAD's, from a database no test exercises.

    The older heads are one line of the preview branch, so a single fresh database
    upgraded through them in order, then to HEAD, has at each stop what a database
    upgraded straight there has.
    """
    async with _owned_database(db_preflight) as engine, engine.connect() as connection:

        def upgrade(sync: Connection) -> dict[str, Schema]:
            config = _config(SCRIPTS, sync)
            schemas: dict[str, Schema] = {}
            for revision in (*sorted(OLDER_HEADS, key=CHAIN.index), HEAD):
                command.upgrade(config, revision)
                schemas[revision] = reflect_schema(sync)
                # Reflecting began a transaction; the next upgrade must own its own.
                sync.commit()
            return schemas

        return await connection.run_sync(upgrade)


@asynccontextmanager
async def _owned_database(db_preflight: DatabasePreflight) -> AsyncIterator[AsyncEngine]:
    database = f"daimon_test_nc_migration_{os.getpid()}_{secrets.token_hex(4)}"
    admin = build_test_engine(db_preflight.url, db_preflight.schema)
    require_owned_sessionmaker(admin)
    async with admin.connect() as connection:
        connection = await connection.execution_options(isolation_level="AUTOCOMMIT")
        await connection.execute(text(f'CREATE DATABASE "{database}"'))
    url = make_url(db_preflight.url).set(database=database).render_as_string(hide_password=False)
    engine = build_test_engine(url, "public")
    require_owned_sessionmaker(engine)
    try:
        yield engine
    finally:
        await engine.dispose()
        try:
            async with admin.connect() as connection:
                connection = await connection.execution_options(isolation_level="AUTOCOMMIT")
                await connection.execute(text(f'DROP DATABASE "{database}" WITH (FORCE)'))
        finally:
            await admin.dispose()


@pytest.mark.parametrize("start", ["fresh", MAIN])
async def test_deployed_upgrade_and_downgrade_paths(
    migration_database: AsyncEngine,
    reference_schemas: Mapping[str, Schema],
    start: str,
) -> None:
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            if start != "fresh":
                command.upgrade(config, start)
                sync.execute(
                    text(
                        "INSERT INTO tenants (platform, external_id) "
                        "VALUES ('discord', 'migration-test')"
                    )
                )
                sync.execute(
                    text(
                        "INSERT INTO microsoft_user_tokens "
                        "(tenant_id, user_id, encrypted_refresh_token, scopes, created_at, updated_at) "
                        "SELECT id, 'owner', decode('cafe', 'hex'), 'scope', now(), now() FROM tenants"
                    )
                )
                sync.commit()
            command.upgrade(config, PREVIOUS_HEAD)
            _assert_head(sync, PREVIOUS_HEAD, references=reference_schemas)
            if start == MAIN:
                assert sync.scalar(
                    text("SELECT encrypted_refresh_token FROM microsoft_user_tokens")
                ) == bytes.fromhex("cafe")
            sync.commit()
            # A repeat upgrade is a no-op.
            command.upgrade(config, PREVIOUS_HEAD)
            _assert_head(sync, PREVIOUS_HEAD, references=reference_schemas)
            # Each new revision reverses, including Microsoft's tables.
            for target in reversed(
                [MAIN_HEAD, *CHAIN[CHAIN.index(MAIN_HEAD) + 1 : CHAIN.index(PREVIOUS_HEAD) + 1]]
            ):
                command.downgrade(config, target)
                assert sync.scalar(text("SELECT version_num FROM alembic_version")) == target
                inspector = inspect(sync)
                if target == "0135_routine_dm_destination":
                    assert "unattended_turn_event_id" not in {
                        c["name"] for c in inspector.get_columns("usage_reconcile_progress")
                    }
                if target == "0134_cold_dm_agent":
                    assert "source_provenance_known" not in {
                        c["name"] for c in inspector.get_columns("routines")
                    }
                if target == MAIN_HEAD:
                    assert "dm_agent_name" not in {
                        c["name"] for c in inspector.get_columns("direct_message_policies")
                    }
                    assert inspector.has_table("microsoft_user_tokens")
                if target == FORK:
                    assert not inspector.has_table("microsoft_user_tokens")
                    assert not inspector.has_table("microsoft_sign_ins")
                sync.commit()
            command.upgrade(config, LEAD_HEAD)
            _assert_head(sync, LEAD_HEAD, references=reference_schemas)
            with pytest.raises(NotImplementedError, match="retention/export"):
                command.downgrade(config, PREVIOUS_HEAD)
            _assert_head(sync, LEAD_HEAD, references=reference_schemas)
            command.upgrade(config, SANDBOX_HEAD)
            _assert_head(sync, SANDBOX_HEAD, references=reference_schemas)
            assert (
                sync.scalar(text("SELECT enabled FROM watch_controls WHERE scope = 'global'"))
                is False
            )
            sync.commit()
            # The sandbox opt-in reverses; the watch evidence below it does not.
            command.downgrade(config, WATCH_POLLING)
            _assert_head(sync, WATCH_POLLING, references=reference_schemas)
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, LEAD_HEAD)
            _assert_head(sync, WATCH_POLLING, references=reference_schemas)
            command.upgrade(config, RECRUITMENT_HEAD)
            _assert_head(sync, RECRUITMENT_HEAD, references=reference_schemas)
            with pytest.raises(NotImplementedError, match="Recruitment evidence"):
                command.downgrade(config, SANDBOX_HEAD)
            _assert_head(sync, RECRUITMENT_HEAD, references=reference_schemas)
            command.upgrade(config, LONG_JOBS_HEAD)
            _assert_head(sync, LONG_JOBS_HEAD, references=reference_schemas)
            with pytest.raises(NotImplementedError, match="long-job execution evidence"):
                command.downgrade(config, RECRUITMENT_HEAD)
            _assert_head(sync, LONG_JOBS_HEAD, references=reference_schemas)
            # Exercise reversible revisions before the retained Fly evidence.
            command.upgrade(config, ROUTINES_HEAD)
            assert sync.scalar(text("SELECT version_num FROM alembic_version")) == ROUTINES_HEAD
            principal = next(
                col
                for col in inspect(sync).get_columns("turn_origins")
                if col["name"] == "human_invocation"
            )
            assert principal["nullable"] is True
            assert principal["default"] is None
            command.downgrade(config, ADMINS_HEAD)
            _assert_head(sync, ADMINS_HEAD, references=reference_schemas)
            assert not inspect(sync).has_table("context_provider_bindings")
            with pytest.raises(NotImplementedError, match="Delegation audit history"):
                command.downgrade(config, LONG_JOBS_HEAD)
            _assert_head(sync, ADMINS_HEAD, references=reference_schemas)
            command.upgrade(config, COMPUTE_SESSIONS_HEAD)
            with pytest.raises(NotImplementedError, match="Retain compute ownership records"):
                command.downgrade(config, ROUTINES_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == COMPUTE_SESSIONS_HEAD
            command.upgrade(config, COMPUTE_TASKS_HEAD)
            with pytest.raises(NotImplementedError, match="Retain compute task records"):
                command.downgrade(config, REPO_MEMORY_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == COMPUTE_TASKS_HEAD
            command.upgrade(config, NOTICE_RECEIPTS_HEAD)
            command.downgrade(config, WATCH_MCP_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == WATCH_MCP_HEAD
            assert not inspect(sync).has_table("watch_notice_receipts")
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, COMPUTE_TASKS_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == WATCH_MCP_HEAD
            command.upgrade(config, CREDENTIALS_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == CREDENTIALS_HEAD
            # 0162 drops the owner watch keys and the form kind that collects them.
            command.downgrade(config, ROUTINE_SOURCE_HEAD)
            version = sync.scalar(text("SELECT version_num FROM alembic_version"))
            assert version == ROUTINE_SOURCE_HEAD
            assert not inspect(sync).has_table("watch_credentials")
            command.downgrade(config, "0158_watch_mcp_claim")
            assert (
                sync.scalar(text("SELECT version_num FROM alembic_version"))
                == "0158_watch_mcp_claim"
            )
            # 0158 keeps watch history: no downgrade past it.
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, NOTICE_RECEIPTS_HEAD)
            command.upgrade(config, PREVIEW_HEAD)
            _assert_head(sync, PREVIEW_HEAD, references=reference_schemas)
            # 0163 and 0164 keep watch history: no downgrade past them.
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, DELIVERY_HEAD)
            _assert_head(sync, PREVIEW_HEAD, references=reference_schemas)
            # A preview deployment takes main's branch and the merge.
            command.upgrade(config, HEAD)
            _assert_head(sync)

        await connection.run_sync(exercise)


async def test_main_deployment_upgrades_to_the_merged_head(
    migration_database: AsyncEngine,
) -> None:
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            command.upgrade(config, MAIN_BRANCH[-1])
            assert sync.scalar(text("SELECT version_num FROM alembic_version")) == MAIN_BRANCH[-1]
            sync.commit()
            command.upgrade(config, HEAD)
            _assert_head(sync)

        await connection.run_sync(exercise)


async def test_an_older_head_that_lost_a_column_fails(
    migration_database: AsyncEngine, reference_schemas: Mapping[str, Schema]
) -> None:
    """A path that loses a column HEAD still has is not excused by the exemption."""
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            command.upgrade(_config(SCRIPTS, sync), PREVIOUS_HEAD)
            # 0134 added it; a faulty downgrade and upgrade could leave it out.
            sync.execute(text("ALTER TABLE direct_message_policies DROP COLUMN dm_agent_name"))
            sync.commit()
            with pytest.raises(AssertionError, match="dm_agent_name"):
                _assert_head(sync, PREVIOUS_HEAD, references=reference_schemas)

        await connection.run_sync(exercise)


RECRUITMENT_TABLES = {
    "recruitment_threads",
    "recruitment_messages",
    "recruitment_outbox",
}


def _recruitment_catalog(connection: Connection) -> dict[str, object]:
    inspector = inspect(connection)
    return {
        table: {
            "columns": [
                (column["name"], str(column["type"]), column["nullable"], column["default"])
                for column in inspector.get_columns(table)
            ],
            "primary_key": inspector.get_pk_constraint(table),
            "foreign_keys": inspector.get_foreign_keys(table),
            "unique_constraints": inspector.get_unique_constraints(table),
            "indexes": inspector.get_indexes(table),
            "acl": connection.scalar(
                text("SELECT relacl::text FROM pg_class WHERE oid = to_regclass(:table)"),
                {"table": table},
            ),
        }
        for table in sorted(RECRUITMENT_TABLES)
    }


def _assert_recruitment_removed(connection: Connection) -> None:
    assert not RECRUITMENT_TABLES & set(inspect(connection).get_table_names())
    # No child indexes, constraints or ACL-bearing relations may survive.
    assert not connection.scalar(
        text(
            "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace "
            "AND (relname LIKE 'recruitment_%' OR relname LIKE 'uq_recruitment_%')"
        )
    )
    assert not connection.scalar(
        text("SELECT count(*) FROM pg_constraint WHERE conname LIKE '%recruitment%'")
    )


@pytest.mark.parametrize("populated", [False, True], ids=["fresh", "populated-0145"])
async def test_remove_recruitment_roundtrip(
    migration_database: AsyncEngine, reference_schemas: Mapping[str, Schema], populated: bool
) -> None:
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            before: dict[str, object] = {}
            if populated:
                command.upgrade(config, "0145_recruitment")
                before = _recruitment_catalog(sync)
                sync.execute(
                    text(
                        "INSERT INTO tenants (platform, external_id) VALUES ('discord', 'staffing')"
                    )
                )
                sync.execute(
                    text(
                        "INSERT INTO recruitment_threads "
                        "(tenant_id, thread_id, parent_id, phase, revision, encrypted_state, "
                        "raw_expires_at, expires_at) "
                        "SELECT id, 'thread', 'parent', 'open', 'v1', decode('cafe', 'hex'), "
                        "now(), now() FROM tenants"
                    )
                )
                sync.execute(
                    text(
                        "INSERT INTO recruitment_messages "
                        "(tenant_id, thread_id, message_id, raw_expires_at, observed_at, "
                        "source_channel_id, needs_enrichment, deleted, revision, encrypted_source) "
                        "SELECT id, 'thread', 'message', now(), now(), 'parent', false, false, "
                        "'v1', decode('cafe', 'hex') FROM tenants"
                    )
                )
                sync.execute(
                    text(
                        "INSERT INTO recruitment_outbox "
                        "(tenant_id, id, thread_id, revision, stable_key, state, encrypted_request) "
                        "SELECT id, 'intent', 'thread', 'v1', 'key', 'pending', "
                        "decode('cafe', 'hex') FROM tenants"
                    )
                )
                for table in RECRUITMENT_TABLES:
                    assert sync.scalar(text(f"SELECT count(*) FROM {table}")) == 1
                sync.commit()
            command.upgrade(config, REMOVAL_HEAD)
            _assert_head(sync, REMOVAL_HEAD, references=reference_schemas)
            _assert_recruitment_removed(sync)
            command.downgrade(config, "0145_recruitment")
            assert (
                sync.scalar(text("SELECT version_num FROM alembic_version")) == "0145_recruitment"
            )
            if populated:
                assert _recruitment_catalog(sync) == before
                assert (
                    sync.scalar(text("SELECT count(*) FROM tenants WHERE external_id = 'staffing'"))
                    == 1
                )
            for table in RECRUITMENT_TABLES:
                assert sync.scalar(text(f"SELECT count(*) FROM {table}")) == 0
                # PUBLIC and detector roles remain unable to read restored evidence.
                assert not sync.scalar(
                    text(
                        "SELECT count(*) FROM pg_class c, aclexplode(c.relacl) a "
                        "LEFT JOIN pg_roles r ON r.oid = a.grantee "
                        "WHERE c.oid = to_regclass(:table) "
                        "AND (a.grantee = 0 OR r.rolname IN "
                        "('daimon_sidecar', 'daimon_watch_ingress_owner'))"
                    ),
                    {"table": table},
                )
            sync.commit()
            command.upgrade(config, REMOVAL_HEAD)
            _assert_recruitment_removed(sync)

        await connection.run_sync(exercise)
