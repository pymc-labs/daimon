"""Exercise the canonical migration chain through real Alembic and PostgreSQL.

Main's branch (0132..0158) and the preview branch (0134..0167) both descend from
0131_usage_obs_tenant_idx; 0168 joins them and the last of the linear tail 0169.. is the
single head, read from the files. The ORM describes the head, so below the merge the
preview branch is compared without the objects main's branch changes.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from daimon.core._models import Base, WriteProof
from daimon.testing.db import DatabasePreflight, build_test_engine, require_owned_sessionmaker
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import (
    JSON,
    CheckConstraint,
    Connection,
    Text,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from scripts.rechain_migrations import migration_hash_errors

from .factories.write_proofs import proof_evidence, proof_values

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


# Columns added after the continuation migration; heads below HEAD skip them.
AFTER_MERGE_COLUMNS = {
    ("routines", "private"),
    ("lead_intake_executions", "tools_digest"),
    ("watches", "last_fired_at"),
    ("long_job", "cost_estimated"),
    ("direct_message_conversations", "updated_at"),
    ("turn_origins", "helper_of"),
    ("turn_origins", "serves_helpers"),
    ("turn_origins", "direct_mention_message_id"),
    ("turn_origins", "lease_holder"),
    ("turn_origins", "lease_fence"),
    ("turn_origins", "door_release_revision"),
    ("turn_origins", "direct_mention_user_id"),
    ("turn_origins", "door_release_evidence"),
    ("turn_origins", "private_answer_withheld"),
    ("turn_origins", "hosted_receivers"),
    ("mcp_tokens", "client"),
    ("thread_model_settings", "provider"),
    ("thread_model_settings", "effort"),
    ("thread_model_settings", "model"),
    ("thread_model_settings", "agent_id"),
    ("usage_observation", "provider"),
    ("usage_observation", "observed_at"),
    ("routines", "delivery_hold"),
    ("routines", "owner_notice"),
    ("routines", "last_problem"),
    ("routines", "last_problem_claim_at"),
    ("lead_intake_executions", "workflow_run_id"),
    ("lead_intake_executions", "routine_id"),
    ("lead_intake_executions", "routine_revision"),
    ("compute_tasks", "wait_until"),
    ("compute_sessions", "wake_turns"),
    ("mcp_tokens", "renewal_root"),
    ("mcp_tokens", "eval_item_id"),
    ("mcp_tokens", "renewed_until"),
    ("tenant_access_policies", "selfhosted_models"),
}
AFTER_MERGE_OBJECTS = {
    "ix_usage_observation_provider_observed_at",
    "ix_thread_sessions_tenant_last_turn",
    "ix_thread_sessions_tenant_session",
    "ix_credential_requests_closed_at",
    "ix_agent_posted_messages_tenant_posted",
    "ix_message_feedback_created_at",
    "ix_support_escalations_created_at",
    "ix_task_continuations_closed_at",
    "ix_long_job_finished_at",
    "ix_compute_tasks_finished_at",
    "ix_routines_last_finished_at",
    "ix_github_access_requests_updated_at",
    "ix_platform_channel_names_seen",
    "ix_channel_changes_at",
    "ix_web_audit_at",
    "ix_web_logins_created_at",
    "ix_web_threads_deleted_at",
    "ix_web_threads_tenant_updated",
    "ix_secret_shares_expires_at",
    "ix_long_job_cancel_audit_requested_at",
    "ix_dm_conversations_tenant_updated",
    "long_job_cancel_audit_id_fkey",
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


def _config(scripts: Path, connection: Connection) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(scripts))
    config.set_main_option(
        "sqlalchemy.url",
        connection.engine.url.render_as_string(hide_password=False).replace("%", "%%"),
    )
    config.attributes["connection"] = connection
    return config


def _assert_head(connection: Connection, expected: str = HEAD) -> None:
    assert connection.scalar(text("SELECT version_num FROM alembic_version")) == expected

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
        # 0298 lets `agent_owner` outlive its owner's account.
        compared_tables = compared_tables - {"web_logins", "web_login_accounts", "agent_owner"}
    else:
        # 0187 folds progress_plan_scopes (no longer modelled) into feature_values.
        compared_tables = compared_tables | {
            "feature_values",
            "discord_signed_evidence",
            "erasure_work",
            "door_offers",
            "company_data_changes",
            "company_data_switch",
            "file_grants",
            "file_grant_attempts",
        }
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
        _compare_to: object,
    ) -> bool:
        if kind == "column" and name == "contained" and expected != HEAD:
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
        # 0187: tenants gains feature_revision and loses cost_footer; the scope index goes.
        if kind == "index" and name == "ix_progress_plan_scopes_parent":
            return False
        if (
            expected != HEAD
            and kind == "column"
            and name
            in {
                "feature_revision",
                "cost_footer",
                "eval_key",
            }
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
        # Added by the routine names migration (0176), the head.
        if (
            expected != HEAD
            and kind == "column"
            and name == "name"
            and getattr(getattr(obj, "table", None), "name", None) == "routines"
        ):
            return False
        # Added by the lead intake migrations (0242 to 0245), the head.
        if (
            expected != HEAD
            and kind == "column"
            and (name, getattr(getattr(obj, "table", None), "name", None))
            in {
                ("discovered_at", "lead_mailbox_messages"),
                ("needs_person", "lead_intakes"),
                ("archive_due", "lead_intakes"),
                ("archive_tried_at", "lead_intakes"),
                ("policy", "lead_intake_configs"),
                ("execution_id", "lead_mailbox_scans"),
                ("execution_id", "lead_intakes"),
                ("route", "lead_intakes"),
            }
        ):
            return False
        # Added by the server skills migration (0179), the head.
        if (
            expected != HEAD
            and kind == "table"
            and name in {"server_skills", "server_skill_deployments", "agent_skill_follows"}
        ):
            return False
        # Added by the web logins migration (0178).
        if expected != HEAD and (
            (kind == "index" and name in {"ix_web_sessions_login", "ix_web_sessions_account"})
            or (
                kind == "column"
                and name == "login_id"
                and getattr(getattr(obj, "table", None), "name", None) == "web_sessions"
            )
        ):
            return False
        # Added by the invite files migration (0177).
        if (
            expected != HEAD
            and kind == "column"
            and name == "allow_files"
            and getattr(getattr(obj, "table", None), "name", None) == "web_invites"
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
            if kind == "column" and (table, name) in MAIN_BRANCH_COLUMNS | AFTER_MERGE_COLUMNS:
                return False
            if kind == "foreign_key_constraint" and any(
                (table, column.name) in AFTER_MERGE_COLUMNS for column in obj.columns
            ):
                return False
            if name in MAIN_BRANCH_OBJECTS | AFTER_MERGE_OBJECTS:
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
        if (
            kind == "column"
            and name in {"effort", "environment", "hosts"}
            and getattr(getattr(obj, "table", None), "name", None) == "agent_backend_revision"
            and expected != HEAD
        ):
            return False
        if (
            kind == "column"
            and name
            in {"self_helpers", "helper_key", "own_dm_reach", "reach_read", "public_thread"}
            and getattr(getattr(obj, "table", None), "name", None) == "turn_origins"
            and expected != HEAD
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
    if expected == HEAD:
        assert "ck_mcp_tokens_contained" in {
            check["name"] for check in inspector.get_check_constraints("mcp_tokens")
        }
        [offer_kind] = [
            c
            for c in inspector.get_check_constraints("door_offers")
            if c["name"] == "ck_door_offers_kind"
        ]
        assert all(f"'{name}'" in offer_kind["sqltext"] for name in ("file", "teams"))
        # `compare_metadata` ignores checks: compare their names and the values they allow.
        for table in (
            "company_data_changes",
            "company_data_switch",
            "file_grants",
            "file_grant_attempts",
        ):
            mapped = {
                str(c.name): set(re.findall(r"'(\w+)'", str(c.sqltext)))
                for c in Base.metadata.tables[table].constraints
                if isinstance(c, CheckConstraint)
            }
            stored = {
                str(c["name"]): set(re.findall(r"'(\w+)'", c["sqltext"]))
                for c in inspector.get_check_constraints(table)
            }
            assert mapped == stored and mapped, table
    # The usage table retains legacy repair columns intentionally absent from
    # the ORM. Compare only the two columns introduced by this chain.
    usage_columns = {c["name"]: c for c in inspector.get_columns("usage_reconcile_progress")}
    for name in ("unattended_turn_event_id", "unattended_rules_channel_id"):
        assert isinstance(usage_columns[name]["type"], Text)
        assert usage_columns[name]["nullable"]
    connection.commit()


def _assert_migration_hashes(scripts: Path) -> None:
    errors = migration_hash_errors(scripts / "hashes.txt")
    assert not errors, "\n".join(errors)


def test_applied_migration_files_are_unchanged() -> None:
    _assert_migration_hashes(SCRIPTS)


@pytest.mark.parametrize(
    ("name", "contents", "message"),
    [
        ("0001_base.py", b"# edited\n", r"Changed or missing: \['0001_base.py'\]"),
        ("0001_base.py", None, r"Changed or missing: \['0001_base.py'\]"),
        ("0002_new.py", b"# new\n", r"files without hashes: \['0002_new.py'\]"),
        ("hashes.txt", b"0" * 64 + b"  0001_base.py\n", "duplicate migration 0001_base.py"),
    ],
    ids=["edited", "missing", "unpinned", "duplicate"],
)
def test_applied_migration_hashes_reject_drift(
    tmp_path: Path, name: str, contents: bytes | None, message: str
) -> None:
    versions = tmp_path / "versions"
    versions.mkdir()
    base = versions / "0001_base.py"
    base.write_bytes(b"# applied\n")
    digest = hashlib.sha256(base.read_bytes()).hexdigest()
    manifest = tmp_path / "hashes.txt"
    manifest.write_text(f"{digest}  {base.name}\n", encoding="utf-8")
    _assert_migration_hashes(tmp_path)

    path = versions / name
    if name == manifest.name and contents is not None:
        manifest.write_bytes(contents + manifest.read_bytes())
    elif contents is None:
        path.unlink()
    else:
        path.write_bytes(contents)

    with pytest.raises(AssertionError, match=message):
        _assert_migration_hashes(tmp_path)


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
            _assert_head(sync, PREVIOUS_HEAD)
            if start == MAIN:
                assert sync.scalar(
                    text("SELECT encrypted_refresh_token FROM microsoft_user_tokens")
                ) == bytes.fromhex("cafe")
            sync.commit()
            # A repeat upgrade is a no-op.
            command.upgrade(config, PREVIOUS_HEAD)
            _assert_head(sync, PREVIOUS_HEAD)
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
            _assert_head(sync, LEAD_HEAD)
            with pytest.raises(NotImplementedError, match="retention/export"):
                command.downgrade(config, PREVIOUS_HEAD)
            _assert_head(sync, LEAD_HEAD)
            command.upgrade(config, SANDBOX_HEAD)
            _assert_head(sync, SANDBOX_HEAD)
            assert (
                sync.scalar(text("SELECT enabled FROM watch_controls WHERE scope = 'global'"))
                is False
            )
            sync.commit()
            # The sandbox opt-in reverses; the watch evidence below it does not.
            command.downgrade(config, WATCH_POLLING)
            _assert_head(sync, WATCH_POLLING)
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, LEAD_HEAD)
            _assert_head(sync, WATCH_POLLING)
            command.upgrade(config, RECRUITMENT_HEAD)
            _assert_head(sync, RECRUITMENT_HEAD)
            with pytest.raises(NotImplementedError, match="Recruitment evidence"):
                command.downgrade(config, SANDBOX_HEAD)
            _assert_head(sync, RECRUITMENT_HEAD)
            command.upgrade(config, LONG_JOBS_HEAD)
            _assert_head(sync, LONG_JOBS_HEAD)
            with pytest.raises(NotImplementedError, match="long-job execution evidence"):
                command.downgrade(config, RECRUITMENT_HEAD)
            _assert_head(sync, LONG_JOBS_HEAD)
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
            _assert_head(sync, ADMINS_HEAD)
            assert not inspect(sync).has_table("context_provider_bindings")
            with pytest.raises(NotImplementedError, match="Delegation audit history"):
                command.downgrade(config, LONG_JOBS_HEAD)
            _assert_head(sync, ADMINS_HEAD)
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
            _assert_head(sync, PREVIEW_HEAD)
            # 0163 and 0164 keep watch history: no downgrade past them.
            with pytest.raises(NotImplementedError, match="Watch evidence"):
                command.downgrade(config, DELIVERY_HEAD)
            _assert_head(sync, PREVIEW_HEAD)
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


@pytest.mark.parametrize("populated", [False, True], ids=["empty", "previous-head"])
async def test_write_proofs_upgrade_and_repeat(
    migration_database: AsyncEngine, populated: bool
) -> None:
    migration = load_migration("write_proofs")
    async with migration_database.connect() as connection:

        def exercise(sync: Connection) -> None:
            config = _config(SCRIPTS, sync)
            if populated:
                command.upgrade(config, migration.down_revision)
                tenant_id = sync.scalar(
                    text(
                        "INSERT INTO tenants (platform, external_id) VALUES ('discord', 'existing') "
                        "RETURNING id"
                    )
                )
                account_id = sync.scalar(
                    text(
                        "INSERT INTO accounts (tenant_id, role) VALUES (:tenant, 'admin') RETURNING id"
                    ),
                    {"tenant": tenant_id},
                )
                sync.commit()
            command.upgrade(config, HEAD)
            assert inspect(sync).has_table("write_proofs")
            if not populated:
                tenant_id = sync.scalar(
                    text(
                        "INSERT INTO tenants (platform, external_id) VALUES ('discord', 'existing') "
                        "RETURNING id"
                    )
                )
                account_id = sync.scalar(
                    text(
                        "INSERT INTO accounts (tenant_id, role) VALUES (:tenant, 'admin') RETURNING id"
                    ),
                    {"tenant": tenant_id},
                )
            proof = proof_values(tenant_id, account_id, uuid4())
            sync.execute(insert(WriteProof.__table__).values(proof))
            sync.commit()

            command.upgrade(config, HEAD)
            assert (
                sync.scalar(text("SELECT role FROM accounts WHERE id = :id"), {"id": account_id})
                == "admin"
            )
            assert (
                sync.scalar(
                    text("SELECT external_id FROM tenants WHERE id = :id"), {"id": tenant_id}
                )
                == "existing"
            )
            assert sync.execute(select(WriteProof.__table__)).mappings().one() == proof

        await connection.run_sync(exercise)


def _proof_catalog(sync: Connection, schema: str) -> tuple[object, ...]:
    inspector = inspect(sync)
    return (
        [
            (c["name"], str(c["type"]), c["nullable"])
            for c in inspector.get_columns("write_proofs", schema=schema)
        ],
        inspector.get_check_constraints("write_proofs", schema=schema),
        inspector.get_pk_constraint("write_proofs", schema=schema),
        inspector.get_unique_constraints("write_proofs", schema=schema),
        inspector.get_foreign_keys("write_proofs", schema=schema),
        inspector.get_indexes("write_proofs", schema=schema),
        sync.execute(
            text(
                "SELECT pg_get_triggerdef(oid), pg_get_functiondef(tgfoid) FROM pg_trigger "
                "WHERE tgrelid = to_regclass(format('%I.write_proofs', CAST(:schema AS text))) "
                "AND NOT tgisinternal ORDER BY tgname"
            ),
            {"schema": schema},
        ).all(),
    )


@pytest.mark.fresh_schema
async def test_write_proof_migration_constraints_and_model_parity(db_session: AsyncSession) -> None:
    migration = load_migration("write_proofs")
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    principal_id = uuid4()
    current = proof_values(tenant.id, account.id, principal_id)
    created = datetime(2026, 1, 15, tzinfo=UTC)
    answer, claim, uncertain = (created + timedelta(seconds=n) for n in (1, 2, 3))
    claimed = current | {
        "id": uuid4(),
        "run_id": uuid4(),
        "status": "claimed",
        "answered_at": answer,
        "claimed_at": claim,
        "card": {"posted": True, "message_ids": ["one", "two"]},
    }
    unconfirmed = claimed | {
        "status": "unconfirmed",
        "finished_at": uncertain,
        "unconfirmed_at": uncertain,
        "receipt": {"reason": "abandoned"},
    }
    table = WriteProof.__table__

    def exercise(sync: Connection) -> None:
        schema = sync.scalar(text("SELECT current_schema()"))
        orm = _proof_catalog(sync, schema)
        assert [
            c["name"] for c in inspect(sync).get_columns("write_proofs", schema=schema)
        ] == list(current)

        with Operations.context(MigrationContext.configure(sync)):
            migration.downgrade()
            assert not inspect(sync).has_table("write_proofs", schema=schema)
            migration.upgrade()
            load_migration("connections").allow_by_rule()

        def refuses(values: dict[str, object], constraint: str) -> None:
            with pytest.raises(IntegrityError) as error, sync.begin_nested():
                sync.execute(insert(table).values(values))
            assert error.value.orig.__cause__.constraint_name == constraint

        sync.execute(insert(table).values(current))
        refuses(current | {"id": uuid4()}, "uq_write_proofs_decision")
        nested_source = proof_evidence(principal_id)
        nested_source["source"]["message_id"] = ["message"]
        for changes, constraint in (
            ({"status": "unknown"}, "states"),
            ({"answered_at": answer}, "states"),
            ({"status": "approved", "answered_at": answer}, "states"),
            ({"allowed_by": "other"}, "allowed_by"),
            ({"created_at": current["expires_at"]}, "chronology"),
            ({"receipt": {"text": "Premature"}}, "receipt"),
            ({"card": {"posted": True, "message_ids": []}}, "card"),
            ({"card": {"posted": False, "message_ids": [["one"]]}}, "card"),
            ({"evidence": proof_evidence(principal_id) | {"unknown": {}}}, "evidence"),
            ({"evidence": proof_evidence(principal_id) | {"source": {}}}, "evidence"),
            ({"evidence": nested_source}, "evidence"),
        ):
            refuses(
                current | {"id": uuid4(), "run_id": uuid4()} | changes,
                f"ck_write_proofs_{constraint}",
            )
        for group, field, invalid in (
            ("attachment", "upstream_url", "https://user:example@receiver.example/tools"),
            ("attachment", "relay_url", "https://receiver.example/tools?key=example"),
            ("execution", "attempt_digest", "A" * 42 + "B"),
            ("source", "principal_id", "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA"),
            ("execution", "recovery_deadline", "2026-02-30T00:00:00Z"),
        ):
            evidence = proof_evidence(principal_id)
            evidence[group][field] = invalid
            refuses(
                current | {"id": uuid4(), "run_id": uuid4(), "evidence": evidence},
                "ck_write_proofs_evidence",
            )
        approved_at_expiry = current | {
            "id": uuid4(),
            "run_id": uuid4(),
            "status": "approved",
            "answered_at": current["expires_at"],
            "card": {"posted": True, "message_ids": ["one"]},
        }
        refuses(approved_at_expiry, "ck_write_proofs_chronology")
        refuses(claimed | {"claimed_at": created}, "ck_write_proofs_chronology")
        refuses(claimed | {"claimed_at": current["expires_at"]}, "ck_write_proofs_chronology")
        refuses(unconfirmed | {"finished_at": None}, "ck_write_proofs_states")
        refuses(
            unconfirmed | {"finished_at": uncertain + timedelta(seconds=1)},
            "ck_write_proofs_chronology",
        )
        for receipt in (None, JSON.NULL, {"reason": None}, {"text": "x" * 1_048_576}):
            refuses(unconfirmed | {"receipt": receipt}, "ck_write_proofs_receipt")

        later = uncertain + timedelta(seconds=1)
        for status, receipt in (("done", {"text": "Done"}), ("failed", {"reason": "upstream"})):
            proof_id = uuid4()
            sync.execute(insert(table).values(unconfirmed | {"id": proof_id, "run_id": uuid4()}))
            target = update(table).where(table.c.id == proof_id)
            sync.execute(target.values(status=status, finished_at=later, receipt=receipt))
            for changed in (None, later):
                with pytest.raises(IntegrityError) as error, sync.begin_nested():
                    sync.execute(target.values(unconfirmed_at=changed))
                assert error.value.orig.__cause__.constraint_name == "ck_write_proofs_uncertainty"
            row = sync.execute(select(table).where(table.c.id == proof_id)).mappings().one()
            assert (row["status"], row["finished_at"], row["unconfirmed_at"]) == (
                status,
                later,
                uncertain,
            ), "a later result preserves the first uncertainty timestamp"
        assert _proof_catalog(sync, schema) == orm

        # A table can be restored while its trigger function remains in the schema.
        sync.execute(text("DROP TABLE write_proofs"))
        table.create(sync)
        assert _proof_catalog(sync, schema) == orm

    await db_session.run_sync(lambda session: exercise(session.connection()))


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
    migration_database: AsyncEngine, populated: bool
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
            _assert_head(sync, REMOVAL_HEAD)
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
