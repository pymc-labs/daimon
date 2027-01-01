"""Move every row keyed by one agent onto another, when an agent changes provider.

A conversion makes a new record with a new id (and so a new derived uuid). The
columns in `REKEYED` follow it so owner, threads, routines, memory, features and
grants carry over; `KEPT` names the rest and why they stay. The contract test
checks that every agent-id column in the metadata is in exactly one of the two.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Final

import structlog
from daimon.core._models import Base, ProviderBinding, ProviderBindingSlot, WriteProof
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ops_catalog import CATALOG, fingerprint_of
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.neutral_catalog import library_owner
from sqlalchemy import (
    Column,
    DateTime,
    Table,
    UniqueConstraint,
    and_,
    case,
    delete,
    exists,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement, TextClause

_log = structlog.get_logger(__name__)

REKEYED: Final[frozenset[tuple[str, str]]] = frozenset(
    {
        ("agent_channel_memory_store", "agent_id"),
        ("agent_chat_conversation", "agent_id"),
        ("agent_co_owners", "agent_id"),
        ("agent_creation_channels", "ma_agent_id"),
        ("agent_daimon_tool_allowlists", "agent_id"),
        ("agent_files", "agent_id"),
        ("agent_github_grant_drafts", "agent_id"),
        ("agent_github_grant_removals", "agent_id"),
        ("agent_github_grants", "agent_id"),
        ("agent_google_binding", "agent_id"),
        ("agent_mcp_credentials", "agent_id"),
        ("agent_memory_store", "agent_id"),
        ("agent_notices", "agent_id"),
        ("agent_owner", "agent_id"),
        ("agent_personal_memory_store", "agent_id"),
        ("agent_posted_messages", "agent_id"),
        ("agent_skill_follows", "agent_id"),
        ("agent_tool_rules", "agent_id"),
        ("artifact_versions", "agent_id"),
        ("artifacts", "agent_id"),
        ("coding_key_claims", "agent_id"),
        ("coding_key_claims", "ma_agent_id"),
        ("compute_sessions", "agent_id"),
        ("connection_consents", "agent_id"),
        ("connection_moves", "agent_id"),
        ("connection_run_asks", "agent_id"),
        ("connection_shares", "agent_id"),
        ("connector_tokens", "agent_id"),
        ("context_provider_bindings", "agent_id"),
        ("credential_requests", "agent_id"),
        ("credential_requests", "responder_agent_id"),
        ("credential_requests", "target_ma_agent_id"),
        ("feature_values", "agent_id"),
        ("github_access_requests", "agent_id"),
        ("github_access_requests", "ma_agent_id"),
        ("github_app_session_vaults", "agent_id"),
        ("github_connect_click_intents", "agent_id"),
        ("github_connect_click_intents", "agent_ma_id"),
        ("github_connect_click_intents", "origin_ma_agent_id"),
        ("github_connect_invitations", "agent_id"),
        ("github_connect_invitations", "agent_ma_id"),
        ("github_connect_invitations", "origin_ma_agent_id"),
        ("github_connect_requests", "agent_id"),
        ("github_grant_proposals", "agent_id"),
        ("github_issued_tokens", "agent_id"),
        # The switch-on epoch follows the agent's grants and conversations.
        ("github_person_switch", "agent_id"),
        ("github_router_sessions", "agent_id"),
        ("held_timers", "agent_id"),
        ("helper_asks", "helper_agent_id"),
        ("host_call_cards", "executing_agent_id"),
        ("host_call_cards", "executing_ma_agent_id"),
        ("long_job_policy", "agent_id"),
        # Monitoring follows the agent (feature_values moves), so its kept history must
        # too, or admins lose the past.
        ("monitored_events", "agent_id"),
        ("ops_events", "agent_id"),
        ("mcp_oauth_flows", "agent_id"),
        ("mcp_tokens", "agent_id"),
        ("pending_skill_adds", "ma_agent_id"),
        # Unsent framing follows its responder, or a same-agent recovery would
        # silently discard it after the agent's id changes.
        ("pending_carry_overs", "agent_id"),
        ("thread_model_settings", "agent_id"),
        ("routines", "agent_id"),
        # A pending reveal rechecks Secret sharing for the share's agent.
        ("secret_shares", "agent_id"),
        ("selfhosted_memory_stores", "agent_id"),
        # The agent whose rows a Space took over, and the listing it was prepared from.
        # Moved first (`_space_tables_first`), so a row the move re-keys finds its Space.
        ("space_agents", "agent_uuid"),
        ("space_agents", "ma_agent_id"),
        ("space_move_agents", "agent_uuid"),
        ("space_move_agents", "ma_agent_id"),
        ("spend_allowances", "agent_id"),
        ("task_continuations", "target_ma_agent_id"),
        ("tenant_github_repos", "scope_agent_id"),
        ("thread_agent_bindings", "configuration_target_ma_agent_id"),
        ("thread_agent_bindings", "responder_ma_agent_id"),
        ("thread_sessions", "ma_agent_id"),
        ("turn_origins", "configuration_target_ma_agent_id"),
        ("turn_origins", "responder_ma_agent_id"),
        # Per-agent spend caps read these; the agent keeps its month's spend.
        ("usage_events", "agent_id"),
        # The skill-repo ledger keys an agent's rows by its derived uuid (`_rekey_skill_ledger`).
        ("user_skills", "principal_id"),
        ("watches", "agent_id"),
        ("web_agent_grants", "agent_id"),
        ("web_invite_agents", "agent_id"),
        ("web_threads", "agent_id"),
        ("web_workspace_settings", "default_agent"),
    }
)

KEPT: Final[dict[tuple[str, str], str]] = {
    ("write_proofs", "agent_id"): "the agent that presented the original signed decision",
    ("agent_chat_conversation", "agent_revision"): (
        "what a conversation started on; a continue after the move answers that it changed"
    ),
    ("agent_chat_bundle", "agent_id"): "its handle names the old agent, refused as on Claude",
    ("door_offers", "agent_id"): "lives 30 minutes; the new agent asks the server again",
    ("file_grants", "agent_id"): "the person allowed the old agent; the new one asks again",
    ("company_data_calls", "agent_id"): "history",
    ("company_data_changes", "agent_id"): "a change that waits is refused; ask again",
    ("agent_backend_revision", "agent_id"): "the new record states its own provider",
    ("agent_versions", "agent_id"): "the old record's provider versions",
    ("agent_toolset_versions", "agent_id"): "the old record's versions; the new one counts its own",
    ("selfhosted_agent_versions", "agent_id"): "the Daimon record's own history",
    ("selfhosted_setups", "agent_id"): "the harness's own agent record, not a Daimon agent",
    ("agent_drafts", "agent_id"): "drafts were made against the old version",
    ("thread_model_consents", "agent_id"): "consent covered the old revision; dropped at the move",
    ("agent_tool_rule_history", "agent_id"): "history",
    ("long_job_policy_history", "agent_id"): "history",
    ("long_job", "agent_id"): "history; running jobs block the move",
    ("turn_outcomes", "agent_id"): "history",
    (
        "workflow_lanes",
        "agent_id",
    ): "the agent a run started on; the run finishes there",
    ("workflow_versions", "agent_tools"): "keyed by agent name",
    ("security_audit_events", "agent_id"): "audit trail",
    ("neutral_agent_revisions", "agent"): "per-account native catalog, keyed by name",
    ("channel_config_revision", "agent_backend_ref"): "a kept revision re-resolves by name",
}

# Names and versions follow the agent by name, so they never need a move.
_NOT_IDS: Final = ("agent_name", "agent_version")

# A principal column holds an agent's derived uuid where a ledger is kept per agent, so every
# one is checked too: those that hold only people, operations or the host are listed here.
_NOT_AGENT_PRINCIPALS: Final = frozenset(
    {
        ("erased_principal", "principal_id"),
        ("neutral_agent_revisions", "principal_id"),
        ("neutral_skill_versions", "principal_id"),
        ("operation", "principal_id"),
        ("principal_links", "cli_principal_id"),
        ("principal_links", "platform_principal_id"),
        ("selfhosted_resource_operations", "principal_id"),
    }
)

# Columns named for agent chat that describe a session (who drives it, which sends were
# recorded, where it came from) and hold no agent id. Listed exactly, so a later column is
# still checked.
_NOT_ID_COLUMNS: Final = frozenset(
    {
        ("usage_reconcile_progress", "agent_chat_signed_in"),
        ("usage_reconcile_progress", "agent_chat_sends"),
        ("usage_reconcile_progress", "agent_chat_recorded_send"),
        ("usage_reconcile_progress", "agent_chat_grant"),
        ("usage_reconcile_progress", "agent_chat_channel"),
        ("usage_reconcile_progress", "agent_chat_account_id"),
        ("usage_reconcile_progress", "agent_chat_company_data_read_at"),
    }
)


def _space_tables_first(column: tuple[str, str]) -> tuple[bool, tuple[str, str]]:
    """The Space tables move before the rows they key: a Space-keyed table's trigger finds a
    re-keyed row's Space by its new agent, and finds none if the Space still names the old."""
    return (not column[0].startswith("space_"), column)


def agent_id_columns() -> set[tuple[str, str]]:
    """Every metadata column whose name says it holds an agent id, or a principal's."""
    return {
        (table.name, column.name)
        for table in Base.metadata.tables.values()
        for column in table.columns
        if (
            "agent" in column.name
            and not any(part in column.name for part in _NOT_IDS)
            and (table.name, column.name) not in _NOT_ID_COLUMNS
        )
        or (
            column.name.endswith("principal_id")
            and (table.name, column.name) not in _NOT_AGENT_PRINCIPALS
        )
    }


# An overlapping memory pointer must stay discoverable for deletion under its old id.
_MEMORY_TABLES = frozenset(
    {
        "agent_memory_store",
        "agent_channel_memory_store",
        "agent_personal_memory_store",
        "selfhosted_memory_stores",
    }
)


def _memory_conflicts(table: Table, agent_column: str, new_id: object) -> list[ColumnElement[bool]]:
    keys: list[tuple[tuple[str, ...], TextClause | ColumnElement[bool] | None]] = [
        (tuple(table.primary_key.columns.keys()), None)
    ]
    keys.extend(
        (tuple(constraint.columns.keys()), None)
        for constraint in table.constraints
        if isinstance(constraint, UniqueConstraint)
    )
    keys.extend(
        (tuple(index.columns.keys()), index.dialect_options["postgresql"]["where"])
        for index in table.indexes
        if index.unique
    )
    conflicts: list[ColumnElement[bool]] = []
    for columns, predicate in keys:
        if agent_column not in columns:
            continue
        # A partial unique index applies only when both rows satisfy its predicate.
        eligible = select(table) if predicate is None else select(table).where(predicate)
        destination = eligible.subquery()
        conflict = exists(
            select(1)
            .select_from(destination)
            .where(
                destination.c[agent_column] == new_id,
                *(destination.c[key] == table.c[key] for key in columns if key != agent_column),
            )
        )
        conflicts.append(conflict if predicate is None else and_(predicate, conflict))
    return conflicts


def _is_uuid(column: Column[object]) -> bool:
    try:
        return column.type.python_type is uuid.UUID
    except NotImplementedError:
        return False


async def rekey_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, old_id: str, new_id: str
) -> int:
    """Point `REKEYED` rows at `new_id`; returns rows moved. Re-running moves none.

    Text columns hold either the provider id or the derived uuid as text, so both
    spellings are mapped. Memory pointers with overlapping keys stay under `old_id`.
    """
    old_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=old_id)
    new_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=new_id)
    moved = 0
    await _rekey_issues(
        session,
        tenant_id=tenant_id,
        spellings=(old_id, str(old_uuid)),
        renamed=lambda agent_id: new_id if agent_id == old_id else str(new_uuid),
    )
    await _rekey_skill_ledger(
        session, tenant_id=tenant_id, old=old_uuid, new=new_uuid, new_id=new_id
    )
    moved += await _rekey_binding_origins(
        session, tenant_id=tenant_id, old_id=old_id, new_id=new_id
    )
    for table_name, column_name in sorted(REKEYED, key=_space_tables_first):
        table: Table = Base.metadata.tables[table_name]
        column = table.c[column_name]
        if _is_uuid(column):
            match = column == old_uuid
            value: object = new_uuid
        else:
            match = column.in_((old_id, str(old_uuid)))
            value = case((column == old_id, new_id), else_=str(new_uuid))
        # Invariant: a table without tenant_id is matched by agent id alone. Safe
        # because both ids are tenant-derived uuids or globally unique record ids.
        if "tenant_id" in table.c:
            match = and_(match, table.c.tenant_id == tenant_id)
        statement = update(table).where(match).values({column_name: value})
        if table_name in _MEMORY_TABLES:
            conflicts = _memory_conflicts(table, column_name, value)
            if conflicts:
                statement = statement.where(~or_(*conflicts))
        result = await session.execute(statement)
        moved += int(getattr(result, "rowcount", 0) or 0)
        if table_name in _MEMORY_TABLES:
            left = await session.scalar(select(func.count()).select_from(table).where(match))
            if left:
                _log.info("agent.memory_rows_left", table=table_name, count=left)
    return moved


async def _rekey_binding_origins(
    session: AsyncSession, *, tenant_id: uuid.UUID, old_id: str, new_id: str
) -> int:
    """Move the responder stamp on a live or released binding without a generation change.

    The slot lock serializes this with binding replacement. A turn waiting on a
    lease still holds its prior binding value and is refused when it compares
    it with the updated row after the wait.
    """
    rows = await session.execute(
        select(ProviderBindingSlot.binding_id, ProviderBindingSlot.generation)
        .join(
            ProviderBinding,
            and_(
                ProviderBinding.binding_id == ProviderBindingSlot.binding_id,
                ProviderBinding.generation == ProviderBindingSlot.generation,
            ),
        )
        .where(
            ProviderBindingSlot.tenant_id == tenant_id,
            or_(
                ProviderBinding.binding["native_refs"]["answers"].astext == old_id,
                ProviderBinding.binding["native_refs"]["previous.answers"].astext == old_id,
            ),
        )
        .with_for_update(of=ProviderBindingSlot)
    )
    moved = 0
    for binding_id, generation in rows.all():
        body = await session.scalar(
            select(ProviderBinding.binding).where(
                ProviderBinding.binding_id == binding_id,
                ProviderBinding.generation == generation,
            )
        )
        assert body is not None
        refs = dict(body["native_refs"])
        for key in ("answers", "previous.answers"):
            if refs.get(key) == old_id:
                refs[key] = new_id
        await session.execute(
            update(ProviderBinding)
            .where(
                ProviderBinding.binding_id == binding_id,
                ProviderBinding.generation == generation,
            )
            .values(binding={**body, "native_refs": refs})
        )
        moved += 1
    return moved


async def _rekey_issues(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    spellings: tuple[str, str],
    renamed: Callable[[str], str],
) -> None:
    """Carry the agent's issues to its new key: an issue's fingerprint hashes the agent id, so
    without this a resolved or muted issue would come back as new. Runs before `REKEYED`
    moves `ops_events.agent_id`, which it reads. A state the new key already has wins."""
    events, states = Base.metadata.tables["ops_events"], Base.metadata.tables["ops_issue_states"]
    seen = await session.execute(
        select(
            events.c.fingerprint,
            events.c.code,
            events.c.area,
            events.c.reason,
            events.c.account_id,
            events.c.agent_id,
        )
        .distinct()
        .where(events.c.tenant_id == tenant_id, events.c.agent_id.in_(spellings))
    )
    for old, code, area, reason, account_id, agent_id in seen.all():
        spec = CATALOG.get(code)
        if spec is None or spec.subject != "agent":
            continue
        new = fingerprint_of(
            code, area, renamed(agent_id), reason, str(account_id) if account_id else None
        )
        if new == old:
            continue
        await session.execute(
            update(events)
            .where(events.c.tenant_id == tenant_id, events.c.fingerprint == old)
            .values(fingerprint=new)
        )
        taken = states.alias()
        await session.execute(
            update(states)
            .where(
                states.c.tenant_id == tenant_id,
                states.c.fingerprint == old,
                ~exists().where(taken.c.tenant_id == tenant_id, taken.c.fingerprint == new),
            )
            .values(fingerprint=new)
        )


async def _rekey_skill_ledger(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: uuid.UUID, new: uuid.UUID, new_id: str
) -> None:
    """Fit the skill ledger's rows to the new agent before `REKEYED` moves them, so its next
    sync updates the skills the move carried over instead of clashing with them.

    - A row the new agent already has under the same name (the convert's own copy on Claude)
      gives its skill to the moved row, which keeps its repo, and goes.
    - A Claude agent can't hold a skill only Daimon's catalog keeps, so a row naming one
      forgets it, and the next sync makes it anew.
    - A record's copy belongs to one account: a moved repo row names it as its writer.
    """
    # Imported here: the skills package imports the stores.
    from daimon.core.skills.selfhosted import AGENT_ID_PREFIX, SKILL_ID_PREFIX

    ledger = Base.metadata.tables["user_skills"]
    other = ledger.alias()
    moved = and_(ledger.c.tenant_id == tenant_id, ledger.c.principal_id == old)
    twin = and_(
        other.c.tenant_id == tenant_id,
        other.c.agent_name == ledger.c.agent_name,
        other.c.name == ledger.c.name,
    )
    await session.execute(
        update(ledger)
        .where(moved, twin, other.c.principal_id == new)
        .values(
            anthropic_id=other.c.anthropic_id,
            anthropic_latest_version=other.c.anthropic_latest_version,
        )
    )
    await session.execute(
        delete(ledger).where(
            ledger.c.tenant_id == tenant_id,
            ledger.c.principal_id == new,
            exists().where(twin, other.c.principal_id == old),
        )
    )
    if not new_id.startswith(AGENT_ID_PREFIX):
        await session.execute(
            update(ledger)
            .where(moved, ledger.c.anthropic_id.startswith(SKILL_ID_PREFIX))
            .values(anthropic_id=None, anthropic_latest_version=None)
        )
        return
    record = Base.metadata.tables["selfhosted_agents"]
    attachments = await session.scalar(
        select(record.c.skill_attachments).where(
            record.c.tenant_id == tenant_id, record.c.id == new_id
        )
    )
    library = library_owner(tenant_id)
    for item in attachments or ():
        if uuid.UUID(item["account_id"]) != library:
            await session.execute(
                update(ledger)
                .where(moved, ledger.c.source == "repo", ledger.c.anthropic_id == item["skill_id"])
                .values(added_by_account_id=uuid.UUID(item["account_id"]))
            )


async def open_agent_work(session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str) -> int:
    """Count approvals, wakes, helper asks, long jobs and running replies for the agent.

    A running reply is a held, unexpired thread lease on one of the agent's live sessions.
    """
    # The conversion's second check holds this lock through the rekey.
    await lock_access_policy(session, tenant_id=tenant_id)
    agent_uuid = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
    spellings = (agent_id, str(agent_uuid))
    tables = Base.metadata.tables
    wakes, cards, asks, jobs, leases, sessions = (
        tables["task_continuations"],
        tables["host_call_cards"],
        tables["helper_asks"],
        tables["long_job"],
        tables["thread_lease"],
        tables["thread_sessions"],
    )
    checks = (
        select(func.count())
        .select_from(WriteProof)
        .where(
            WriteProof.tenant_id == tenant_id,
            WriteProof.agent_id == agent_uuid,
            WriteProof.status.in_(("pending", "approved", "claimed")),
        ),
        select(func.count())
        .select_from(wakes)
        .where(
            wakes.c.tenant_id == tenant_id,
            wakes.c.target_ma_agent_id.in_(spellings),
            wakes.c.status.in_(("pending", "claimed")),
        ),
        select(func.count())
        .select_from(cards)
        .where(
            cards.c.tenant_id == tenant_id,
            or_(
                cards.c.executing_agent_id == agent_uuid,
                cards.c.executing_ma_agent_id.in_(spellings),
            ),
            cards.c.status.in_(("pending", "approved", "executing")),
        ),
        select(func.count())
        .select_from(asks)
        .where(
            asks.c.tenant_id == tenant_id,
            asks.c.helper_agent_id.in_(spellings),
            asks.c.status.in_(("queued", "running")),
        ),
        select(func.count())
        .select_from(jobs)
        .where(
            jobs.c.tenant_id == tenant_id,
            jobs.c.agent_id.in_(spellings),
            jobs.c.state.in_(("queued", "launching", "running")),
        ),
        select(func.count())
        .select_from(leases)
        .join(
            sessions,
            and_(
                sessions.c.tenant_id == leases.c.tenant_id,
                sessions.c.platform == leases.c.platform,
                sessions.c.thread_id == leases.c.thread_id,
            ),
        )
        .where(
            leases.c.tenant_id == tenant_id,
            leases.c.active.is_not(None),
            leases.c.active["expires_at"].astext.cast(DateTime(timezone=True)) > func.now(),
            sessions.c.ma_agent_id.in_(spellings),
            sessions.c.status == "live",
        ),
    )
    total = 0
    for check in checks:
        total += int(await session.scalar(check) or 0)
    return total
