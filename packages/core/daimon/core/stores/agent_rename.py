"""Move a tenant's live references from one agent name to another.

Used by the defaults rename step when a seeded agent is renamed in place.
Rows that reference an agent by id already follow it. Audit and history rows
(`security_audit_events`, `agent_tool_rule_history`, `channel_changes`,
`long_job_policy_history`, `routine_sandbox_history`), settled or retired
`task_continuations` and the immutable neutral catalog keep the name they
recorded. Workflow specs name agents by key inside JSON: see `workflow_agent_rename`.

A workspace prepared for Spaces lists its agents by name (`space_move_agents`), and the room
pin trigger (`space_place_room`) finds a pinned agent there by name, then its room set by the
agent's uuid. So a rename moves those names first (`_SPACE_NAME_COLUMNS`), before the pins
whose trigger reads them; a room set keeps the name it was made from.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, Literal, cast, get_args

from daimon.core._models import Base, TenantAccessPolicyRecord
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_MANAGED, MA_METADATA_KEY_NAME
from daimon.core.stores.access_policy import record_policy_revision
from daimon.core.stores.agent_avatars import normalize_agent_name
from daimon.core.stores.domain import ContinuationReason
from daimon.core.stores.workflow_agent_rename import (
    count_workflow_agents,
    rename_workflow_agents,
)
from sqlalchemy import (
    ColumnElement,
    Row,
    Select,
    Table,
    and_,
    exists,
    func,
    literal_column,
    select,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession

# (table, name column) pairs whose rows hold a tenant's live agent references.
_LIVE_NAME_COLUMNS: tuple[tuple[str, str], ...] = (
    ("platform_principals", "active_agent_name"),
    ("tenant_config", "agent_name"),
    ("channel_config", "agent_name"),
    ("agent_tool_rules", "agent_name"),
    ("routines", "agent_name"),
    ("channel_skills", "owner_agent_name"),
    ("coding_key_claims", "agent_name"),
    ("credential_requests", "target_name"),
    ("credential_requests", "responder_name"),
    ("thread_agent_bindings", "responder_name"),
    ("thread_agent_bindings", "configuration_target_name"),
    ("turn_origins", "responder_name"),
    ("turn_origins", "configuration_target_name"),
    ("helper_asks", "helper_name"),
    ("task_continuations", "target_name"),
    ("github_connect_invitations", "agent_name"),
    ("github_connect_invitations", "origin_responder_name"),
    ("github_connect_click_intents", "agent_name"),
    ("github_connect_click_intents", "origin_responder_name"),
    ("github_connect_requests", "agent_name"),
    ("github_access_requests", "agent_name"),
    ("direct_message_policies", "dm_agent_name"),
    ("backend_switch_cards", "answering_agent_name"),
    ("agent_backend_revision", "agent_name"),
    ("watches", "agent_name"),
    ("long_job", "agent_name"),
    ("compute_sessions", "agent_name"),
    ("web_workspace_settings", "default_agent"),
    ("web_threads", "agent_name"),
    ("dm_agent_picks", "agent_name"),
    ("dm_carry_overs", "agent_name"),
    ("dm_rules", "agent_name"),
    ("host_call_cards", "agent_name"),
)
# Keyed by agent name: a row already under the new name wins, the old one stays.
_KEYED_NAME_COLUMNS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("agent_avatars", "agent_name", ("tenant_id",)),
    ("dm_agent_grants", "agent_name", ("tenant_id",)),
    ("user_skills", "agent_name", ("tenant_id", "principal_id", "name")),
)
# A prepared workspace's names for its agents: its agent listing, each agent's room set's
# agent and the default agent. Moved only once the workspace is prepared, and before the pins.
_SPACE_NAME_COLUMNS: tuple[tuple[str, str], ...] = (
    ("space_move_agents", "agent_name"),
    ("space_agents", "agent_name"),
    ("space_status", "default_agent_name"),
)
_POLICY_NAME_KEYS = ("agent_rules", "agent_channel_pins")

SelfHostedState = Literal["pending", "absent", "taken", "ambiguous"]


def _table(name: str) -> Table:
    return Base.metadata.tables[name]


def _live_rows(table: Table) -> list[ColumnElement[bool]]:
    """Wakes settled or with a retired reason are history: no dispatcher reads them.

    A retired reason also fails the NOT VALID reason check (0169, 0194) on any
    UPDATE, which would roll back the whole rename. `turn_outcomes.origin`, the
    only other NOT VALID check, is on a table this module never updates.
    """
    if table.name != "task_continuations":
        return []
    reasons = get_args(ContinuationReason)
    return [table.c.status.in_(("pending", "claimed")), table.c.reason.in_(reasons)]


def _matches(column: ColumnElement[Any], name: str) -> ColumnElement[bool]:
    """`normalize_agent_name` in SQL: NFKC, then lower (casefold for agent names)."""
    return func.lower(func.normalize(column, literal_column("NFKC"))) == normalize_agent_name(name)


def _live_filters(
    table: Table, column_name: str, *, tenant_id: uuid.UUID, old: str
) -> list[ColumnElement[bool]]:
    column = table.c[column_name]
    return [table.c.tenant_id == tenant_id, _matches(column, old), *_live_rows(table)]


def _keyed_filters(
    table: Table,
    column_name: str,
    key_columns: tuple[str, ...],
    *,
    tenant_id: uuid.UUID,
    old: str,
    new: str,
) -> list[ColumnElement[bool]]:
    """Rows under `old` that move: none already has a row under `new` with the same key."""
    other = table.alias("taken")
    taken = exists().where(
        and_(*(other.c[key] == table.c[key] for key in key_columns)),
        _matches(other.c[column_name], new),
    )
    return [table.c.tenant_id == tenant_id, _matches(table.c[column_name], old), ~taken]


def _user_config_filters(*, tenant_id: uuid.UUID, old: str) -> list[ColumnElement[bool]]:
    user_config, accounts = _table("user_config"), _table("accounts")
    return [
        user_config.c.account_id.in_(
            select(accounts.c.id).where(accounts.c.tenant_id == tenant_id)
        ),
        _matches(user_config.c.agent_name, old),
    ]


async def rename_agent_references(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> None:
    """Point every live reference to `old` at `new`. Idempotent."""
    await _rename_space_agent(session, tenant_id=tenant_id, old=old, new=new)
    for table_name, column_name in _LIVE_NAME_COLUMNS:
        table = _table(table_name)
        where = _live_filters(table, column_name, tenant_id=tenant_id, old=old)
        await session.execute(update(table).where(*where).values({column_name: new}))
    for table_name, column_name, key_columns in _KEYED_NAME_COLUMNS:
        table = _table(table_name)
        where = _keyed_filters(
            table, column_name, key_columns, tenant_id=tenant_id, old=old, new=new
        )
        await session.execute(update(table).where(*where).values({column_name: new}))
    await session.execute(
        update(_table("user_config"))
        .where(*_user_config_filters(tenant_id=tenant_id, old=old))
        .values(agent_name=new)
    )
    await rename_workflow_agents(session, tenant_id=tenant_id, old=old, new=new)


async def _rename_space_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> None:
    """In a workspace prepared for Spaces, its listing names the agent `new`, so the pins
    moved next keep the agent's room set, keys and rules, and a renamed default stays the
    default. One read in a workspace not prepared, and nothing written."""
    if not await _prepared(session, tenant_id):
        return
    for table_name, column_name in _SPACE_NAME_COLUMNS:
        table = _table(table_name)
        where = _live_filters(table, column_name, tenant_id=tenant_id, old=old)
        await session.execute(update(table).where(*where).values({column_name: new}))


async def _prepared(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
    """Whether the workspace is prepared for Spaces: only then do its Space rows name agents."""
    status = _table("space_status")
    found = await session.scalar(
        select(status.c.prepared_at).where(
            status.c.tenant_id == tenant_id, status.c.prepared_at.is_not(None)
        )
    )
    return found is not None


async def count_agent_references(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> dict[str, int]:
    """How many rows `rename_agent_references` would move, per `table.column`; read-only."""
    counts: dict[str, int] = {}

    async def _count(label: str, table: Table, where: list[ColumnElement[bool]]) -> None:
        counts[label] = (
            await session.scalar(select(func.count()).select_from(table).where(*where))
        ) or 0

    for table_name, column_name in _LIVE_NAME_COLUMNS:
        table = _table(table_name)
        await _count(
            f"{table_name}.{column_name}",
            table,
            _live_filters(table, column_name, tenant_id=tenant_id, old=old),
        )
    for table_name, column_name, key_columns in _KEYED_NAME_COLUMNS:
        table = _table(table_name)
        await _count(
            f"{table_name}.{column_name}",
            table,
            _keyed_filters(table, column_name, key_columns, tenant_id=tenant_id, old=old, new=new),
        )
    await _count(
        "user_config.agent_name",
        _table("user_config"),
        _user_config_filters(tenant_id=tenant_id, old=old),
    )
    if await _prepared(session, tenant_id):
        for table_name, column_name in _SPACE_NAME_COLUMNS:
            table = _table(table_name)
            await _count(
                f"{table_name}.{column_name}",
                table,
                _live_filters(table, column_name, tenant_id=tenant_id, old=old),
            )
    counts["workflows.spec"] = await count_workflow_agents(
        session, tenant_id=tenant_id, old=old, new=new
    )
    return counts


async def agent_name_collisions(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> dict[str, int]:
    """Entries held under both `old` and `new`, which the rename would leave behind.

    Per `table.column` (rows under `old` whose key already exists under `new`)
    and per policy key (`agent_rules`, `agent_channel_pins`: 1 when both names
    have an entry). Empty when nothing collides; read-only.
    """
    found: dict[str, int] = {}
    for table_name, column_name, key_columns in _KEYED_NAME_COLUMNS:
        table = _table(table_name)
        movable = _keyed_filters(
            table, column_name, key_columns, tenant_id=tenant_id, old=old, new=new
        )
        total = await session.scalar(
            select(func.count())
            .select_from(table)
            .where(table.c.tenant_id == tenant_id, _matches(table.c[column_name], old))
        )
        moving = await session.scalar(select(func.count()).select_from(table).where(*movable))
        if (total or 0) - (moving or 0):
            found[f"{table_name}.{column_name}"] = (total or 0) - (moving or 0)
    policy = await session.scalar(
        select(TenantAccessPolicyRecord.policy).where(
            TenantAccessPolicyRecord.tenant_id == tenant_id
        )
    )
    legacy, current = normalize_agent_name(old), normalize_agent_name(new)
    for key in _POLICY_NAME_KEYS:
        rules = cast("dict[str, object] | None", (policy or {}).get(key)) or {}
        names = {normalize_agent_name(name) for name in rules}
        if legacy in names and current in names:
            found[f"rules {key}"] = 1
    return found


def _moved_policy(
    policy: dict[str, Any], *, old: str, new: str
) -> tuple[dict[str, Any], list[str]]:
    """`policy` with `old`'s per-agent entries under `new`, and the policy keys that changed."""
    renamed = dict(policy)
    changed: list[str] = []
    legacy, current = normalize_agent_name(old), normalize_agent_name(new)
    for key in _POLICY_NAME_KEYS:
        rules = cast("dict[str, object] | None", renamed.get(key))
        if not rules or any(normalize_agent_name(name) == current for name in rules):
            continue
        moved = {
            (new if normalize_agent_name(name) == legacy else name): rule
            for name, rule in rules.items()
        }
        if moved != rules:
            renamed[key] = moved
            changed.append(key)
    return renamed, changed


async def rename_policy_keys(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> list[str]:
    """Move the access policy's per-agent rules; an existing `new` entry wins.

    Called once the agent holds `new`, so an agent still named `old` keeps its
    rules and never takes another agent's. Returns the policy keys that moved.

    Takes no policy-write fence (`lock_policy_writes_exclusive`), so a reader holding it
    shared never refuses a rename. The fence would keep no reader right: the place
    decisions it guards read no agent's rule, and tidy, which holds an agent to its rule,
    reads the agent's name before it takes the fence.
    """
    policy = await session.scalar(
        select(TenantAccessPolicyRecord.policy)
        .where(TenantAccessPolicyRecord.tenant_id == tenant_id)
        .with_for_update()
    )
    if policy is None:
        return []
    renamed, changed = _moved_policy(policy, old=old, new=new)
    if renamed != policy:
        await session.execute(
            update(TenantAccessPolicyRecord)
            .where(TenantAccessPolicyRecord.tenant_id == tenant_id)
            .values(policy=renamed)
        )
        # Numbered like every write, so an editor that showed the old names is refused.
        await record_policy_revision(
            session, tenant_id=tenant_id, why=f"agent {old} renamed to {new}"
        )
    return changed


async def policy_keys_to_move(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> list[str]:
    """The policy keys `rename_policy_keys` would change; read-only."""
    policy = await session.scalar(
        select(TenantAccessPolicyRecord.policy).where(
            TenantAccessPolicyRecord.tenant_id == tenant_id
        )
    )
    return [] if policy is None else _moved_policy(policy, old=old, new=new)[1]


def _selfhosted_rows(tenant_id: uuid.UUID) -> Select[Any]:
    table = _table("selfhosted_agents")
    return select(table.c.id, table.c.name, table.c.spec).where(
        table.c.tenant_id == tenant_id, table.c.archived_at.is_(None)
    )


def _metadata(spec: dict[str, Any]) -> dict[str, str]:
    return cast("dict[str, str]", spec.get("metadata") or {})


def _managed(spec: dict[str, Any]) -> bool:
    return _metadata(spec).get(MA_METADATA_KEY_MANAGED) == "true"


def _selfhosted_state(
    rows: Sequence[Row[Any]], *, old: str, new: str
) -> tuple[SelfHostedState, Row[Any] | None]:
    """Only a defaults-managed `old` is renamed; a member's own `old` is theirs."""
    legacy = [
        row
        for row in rows
        if normalize_agent_name(row.name) == normalize_agent_name(old) and _managed(row.spec)
    ]
    if not legacy:
        return "absent", None
    if len(legacy) > 1:
        return "ambiguous", None
    if any(normalize_agent_name(row.name) == normalize_agent_name(new) for row in rows):
        return "taken", None
    return "pending", legacy[0]


async def inspect_selfhosted_rename(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> SelfHostedState:
    """What `rename_selfhosted_agent` would do, read without locking."""
    rows = (await session.execute(_selfhosted_rows(tenant_id))).all()
    return _selfhosted_state(rows, old=old, new=new)[0]


async def rename_selfhosted_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, old: str, new: str
) -> SelfHostedState:
    """Rename the tenant's live managed self-hosted agent `old` in place ("pending" → done).

    A live `new` is never merged into: both are left alone ("taken"). Two live
    records that differ only in case are left alone too ("ambiguous"). The
    revision stays: no turn pins the name, so an in-flight turn is unaffected.
    """
    rows = (await session.execute(_selfhosted_rows(tenant_id).with_for_update())).all()
    state, row = _selfhosted_state(rows, old=old, new=new)
    if row is not None:
        table = _table("selfhosted_agents")
        await session.execute(
            update(table)
            .where(table.c.id == row.id)
            .values(name=new, spec=_renamed_spec(row.spec, new), updated_at=func.now())
        )
    return state


def _renamed_spec(spec: dict[str, Any], new: str) -> dict[str, Any]:
    """`spec` under `new`, with the `daimon_name` its SDK-shaped view reports."""
    metadata = {**_metadata(spec), MA_METADATA_KEY_NAME: new}
    return {**spec, "name": new, "metadata": metadata}


async def list_tenants_with_selfhosted_agent(
    session: AsyncSession, *, name: str
) -> list[uuid.UUID]:
    """Tenants holding a live managed self-hosted agent named `name`, in any case."""
    table = _table("selfhosted_agents")
    managed = table.c.spec["metadata"][MA_METADATA_KEY_MANAGED].astext == "true"
    return list(
        (
            await session.scalars(
                select(table.c.tenant_id)
                .where(table.c.archived_at.is_(None), managed, _matches(table.c.name, name))
                .distinct()
                .order_by(table.c.tenant_id)
            )
        ).all()
    )
