"""Retire a tenant: delete its data, keep its accounting, queue its upstream cleanup.

Retirement runs as steps, each its own transaction (`daimon.core.tenant_retirement`):
`begin_retirement`, `purge_batch` per table until empty, then `finish_retirement`.
Interrupted, the tenant stays archived and the next sweep resumes it.

Tenant tables come from `Base.metadata` (a `tenant_id` column or a foreign key to
`tenants`), so a new table is purged unless `KEEP_FOR_ACCOUNTING` names it with a
reason. Kept rows lose the person identifiers `PERSON_COLUMNS` lists. Provider
resources and hosted artifacts the deleted rows named are queued in
`tenant_retirements` first; `daimon.core.tenant_retirement` works the queue off.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast

from daimon.core._models import (
    Account,
    AccountGitHubLink,
    AccountingOutbox,
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
    Base,
    CliPrincipal,
    GitHubAppSessionVault,
    GithubAsk,
    NeutralSkillVersion,
    PlatformPrincipal,
    SeededSkill,
    ServerSkill,
    SessionSettleState,
    SupportLimit,
    Tenant,
    TenantRetirement,
    UsageEvent,
    UserSkill,
)
from daimon.core.errors import SettlePending, StoreError
from daimon.core.stores import github_links as github_links_store
from daimon.core.stores import mux_erasure
from daimon.core.stores.external_ids import remove_github_ties
from daimon.core.stores.security_audit import erase_tenant
from daimon.core.stores.session_settle_state import erase_agent_chat_provenance_for_tenant
from daimon.core.stores.slack_connect_prompts import delete_connect_prompts_for_team
from daimon.core.stores.slack_user_tokens import delete_workspace_tokens
from daimon.core.stores.support_escalation import anonymize_tenant_requests
from daimon.core.stores.tenants import (
    delete_settle_state,
    get_tenant_dependent_counts,
    tenant_session_ids,
)
from sqlalchemy import (
    Column,
    Select,
    Table,
    case,
    delete,
    exists,
    func,
    literal,
    literal_column,
    not_,
    null,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import QueryableAttribute, aliased
from sqlalchemy.sql.elements import ColumnClause

if TYPE_CHECKING:
    from daimon.core.config import DoorServer
    from daimon.core.stores.tenant_erasure import OperatorReview, Retirement, TenantTarget


@dataclass(frozen=True)
class RetirementStart:
    target: TenantTarget
    workspace: str | None
    archived_at: datetime


@dataclass(frozen=True)
class ProviderBatch:
    tenant_id: uuid.UUID
    created_at: datetime
    target: TenantTarget | None
    pending: Mapping[str, tuple[str, ...]]


# What a retired tenant keeps, and why. Everything else tenant-scoped is deleted.
KEEP_FOR_ACCOUNTING: dict[str, str] = {
    "tenant_ledger": "the balance, the trial and every credit or charge behind it",
    "payment_events": "payments received, which ledger credits point at",
    "usage_events": "billed usage, the evidence behind every charge",
    "promo_redemptions": "codes redeemed, so a code's redemption cap still counts them",
    "promo_channel_redemptions": "per-channel redemptions behind a code's channel cap",
    "usage_observation": "provider usage a charge was settled from",
    "accounting_outbox": "settlement records replayed when usage is reconciled",
    "accounting_binding_context": "what settling an outbox row reads once its slot is gone",
    "tenant_retirements": "the retirement's own queue of upstream cleanup",
    "support_escalations": "support credits spent, so a reinstall does not reset them",
    "support_limits": "the support credits those requests spend",
}

# Person identifiers in kept rows, cleared on retirement.
PERSON_COLUMNS: dict[str, tuple[str, ...]] = {
    "tenant_ledger": ("actor_account_id", "idempotency_key"),
    "usage_events": ("platform_user_id", "managed_session_id"),
    "promo_redemptions": ("redeemed_by_account_id",),
    "promo_channel_redemptions": ("redeemed_by_account_id",),
    "accounting_outbox": ("row", "platform_user_id"),
    "usage_observation": ("applied",),
    # Anonymized by their own helpers when retirement begins, before accounts go.
    "support_escalations": (
        "account_id",
        "platform_user_id",
        "ma_session_id",
        "settled_by",
        "settled_by_account_id",
    ),
    "support_limits": ("platform_user_id", "set_by_account_id"),
}
_SCRUBBED_ON_BEGIN = {"support_escalations", "support_limits"}
# Ledger keys that name a provider session (`turn:<session>:<id>`) or a person
# (`promo:<code>:<tenant>:<channel>:<account>`). Keys that only name the tenant stay
# as they are, so a reinstall still finds its trial, promo and payment keys taken.
PERSON_LEDGER_KEY = (
    "^(turn|media|classifier|thread-naming|owner-notice):|^promo:[^:]+:[^:]+:.+:[^:]+$"
)
# Person paths inside a kept observation. The outbox row and the usage revision hold the
# same observation, compared for equality on replay, so both are cleared alike.
_OBSERVATION_PERSON_PATHS = (
    "{observation,thread_id}",
    "{observation,turn_id}",
    "{observation,session,account_id}",
)

# Purged through their own helper rather than a plain delete.
_OWN_HELPER = {"security_audit_events"}

# Agents go before the skills they use; sessions before both.
PENDING_KINDS = (
    "sessions",
    "agents",
    "environments",
    "github_review_resources",
    "memory_stores",
    "vaults",
    "named_vaults",
    "skills",
    "hosts",
)
HOSTS = ("reports", "notebooks")
# Agents and environments have no row of their own: the one item stands for every one
# stamped with the tenant's id, listed from the provider when it is cleaned.
TAGGED = "tagged"
# Only provider sessions can be deleted upstream. Usage rows also name synthetic billing
# ids (`classifier:<uuid>`, `gemini:<uuid>`) and other providers' sessions.
SESSION_ID_PREFIX = "sesn_"
# A failed queue waits this long, doubling per failure up to the cap.
RETRY_FIRST = timedelta(minutes=1)
RETRY_MAX = timedelta(hours=6)
# An item that failed this many passes is given up on, so it cannot hold its queue forever.
ITEM_TRIES = 12


def is_tenant_scoped(table: Table) -> bool:
    return "tenant_id" in table.c or any(
        fk.column.table.name == "tenants" for fk in table.foreign_keys
    )


def tenant_tables() -> list[Table]:
    """Every tenant-scoped table, children before parents."""
    return [t for t in reversed(Base.metadata.sorted_tables) if is_tenant_scoped(t)]


def _owned(
    column: QueryableAttribute[str | None],
    tenant: QueryableAttribute[uuid.UUID],
    tenant_id: uuid.UUID,
) -> Select[tuple[str | None]]:
    """Ids this tenant's rows name and no other tenant's row does. NOT EXISTS, not
    NOT IN: one NULL id in another tenant's rows would make NOT IN match nothing."""
    other = aliased(column.class_)
    other_column = getattr(other, column.key)
    other_tenant = getattr(other, tenant.key)
    shared = exists().where(other_column == column, other_tenant != tenant_id)
    return select(column).where(tenant == tenant_id, column.is_not(None), ~shared)


async def collect_upstream(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, list[str]]:
    """Provider resources the tenant's rows name, read before those rows go."""
    ids = tenant_session_ids(tenant_id).subquery()
    sources: dict[str, list[Any]] = {
        "sessions": [select(ids.c[0]).where(ids.c[0].startswith(SESSION_ID_PREFIX))],
        "memory_stores": [
            _owned(m.memory_store_id, m.tenant_id, tenant_id)
            for m in (AgentMemoryStore, AgentChannelMemoryStore, AgentPersonalMemoryStore)
        ],
        "vaults": [
            _owned(GitHubAppSessionVault.vault_id, GitHubAppSessionVault.tenant_id, tenant_id)
        ],
        # MCP vaults have no row of their own: they are named for an account or a shared
        # thread's owner, added below.
        "named_vaults": [select(Account.id).where(Account.tenant_id == tenant_id)],
        "skills": [
            _owned(UserSkill.anthropic_id, UserSkill.tenant_id, tenant_id),
            _owned(SeededSkill.anthropic_id, SeededSkill.tenant_id, tenant_id),
            _owned(ServerSkill.skill_id, ServerSkill.tenant_id, tenant_id),
            _owned(NeutralSkillVersion.skill_id, NeutralSkillVersion.tenant_id, tenant_id),
        ],
    }
    found: dict[str, list[str]] = {}
    for kind, queries in sources.items():
        values: set[str] = set()
        for query in queries:
            values.update(str(v) for v in await session.scalars(query))
        found[kind] = sorted(values)
    # Imported here: `shared_threads` reaches the backend service, which reaches stores.
    from daimon.core.shared_threads import bound_shared_owners

    owners = await bound_shared_owners(session, tenant_id=tenant_id)
    found["named_vaults"] = sorted(set(found["named_vaults"]) | owners)
    found["agents"] = found["environments"] = [TAGGED]
    review_rows = await session.execute(
        select(GithubAsk.environment_id, GithubAsk.run_id).where(
            GithubAsk.tenant_id == tenant_id, GithubAsk.environment_id.is_not(None)
        )
    )
    found["github_review_resources"] = sorted(
        {
            json.dumps({"environment": environment, "run": run_id}, sort_keys=True)
            for environment, run_id in review_rows
        }
    )
    found["hosts"] = list(HOSTS)
    return found


async def _queue(session: AsyncSession, tenant_id: uuid.UUID, work: dict[str, list[str]]) -> None:
    current = await session.scalar(
        select(TenantRetirement.pending)
        .where(TenantRetirement.tenant_id == tenant_id)
        .with_for_update()
    )
    merged = {
        k: sorted(set(work.get(k, [])) | set((current or {}).get(k, []))) for k in PENDING_KINDS
    }
    await session.execute(
        insert(TenantRetirement)
        .values(tenant_id=tenant_id, pending=merged)
        .on_conflict_do_update(
            index_elements=[TenantRetirement.tenant_id], set_={"pending": merged}
        )
    )


async def _scrub(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    md = Base.metadata.tables
    for name, columns in PERSON_COLUMNS.items():
        if name in _SCRUBBED_ON_BEGIN:
            continue
        table = md[name]
        values: dict[str, Any] = {}
        for column in columns:
            if column == "managed_session_id":
                # NOT NULL and part of a unique key: a stable pseudonym replaces it.
                col = cast(Column[str], table.c[column])
                values[column] = literal("retired:") + func.md5(col)
            elif column == "idempotency_key":
                col = cast(Column[str], table.c[column])
                person = col.regexp_match(PERSON_LEDGER_KEY)
                values[column] = case((person, literal("retired:") + func.md5(col)), else_=col)
            elif column in ("row", "applied"):
                value: Any = table.c[column]
                for path in _OBSERVATION_PERSON_PATHS:
                    value = func.jsonb_set(value, text(f"'{path}'"), text("'null'::jsonb"))
                values[column] = value
            else:
                values[column] = null()
        stmt = update(table).where(table.c.tenant_id == tenant_id).values(**values)
        if name == "usage_events":
            stmt = stmt.where(not_(UsageEvent.managed_session_id.startswith("retired:")))
        await session.execute(stmt)


async def begin_retirement(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    archived_before: datetime | None = None,
    force: bool = False,
    expected: TenantTarget | OperatorReview | None = None,
) -> RetirementStart | Retirement | None:
    from daimon.core.stores import tenant_erasure, tenant_ledger
    from daimon.core.stores.erasure_capture import capture_workspace

    if archived_before is not None and archived_before.utcoffset() is None:
        raise ValueError("archived_before must include a timezone")
    async with tenant_erasure.tenant_recording_boundary():
        capture = await tenant_erasure.discover_tenant_capture(session, tenant_id=tenant_id)
        await tenant_erasure.lock_capture_parents(session, capture=capture)
    tenant = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    review = expected if isinstance(expected, tenant_erasure.OperatorReview) else None
    if tenant is None:
        if review is not None:
            raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
        return None

    reviewed_target = review.target if review is not None else expected
    if isinstance(reviewed_target, tenant_erasure.TenantTarget):
        same_archive = tenant.archived_at == reviewed_target.archived_at
        same_pair = same_archive and tenant.retired_at == reviewed_target.retired_at
        completed_same_archive = (
            same_archive
            and reviewed_target.retired_at is None
            and tenant_erasure.is_completed(tenant)
        )
        same_identity = tenant_erasure.same_tenant_identity(tenant, reviewed_target)
        if review is None:
            if not (same_identity and same_pair):
                return None
        elif (
            not same_identity
            or not (same_pair or completed_same_archive)
            or reviewed_target.archived_at is None
            and tenant.row_version != reviewed_target.row_version
        ):
            raise StoreError(
                "This tenant changed after you reviewed it. Check it before trying again."
            )

    completed = tenant_erasure.is_completed(tenant)
    if archived_before is not None and (
        completed or tenant.archived_at is None or tenant.archived_at >= archived_before
    ):
        return None
    if not force and await has_pending_settle(session, tenant_id=tenant_id):
        raise SettlePending(f"tenant {tenant_id} has usage waiting to settle")
    if review is not None:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant_id)
        counts = None
        if review.counts is not None:
            counts = await get_tenant_dependent_counts(session, tenant_id=tenant_id)
            if counts.total and not review.cascade:
                raise tenant_erasure.TenantDependentsError(counts)
        if balance != review.balance or counts != review.counts:
            raise StoreError(
                "This tenant changed after you reviewed it. Check it before trying again."
            )

    async with tenant_erasure.tenant_recording_boundary():
        workspace = capture_workspace(tenant.platform, tenant.external_id)
        if completed and tenant.archived_at is not None and tenant.retired_at is not None:
            return tenant_erasure.Retirement(
                tenant, workspace, tenant.archived_at, tenant.retired_at
            )
        homes = await tenant_erasure.verify_tenant_capture(session, capture=capture)
        await tenant_erasure.preserve_tenant_receivers(
            session,
            capture=capture,
            target=tenant,
            homes=homes,
            doors=doors,
        )

    await session.execute(
        update(Tenant)
        .where(Tenant.id == tenant_id)
        .values(
            archived_at=tenant.archived_at or datetime.now(UTC),
            retired_at=None,
        )
    )
    archived = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if archived is None or archived.archived_at is None:
        raise StoreError("Could not finish cleanup. The current step was rolled back.")
    await _queue(session, tenant_id, await collect_upstream(session, tenant_id=tenant_id))
    github_user_ids = await github_links_store.lock_departing_github_links(
        session,
        account_ids=capture.home_accounts,
        tenant_id=tenant_id,
    )
    if tenant.platform == "slack":
        # Keyed by Slack team, not tenant, so no tenant delete reaches them.
        await delete_workspace_tokens(session, tenant_id=tenant_id, team_id=tenant.external_id)
        await delete_connect_prompts_for_team(session, team_id=tenant.external_id)
    # Kept support credits lose the person before their accounts' cascade can reach them.
    await anonymize_tenant_requests(session, tenant_id=tenant_id)
    await session.execute(
        delete(SupportLimit).where(
            SupportLimit.tenant_id == tenant_id, SupportLimit.platform_user_id.is_not(None)
        )
    )
    await mux_erasure.detach_tenant_accounting(session, tenant_id=tenant_id)
    await delete_settle_state(session, tenant_id=tenant_id)
    await erase_tenant(session, tenant_id=tenant_id)
    # Its accounts' ids in agent-chat session records have no FK to cascade with.
    await erase_agent_chat_provenance_for_tenant(session, tenant_id=tenant_id)
    tenant_accounts = select(Account.id).where(Account.tenant_id == tenant_id)
    await session.execute(
        delete(AccountGitHubLink).where(AccountGitHubLink.account_id.in_(tenant_accounts))
    )
    await remove_github_ties(session, account_ids=tenant_accounts)
    for github_user_id in github_user_ids:
        await github_links_store.delete_unlinked_user(session, github_user_id=github_user_id)
    return RetirementStart(archived, workspace, archived.archived_at)


def purge_tables() -> list[Table]:
    """The tables `purge_batch` empties, children before parents."""
    return [
        t
        for t in tenant_tables()
        if t.name not in KEEP_FOR_ACCOUNTING and t.name not in _OWN_HELPER
    ]


def is_identity_table(table: Table) -> bool:
    return (
        table is Account.__table__
        or table is PlatformPrincipal.__table__
        or table is CliPrincipal.__table__
    )


async def purge_batch(
    session: AsyncSession,
    *,
    start: RetirementStart,
    table: Table,
    limit: int,
    doors: tuple[DoorServer, ...],
) -> int | None:
    from daimon.core.stores import tenant_erasure

    if is_identity_table(table):
        return await tenant_erasure.delete_identity_batch(
            session,
            start=start,
            table=table,
            limit=limit,
            doors=doors,
        )
    tenant_id = start.target.tenant_id
    target = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if target is None:
        raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
    if not tenant_erasure.still_retiring(target, start=start):
        return None
    ctid: ColumnClause[Any] = literal_column("ctid")
    batch = select(ctid).select_from(table).where(table.c.tenant_id == tenant_id).limit(limit)
    result = await session.execute(delete(table).where(ctid.in_(batch)))
    return cast(CursorResult[Any], result).rowcount


async def finish_retirement(session: AsyncSession, *, start: RetirementStart) -> bool:
    from daimon.core.stores import tenant_erasure

    tenant_id = start.target.tenant_id
    target = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=tenant_id)
    if target is None:
        raise tenant_erasure.TenantMissingError(f"tenant {tenant_id} not found")
    if not tenant_erasure.still_retiring(target, start=start):
        return False
    if await tenant_erasure.has_local_identities(session, tenant_id=tenant_id):
        raise tenant_erasure.RetirementNeedsPass
    await _scrub(session, tenant_id)
    result = await session.execute(
        update(Tenant)
        .where(Tenant.id == tenant_id)
        .values(retired_at=func.greatest(func.clock_timestamp(), Tenant.archived_at))
    )
    if cast(CursorResult[Any], result).rowcount != 1:
        raise StoreError("Could not finish cleanup. The current step was rolled back.")
    return True


async def completed_retirement(
    session: AsyncSession, *, start: RetirementStart
) -> Retirement | None:
    from daimon.core.stores import tenant_erasure

    target = await tenant_erasure.lock_lifecycle_tenant(session, tenant_id=start.target.tenant_id)
    if (
        target is None
        or not tenant_erasure.same_tenant_identity(target, start.target)
        or target.archived_at != start.archived_at
        or target.retired_at is None
        or not tenant_erasure.is_completed(target)
    ):
        return None
    return tenant_erasure.Retirement(target, start.workspace, start.archived_at, target.retired_at)


async def has_pending_settle(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Whether any of the tenant's provider sessions still has usage waiting to settle,
    or a settlement record is not yet applied."""
    ids = tenant_session_ids(tenant_id).subquery()
    settling = exists().where(
        SessionSettleState.managed_session_id.in_(select(ids)),
        SessionSettleState.settle_requested_at.is_not(None),
    )
    unapplied = exists().where(
        AccountingOutbox.tenant_id == tenant_id, AccountingOutbox.applied_at.is_(None)
    )
    return bool(await session.scalar(select(or_(settling, unapplied))))


async def list_work(
    session: AsyncSession, *, now: datetime
) -> list[tuple[uuid.UUID, dict[str, list[str]]]]:
    """Queues due a try: never failed, or past their backoff."""
    due = or_(TenantRetirement.next_attempt_at.is_(None), TenantRetirement.next_attempt_at <= now)
    rows = await session.execute(
        select(TenantRetirement.tenant_id, TenantRetirement.pending).where(due)
    )
    return [(tenant_id, pending) for tenant_id, pending in rows.tuples()]


async def defer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    now: datetime,
    progressed: bool = False,
    batch: ProviderBatch | None = None,
) -> None:
    """Back off after failed deletion, restarting the backoff after progress."""
    if batch is None:
        row = await session.scalar(
            select(TenantRetirement)
            .where(TenantRetirement.tenant_id == tenant_id)
            .with_for_update()
        )
    else:
        _, row = await _provider_rows(session, tenant_id=tenant_id, batch=batch)
    if row is not None:
        if progressed:
            row.failures = 0
        row.next_attempt_at = now + min(RETRY_FIRST * 2 ** min(row.failures, 16), RETRY_MAX)
        row.failures += 1


async def note_failure(session: AsyncSession, *, tenant_id: uuid.UUID, key: str) -> int:
    """Count one failed try of a queued `kind:item`; returns its tries so far."""
    row = await session.scalar(
        select(TenantRetirement).where(TenantRetirement.tenant_id == tenant_id).with_for_update()
    )
    if row is None:
        return 0
    tries = row.tries.get(key, 0) + 1
    row.tries = {**row.tries, key: tries}
    return tries


async def get_work(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, list[str]] | None:
    return await session.scalar(
        select(TenantRetirement.pending).where(TenantRetirement.tenant_id == tenant_id)
    )


async def _provider_rows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    expected: Retirement | None = None,
    batch: ProviderBatch | None = None,
) -> tuple[TenantTarget | None, TenantRetirement | None]:
    from daimon.core.stores import tenant_erasure

    target_row = (
        (
            await session.execute(
                tenant_erasure.select_tenant_targets()
                .where(Tenant.id == tenant_id)
                .with_for_update(read=True)
            )
        )
        .tuples()
        .one_or_none()
    )
    target = tenant_erasure.TenantTarget(*target_row) if target_row is not None else None
    if target is not None and not tenant_erasure.is_completed(target):
        return target, None
    if expected is not None and (
        target is None or not tenant_erasure.matches_retirement(target, expected)
    ):
        return target, None
    if batch is not None:
        if batch.tenant_id != tenant_id:
            return target, None
        previous = batch.target
        if (previous is None) != (target is None) or (
            previous is not None
            and target is not None
            and (
                not tenant_erasure.same_tenant_identity(target, previous)
                or target.archived_at != previous.archived_at
                or target.retired_at != previous.retired_at
            )
        ):
            return target, None
    queue = await session.scalar(
        select(TenantRetirement)
        .where(TenantRetirement.tenant_id == tenant_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if batch is not None and queue is not None and queue.created_at != batch.created_at:
        return target, None
    return target, queue


async def read_provider_batch(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    expected: Retirement | None = None,
) -> ProviderBatch | None:
    target, queue = await _provider_rows(session, tenant_id=tenant_id, expected=expected)
    if queue is None:
        return None
    pending = MappingProxyType({kind: tuple(items) for kind, items in queue.pending.items()})
    return ProviderBatch(tenant_id, queue.created_at, target, pending)


async def provider_count(
    session: AsyncSession,
    *,
    expected: Retirement,
    batch: ProviderBatch | None,
) -> int | None:
    from daimon.core.stores import tenant_erasure

    target, queue = await _provider_rows(
        session, tenant_id=expected.target.tenant_id, expected=expected
    )
    if target is None or not tenant_erasure.matches_retirement(target, expected):
        return None
    if queue is None:
        return 0
    if (
        batch is None
        or batch.tenant_id != expected.target.tenant_id
        or batch.target is None
        or not tenant_erasure.matches_retirement(batch.target, expected)
        or queue.created_at != batch.created_at
    ):
        return None
    return sum(len(items) for items in queue.pending.values())


async def lock_item(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    kind: str,
    item: str,
    batch: ProviderBatch,
) -> bool:
    _, queue = await _provider_rows(session, tenant_id=tenant_id, batch=batch)
    return queue is not None and item in queue.pending.get(kind, [])


async def remove_done(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    kind: str,
    done: set[str],
    batch: ProviderBatch,
) -> bool:
    """Drop finished items only from the same queue and lifecycle."""
    _, row = await _provider_rows(session, tenant_id=tenant_id, batch=batch)
    if row is None:
        return True
    pending = dict(row.pending)
    pending[kind] = [item for item in pending.get(kind, []) if item not in done]
    if not any(pending.get(k) for k in PENDING_KINDS):
        await session.delete(row)
        return True
    row.pending = pending
    gone = {f"{kind}:{item}" for item in done}
    row.tries = {key: n for key, n in row.tries.items() if key not in gone}
    return False
