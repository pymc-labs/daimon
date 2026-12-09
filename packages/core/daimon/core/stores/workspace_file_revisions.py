"""The applied revisions of each workspace's file (`daimon.core.workspace_file` owns the rules).

One row per revision; the highest is the head. Callers own the transaction. An account
erasure removes the account from every revision of its workspace: from `groups`, from
`people`, and the names that meant it from the file's own group lines, so no revision names
or holds the person afterwards.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from daimon.core._models import Account, PlatformPrincipal, Tenant, WorkspaceFileRevision
from daimon.core.ids import AccountId, Platform, PlatformKey, TenantId
from daimon.core.stores import privacy_session_deletes
from daimon.core.stores.domain import WorkspaceFileRevisionRow
from pydantic import JsonValue, TypeAdapter
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class NewRevision:
    """One revision to write: the file's own text and what its names resolved to."""

    tenant_id: TenantId
    revision: int
    parent: int | None
    body: Mapping[str, JsonValue]
    groups: Mapping[str, Sequence[uuid.UUID]]
    readers: Mapping[str, Sequence[str]]
    people: Mapping[str, uuid.UUID]
    digest: str
    applied_by: str


async def find_workspace(session: AsyncSession, workspace: PlatformKey) -> TenantId | None:
    """The workspace (tenant) of one chat install, or None when Daimon has none."""
    found = await session.scalar(
        select(Tenant.id).where(
            Tenant.platform == workspace.platform, Tenant.external_id == workspace.external_id
        )
    )
    return None if found is None else TenantId(found)


async def workspace_key(session: AsyncSession, *, tenant_id: TenantId) -> PlatformKey | None:
    """A workspace's platform and the platform's own id for it, or None when it is gone."""
    row = (
        await session.execute(
            select(Tenant.platform, Tenant.external_id).where(Tenant.id == tenant_id)
        )
    ).one_or_none()
    return None if row is None else PlatformKey.parse(f"{row[0]}:{row[1]}", kind="workspace")


async def head(session: AsyncSession, *, tenant_id: TenantId) -> WorkspaceFileRevisionRow | None:
    """The workspace's highest revision, or None before its first apply."""
    row = await session.scalar(
        select(WorkspaceFileRevision)
        .where(WorkspaceFileRevision.tenant_id == tenant_id)
        .order_by(WorkspaceFileRevision.revision.desc())
        .limit(1)
    )
    return None if row is None else WorkspaceFileRevisionRow.model_validate(row)


async def add_revision(session: AsyncSession, new: NewRevision) -> bool:
    """Write one revision; False when that revision already exists, which is a second apply
    that raced this one on the same head (it waits for the first to commit, then writes
    nothing)."""
    stmt = (
        pg_insert(WorkspaceFileRevision)
        .values(
            tenant_id=new.tenant_id,
            revision=new.revision,
            parent=new.parent,
            body=dict(new.body),
            groups={g: [str(a) for a in accounts] for g, accounts in new.groups.items()},
            readers={label: list(names) for label, names in new.readers.items()},
            people={name: str(account) for name, account in new.people.items()},
            digest=new.digest,
            applied_by=new.applied_by,
        )
        .on_conflict_do_nothing(constraint="pk_workspace_file_revisions")
        .returning(WorkspaceFileRevision.revision)
    )
    written = await session.scalar(stmt)
    await session.flush()
    return written is not None


async def lock_people(session: AsyncSession, account_ids: Collection[AccountId]) -> set[AccountId]:
    """Take each account's erasure lock, the one an account purge holds through its
    transaction, in one order, until the caller's transaction ends; return the accounts
    that no longer exist once the locks are held (a purge committed first)."""
    for account_id in sorted(set(account_ids)):
        await privacy_session_deletes.lock_account(session, account_id=account_id)
    if not account_ids:
        return set()
    live = set(await session.scalars(select(Account.id).where(Account.id.in_(list(account_ids)))))
    return {account_id for account_id in account_ids if account_id not in live}


async def platform_ids(
    session: AsyncSession,
    *,
    tenant_id: TenantId,
    platform: Platform,
    account_ids: Collection[uuid.UUID],
) -> dict[uuid.UUID, str]:
    """The platform's own user id of each of `account_ids` that has one in the workspace."""
    if not account_ids:
        return {}
    rows = await session.execute(
        select(PlatformPrincipal.account_id, PlatformPrincipal.external_id).where(
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform == platform,
            PlatformPrincipal.account_id.in_(list(account_ids)),
        )
    )
    return {account_id: external_id for account_id, external_id in rows.all()}


async def _revisions_of(
    session: AsyncSession, account_id: AccountId
) -> list[WorkspaceFileRevision]:
    """Every revision of the account's workspace, locked for the erasure that edits them."""
    tenant = select(Account.tenant_id).where(Account.id == account_id).scalar_subquery()
    return list(
        await session.scalars(
            select(WorkspaceFileRevision)
            .where(WorkspaceFileRevision.tenant_id == tenant)
            .order_by(WorkspaceFileRevision.revision)
            .with_for_update()
        )
    )


def _names(revision: WorkspaceFileRevision, account: str) -> set[str]:
    """The written names that resolved to `account` in one revision."""
    return {name for name, held in revision.people.items() if held == account}


def _holds(revision: WorkspaceFileRevision, account: str) -> bool:
    return bool(_names(revision, account)) or any(
        account in accounts for accounts in revision.groups.values()
    )


_BODY: TypeAdapter[dict[str, JsonValue]] = TypeAdapter(dict[str, JsonValue])


def _without_names(stored: Mapping[str, JsonValue], names: set[str]) -> dict[str, JsonValue]:
    """The file's own text with `names` left out of every group's people."""
    body = _BODY.validate_python(stored)
    groups = body.get("groups")
    if not names or not isinstance(groups, dict):
        return body
    kept: dict[str, JsonValue] = {}
    for group, line in groups.items():
        if isinstance(line, dict) and isinstance(people := line.get("people"), list):
            line = {**line, "people": [p for p in people if p not in names]}
        kept[group] = line
    return {**body, "groups": kept}


async def count_for_account(session: AsyncSession, *, account_id: AccountId) -> int:
    """How many revisions name or hold the account (what `erase_account` would change)."""
    tenant = select(Account.tenant_id).where(Account.id == account_id).scalar_subquery()
    account = str(account_id)
    rows = await session.scalars(
        select(WorkspaceFileRevision).where(WorkspaceFileRevision.tenant_id == tenant)
    )
    return sum(1 for revision in rows if _holds(revision, account))


async def erase_account(session: AsyncSession, *, account_id: AccountId) -> int:
    """Remove the account from every revision of its workspace; return how many changed."""
    account = str(account_id)
    changed = 0
    for revision in await _revisions_of(session, account_id):
        if not _holds(revision, account):
            continue
        names = _names(revision, account)
        revision.groups = {
            group: [a for a in accounts if a != account]
            for group, accounts in revision.groups.items()
        }
        revision.people = {n: a for n, a in revision.people.items() if a != account}
        revision.body = _without_names(revision.body, names)
        # The mark the table's trigger requires: this revision changed by an erasure.
        revision.redacted_at = datetime.now(UTC)
        changed += 1
    await session.flush()
    return changed
