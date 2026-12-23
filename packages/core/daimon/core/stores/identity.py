"""Identity store — accounts, CLI/platform principals, and link lifecycle."""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple, cast
from uuid import UUID

from daimon.core._models import (
    Account,
    CliPrincipal,
    PlatformPrincipal,
    PrincipalLink,
    Tenant,
    WebPerson,
    WorkspaceMember,
    WorkspaceMemberSync,
)
from daimon.core.signed_contents import is_canonical_id
from daimon.core.stores.domain import (
    CHAT_PLATFORMS,
    CliPrincipalRow,
    PersonalKeyOwner,
    PersonalKeyOwnerFailure,
    PlatformPrincipalRow,
)
from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ColumnElement


async def get_or_create_cli_principal(
    session: AsyncSession, *, tenant_id: uuid.UUID, os_user: str
) -> CliPrincipalRow:
    """Look up the CLI principal for `os_user`; create account + principal if absent."""
    existing = await session.execute(
        select(CliPrincipal).where(
            CliPrincipal.tenant_id == tenant_id,
            CliPrincipal.os_user == os_user,
        )
    )
    orm = existing.scalar_one_or_none()
    if orm is not None:
        return CliPrincipalRow.model_validate(orm)

    account = Account(tenant_id=tenant_id, role="user")
    session.add(account)
    await session.flush()

    principal = CliPrincipal(tenant_id=tenant_id, os_user=os_user, account_id=account.id)
    session.add(principal)
    await session.flush()
    return CliPrincipalRow.model_validate(principal)


async def get_or_create_platform_principal(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, external_id: str
) -> PlatformPrincipalRow:
    """Reuse the tenant's principal, including when another transaction creates it."""
    lookup = select(PlatformPrincipal).where(
        PlatformPrincipal.tenant_id == tenant_id,
        PlatformPrincipal.platform == platform,
        PlatformPrincipal.external_id == external_id,
    )
    orm = (await session.execute(lookup)).scalar_one_or_none()
    if orm is not None:
        return PlatformPrincipalRow.model_validate(orm)

    # A concurrent enrollment can be invisible to the SELECT yet win the unique
    # key. Roll back its losing account too, without touching the caller's work.
    async with session.begin_nested() as savepoint:
        account = Account(tenant_id=tenant_id, role="user")
        session.add(account)
        await session.flush()
        orm = (
            await session.execute(
                insert(PlatformPrincipal)
                .values(
                    tenant_id=tenant_id,
                    platform=platform,
                    external_id=external_id,
                    account_id=account.id,
                )
                .on_conflict_do_nothing(constraint="uq_platform_principal")
                .returning(PlatformPrincipal)
            )
        ).scalar_one_or_none()
        if orm is None:
            await savepoint.rollback()

    if orm is None:
        # READ COMMITTED gives this statement a fresh snapshot of the winner.
        # Only the named uniqueness conflict is ignored; other errors propagate.
        orm = (await session.execute(lookup)).scalar_one()
    return PlatformPrincipalRow.model_validate(orm)


async def create_platform_principal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_id: str,
    account_id: uuid.UUID,
) -> PlatformPrincipalRow:
    """Record `(platform, external_id)` as an existing account's.

    For a platform id proven by sign-in before the platform ever saw it, so its first
    message there runs as the account that signed in.
    """
    principal = PlatformPrincipal(
        tenant_id=tenant_id, platform=platform, external_id=external_id, account_id=account_id
    )
    session.add(principal)
    await session.flush()
    return PlatformPrincipalRow.model_validate(principal)


async def mark_principal_foreign(
    session: AsyncSession, *, principal_id: uuid.UUID, home_id: str
) -> None:
    """Record the home organisation of a principal verified to belong to another one.

    Sticky: set only while unset, and never cleared by code, so a later lookup
    that cannot tell cannot turn a client back into a member.
    """
    await session.execute(
        update(PlatformPrincipal)
        .where(PlatformPrincipal.id == principal_id, PlatformPrincipal.foreign_home_id.is_(None))
        .values(foreign_home_id=home_id)
    )


async def find_platform_principal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    external_id: str,
) -> PlatformPrincipalRow | None:
    """Look up `(tenant_id, platform, external_id)`. Returns None on miss — NEVER creates.

    Read-only counterpart of `get_or_create_platform_principal`. Used by surfaces
    (notably /privacy) that need to ask "does this platform user have any daimon
    state?" without minting an Account row as a side effect.
    """
    stmt = select(PlatformPrincipal).where(
        PlatformPrincipal.tenant_id == tenant_id,
        PlatformPrincipal.platform == platform,
        PlatformPrincipal.external_id == external_id,
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else PlatformPrincipalRow.model_validate(orm)


async def delete_for_principal(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    kind: Literal["cli", "platform"],
) -> int:
    """Delete the principal row by id. Returns rowcount; never raises on 0."""
    Model = CliPrincipal if kind == "cli" else PlatformPrincipal
    result = await session.execute(delete(Model).where(Model.id == principal_id))
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def delete_principal_links_for_principal(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    kind: Literal["cli", "platform"],
) -> int:
    """Delete all principal_links rows referencing this principal on the named side.

    Returns rowcount; never raises on 0 (idempotency contract).
    """
    col = PrincipalLink.cli_principal_id if kind == "cli" else PrincipalLink.platform_principal_id
    result = await session.execute(delete(PrincipalLink).where(col == principal_id))
    rowcount = cast(CursorResult[Any], result).rowcount
    await session.flush()
    return rowcount


async def count_principal_links_for_account(
    session: AsyncSession,
    *,
    cli_principal_ids: list[uuid.UUID],
    platform_principal_ids: list[uuid.UUID],
) -> int:
    """Count distinct principal_link rows touching any of the given principal ids.

    Mirrors what `purge_account` deletes: each link involving any CLI or platform
    principal under the account is deleted exactly once, regardless of how many
    of its endpoints fall in the input lists. Used by the /privacy cascade preview.
    """
    if not cli_principal_ids and not platform_principal_ids:
        return 0
    conditions: list[ColumnElement[bool]] = []
    if cli_principal_ids:
        conditions.append(PrincipalLink.cli_principal_id.in_(cli_principal_ids))
    if platform_principal_ids:
        conditions.append(PrincipalLink.platform_principal_id.in_(platform_principal_ids))
    stmt = select(func.count()).select_from(PrincipalLink).where(or_(*conditions))
    return int((await session.execute(stmt)).scalar_one())


async def get_principal_by_id(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    kind: Literal["cli", "platform"],
) -> CliPrincipalRow | PlatformPrincipalRow | None:
    """Look up a principal by id and kind. Returns None if absent.

    Used by the GDPR purge orchestrator to resolve a `(principal_id, kind)`
    request to the row needed by `_purge_principal_in_session`. Lives here
    (not in `purge.py`) to keep ORM imports out of the orchestrator.
    """
    if kind == "cli":
        cli_stmt = select(CliPrincipal).where(CliPrincipal.id == principal_id)
        cli_orm = (await session.execute(cli_stmt)).scalar_one_or_none()
        return CliPrincipalRow.model_validate(cli_orm) if cli_orm is not None else None
    return await _platform_principal_by_id(session, principal_id=principal_id)


async def lock_cli_principal_for_delete(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
) -> CliPrincipalRow | None:
    rows = await lock_cli_principals_for_delete(session, principal_ids=(principal_id,))
    return rows[0] if rows else None


async def _platform_principal_by_id(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    lock: Literal["share", "delete"] | None = None,
) -> PlatformPrincipalRow | None:
    stmt = select(PlatformPrincipal).where(PlatformPrincipal.id == principal_id)
    if lock is not None:
        stmt = stmt.with_for_update(read=lock == "share").execution_options(populate_existing=True)
    row = await session.scalar(stmt)
    return PlatformPrincipalRow.model_validate(row) if row is not None else None


async def lock_platform_principal(
    session: AsyncSession, *, principal_id: uuid.UUID, deleting: bool = False
) -> PlatformPrincipalRow | None:
    """Recheck the current identity under a lock held through approval write or erasure."""
    return await _platform_principal_by_id(
        session, principal_id=principal_id, lock="delete" if deleting else "share"
    )


@dataclass(frozen=True, slots=True)
class PersonalIdentity:
    tenant_id: UUID
    account_id: UUID
    principal_id: UUID
    platform: Literal["discord"]
    workspace_id: str
    platform_user_id: str


class _PersonalKeyIdentity(NamedTuple):
    tenant_id: uuid.UUID
    platform: str
    workspace_id: str
    provision_status: str
    archived_at: object
    retired_at: object
    account_id: uuid.UUID | None
    home_tenant_id: uuid.UUID | None
    role: str | None
    person_id: uuid.UUID | None
    kind: str | None
    status: str | None
    principal_id: uuid.UUID | None
    platform_user_id: str | None
    foreign_home_id: str | None
    synced: uuid.UUID | None
    member: str | None


async def _read_personal_identity_rows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> Sequence[_PersonalKeyIdentity]:
    from daimon.core.stores import read_persisted_columns

    statement = (
        select(
            Tenant.id.label("tenant_id"),
            Tenant.platform,
            Tenant.external_id.label("workspace_id"),
            Tenant.provision_status,
            Tenant.archived_at,
            Tenant.retired_at,
            Account.id.label("account_id"),
            Account.tenant_id.label("home_tenant_id"),
            Account.role,
            WebPerson.id.label("person_id"),
            WebPerson.kind,
            WebPerson.status,
            PlatformPrincipal.id.label("principal_id"),
            PlatformPrincipal.external_id.label("platform_user_id"),
            PlatformPrincipal.foreign_home_id,
            WorkspaceMemberSync.tenant_id.label("synced"),
            WorkspaceMember.platform_user_id.label("member"),
        )
        .select_from(Tenant)
        .outerjoin(Account, Account.id == account_id)
        .outerjoin(
            WebPerson, (WebPerson.tenant_id == Tenant.id) & (WebPerson.account_id == Account.id)
        )
        .outerjoin(
            PlatformPrincipal,
            (PlatformPrincipal.account_id == Account.id)
            & (PlatformPrincipal.tenant_id == Tenant.id)
            & (PlatformPrincipal.platform == Tenant.platform),
        )
        .outerjoin(
            WorkspaceMember,
            (WorkspaceMember.tenant_id == Tenant.id)
            & (WorkspaceMember.platform_user_id == PlatformPrincipal.external_id),
        )
        .outerjoin(WorkspaceMemberSync, WorkspaceMemberSync.tenant_id == Tenant.id)
        .where(Tenant.id == tenant_id)
        .order_by(PlatformPrincipal.id)
    )
    rows = (await read_persisted_columns(session, statement, reject_new=True)).all()
    return [_PersonalKeyIdentity(*row) for row in rows]


async def personal_identity(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    account_id: UUID,
) -> PersonalIdentity | PersonalKeyOwnerFailure:
    identities = await _read_personal_identity_rows(
        session, tenant_id=tenant_id, account_id=account_id
    )
    if not identities:
        return "missing_tenant"
    identity = identities[0]
    if identity.account_id is None:
        return "link"
    if any(row.status == "suspended" for row in identities):
        return "suspended"
    people = {row.person_id: row for row in identities if row.person_id is not None}
    if len(people) > 1:
        return "link"
    if any(person.kind != "member" or person.status != "active" for person in people.values()):
        return "membership"
    if failure := _personal_workspace_failure(identity):
        return failure
    return _current_personal_identity(identities, account_id=identity.account_id)


def _personal_workspace_failure(
    identity: _PersonalKeyIdentity,
) -> Literal["link", "membership"] | None:
    from daimon.core.evals.eval_tenant import is_eval_tenant

    if (
        is_eval_tenant(identity.tenant_id)
        or identity.platform != "discord"
        or identity.provision_status != "ready"
        or identity.archived_at is not None
        or identity.retired_at is not None
    ):
        return "membership"
    if identity.home_tenant_id != identity.tenant_id:
        return "link"
    return None


def _current_personal_identity(
    identities: Sequence[_PersonalKeyIdentity], *, account_id: UUID
) -> PersonalIdentity | PersonalKeyOwnerFailure:
    identity = identities[0]
    if identity.role not in {"user", "admin"}:
        return "membership"
    platform_user_id = identity.platform_user_id
    if (
        len(identities) != 1
        or identity.principal_id is None
        or not is_canonical_id(platform_user_id)
    ):
        return "link"
    if identity.foreign_home_id is not None:
        return "membership"
    if not _matches_personal_workspace(identity.tenant_id, identity.workspace_id):
        return "link"
    if identity.synced is None or identity.member is None:
        return "membership"
    return PersonalIdentity(
        tenant_id=identity.tenant_id,
        account_id=account_id,
        principal_id=identity.principal_id,
        platform="discord",
        workspace_id=identity.workspace_id,
        platform_user_id=platform_user_id,
    )


async def read_personal_key_identity(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> tuple[PersonalKeyOwner | PersonalKeyOwnerFailure, Sequence[_PersonalKeyIdentity]]:
    """Keep observable bindings available even when the owner is ineligible."""
    identities = await _read_personal_identity_rows(
        session, tenant_id=tenant_id, account_id=account_id
    )
    return _personal_key_owner_of(identities), identities


def _personal_key_owner_of(
    identities: Sequence[_PersonalKeyIdentity],
) -> PersonalKeyOwner | PersonalKeyOwnerFailure:
    if not identities:
        return "missing_tenant"
    identity = identities[0]
    if identity.account_id is None or identity.person_id is None:
        return "link"
    if identity.status == "suspended":
        return "suspended"
    if failure := _personal_workspace_failure(identity):
        return failure
    if identity.kind != "member":
        return "membership"
    current = _current_personal_identity(identities, account_id=identity.account_id)
    if not isinstance(current, PersonalIdentity):
        return current
    return PersonalKeyOwner(
        tenant_id=current.tenant_id,
        account_id=current.account_id,
        person_id=identity.person_id,
        principal_id=current.principal_id,
        platform=current.platform,
        workspace_id=current.workspace_id,
        platform_user_id=current.platform_user_id,
    )


def _matches_personal_workspace(tenant_id: UUID, workspace_id: str) -> bool:
    from daimon.core.ma_identity import derive_tenant_uuid

    return (
        is_canonical_id(workspace_id)
        and derive_tenant_uuid(platform="discord", workspace_id=workspace_id) == tenant_id
    )


def valid_personal_key_owner(owner: PersonalKeyOwner) -> bool:
    return (
        owner.platform == "discord"
        and is_canonical_id(owner.platform_user_id)
        and _matches_personal_workspace(owner.tenant_id, owner.workspace_id)
    )


async def personal_key_owner(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
) -> PersonalKeyOwner | PersonalKeyOwnerFailure:
    owner, _ = await read_personal_key_identity(session, tenant_id=tenant_id, account_id=account_id)
    return owner


async def lock_personal_key_person(
    session: AsyncSession,
    *,
    expected: PersonalKeyOwner,
) -> PersonalKeyOwnerFailure | None:
    from daimon.core.stores import read_persisted_columns

    statement = (
        select(WebPerson.kind, WebPerson.status)
        .where(
            WebPerson.id == expected.person_id,
            WebPerson.tenant_id == expected.tenant_id,
            WebPerson.account_id == expected.account_id,
        )
        .with_for_update(read=True)
    )
    person = (await read_persisted_columns(session, statement, reject_new=True)).one_or_none()
    if person is None:
        return "link"
    kind, status = person
    if status == "suspended":
        return "suspended"
    return None if kind == "member" and status == "active" else "membership"


async def _lock_personal_membership(
    session: AsyncSession,
    *,
    expected: PersonalIdentity | PersonalKeyOwner,
) -> Literal["link", "membership"] | None:
    from daimon.core.stores import read_persisted_columns

    account = (
        select(Account.id)
        .where(Account.id == expected.account_id, Account.tenant_id == expected.tenant_id)
        .with_for_update()
    )
    if (
        await read_persisted_columns(session, account, reject_new=True)
    ).scalar_one_or_none() is None:
        return "link"
    member = (
        select(WorkspaceMember.platform_user_id)
        .where(
            WorkspaceMember.tenant_id == expected.tenant_id,
            WorkspaceMember.platform_user_id == expected.platform_user_id,
        )
        .with_for_update(read=True)
    )
    if (
        await read_persisted_columns(session, member, reject_new=True)
    ).scalar_one_or_none() is None:
        return "membership"
    marker = (
        select(WorkspaceMemberSync.tenant_id)
        .where(WorkspaceMemberSync.tenant_id == expected.tenant_id)
        .with_for_update(read=True)
    )
    if (
        await read_persisted_columns(session, marker, reject_new=True)
    ).scalar_one_or_none() is None:
        return "membership"
    return None


async def lock_personal_identity(
    session: AsyncSession,
    *,
    expected: PersonalIdentity,
) -> PersonalIdentity | PersonalKeyOwnerFailure:
    if failure := await _lock_personal_membership(session, expected=expected):
        return failure
    current = await personal_identity(
        session, tenant_id=expected.tenant_id, account_id=expected.account_id
    )
    if isinstance(current, PersonalIdentity) and current != expected:
        return "link"
    return current


async def lock_personal_key_owner(
    session: AsyncSession,
    *,
    expected: PersonalKeyOwner,
) -> PersonalKeyOwner | PersonalKeyOwnerFailure:
    if failure := await _lock_personal_membership(session, expected=expected):
        return failure
    owner = await personal_key_owner(
        session,
        tenant_id=expected.tenant_id,
        account_id=expected.account_id,
    )
    if isinstance(owner, PersonalKeyOwner) and owner != expected:
        return "link"
    return owner


async def list_cli_principals_for_account(
    session: AsyncSession, *, account_id: uuid.UUID
) -> list[CliPrincipalRow]:
    stmt = select(CliPrincipal).where(CliPrincipal.account_id == account_id)
    rows = (await session.execute(stmt)).scalars().all()
    return [CliPrincipalRow.model_validate(r) for r in rows]


async def list_platform_principals_for_account(
    session: AsyncSession, *, account_id: uuid.UUID
) -> list[PlatformPrincipalRow]:
    stmt = select(PlatformPrincipal).where(PlatformPrincipal.account_id == account_id)
    return [PlatformPrincipalRow.model_validate(row) for row in await session.scalars(stmt)]


async def lock_cli_principals_for_delete(
    session: AsyncSession,
    *,
    principal_ids: Collection[uuid.UUID],
) -> list[CliPrincipalRow]:
    stmt = (
        select(CliPrincipal)
        .where(CliPrincipal.id.in_(principal_ids))
        .order_by(CliPrincipal.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return [CliPrincipalRow.model_validate(row) for row in await session.scalars(stmt)]


async def lock_platform_principals_for_delete(
    session: AsyncSession, *, principal_ids: Collection[uuid.UUID]
) -> list[PlatformPrincipalRow]:
    """Lock fenced identities by UUID so moved rows can be distinguished from absent rows."""
    stmt = (
        select(PlatformPrincipal)
        .where(PlatformPrincipal.id.in_(principal_ids))
        .order_by(PlatformPrincipal.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return [PlatformPrincipalRow.model_validate(row) for row in await session.scalars(stmt)]


async def list_tenant_chat_platforms(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[str, ...]:
    """The chat platforms the tenant has people on, sorted: where its agents answer."""
    stmt = (
        select(PlatformPrincipal.platform)
        .where(
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform.in_(CHAT_PLATFORMS),
        )
        .distinct()
    )
    return tuple(sorted((await session.execute(stmt)).scalars()))


async def list_platform_principals_for_accounts(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_ids: Collection[uuid.UUID]
) -> list[PlatformPrincipalRow]:
    """The tenant's platform principals of any of `account_ids`."""
    if not account_ids:
        return []
    stmt = select(PlatformPrincipal).where(
        PlatformPrincipal.tenant_id == tenant_id,
        PlatformPrincipal.account_id.in_(list(account_ids)),
    )
    return [PlatformPrincipalRow.model_validate(r) for r in (await session.execute(stmt)).scalars()]


async def list_principals_by_external_ids(
    session: AsyncSession, *, tenant_id: uuid.UUID, external_ids: Collection[str]
) -> list[PlatformPrincipalRow]:
    """The tenant's platform principals whose external id is one of `external_ids`."""
    if not external_ids:
        return []
    stmt = select(PlatformPrincipal).where(
        PlatformPrincipal.tenant_id == tenant_id,
        PlatformPrincipal.external_id.in_(list(external_ids)),
    )
    return [PlatformPrincipalRow.model_validate(r) for r in (await session.execute(stmt)).scalars()]


async def get_discord_principal_for_account(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
) -> str | None:
    """Return the Discord external_id (platform_user_id) for this account, or None.

    Mirror of list_platform_principals_for_account but scalar + filtered to
    platform='discord'. Used by IdentityMiddleware to populate
    AuthIdentity.platform_user_id without changing JWT shape.
    """
    stmt = select(PlatformPrincipal.external_id).where(
        PlatformPrincipal.account_id == account_id,
        PlatformPrincipal.platform == "discord",
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_slack_principal_for_account(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
) -> str | None:
    """Return the Slack external_id (platform user id) for this account, or None.

    Slack analog of get_discord_principal_for_account — used by the /agent-setup
    audit-display resolver to render <@U…> for scope-propagation audit rows.
    """
    stmt = select(PlatformPrincipal.external_id).where(
        PlatformPrincipal.account_id == account_id,
        PlatformPrincipal.platform == "slack",
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def get_teams_principal_for_account(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
) -> str | None:
    """Return the Teams external_id (the Entra object id) for this account, or None.

    Teams analog of get_slack_principal_for_account, for naming who set an
    agent on the /here card.
    """
    stmt = select(PlatformPrincipal.external_id).where(
        PlatformPrincipal.account_id == account_id,
        PlatformPrincipal.platform == "teams",
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


async def platform_external_ids(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    account_ids: Collection[uuid.UUID],
) -> dict[uuid.UUID, str]:
    """Each account's user id on `platform` in this tenant; accounts with none are left out."""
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
