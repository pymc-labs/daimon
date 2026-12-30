"""Store for a person's accounts elsewhere: a company email, a GitHub account, and so on.

One home in two states. `account_external_ids` holds a tie to a Daimon account, one per
kind. `pending_identity_links` holds a tie made for a chat user with no account yet (an
admin's or an import's); `identity.get_or_create_platform_principal` moves it with
`apply_pending` when it makes their account.

Personal GitHub tokens still live in `github_user_links` and `account_github_links`.
`copy_github_links` keeps their identity copy in this table current in the same
transaction. An admin pairing uses its own kind, so it survives a personal link.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, cast
from uuid import UUID

import structlog
from daimon.core._models import AccountExternalId, PendingIdentityLink, PlatformPrincipal
from sqlalchemy import CursorResult, Exists, Select, delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, aliased

EMAIL: Final = "email"
GITHUB: Final = "github"
GITHUB_PAIRING: Final = "github_pairing"
IMPORTED: Final = "imported"
"""How a legacy GitHub pairing says it was made; personal sign-in leaves it in force."""
GITHUB_MAX: Final = 2**63 - 1
"""The largest GitHub account number a tie may hold (a `BIGINT`, as the access cache reads it)."""
_EMAIL: Final = re.compile(r"[^@\s]{1,64}@[^@\s]{1,255}")
_DIGITS: Final = re.compile(r"\+?[0-9]{1,25}")
_log = structlog.get_logger(__name__)


def normal_value(kind: str, value: str) -> str:
    """The one spelling of a tie's value that every writer stores and every reader compares:
    an email trimmed and lowercased, a GitHub account's number in plain decimal (`0505` and
    `+505` are `505`), anything else trimmed. Raises ValueError for a value that is not one
    of its kind."""
    found = value.strip()
    if kind == EMAIL:
        if not _EMAIL.fullmatch(found):
            raise ValueError("not an email address")
        return found.lower()
    if kind in (GITHUB, GITHUB_PAIRING):
        if not _DIGITS.fullmatch(found) or not 0 < int(found) <= GITHUB_MAX:
            raise ValueError("not a GitHub account's number")
        return str(int(found))
    if not found:
        raise ValueError("empty")
    return found


@dataclass(frozen=True)
class ExternalId:
    """One tie: its kind, value (an email, a GitHub account's numeric id), a label (a GitHub
    login), how it was made, the chat account it was made from, and its link state."""

    kind: str
    value: str
    how: str
    label: str | None = None
    platform: str | None = None
    platform_user_id: str | None = None
    status: str = "active"
    made_at: datetime | None = None


def _of(row: AccountExternalId) -> ExternalId:
    return ExternalId(
        row.kind,
        row.value,
        row.how,
        row.label,
        row.platform,
        row.platform_user_id,
        row.status,
        row.made_at,
    )


async def link(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    tie: ExternalId,
    made_by: uuid.UUID | None = None,
) -> None:
    """Tie the account to `tie`, replacing its tie of that kind."""
    values: dict[str, Any] = {
        "kind": tie.kind,
        "value": tie.value,
        "how": tie.how,
        "label": tie.label,
        "platform": tie.platform,
        "platform_user_id": tie.platform_user_id,
        "status": tie.status,
        "made_by_account_id": made_by,
        "made_at": func.now(),
    }
    new = insert(AccountExternalId).values(tenant_id=tenant_id, account_id=account_id, **values)
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[AccountExternalId.account_id, AccountExternalId.kind], set_=values
        )
    )


async def add_if_free(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    tie: ExternalId,
) -> ExternalId | None:
    """Add `tie` to the account, or with no account hold it for its chat user (`tie.platform`,
    `tie.platform_user_id`), only when that place has no tie of its kind yet. None when it
    was added; otherwise the tie already there, unchanged. The check and the write are one
    statement, so a tie someone makes at the same moment is never replaced. The value must
    already be in its one spelling (`normal_value`)."""
    if normal_value(tie.kind, tie.value) != tie.value:
        raise ValueError("Give the tie's value as normal_value spells it.")
    if account_id is not None:
        added = await session.scalar(
            insert(AccountExternalId)
            .values(
                tenant_id=tenant_id,
                account_id=account_id,
                kind=tie.kind,
                value=tie.value,
                how=tie.how,
                label=tie.label,
                platform=tie.platform,
                platform_user_id=tie.platform_user_id,
                status=tie.status,
            )
            .on_conflict_do_nothing(
                index_elements=[AccountExternalId.account_id, AccountExternalId.kind]
            )
            .returning(AccountExternalId.kind)
        )
        return (
            None if added is not None else await get(session, account_id=account_id, kind=tie.kind)
        )
    if tie.platform is None or tie.platform_user_id is None:
        raise ValueError("A held tie names its chat user.")
    added = await session.scalar(
        insert(PendingIdentityLink)
        .values(
            tenant_id=tenant_id,
            platform=tie.platform,
            platform_user_id=tie.platform_user_id,
            kind=tie.kind,
            value=tie.value,
            how=tie.how,
            label=tie.label,
        )
        .on_conflict_do_nothing()
        .returning(PendingIdentityLink.kind)
    )
    if added is not None:
        return None
    return next(
        h
        for h in await held(
            session,
            tenant_id=tenant_id,
            platform=tie.platform,
            platform_user_id=tie.platform_user_id,
        )
        if h.kind == tie.kind
    )


async def correct_imported_chat_id(
    session: AsyncSession, *, account_id: uuid.UUID, tie: ExternalId, wrong: str
) -> bool:
    """Name `tie`'s chat user on the account's tie of that kind and value, where an import
    made it and it names the chat user `wrong` instead. Whether it did."""
    done = await session.execute(
        update(AccountExternalId)
        .where(
            AccountExternalId.account_id == account_id,
            AccountExternalId.kind == tie.kind,
            func.lower(AccountExternalId.value) == tie.value.lower(),
            AccountExternalId.how == IMPORTED,
            AccountExternalId.platform == tie.platform,
            AccountExternalId.platform_user_id == wrong,
        )
        .values(platform_user_id=tie.platform_user_id)
    )
    return cast(CursorResult[Any], done).rowcount == 1


async def get(session: AsyncSession, *, account_id: uuid.UUID, kind: str) -> ExternalId | None:
    """The account's tie of one kind, or None."""
    row = await session.get(AccountExternalId, (account_id, kind))
    return None if row is None else _of(row)


async def accounts_with(
    session: AsyncSession, *, tenant_id: uuid.UUID, kind: str, value: str
) -> list[uuid.UUID]:
    """The tenant's accounts tied to `value` (any case), oldest tie first."""
    rows = await session.execute(
        select(AccountExternalId.account_id)
        .where(
            AccountExternalId.tenant_id == tenant_id,
            AccountExternalId.kind == kind,
            func.lower(AccountExternalId.value) == value.lower(),
        )
        .order_by(AccountExternalId.made_at, AccountExternalId.account_id)
    )
    return list(rows.scalars())


class PersonalEmailUnreadable(Exception): ...


IMPORT_PLATFORM: Final = "discord"
"""The chat platform an import's email ties come from; no other is read as a personal email."""


def _competing_holder(tenant_id: UUID, account: UUID | InstrumentedAttribute[UUID]) -> Exists:
    """Whether another account of the tenant holds the tie's address, in any state: the one
    competing-holder rule of `personal_email` and `company_emails`."""
    holder = aliased(AccountExternalId)
    return (
        select(holder.account_id)
        .where(
            holder.tenant_id == tenant_id,
            holder.kind == EMAIL,
            func.lower(holder.value) == func.lower(AccountExternalId.value),
            holder.account_id != account,
        )
        .exists()
    )


def _imported_email(row: Any, *, tenant_id: UUID, platform_user_id: str) -> str | None:  # noqa: ANN401 - a row of `_EMAIL_TIE` plus `competing`
    """The address of an account's email tie when it is an active import made from the same
    chat user in the same workspace, in its one spelling, held by no other account. None for
    a tie that is gone, not active or made another way; raises `PersonalEmailUnreadable` for
    one that is meant to count but contradicts itself."""
    if row.status != "active" or row.how != IMPORTED:
        return None
    if (
        row.tenant_id != tenant_id
        or row.platform != IMPORT_PLATFORM
        or row.platform_user_id != platform_user_id
    ):
        raise PersonalEmailUnreadable
    value: str = row.value
    try:
        canonical = normal_value(EMAIL, value)
    except ValueError as error:
        raise PersonalEmailUnreadable from error
    if canonical != value or row.competing:
        raise PersonalEmailUnreadable
    return value


_EMAIL_TIE: Final = (
    AccountExternalId.tenant_id,
    AccountExternalId.value,
    AccountExternalId.how,
    AccountExternalId.platform,
    AccountExternalId.platform_user_id,
    AccountExternalId.status,
)


async def personal_email(
    session: AsyncSession,
    *,
    tenant_id: UUID,
    account_id: UUID,
    platform_user_id: str,
) -> str | None:
    from daimon.core.stores import read_persisted_columns

    # One statement, so the address and its competing holders share one snapshot even at
    # READ COMMITTED, where a second statement could miss a holder whose tie was just removed.
    statement = select(
        *_EMAIL_TIE, _competing_holder(tenant_id, account_id).label("competing")
    ).where(AccountExternalId.account_id == account_id, AccountExternalId.kind == EMAIL)
    row = (await read_persisted_columns(session, statement, reject_new=True)).one_or_none()
    if row is None:
        return None
    return _imported_email(row, tenant_id=tenant_id, platform_user_id=platform_user_id)


async def company_emails(session: AsyncSession, *, tenant_id: UUID) -> dict[str, str]:
    """Each work email the workspace has linked to one chat user, with that user's id: what
    `personal_email` reads for every account (a tie it cannot read is left out), and the ties
    an import holds for chat users with no account yet. An address more than one person holds,
    in either place, is left out. Two statements, whatever the number of people."""
    from daimon.core.stores import read_persisted_columns

    statement = (
        select(
            *_EMAIL_TIE,
            PlatformPrincipal.external_id.label("chat_user"),
            _competing_holder(tenant_id, AccountExternalId.account_id).label("competing"),
        )
        .join(
            PlatformPrincipal,
            (PlatformPrincipal.account_id == AccountExternalId.account_id)
            & (PlatformPrincipal.tenant_id == tenant_id)
            & (PlatformPrincipal.platform == IMPORT_PLATFORM),
        )
        .where(AccountExternalId.tenant_id == tenant_id, AccountExternalId.kind == EMAIL)
    )
    holders: dict[str, set[str]] = {}
    for row in (await read_persisted_columns(session, statement, reject_new=True)).all():
        try:
            found = _imported_email(row, tenant_id=tenant_id, platform_user_id=row.chat_user)
        except PersonalEmailUnreadable:
            continue
        if found is not None:
            holders.setdefault(found, set()).add(row.chat_user)
    # A held tie competes with every account's tie of the address, readable or not.
    on_accounts = set(
        await session.scalars(
            select(func.lower(AccountExternalId.value)).where(
                AccountExternalId.tenant_id == tenant_id, AccountExternalId.kind == EMAIL
            )
        )
    )
    contested: set[str] = set()
    for tie in await held_by_import(session, tenant_id=tenant_id, platform=IMPORT_PLATFORM):
        if tie.kind != EMAIL or tie.platform_user_id is None:
            continue
        try:
            canonical = normal_value(EMAIL, tie.value)
        except ValueError:
            continue
        if canonical != tie.value:
            continue
        holders.setdefault(canonical, set()).add(tie.platform_user_id)
        if canonical in on_accounts:
            contested.add(canonical)
    return {
        value: next(iter(users))
        for value, users in sorted(holders.items())
        if len(users) == 1 and value not in contested
    }


async def unlink(session: AsyncSession, *, account_id: uuid.UUID, kind: str) -> str | None:
    """Remove the account's tie of one kind; the value it had, or None."""
    return (
        await session.execute(
            delete(AccountExternalId)
            .where(AccountExternalId.account_id == account_id, AccountExternalId.kind == kind)
            .returning(AccountExternalId.value)
        )
    ).scalar_one_or_none()


async def hold(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    tie: ExternalId,
    made_by: uuid.UUID | None = None,
) -> None:
    """Keep a tie for a chat user with no account yet, replacing their held tie of that kind."""
    values: dict[str, Any] = {
        "value": tie.value,
        "how": tie.how,
        "label": tie.label,
        "made_by_account_id": made_by,
        "made_at": func.now(),
    }
    new = insert(PendingIdentityLink).values(
        tenant_id=tenant_id,
        platform=platform,
        platform_user_id=platform_user_id,
        kind=tie.kind,
        **values,
    )
    await session.execute(
        new.on_conflict_do_update(
            index_elements=[
                PendingIdentityLink.tenant_id,
                PendingIdentityLink.platform,
                PendingIdentityLink.platform_user_id,
                PendingIdentityLink.kind,
            ],
            set_=values,
        )
    )


async def held(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> list[ExternalId]:
    """The ties held for a chat user, by kind."""
    rows = await session.execute(
        select(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.platform == platform,
            PendingIdentityLink.platform_user_id == platform_user_id,
        )
        .order_by(PendingIdentityLink.kind)
    )
    return [
        ExternalId(r.kind, r.value, r.how, r.label, platform, platform_user_id, made_at=r.made_at)
        for r in rows.scalars()
    ]


async def held_by_import(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str
) -> list[ExternalId]:
    """The ties an import holds for the tenant's chat users, by chat user and kind."""
    rows = await session.scalars(
        select(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.platform == platform,
            PendingIdentityLink.how == IMPORTED,
        )
        .order_by(PendingIdentityLink.platform_user_id, PendingIdentityLink.kind)
    )
    return [
        ExternalId(r.kind, r.value, r.how, r.label, platform, r.platform_user_id, made_at=r.made_at)
        for r in rows
    ]


async def drop_held_by_import(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_ids: Collection[str],
    kind: str,
    keep: str | None = None,
) -> list[str]:
    """Remove the ties of one kind an import holds for these chat users, except those of the
    value `keep`. A tie someone else held, and every tie on an account, stays. Whose went."""
    dropped = await session.scalars(
        delete(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.platform == platform,
            PendingIdentityLink.platform_user_id.in_(list(platform_user_ids)),
            PendingIdentityLink.kind == kind,
            PendingIdentityLink.how == IMPORTED,
            *([] if keep is None else [func.lower(PendingIdentityLink.value) != keep.lower()]),
        )
        .returning(PendingIdentityLink.platform_user_id)
    )
    return sorted(dropped)


async def apply_pending(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    account_id: uuid.UUID,
    github_only: bool = False,
) -> int:
    """Move the ties held for a chat user onto their account, once it exists. How many moved.

    It never gives more than running the import again would. A value another account of the
    tenant has stays held. So does one held for another chat user too: whether two chat ids
    are one person is in the import's file, not here. A kind the account already has keeps
    its own tie; the held one is dropped."""
    moved = (
        await session.execute(
            text(
                """
            WITH gone AS (
                DELETE FROM pending_identity_links h
                WHERE h.tenant_id = :tenant AND h.platform = :platform
                  AND h.platform_user_id = :user
                  AND h.kind NOT IN ('github', 'github_pairing')
                  AND NOT EXISTS (
                      SELECT 1 FROM account_external_ids a
                      WHERE a.tenant_id = h.tenant_id AND a.kind = h.kind
                        AND lower(a.value) = lower(h.value) AND a.account_id <> :account
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM pending_identity_links o
                      WHERE o.tenant_id = h.tenant_id AND o.kind = h.kind
                        AND lower(o.value) = lower(h.value)
                        AND (o.platform, o.platform_user_id) <> (h.platform, h.platform_user_id)
                  )
                RETURNING kind, value, label, how, made_by_account_id, made_at
            )
            INSERT INTO account_external_ids (
                tenant_id, account_id, kind, value, label, how, platform, platform_user_id,
                made_by_account_id, made_at
            )
            SELECT :tenant, :account, kind, value, label, how, :platform, :user,
                made_by_account_id, made_at
            FROM gone
            ON CONFLICT (account_id, kind) DO NOTHING
                """
            ),
            {
                "tenant": tenant_id,
                "platform": platform,
                "user": platform_user_id,
                "account": account_id,
            },
        )
        if not github_only
        else None
    )
    count = cast(CursorResult[Any], moved).rowcount if moved is not None else 0
    from daimon.core.stores.github_person_identity import GitHubNumberHeld, require_available

    pending = await session.scalars(
        select(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.platform == platform,
            PendingIdentityLink.platform_user_id == platform_user_id,
            PendingIdentityLink.kind.in_((GITHUB, GITHUB_PAIRING)),
        )
        .order_by(PendingIdentityLink.kind.desc())
    )
    for held_row in pending:
        value = held_row.value
        number = int(normal_value(GITHUB, value))
        try:
            await require_available(
                session,
                tenant_id=tenant_id,
                github_user_id=number,
                account_id=account_id,
                platform=platform,
                platform_user_ids=(platform_user_id,),
            )
        except GitHubNumberHeld:
            _log.warning("identity.pending_github_held_elsewhere", tenant_id=str(tenant_id))
            continue
        current = await session.get(
            PendingIdentityLink,
            (tenant_id, platform, platform_user_id, held_row.kind),
            with_for_update=True,
            populate_existing=True,
        )
        if current is None or current.value != value:
            continue
        held_row = current
        existing = await session.get(AccountExternalId, (account_id, held_row.kind))
        if (
            held_row.kind == GITHUB
            and held_row.how == IMPORTED
            and await session.get(AccountExternalId, (account_id, GITHUB_PAIRING)) is not None
        ):
            _log.warning("identity.pending_github_pairing_exists", tenant_id=str(tenant_id))
            await session.delete(held_row)
            continue
        if existing is None:
            added = await session.scalar(
                insert(AccountExternalId)
                .values(
                    tenant_id=tenant_id,
                    account_id=account_id,
                    kind=held_row.kind,
                    value=held_row.value,
                    label=held_row.label,
                    how=held_row.how,
                    platform=platform,
                    platform_user_id=platform_user_id,
                    made_by_account_id=held_row.made_by_account_id,
                    made_at=held_row.made_at,
                )
                .on_conflict_do_nothing(
                    index_elements=[AccountExternalId.account_id, AccountExternalId.kind]
                )
                .returning(AccountExternalId.kind)
            )
            count += int(added is not None)
        await session.delete(held_row)
    return count


# ---- Erasure ----------------------------------------------------------------------------------


async def count_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(AccountExternalId)
            .where(AccountExternalId.account_id == account_id)
        )
    ) or 0


async def delete_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove every tie of the account (the account row would cascade them too)."""
    done = await session.execute(
        delete(AccountExternalId).where(AccountExternalId.account_id == account_id)
    )
    return cast(CursorResult[Any], done).rowcount


_HELD_FOR_USER: Final = """
    SELECT tenant_id,
        CASE WHEN kind IN ('github', 'github_pairing') THEN 'github' ELSE kind END,
        lower(value) FROM pending_identity_links
    WHERE tenant_id = :tenant AND platform = :platform AND platform_user_id = :user
"""
_HELD_FOR_ACCOUNT: Final = """
    SELECT tenant_id,
        CASE WHEN kind IN ('github', 'github_pairing') THEN 'github' ELSE kind END,
        lower(value) FROM account_external_ids WHERE account_id = :account
    UNION
    SELECT a.tenant_id, 'github', l.github_user_id::text FROM account_github_links l
    JOIN accounts a ON a.id = l.account_id
    WHERE l.account_id = :account
    UNION
    SELECT h.tenant_id,
        CASE WHEN h.kind IN ('github', 'github_pairing') THEN 'github' ELSE h.kind END,
        lower(h.value) FROM pending_identity_links h
    JOIN platform_principals p ON p.tenant_id = h.tenant_id AND p.platform = h.platform
        AND p.external_id = h.platform_user_id
    WHERE p.account_id = :account
"""


async def _delete_held(session: AsyncSession, values: str, params: dict[str, Any]) -> int:
    query = f"""
        DELETE FROM pending_identity_links
        WHERE (tenant_id,
            CASE WHEN kind IN ('github', 'github_pairing') THEN 'github' ELSE kind END,
            lower(value)) IN ({values})
    """
    return cast(CursorResult[Any], await session.execute(text(query), params)).rowcount


async def delete_pending_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    """Remove the ties held for a chat user, and those of the same values the tenant holds
    for other chat ids: the person may have two, and an erased tie must not come back
    through the second."""
    who = {"tenant": tenant_id, "platform": platform, "user": platform_user_id}
    return await _delete_held(session, _HELD_FOR_USER, who)


async def count_pending_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """What the account's erasure removes, over its chat ids, its own ties and its
    GitHub sign-in, once each."""
    query = f"""
        SELECT count(*) FROM pending_identity_links
        WHERE (tenant_id,
            CASE WHEN kind IN ('github', 'github_pairing') THEN 'github' ELSE kind END,
            lower(value)) IN ({_HELD_FOR_ACCOUNT})
    """
    return (await session.scalar(text(query), {"account": account_id})) or 0


async def delete_pending_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Remove the held ties of the same values as the account's own and its GitHub sign-in's,
    for the same reason as `delete_pending_for_platform_user`. Run it before those go."""
    return await _delete_held(session, _HELD_FOR_ACCOUNT, {"account": account_id})


# ---- The GitHub links' carry-over ------------------------------------------------------------


async def remove_github_ties(
    session: AsyncSession, *, account_ids: Collection[uuid.UUID] | Select[tuple[uuid.UUID]]
) -> int:
    """Remove personal `github` copies when their old link is removed in the same
    transaction. Legacy imported ties and admin pairings stay. How many went."""
    ids = account_ids if isinstance(account_ids, Select) else list(account_ids)
    done = await session.execute(
        delete(AccountExternalId).where(
            AccountExternalId.kind == GITHUB,
            AccountExternalId.how != IMPORTED,
            AccountExternalId.account_id.in_(ids),
        )
    )
    return cast(CursorResult[Any], done).rowcount


async def copy_github_links(
    session: AsyncSession,
    *,
    account_ids: Collection[uuid.UUID] | None = None,
    github_user_id: int | None = None,
) -> int:
    """Make every account's personal `github` tie match its sign-in in every tenant.
    An imported tie moves to a pairing before the personal copy takes its slot. A
    pairing never changes when a sign-in changes or is removed.

    It brings sealed tokens, expiry and generations into the identity copy.
    A writer passes affected accounts or the GitHub user; an unscoped call is for
    migration and reconciliation only. Running it again changes nothing."""
    ids = None if account_ids is None else set(account_ids)
    if github_user_id is not None:
        linked_ids = set(
            await session.scalars(
                text("SELECT account_id FROM account_github_links WHERE github_user_id = :user_id"),
                {"user_id": github_user_id},
            )
        )
        ids = linked_ids if ids is None else ids | linked_ids
    if ids is not None and not ids:
        return 0
    params: dict[str, Any] = {"imported": IMPORTED}
    if ids is not None:
        params["accounts"] = sorted(ids)
    on_copy = "" if ids is None else "AND e.account_id = ANY(CAST(:accounts AS uuid[]))"
    on_link = "" if ids is None else "WHERE l.account_id = ANY(CAST(:accounts AS uuid[]))"
    # Keep a pairing made before separate pairing rows existed when a personal sign-in
    # takes the `github` slot. Its number remains independent of the person's token.
    await session.execute(
        text(
            f"""
            INSERT INTO account_external_ids (
                tenant_id, account_id, kind, value, label, how, platform,
                platform_user_id, made_by_account_id, made_at
            )
            SELECT tenant_id, account_id, 'github_pairing', value, label, 'admin',
                platform, platform_user_id, made_by_account_id, made_at
            FROM account_external_ids e
            WHERE kind = 'github' AND how = :imported
              {on_copy}
              AND EXISTS (SELECT 1 FROM account_github_links l WHERE l.account_id = e.account_id)
            ON CONFLICT (account_id, kind) DO NOTHING
            """
        ),
        params,
    )
    changed = await session.execute(
        text(
            f"""
            INSERT INTO account_external_ids (
                tenant_id, account_id, kind, value, label, how, platform, platform_user_id,
                status, token_generation, link_generation, encrypted_access_token,
                encrypted_refresh_token, access_expires_at, refresh_expires_at, made_at
            )
            SELECT a.tenant_id, l.account_id, 'github', u.github_user_id::text, u.login,
                l.verified_via, l.platform, l.platform_user_id, u.status, u.token_generation,
                u.link_generation, u.encrypted_access_token, u.encrypted_refresh_token,
                u.access_expires_at, u.refresh_expires_at, l.linked_at
            FROM account_github_links l
            JOIN github_user_links u ON u.github_user_id = l.github_user_id
            JOIN accounts a ON a.id = l.account_id
            {on_link}
            ON CONFLICT (account_id, kind) DO UPDATE SET
                value = excluded.value, label = excluded.label, how = excluded.how,
                platform = excluded.platform, platform_user_id = excluded.platform_user_id,
                status = excluded.status, token_generation = excluded.token_generation,
                link_generation = excluded.link_generation,
                encrypted_access_token = excluded.encrypted_access_token,
                encrypted_refresh_token = excluded.encrypted_refresh_token,
                access_expires_at = excluded.access_expires_at,
                refresh_expires_at = excluded.refresh_expires_at, made_at = excluded.made_at
            WHERE (
                account_external_ids.value, account_external_ids.label, account_external_ids.how,
                account_external_ids.platform, account_external_ids.platform_user_id,
                account_external_ids.status, account_external_ids.token_generation,
                account_external_ids.link_generation, account_external_ids.encrypted_access_token,
                account_external_ids.encrypted_refresh_token,
                account_external_ids.access_expires_at, account_external_ids.refresh_expires_at,
                account_external_ids.made_at
            ) IS DISTINCT FROM (
                excluded.value, excluded.label, excluded.how, excluded.platform,
                excluded.platform_user_id, excluded.status, excluded.token_generation,
                excluded.link_generation, excluded.encrypted_access_token,
                excluded.encrypted_refresh_token, excluded.access_expires_at,
                excluded.refresh_expires_at, excluded.made_at
            )
            """
        ),
        params,
    )
    gone = await session.execute(
        text(
            f"""
            DELETE FROM account_external_ids e
            WHERE e.kind = 'github' AND e.how <> :imported {on_copy} AND NOT EXISTS (
                SELECT 1 FROM account_github_links l
                JOIN github_user_links u ON u.github_user_id = l.github_user_id
                WHERE l.account_id = e.account_id
            )
            """
        ),
        params,
    )
    return cast(CursorResult[Any], changed).rowcount + cast(CursorResult[Any], gone).rowcount
