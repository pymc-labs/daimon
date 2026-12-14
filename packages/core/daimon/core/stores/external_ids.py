"""Store for a person's accounts elsewhere: a company email, a GitHub account, and so on.

One home in two states. `account_external_ids` holds a tie to a Daimon account, one per
kind. `pending_identity_links` holds a tie made for a chat user with no account yet (an
admin's or an import's); `apply_pending` moves it once their account exists.

A GitHub link's sign-in, its sealed tokens, lives in `github_user_links` alone until the
release that drops that table. Its identity (the GitHub account's number and login, how and
from which chat account it was made, its status and link generation) is also kept here, in
the account's `github` tie: `stores.github_links` reads who is linked from it where the
`github_user_access` switch is On, and writes it there (`sync_github_identities`).
Migration `0257_copy_github_links` copied each link without its tokens, every removal of an
old link removes its copy (`remove_github_ties`), and `copy_github_links` carries
everything, tokens included, once, in the release that drops the old tables.

Every function runs in the caller's session and transaction.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, cast

from daimon.core._models import AccountExternalId, PendingIdentityLink
from sqlalchemy import CursorResult, Select, bindparam, delete, func, select, text
from sqlalchemy.dialects.postgresql import ARRAY, insert
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.asyncio import AsyncSession

EMAIL: Final = "email"
GITHUB: Final = "github"
IMPORTED: Final = "imported"
"""How a tie the cutover's import made says it was made: it stands until the person's own
sign-in replaces it, and `copy_github_links` keeps it."""
GITHUB_MAX: Final = 2**63 - 1
"""The largest GitHub account number a tie may hold (a `BIGINT`, as the access cache reads it)."""
_EMAIL: Final = re.compile(r"[^@\s]{1,64}@[^@\s]{1,255}")
_DIGITS: Final = re.compile(r"\+?[0-9]{1,25}")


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
    if kind == GITHUB:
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


async def get(session: AsyncSession, *, account_id: uuid.UUID, kind: str) -> ExternalId | None:
    """The account's tie of one kind, or None."""
    row = await session.get(AccountExternalId, (account_id, kind))
    return None if row is None else _of(row)


async def get_in(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID, kind: str
) -> ExternalId | None:
    """The account's tie of one kind, only when the account is in workspace `tenant_id`."""
    row = await session.scalar(
        select(AccountExternalId).where(
            AccountExternalId.tenant_id == tenant_id,
            AccountExternalId.account_id == account_id,
            AccountExternalId.kind == kind,
        )
    )
    return None if row is None else _of(row)


async def list_for_account(session: AsyncSession, *, account_id: uuid.UUID) -> list[ExternalId]:
    """Every tie of the account, by kind."""
    rows = await session.scalars(
        select(AccountExternalId)
        .where(AccountExternalId.account_id == account_id)
        .order_by(AccountExternalId.kind)
    )
    return [_of(row) for row in rows]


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


async def apply_pending(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    account_id: uuid.UUID,
) -> int:
    """Move the ties held for a chat user onto their account, once it exists. A kind the
    account already has keeps its own tie; the held one is dropped. How many moved."""
    moved = await session.execute(
        text(
            """
            WITH gone AS (
                DELETE FROM pending_identity_links
                WHERE tenant_id = :tenant AND platform = :platform
                  AND platform_user_id = :user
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
    return cast(CursorResult[Any], moved).rowcount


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


def _pending(tenant_id: uuid.UUID, platform: str, platform_user_id: str) -> list[Any]:
    return [
        PendingIdentityLink.tenant_id == tenant_id,
        PendingIdentityLink.platform == platform,
        PendingIdentityLink.platform_user_id == platform_user_id,
    ]


async def count_pending_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    return (
        await session.scalar(
            select(func.count())
            .select_from(PendingIdentityLink)
            .where(*_pending(tenant_id, platform, platform_user_id))
        )
    ) or 0


async def delete_pending_for_platform_user(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> int:
    done = await session.execute(
        delete(PendingIdentityLink).where(*_pending(tenant_id, platform, platform_user_id))
    )
    return cast(CursorResult[Any], done).rowcount


# ---- The GitHub links' carry-over ------------------------------------------------------------


async def remove_github_ties(
    session: AsyncSession, *, account_ids: Collection[uuid.UUID] | Select[tuple[uuid.UUID]]
) -> int:
    """Remove the copied `github` tie of each account whose old GitHub link was removed, in
    the same transaction. Every remover of an `account_github_links` row calls it; an
    account's own deletion cascades both. How many went."""
    ids = account_ids if isinstance(account_ids, Select) else list(account_ids)
    done = await session.execute(
        delete(AccountExternalId).where(
            AccountExternalId.kind == GITHUB, AccountExternalId.account_id.in_(ids)
        )
    )
    return cast(CursorResult[Any], done).rowcount


async def copy_github_links(session: AsyncSession) -> int:
    """Make every account's `github` tie match `account_github_links` and `github_user_links`,
    in every tenant: add or update each linked account's tie (id, login, how, status,
    generations), which replaces an imported tie with the person's own sign-in, and remove a
    `github` tie whose old link is gone, except one the import made (`IMPORTED`): that one
    never had an old link.

    It also brings the sealed tokens and their expiry, which the migration's copy and
    `sync_github_identities` leave out. Nothing calls it while Daimon runs: the release that
    drops the old tables runs it once, after the last release that writes only them has
    stopped, so no refresh can rotate a token it has not copied. Running it again changes
    nothing. How many ties it added, changed or removed."""
    changed = await session.execute(
        text(
            """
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
        )
    )
    gone = await session.execute(
        text(
            """
            DELETE FROM account_external_ids e
            WHERE e.kind = 'github' AND e.how <> :imported AND NOT EXISTS (
                SELECT 1 FROM account_github_links l
                JOIN github_user_links u ON u.github_user_id = l.github_user_id
                WHERE l.account_id = e.account_id
            )
            """
        ),
        {"imported": IMPORTED},
    )
    return cast(CursorResult[Any], changed).rowcount + cast(CursorResult[Any], gone).rowcount


async def sync_github_identities(
    session: AsyncSession, *, account_ids: Collection[uuid.UUID]
) -> int:
    """Make the `github` tie of each of `account_ids` carry its link's identity as
    `account_github_links` and `github_user_links` hold it: the GitHub account's number and
    login, how and from which chat account it was made, when, its status and link generation.
    Never a token or the token generation: those stay in `github_user_links`. An account with
    no old link loses a tie it made by signing in, and keeps an imported one (`IMPORTED`).
    How many ties it added, changed or removed.

    It locks the ties it writes and, for a new tie, its account and workspace rows (key
    share, the foreign keys' check), and waits on a tie another transaction is adding:
    `stores.github_links` runs it in a savepoint that gives up rather than wait."""
    if not account_ids:
        return 0
    ids = bindparam("ids", sorted(set(account_ids)), type_=ARRAY(PG_UUID(as_uuid=True)))
    changed = await session.execute(
        text(
            """
            INSERT INTO account_external_ids (
                tenant_id, account_id, kind, value, label, how, platform, platform_user_id,
                status, link_generation, made_at
            )
            SELECT a.tenant_id, l.account_id, 'github', u.github_user_id::text, u.login,
                l.verified_via, l.platform, l.platform_user_id, u.status, u.link_generation,
                l.linked_at
            FROM account_github_links l
            JOIN github_user_links u ON u.github_user_id = l.github_user_id
            JOIN accounts a ON a.id = l.account_id
            WHERE l.account_id = ANY(:ids)
            ORDER BY l.account_id
            ON CONFLICT (account_id, kind) DO UPDATE SET
                value = excluded.value, label = excluded.label, how = excluded.how,
                platform = excluded.platform, platform_user_id = excluded.platform_user_id,
                status = excluded.status, link_generation = excluded.link_generation,
                made_at = excluded.made_at
            WHERE (
                account_external_ids.value, account_external_ids.label, account_external_ids.how,
                account_external_ids.platform, account_external_ids.platform_user_id,
                account_external_ids.status, account_external_ids.link_generation,
                account_external_ids.made_at
            ) IS DISTINCT FROM (
                excluded.value, excluded.label, excluded.how, excluded.platform,
                excluded.platform_user_id, excluded.status, excluded.link_generation,
                excluded.made_at
            )
            """
        ).bindparams(ids),
    )
    gone = await session.execute(
        text(
            """
            DELETE FROM account_external_ids e
            WHERE e.kind = 'github' AND e.how <> :imported AND e.account_id = ANY(:ids)
              AND NOT EXISTS (
                SELECT 1 FROM account_github_links l WHERE l.account_id = e.account_id
              )
            """
        ).bindparams(ids),
        {"imported": IMPORTED},
    )
    return cast(CursorResult[Any], changed).rowcount + cast(CursorResult[Any], gone).rowcount
