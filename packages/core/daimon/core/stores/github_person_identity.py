"""One answer for a person's GitHub account, from sign-in or an admin pairing.

An imported ``github`` tie is a legacy pairing. New pairings use ``github_pairing`` so
they survive a personal sign-in and its removal. All changes use the caller's transaction.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal
from typing import cast as type_cast

import httpx
from daimon.core._models import (
    Account,
    AccountExternalId,
    AccountGitHubLink,
    GitHubUserLink,
    PendingIdentityLink,
    PlatformPrincipal,
    Tenant,
)
from daimon.core.stores import external_ids
from daimon.core.stores.external_ids import ExternalId
from sqlalchemy import String, and_, case, cast, delete, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

PAIRING: Final = external_ids.GITHUB_PAIRING
Route = Literal["own_sign_in", "pairing"]


@dataclass(frozen=True)
class GitHubIdentity:
    github_user_id: int
    route: Route
    status: Literal["active", "broken"]
    sign_in_generation: int
    login: str | None
    personal_broken: bool = False


@dataclass(frozen=True)
class GitHubHolder:
    account_id: uuid.UUID | None
    platform: str | None = None
    platform_user_id: str | None = None


class GitHubNumberHeld(ValueError):
    def __init__(self) -> None:
        super().__init__(
            "This GitHub account is already held by another person here. "
            "List GitHub pairings or ask them to unlink it first."
        )


async def lock_number(session: AsyncSession, *, tenant_id: uuid.UUID, github_user_id: int) -> None:
    """Serialize writers of one workspace's GitHub number until transaction end."""
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"github-holder:{tenant_id}:{github_user_id}"},
    )


async def holders_for_number(
    session: AsyncSession, *, tenant_id: uuid.UUID, github_user_id: int
) -> tuple[GitHubHolder, ...]:
    """Every account or pending chat person holding a GitHub number in this workspace.

    Both tie kinds, old personal sign-ins and pending ties share this conflict domain.
    A pending chat person who already has an account is reported as that account.
    """
    number = external_ids.normal_value(external_ids.GITHUB, str(github_user_id))
    attached = await session.scalars(
        select(AccountExternalId.account_id).where(
            AccountExternalId.tenant_id == tenant_id,
            AccountExternalId.kind.in_((external_ids.GITHUB, PAIRING)),
            AccountExternalId.value == number,
        )
    )
    signed_in = await session.scalars(
        select(AccountGitHubLink.account_id)
        .join(Account, Account.id == AccountGitHubLink.account_id)
        .where(Account.tenant_id == tenant_id, AccountGitHubLink.github_user_id == github_user_id)
    )
    pending = await session.execute(
        select(
            PendingIdentityLink.platform,
            PendingIdentityLink.platform_user_id,
            PlatformPrincipal.account_id,
        )
        .outerjoin(
            PlatformPrincipal,
            and_(
                PlatformPrincipal.tenant_id == PendingIdentityLink.tenant_id,
                PlatformPrincipal.platform == PendingIdentityLink.platform,
                PlatformPrincipal.external_id == PendingIdentityLink.platform_user_id,
            ),
        )
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.kind.in_((external_ids.GITHUB, PAIRING)),
            PendingIdentityLink.value == number,
        )
    )
    found = {GitHubHolder(account_id) for account_id in (*attached, *signed_in)}
    found.update(
        GitHubHolder(row.account_id)
        if row.account_id is not None
        else GitHubHolder(None, row.platform, row.platform_user_id)
        for row in pending
    )
    return tuple(
        sorted(
            found,
            key=lambda h: (str(h.account_id or ""), h.platform or "", h.platform_user_id or ""),
        )
    )


async def other_holder(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    github_user_id: int,
    account_id: uuid.UUID | None = None,
    platform: str | None = None,
    platform_user_ids: Collection[str] = (),
) -> GitHubHolder | None:
    for holder in await holders_for_number(
        session, tenant_id=tenant_id, github_user_id=github_user_id
    ):
        if account_id is not None and holder.account_id == account_id:
            continue
        if (
            holder.account_id is None
            and holder.platform == platform
            and holder.platform_user_id in platform_user_ids
        ):
            continue
        return holder
    return None


async def require_available(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    github_user_id: int,
    account_id: uuid.UUID | None = None,
    platform: str | None = None,
    platform_user_ids: Collection[str] = (),
) -> None:
    await lock_number(session, tenant_id=tenant_id, github_user_id=github_user_id)
    if (
        await other_holder(
            session,
            tenant_id=tenant_id,
            github_user_id=github_user_id,
            account_id=account_id,
            platform=platform,
            platform_user_ids=platform_user_ids,
        )
        is not None
    ):
        raise GitHubNumberHeld


async def pair_target(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    platform: str | None,
    platform_user_id: str | None,
) -> uuid.UUID | None:
    """Resolve an operator's target within one live workspace, or hold it for later."""
    tenant = await session.get(Tenant, tenant_id)
    if tenant is None or tenant.archived_at is not None or tenant.retired_at is not None:
        raise ValueError("This workspace is not active. Choose an active workspace.")
    if account_id is not None:
        if platform is not None or platform_user_id is not None:
            raise ValueError("Give an account or a platform and user ID.")
        account = await session.get(Account, account_id)
        if account is None or account.tenant_id != tenant_id:
            raise ValueError("Account not found in this workspace. Choose a member here.")
        foreign = await session.scalar(
            select(PlatformPrincipal.id).where(
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.account_id == account_id,
                PlatformPrincipal.foreign_home_id.is_not(None),
            )
        )
        if foreign is not None:
            raise ValueError(
                "This person is from another organisation. Pair a member here instead."
            )
        return account_id
    if platform is None or platform_user_id is None:
        raise ValueError("Give an account or a platform and user ID.")
    if platform != tenant.platform:
        raise ValueError("Use this workspace's chat platform and a member's user ID.")
    principal = await session.scalar(
        select(PlatformPrincipal).where(
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform == platform,
            PlatformPrincipal.external_id == platform_user_id,
        )
    )
    if principal is not None and principal.foreign_home_id is not None:
        raise ValueError("This person is from another organisation. Pair a member here instead.")
    return principal.account_id if principal is not None else None


def rows(tenant_id: uuid.UUID, *, now: datetime | None = None):  # type: ignore[no-untyped-def]
    """The resolver's SQL form for batch readers such as the access refresh."""
    paired = aliased(AccountExternalId)
    imported = aliased(AccountExternalId)
    pair_number = func.coalesce(paired.value, imported.value)
    pair_login = case((paired.value.is_not(None), paired.label), else_=imported.label)
    same = pair_number == cast(GitHubUserLink.github_user_id, String)
    own = AccountGitHubLink.github_user_id.is_not(None)
    expired = and_(
        GitHubUserLink.access_expires_at <= (now if now is not None else func.now()),
        or_(
            GitHubUserLink.encrypted_refresh_token.is_(None),
            GitHubUserLink.refresh_expires_at.is_(None),
            GitHubUserLink.refresh_expires_at <= (now if now is not None else func.now()),
        ),
    )
    working = and_(GitHubUserLink.status == "active", ~expired)
    use_pair = and_(pair_number.is_not(None), (~own | (~working & same)))
    return (
        select(
            Account.id.label("account_id"),
            case(
                (use_pair, pair_number),
                (own, cast(GitHubUserLink.github_user_id, String)),
                else_=pair_number,
            ).label("number"),
            case((use_pair, pair_login), (own, GitHubUserLink.login), else_=pair_login).label(
                "login"
            ),
            case((use_pair, "pairing"), (own, "own_sign_in"), else_="pairing").label("route"),
            case(
                (use_pair, "active"),
                (own, case((working, "active"), else_="broken")),
                else_="active",
            ).label("status"),
            case((own, GitHubUserLink.link_generation), else_=0).label("generation"),
            case((own, ~working), else_=False).label("personal_broken"),
        )
        .select_from(Account)
        .outerjoin(AccountGitHubLink, AccountGitHubLink.account_id == Account.id)
        .outerjoin(
            GitHubUserLink, GitHubUserLink.github_user_id == AccountGitHubLink.github_user_id
        )
        .outerjoin(paired, and_(paired.account_id == Account.id, paired.kind == PAIRING))
        .outerjoin(
            imported,
            and_(
                imported.account_id == Account.id,
                imported.kind == external_ids.GITHUB,
                imported.how == external_ids.IMPORTED,
            ),
        )
        .where(Account.tenant_id == tenant_id)
    )


async def resolve(
    session: AsyncSession, *, account_id: uuid.UUID, now: datetime | None = None
) -> GitHubIdentity | None:
    tenant_id = await session.scalar(select(Account.tenant_id).where(Account.id == account_id))
    if tenant_id is None:
        return None
    row = (
        await session.execute(rows(tenant_id, now=now).where(Account.id == account_id))
    ).one_or_none()
    if row is None or row.number is None:
        return None
    number = external_ids.normal_value(external_ids.GITHUB, row.number)
    return GitHubIdentity(
        int(number), row.route, row.status, row.generation, row.login, row.personal_broken
    )


async def pair(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    platform: str | None,
    platform_user_id: str | None,
    github_user_id: int,
    login: str,
    made_by: uuid.UUID,
) -> None:
    number = external_ids.normal_value(external_ids.GITHUB, str(github_user_id))
    await lock_number(session, tenant_id=tenant_id, github_user_id=github_user_id)
    account_id = await pair_target(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        platform=platform if account_id is None else None,
        platform_user_id=platform_user_id if account_id is None else None,
    )
    await require_available(
        session,
        tenant_id=tenant_id,
        github_user_id=github_user_id,
        account_id=account_id,
        platform=platform,
        platform_user_ids=(platform_user_id,) if platform_user_id is not None else (),
    )
    if account_id is not None and platform is not None:
        tenant = await session.get(Tenant, tenant_id)
        assert tenant is not None
        if platform != tenant.platform:
            raise ValueError("Use this workspace's chat platform and a member's user ID.")
    tie = ExternalId(PAIRING, number, "admin", login, platform, platform_user_id)
    if account_id is None:
        if platform is None or platform_user_id is None:
            raise ValueError("A pending pairing needs a chat person.")
        await unpair_pending(
            session, tenant_id=tenant_id, platform=platform, platform_user_id=platform_user_id
        )
        await external_ids.hold(
            session,
            tenant_id=tenant_id,
            platform=platform,
            platform_user_id=platform_user_id,
            tie=tie,
            made_by=made_by,
        )
    else:
        await unpair(session, account_id=account_id)
        await external_ids.link(
            session, tenant_id=tenant_id, account_id=account_id, tie=tie, made_by=made_by
        )


async def unpair(session: AsyncSession, *, account_id: uuid.UUID) -> bool:
    removed = await external_ids.unlink(session, account_id=account_id, kind=PAIRING)
    imported = await session.execute(
        delete(AccountExternalId)
        .where(
            AccountExternalId.account_id == account_id,
            AccountExternalId.kind == external_ids.GITHUB,
            AccountExternalId.how == external_ids.IMPORTED,
        )
        .returning(AccountExternalId.value)
    )
    return removed is not None or imported.scalar_one_or_none() is not None


async def unpair_pending(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, platform_user_id: str
) -> bool:
    from daimon.core._models import PendingIdentityLink

    removed = await session.execute(
        delete(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            PendingIdentityLink.platform == platform,
            PendingIdentityLink.platform_user_id == platform_user_id,
            (PendingIdentityLink.kind == PAIRING)
            | (
                (PendingIdentityLink.kind == external_ids.GITHUB)
                & (PendingIdentityLink.how == external_ids.IMPORTED)
            ),
        )
        .returning(PendingIdentityLink.kind)
    )
    return removed.first() is not None


async def unpair_person(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    platform: str | None,
    platform_user_id: str | None,
) -> bool:
    """Remove attached and held pairings for the same chat person."""
    removed = await unpair(session, account_id=account_id) if account_id is not None else False
    users: set[tuple[str, str]] = set()
    if platform is not None and platform_user_id is not None:
        users.add((platform, platform_user_id))
    if account_id is not None:
        principals = await session.execute(
            select(PlatformPrincipal.platform, PlatformPrincipal.external_id).where(
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.account_id == account_id,
            )
        )
        users.update(principals.tuples())
    for own_platform, own_user in sorted(users):
        removed = (
            await unpair_pending(
                session, tenant_id=tenant_id, platform=own_platform, platform_user_id=own_user
            )
            or removed
        )
    return removed


async def lookup_username(
    http: httpx.AsyncClient, *, username: str, app_token: str
) -> tuple[int, str]:
    """Resolve the username once as the GitHub App; store the returned number."""
    login = username.strip().removeprefix("@")
    if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?", login):
        raise ValueError("Give one GitHub username.")
    reply = await http.get(
        f"https://api.github.com/users/{login}",
        headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "Authorization": f"Bearer {app_token}",
        },
    )
    if reply.status_code == 404:
        raise ValueError("GitHub username not found.")
    reply.raise_for_status()
    body: object = reply.json()
    if not isinstance(body, dict):
        raise ValueError("That GitHub name is not a person.")
    details = type_cast(dict[str, object], body)
    if details.get("type") != "User":
        raise ValueError("That GitHub name is not a person.")
    user_id, canonical = details.get("id"), details.get("login")
    if not isinstance(user_id, int) or isinstance(user_id, bool) or not isinstance(canonical, str):
        raise ValueError("GitHub returned an invalid account.")
    external_ids.normal_value(external_ids.GITHUB, str(user_id))
    return user_id, canonical


@dataclass(frozen=True)
class Pairing:
    account_id: uuid.UUID | None
    platform: str | None
    platform_user_id: str | None
    github_user_id: int
    login: str | None
    made_by: uuid.UUID | None
    made_at: datetime


async def list_pairings(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[Pairing]:
    from daimon.core._models import PendingIdentityLink

    attached = await session.scalars(
        select(AccountExternalId)
        .where(
            AccountExternalId.tenant_id == tenant_id,
            (AccountExternalId.kind == PAIRING)
            | (
                (AccountExternalId.kind == external_ids.GITHUB)
                & (AccountExternalId.how == external_ids.IMPORTED)
            ),
        )
        .order_by(AccountExternalId.made_at)
    )
    pending = await session.scalars(
        select(PendingIdentityLink)
        .where(
            PendingIdentityLink.tenant_id == tenant_id,
            (PendingIdentityLink.kind == PAIRING)
            | (
                (PendingIdentityLink.kind == external_ids.GITHUB)
                & (PendingIdentityLink.how == external_ids.IMPORTED)
            ),
        )
        .order_by(PendingIdentityLink.made_at)
    )
    return [
        Pairing(
            r.account_id,
            r.platform,
            r.platform_user_id,
            int(r.value),
            r.label,
            r.made_by_account_id,
            r.made_at,
        )
        for r in attached
    ] + [
        Pairing(
            None,
            r.platform,
            r.platform_user_id,
            int(r.value),
            r.label,
            r.made_by_account_id,
            r.made_at,
        )
        for r in pending
    ]
