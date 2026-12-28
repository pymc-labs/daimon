"""One answer for a person's GitHub account, from sign-in or an admin pairing.

An imported ``github`` tie is a legacy pairing. New pairings use ``github_pairing`` so
they survive a personal sign-in and its removal. All changes use the caller's transaction.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal
from typing import cast as type_cast

import httpx
from daimon.core._models import Account, AccountExternalId, AccountGitHubLink, GitHubUserLink
from daimon.core.stores import external_ids
from daimon.core.stores.external_ids import ExternalId
from sqlalchemy import String, and_, case, cast, delete, func, or_, select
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


def rows(tenant_id: uuid.UUID):  # type: ignore[no-untyped-def]
    """The resolver's SQL form for batch readers such as the access refresh."""
    paired = aliased(AccountExternalId)
    imported = aliased(AccountExternalId)
    pair_number = func.coalesce(paired.value, imported.value)
    pair_login = func.coalesce(paired.label, imported.label)
    same = pair_number == cast(GitHubUserLink.github_user_id, String)
    own = AccountGitHubLink.github_user_id.is_not(None)
    expired = and_(
        GitHubUserLink.access_expires_at <= func.now(),
        or_(
            GitHubUserLink.encrypted_refresh_token.is_(None),
            GitHubUserLink.refresh_expires_at.is_(None),
            GitHubUserLink.refresh_expires_at <= func.now(),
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


async def resolve(session: AsyncSession, *, account_id: uuid.UUID) -> GitHubIdentity | None:
    tenant_id = await session.scalar(select(Account.tenant_id).where(Account.id == account_id))
    if tenant_id is None:
        return None
    row = (await session.execute(rows(tenant_id).where(Account.id == account_id))).one_or_none()
    if row is None or row.number is None:
        return None
    number = external_ids.normal_value(external_ids.GITHUB, row.number)
    return GitHubIdentity(int(number), row.route, row.status, row.generation, row.login)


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
    return removed.scalar_one_or_none() is not None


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
