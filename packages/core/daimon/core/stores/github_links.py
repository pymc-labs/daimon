"""GitHub identity links for later authorization flows. Callers own transactions.

A link's sign-in, its sealed tokens, lives in `github_user_links` alone until the release
that drops that table, which copies the tokens over once (`external_ids.copy_github_links`).
Who is linked lives in two homes until then. The old one is `github_user_links` with
`account_github_links`; every write here goes to it, whatever the switch says, so a rollback
finds every link. The new one is the account's `github` tie in `account_external_ids`: the
GitHub account's number and login, how and from where it was made, its status and link
generation, and never a token.

Where the account's workspace has the `github_user_access` switch at On (`_switched`), a read
of who is linked uses the tie when it agrees with the old home in every one of those fields
(`_agrees`), so it reads what the old home would; an imported tie (`external_ids.IMPORTED`)
with no old link reads as linked with no sign-in (`linked_github_identity`, for comparing
identities only; a caller going on to a token takes `signed_in_github_user_id`).
Otherwise, and at Off or Report only, a read uses the old home, as before. Reads never
write and never lock.

Each write here takes the locks it always took, in the same order. Then, where the account's
workspace is On, it brings the ties of the accounts it changed in line (`_sync_ties`), in a
savepoint that gives up after `TIE_WAIT` on any lock instead of waiting, its reads included,
so whatever goes wrong there costs the tie alone: a new tie's foreign keys lock its account
and workspace rows, which a retiring or deleted workspace and an erasure lock too. A token
rotation writes no tie. What a write gave up, and a link made before the switch, the
scheduler's GitHub access pass brings in line (`sync_workspace`), within a budget per pass.

An unlink also forgets what GitHub said the account may do (`stores.github_user_access`) and
a GitHub tie held for the person's chat user id (`pending_identity_links`). This module and
`stores.github_personal_links` are the only code that reads or writes the old home's tables
(`tests/stores/test_github_link_homes.py`).
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Awaitable, Callable, Collection
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast

import structlog
from cryptography.fernet import MultiFernet
from daimon.core._models import (
    Account,
    AccountExternalId,
    AccountGitHubLink,
    GitHubUserLink,
    PendingIdentityLink,
    PlatformPrincipal,
)
from daimon.core.db_transient import sqlstate
from daimon.core.features.staged import switch_on
from daimon.core.stores import github_user_access
from daimon.core.stores.external_ids import (
    GITHUB,
    IMPORTED,
    remove_github_ties,
    sync_github_identities,
)
from daimon.core.stores.external_ids import unlink as unlink_tie
from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, Text, and_, delete, exists, or_, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

TIE_WAIT: Final = "50ms"
"""The longest a tie write waits on one lock before it gives up (`lock_timeout`)."""
PASS_BUDGET: Final = 0.25
"""Seconds the access pass spends bringing one workspace's ties in line account by account
before it leaves the rest for its next pass."""
PASS_SKIPS: Final = 3
"""Accounts the access pass skips in one workspace before it leaves the rest for its next
pass."""
#: What a tie write gives up on: a lock not granted in time, a deadlock, a serialization
#: failure, a tie or a row it names that another transaction changed first, a cancel.
_GIVE_UP: Final = frozenset({"55P03", "40P01", "40001", "23505", "23503", "57014"})
_log = structlog.get_logger(__name__)


class GitHubUser(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    github_user_id: int
    login: str
    encrypted_access_token: bytes
    encrypted_refresh_token: bytes | None
    access_expires_at: datetime
    refresh_expires_at: datetime | None
    token_generation: int
    link_generation: int
    status: Literal["active", "broken"]
    linked_at: datetime


class AccountLink(BaseModel):
    model_config = ConfigDict(from_attributes=True, frozen=True)
    account_id: uuid.UUID
    github_user_id: int
    platform: str
    platform_user_id: str
    verified_via: Literal["discord_oauth", "slack_oidc", "auto_attach_discord"]
    linked_at: datetime


# ---- Which home --------------------------------------------------------------------------------


async def _switched(session: AsyncSession, account_id: uuid.UUID) -> bool:
    """Whether the account's workspace has `github_user_access` at On. Report only is Off."""
    tenant_id = await session.scalar(select(Account.tenant_id).where(Account.id == account_id))
    return tenant_id is not None and await switch_on(session, tenant_id, "github_user_access")


def _agrees() -> ColumnElement[bool]:
    """The account's `github` tie says what its old link says, in every field a read uses."""
    return and_(
        AccountExternalId.account_id == AccountGitHubLink.account_id,
        AccountExternalId.kind == GITHUB,
        AccountExternalId.value == GitHubUserLink.github_user_id.cast(Text),
        AccountExternalId.label == GitHubUserLink.login,
        AccountExternalId.how == AccountGitHubLink.verified_via,
        AccountExternalId.platform == AccountGitHubLink.platform,
        AccountExternalId.platform_user_id == AccountGitHubLink.platform_user_id,
        AccountExternalId.status == GitHubUserLink.status,
        AccountExternalId.link_generation == GitHubUserLink.link_generation,
        AccountExternalId.made_at == AccountGitHubLink.linked_at,
    )


async def _tie(session: AsyncSession, account_id: uuid.UUID) -> AccountExternalId | None:
    """The tie a read uses: at On, the account's `github` tie when it agrees with its old
    link, or its imported tie when it has no old link. None to read the old home."""
    if not await _switched(session, account_id):
        return None
    return await session.scalar(
        select(AccountExternalId)
        .outerjoin(AccountGitHubLink, AccountGitHubLink.account_id == AccountExternalId.account_id)
        .outerjoin(
            GitHubUserLink, GitHubUserLink.github_user_id == AccountGitHubLink.github_user_id
        )
        .where(
            AccountExternalId.account_id == account_id,
            AccountExternalId.kind == GITHUB,
            or_(
                and_(AccountGitHubLink.account_id.is_(None), AccountExternalId.how == IMPORTED),
                _agrees(),
            ),
        )
        .execution_options(populate_existing=True)
    )


# ---- Reads: they never write or lock ----------------------------------------------------------


async def account_link_status(session: AsyncSession, *, account_id: uuid.UUID) -> str | None:
    """Return the linked GitHub login, or None when no working link exists."""
    if (tie := await _tie(session, account_id)) is not None:
        return tie.label if tie.how != IMPORTED and tie.status == "active" else None
    row = await session.scalar(
        select(GitHubUserLink.login)
        .join(AccountGitHubLink, AccountGitHubLink.github_user_id == GitHubUserLink.github_user_id)
        .where(
            AccountGitHubLink.account_id == account_id,
            GitHubUserLink.status == "active",
        )
    )
    return row


async def account_link_is_broken(session: AsyncSession, *, account_id: uuid.UUID) -> bool:
    if (tie := await _tie(session, account_id)) is not None:
        return tie.how != IMPORTED and tie.status == "broken"
    row = await session.scalar(
        select(GitHubUserLink.github_user_id)
        .join(AccountGitHubLink, AccountGitHubLink.github_user_id == GitHubUserLink.github_user_id)
        .where(
            AccountGitHubLink.account_id == account_id,
            GitHubUserLink.status == "broken",
        )
    )
    return row is not None


async def verified_platform_account(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
) -> bool:
    """Recheck the web flow's account and platform identity before linking."""
    row = await session.scalar(
        select(Account.id)
        .join(PlatformPrincipal, PlatformPrincipal.account_id == Account.id)
        .where(
            Account.id == account_id,
            Account.tenant_id == tenant_id,
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.platform == platform,
            PlatformPrincipal.external_id == platform_user_id,
        )
    )
    return row is not None


async def save_verified_link(
    session: AsyncSession,
    *,
    intent_account_id: uuid.UUID,
    platform: str,
    platform_user_id: str,
    github_user_id: int,
    login: str,
    access_token: str,
    refresh_token: str,
    expires_in: int,
    refresh_expires_in: int,
    fernet: MultiFernet,
) -> None:
    """Store the verified GitHub identity for this person on eligible accounts."""
    # Import here: github_credentials is loaded by the stores package at boot.
    from daimon.core.github_credentials import encrypt_token

    account_ids = [intent_account_id]
    if platform == "discord":
        principals = await session.scalars(
            select(PlatformPrincipal).where(
                PlatformPrincipal.platform == "discord",
                PlatformPrincipal.external_id == platform_user_id,
            )
        )
        account_ids = list({p.account_id for p in principals})
    now = datetime.now(UTC)
    user = await session.get(GitHubUserLink, github_user_id, with_for_update=True)
    if user is None:
        user = GitHubUserLink(github_user_id=github_user_id, login=login)
        session.add(user)
    else:
        user.token_generation += 1
        user.link_generation += 1
    user.login = login
    user.encrypted_access_token = encrypt_token(fernet, access_token)
    user.encrypted_refresh_token = encrypt_token(fernet, refresh_token)
    user.access_expires_at = now + timedelta(seconds=expires_in)
    user.refresh_expires_at = now + timedelta(seconds=refresh_expires_in)
    user.status = "active"
    user.linked_at = now
    await session.flush()
    for account_id in account_ids:
        account = await session.get(Account, account_id)
        if account is None:
            continue
        link = await session.get(AccountGitHubLink, account_id, with_for_update=True)
        if link is not None and link.github_user_id != github_user_id:
            await unlink_account(session, account_id=account_id)
            link = None
        if link is None:
            session.add(
                AccountGitHubLink(
                    account_id=account_id,
                    github_user_id=github_user_id,
                    platform=platform,
                    platform_user_id=platform_user_id,
                    verified_via=(
                        "discord_oauth"
                        if account_id == intent_account_id and platform == "discord"
                        else "auto_attach_discord"
                        if platform == "discord"
                        else "slack_oidc"
                    ),
                    linked_at=now,
                )
            )
    await session.flush()
    await _sync_ties(session, github_user_ids=[github_user_id], account_ids=account_ids)


async def get_user(session: AsyncSession, *, github_user_id: int) -> GitHubUser | None:
    row = await session.get(GitHubUserLink, github_user_id)
    return GitHubUser.model_validate(row) if row is not None else None


async def get_user_for_update(session: AsyncSession, *, github_user_id: int) -> GitHubUser | None:
    row = await session.get(GitHubUserLink, github_user_id, with_for_update=True)
    return GitHubUser.model_validate(row) if row is not None else None


async def rotate_user_tokens(
    session: AsyncSession,
    *,
    github_user_id: int,
    expected_generation: int,
    encrypted_access_token: bytes,
    encrypted_refresh_token: bytes,
    access_expires_at: datetime,
    refresh_expires_at: datetime,
) -> bool:
    """Replace the sign-in's tokens if they are still `expected_generation`. Tokens live in
    `github_user_links` alone, so this writes no tie."""
    result = await session.execute(
        update(GitHubUserLink)
        .where(
            GitHubUserLink.github_user_id == github_user_id,
            GitHubUserLink.token_generation == expected_generation,
            GitHubUserLink.status == "active",
        )
        .values(
            encrypted_access_token=encrypted_access_token,
            encrypted_refresh_token=encrypted_refresh_token,
            access_expires_at=access_expires_at,
            refresh_expires_at=refresh_expires_at,
            token_generation=GitHubUserLink.token_generation + 1,
        )
    )
    return cast(CursorResult[Any], result).rowcount == 1


async def bump_link_generation(
    session: AsyncSession,
    *,
    github_user_id: int,
    broken: bool = False,
    expected_token_generation: int | None = None,
) -> GitHubUser | None:
    """Invalidate derived tokens; the inventory stale-token query sees the new generation."""
    row = await _bump(
        session,
        github_user_id=github_user_id,
        broken=broken,
        expected_token_generation=expected_token_generation,
    )
    if row is not None:
        await _sync_ties(session, github_user_ids=[github_user_id])
    return row


async def _bump(
    session: AsyncSession,
    *,
    github_user_id: int,
    broken: bool = False,
    expected_token_generation: int | None = None,
) -> GitHubUser | None:
    conditions = [GitHubUserLink.github_user_id == github_user_id]
    if expected_token_generation is not None:
        conditions.extend(
            (
                GitHubUserLink.token_generation == expected_token_generation,
                GitHubUserLink.status == "active",
            )
        )
    row = await session.scalar(
        update(GitHubUserLink)
        .where(*conditions)
        .values(
            link_generation=GitHubUserLink.link_generation + 1,
            **({"status": "broken"} if broken else {}),
        )
        .returning(GitHubUserLink)
    )
    return GitHubUser.model_validate(row) if row is not None else None


async def get_account_link(session: AsyncSession, *, account_id: uuid.UUID) -> AccountLink | None:
    """The account's own sign-in link, or None (an imported tie is not one)."""
    if (tie := await _tie(session, account_id)) is not None:
        if tie.how == IMPORTED:
            return None
        return AccountLink(
            account_id=account_id,
            github_user_id=int(tie.value),
            platform=cast(str, tie.platform),
            platform_user_id=cast(str, tie.platform_user_id),
            verified_via=cast(
                Literal["discord_oauth", "slack_oidc", "auto_attach_discord"], tie.how
            ),
            linked_at=tie.made_at,
        )
    row = await session.get(AccountGitHubLink, account_id)
    return AccountLink.model_validate(row) if row is not None else None


async def signed_in_github_user_id(session: AsyncSession, *, account_id: uuid.UUID) -> int | None:
    """The GitHub account of the account's own sign-in (`get_account_link`), working or
    broken, or None. The one number a caller may take to a token: `get_user`,
    `linked_permissions` and the rest find the tokens by it."""
    link = await get_account_link(session, account_id=account_id)
    return None if link is None else link.github_user_id


async def linked_github_identity(session: AsyncSession, *, account_id: uuid.UUID) -> int | None:
    """Who the account is on GitHub, for comparing identities only: its own sign-in's GitHub
    account, working or broken, or at On an imported one with no sign-in; else None. Never
    take it to a token: an imported number may be another account's sign-in
    (`signed_in_github_user_id` is the one for that; a contract test checks)."""
    if (tie := await _tie(session, account_id)) is not None:
        return int(tie.value)
    return await session.scalar(
        select(AccountGitHubLink.github_user_id).where(AccountGitHubLink.account_id == account_id)
    )


# ---- Bringing ties in line --------------------------------------------------------------------


def _stale() -> ColumnElement[bool]:
    """An account (`Account.id`) whose `github` tie does not say what its old link says: it
    has an old link and no tie that agrees, or no old link and a tie its sign-in made."""
    linked = exists().where(AccountGitHubLink.account_id == Account.id)
    agreeing = (
        select(AccountExternalId.account_id)
        .join(AccountGitHubLink, AccountGitHubLink.account_id == AccountExternalId.account_id)
        .join(GitHubUserLink, GitHubUserLink.github_user_id == AccountGitHubLink.github_user_id)
        .where(AccountExternalId.account_id == Account.id, _agrees())
        .exists()
    )
    signed_in_tie = exists().where(
        AccountExternalId.account_id == Account.id,
        AccountExternalId.kind == GITHUB,
        AccountExternalId.how != IMPORTED,
    )
    return or_(and_(linked, ~agreeing), and_(~linked, signed_in_tie))


async def _guarded[T](session: AsyncSession, work: Callable[[], Awaitable[T]]) -> T | None:
    """`work` in a savepoint whose every lock wait gives up after `TIE_WAIT`: its result, or
    None when it gave up or failed, having written nothing. A failure other than giving up
    on a lock is logged once. The caller's own writes and its `lock_timeout` stay as they
    were either way."""
    try:
        async with session.begin_nested():
            before = await session.scalar(text("SELECT current_setting('lock_timeout')"))
            await session.execute(text(f"SET LOCAL lock_timeout = '{TIE_WAIT}'"))
            done = await work()
            await session.execute(
                text("SELECT set_config('lock_timeout', :before, true)"), {"before": before}
            )
            return done
    except DBAPIError as error:
        if sqlstate(error) not in _GIVE_UP:
            _log.warning("github_links.tie_sync_failed", exc_info=True)
        return None
    except Exception:
        _log.warning("github_links.tie_sync_failed", exc_info=True)
        return None


async def _try_sync(session: AsyncSession, account_ids: list[uuid.UUID]) -> int | None:
    """`sync_github_identities` for `account_ids`, `_guarded`: how many ties it wrote, or
    None when it gave up."""
    if not account_ids:
        return 0
    return await _guarded(session, lambda: sync_github_identities(session, account_ids=account_ids))


async def _sync_ties(
    session: AsyncSession,
    *,
    github_user_ids: Collection[int] = (),
    account_ids: Collection[uuid.UUID] = (),
) -> None:
    """After a write to the old home: bring in line the ties of `account_ids` and of every
    account linked to `github_user_ids`, where the account's workspace is On and its tie is
    stale. All of it, its reads too, is `_guarded`, so whatever goes wrong costs the ties
    alone, never the write; `sync_workspace` brings in line what it gave up."""

    async def work() -> None:
        accounts = set(account_ids)
        if github_user_ids:
            accounts |= set(
                await session.scalars(
                    select(AccountGitHubLink.account_id).where(
                        AccountGitHubLink.github_user_id.in_(list(github_user_ids))
                    )
                )
            )
        if not accounts:
            return
        on: set[uuid.UUID] = set()
        tenants = await session.execute(
            select(Account.tenant_id, Account.id).where(Account.id.in_(list(accounts)))
        )
        by_tenant: dict[uuid.UUID, list[uuid.UUID]] = {}
        for tenant_id, account_id in tenants:
            by_tenant.setdefault(tenant_id, []).append(account_id)
        for tenant_id, ids in by_tenant.items():
            if await switch_on(session, tenant_id, "github_user_access"):
                on.update(ids)
        if not on:
            return
        stale = await session.scalars(
            select(Account.id).where(Account.id.in_(list(on)), _stale()).order_by(Account.id)
        )
        if ids := list(stale):
            await sync_github_identities(session, account_ids=ids)

    await _guarded(session, work)


async def sync_workspace(session: AsyncSession, *, tenant_id: uuid.UUID) -> tuple[int, int]:
    """Bring in line the stale ties of a workspace that is On (the scheduler's GitHub access
    pass): all at once, else account by account, each `_guarded`. Account by account, it
    stops once it has spent `PASS_BUDGET` seconds or skipped `PASS_SKIPS` accounts, so
    what it wrote earlier stays locked only that long before the pass commits; the rest
    waits for the next pass. How many ties it wrote, and how many stale accounts it left."""
    if not await switch_on(session, tenant_id, "github_user_access"):
        return 0, 0
    stale = list(
        await session.scalars(
            select(Account.id).where(Account.tenant_id == tenant_id, _stale()).order_by(Account.id)
        )
    )
    started = time.monotonic()
    if (written := await _try_sync(session, stale)) is not None:
        return written, 0
    written = skipped = tried = 0
    for account_id in stale:
        if skipped >= PASS_SKIPS or time.monotonic() - started >= PASS_BUDGET:
            break
        tried += 1
        done = await _try_sync(session, [account_id])
        if done is None:
            skipped += 1
        else:
            written += done
    return written, len(stale) - tried + skipped


async def unlink_account(session: AsyncSession, *, account_id: uuid.UUID) -> int | None:
    """Remove an account link and invalidate tokens minted from the user's old generation;
    the GitHub account's number, or None when nothing was linked. With no sign-in, its
    `github` tie alone is removed: an imported one (`external_ids.IMPORTED`), a number
    without tokens, which `copy_github_links` would otherwise keep. Either way what GitHub
    said the account may do goes too."""
    row = await session.get(AccountGitHubLink, account_id, with_for_update=True)
    if row is None:
        imported = await unlink_tie(session, account_id=account_id, kind=GITHUB)
        await github_user_access.delete_for_account(session, account_id=account_id)
        return int(imported) if imported is not None and imported.isdigit() else None
    user_id = row.github_user_id
    await _bump(session, github_user_id=user_id)
    await session.delete(row)
    await session.flush()
    await remove_github_ties(session, account_ids=[account_id])
    await delete_unlinked_user(session, github_user_id=user_id)
    await github_user_access.delete_for_account(session, account_id=account_id)
    await _sync_ties(session, github_user_ids=[user_id])
    return user_id


async def unlink_verified_identity(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: Literal["discord", "slack"],
    platform_user_id: str,
    account_id: uuid.UUID,
) -> int:
    """Unlink this proven person everywhere their platform identity is valid, with any GitHub
    tie held for that chat user id until their account appears."""
    caller = await session.scalar(
        select(PlatformPrincipal)
        .join(Account, Account.id == PlatformPrincipal.account_id)
        .where(
            PlatformPrincipal.tenant_id == tenant_id,
            PlatformPrincipal.account_id == account_id,
            PlatformPrincipal.platform == platform,
            PlatformPrincipal.external_id == platform_user_id,
        )
    )
    if caller is None:
        raise ValueError("GitHub linking is unavailable here.")
    query = (
        select(PlatformPrincipal.account_id)
        .join(Account, Account.id == PlatformPrincipal.account_id)
        .where(
            PlatformPrincipal.platform == platform,
            PlatformPrincipal.external_id == platform_user_id,
        )
    )
    held = [
        PendingIdentityLink.kind == GITHUB,
        PendingIdentityLink.platform == platform,
        PendingIdentityLink.platform_user_id == platform_user_id,
    ]
    if platform == "slack":
        query = query.where(PlatformPrincipal.tenant_id == tenant_id)
        held.append(PendingIdentityLink.tenant_id == tenant_id)
    ids = set(await session.scalars(query))
    unlinked = 0
    for linked_id in ids:
        if await unlink_account(session, account_id=linked_id) is not None:
            unlinked += 1
    await session.execute(delete(PendingIdentityLink).where(*held))
    return unlinked


# ---- Erasure and a workspace's removal --------------------------------------------------------


async def _imported_only(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """1 when the account's GitHub link is an imported tie alone, which the old home never
    held, else 0."""
    found = await session.scalar(
        select(AccountExternalId.account_id).where(
            AccountExternalId.account_id == account_id,
            AccountExternalId.kind == GITHUB,
            AccountExternalId.how == IMPORTED,
            ~exists().where(AccountGitHubLink.account_id == account_id),
        )
    )
    return int(found is not None)


async def count_users_orphaned_by_account_delete(
    session: AsyncSession, *, account_id: uuid.UUID
) -> int:
    """Count the GitHub links erasure removes for good: user tokens that will lose their last
    account link, and an imported link, which has no tokens and no other account."""
    result = await session.scalar(
        text(
            """
            SELECT count(*) FROM account_github_links AS target
            WHERE target.account_id = :account_id
              AND NOT EXISTS (
                SELECT 1 FROM account_github_links AS other
                WHERE other.github_user_id = target.github_user_id
                  AND other.account_id <> :account_id
              )
            """
        ),
        {"account_id": account_id},
    )
    return int(result or 0) + await _imported_only(session, account_id=account_id)


async def links_before_erasure(
    session: AsyncSession, *, account_id: uuid.UUID
) -> tuple[int | None, int]:
    """What erasure reads before the account's row goes (its links in both homes cascade
    with it), without a lock: the GitHub account of its old link, whose tokens
    `delete_unlinked_user` then removes if no other account links it, and 1 when its GitHub
    link is an imported tie alone, else 0."""
    user_id = await session.scalar(
        select(AccountGitHubLink.github_user_id).where(AccountGitHubLink.account_id == account_id)
    )
    return user_id, await _imported_only(session, account_id=account_id)


async def workspace_github_users(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[int]:
    """The GitHub accounts the workspace's accounts link to, read before its links go (a
    deleted or retiring workspace), so each one's tokens can go once nothing else links them
    (`delete_unlinked_user`)."""
    return set(
        await session.scalars(
            select(AccountGitHubLink.github_user_id)
            .join(Account, Account.id == AccountGitHubLink.account_id)
            .where(Account.tenant_id == tenant_id)
        )
    )


async def unlink_workspace(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Remove every GitHub link of the workspace's accounts, in both homes, while its
    accounts stay for a while (a retiring workspace)."""
    accounts = select(Account.id).where(Account.tenant_id == tenant_id)
    await session.execute(
        delete(AccountGitHubLink).where(AccountGitHubLink.account_id.in_(accounts))
    )
    await remove_github_ties(session, account_ids=accounts)


async def delete_unlinked_user(session: AsyncSession, *, github_user_id: int) -> int:
    """Delete a user's encrypted tokens only after their last account link is gone."""
    linked = (
        select(AccountGitHubLink.github_user_id)
        .where(AccountGitHubLink.github_user_id == github_user_id)
        .exists()
    )
    result = await session.execute(
        delete(GitHubUserLink).where(
            GitHubUserLink.github_user_id == github_user_id,
            ~linked,
        )
    )
    return cast(CursorResult[Any], result).rowcount
