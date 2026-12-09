"""A person's accounts at outside tools: links from an account of a workspace to an outside
account `<provider>:<namespace>:<subject>` (`IdentityRef`).

An operator makes and removes a link (`daimon identity`); a privacy purge deletes a person's
links and its preview counts them. In a workspace an outside account belongs to one person,
and a person holds one account per provider and namespace; the same outside account may be
linked in another workspace. The database keeps all three rules (`AccountIdentity`), and
`link_account` turns a broken one into a `LinkRefused` that says which.

Callers own the transaction.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from daimon.core._models import Account, AccountIdentity
from daimon.core.ids import AccountId, IdentityRef, TenantId
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

type Proof = Literal["platform", "admin", "sign_in"]
"""How a link was made: by the chat platform, by an operator, or by the person signing in.
Only `admin` is written yet."""


@dataclass(frozen=True, slots=True)
class Link:
    """One account's link to an outside account."""

    account_id: AccountId
    identity: IdentityRef
    proof: Proof
    came_from: str
    created_at: datetime


@dataclass(frozen=True, slots=True)
class LinkRefused:
    """Why a link was not made, and the link in its way when there is one.

    `taken_here`: another person of the workspace holds the outside account (`existing` is
    theirs). `has_one_already`: the person holds another account of that provider and
    namespace (`existing`). `other_workspace`: the account is not of the workspace.
    """

    why: Literal["taken_here", "has_one_already", "other_workspace"]
    existing: Link | None = None


def _proof(value: str) -> Proof:
    match value:
        case "platform" | "admin" | "sign_in":
            return value
        case _:
            raise ValueError(f"not a proof account_identities holds: {value!r}")


def _link(row: AccountIdentity) -> Link:
    return Link(
        AccountId(row.account_id),
        IdentityRef(row.provider, row.namespace, row.subject),
        _proof(row.proof),
        row.came_from,
        row.created_at,
    )


async def link_account(
    session: AsyncSession,
    tenant_id: TenantId,
    account_id: AccountId,
    identity: IdentityRef,
    *,
    came_from: str,
) -> Link | LinkRefused:
    """Link the account to `identity` with proof `admin`; `came_from` is who asked.

    The same link again returns the one that exists. A link that breaks a rule is refused,
    and nothing is written."""
    row = AccountIdentity(
        tenant_id=tenant_id,
        account_id=account_id,
        provider=identity.provider,
        namespace=identity.namespace,
        subject=identity.subject,
        proof="admin",
        came_from=came_from,
    )
    try:
        async with session.begin_nested():
            session.add(row)
            await session.flush()
    except IntegrityError:
        refused = await _refusal(session, tenant_id, account_id, identity)
        if refused is None:
            raise
        return refused
    await session.refresh(row)
    return _link(row)


async def _refusal(
    session: AsyncSession, tenant_id: TenantId, account_id: AccountId, identity: IdentityRef
) -> Link | LinkRefused | None:
    """What an insert that failed ran into, read again; None when it is gone."""
    of_workspace = await session.scalar(
        select(Account.id).where(Account.id == account_id, Account.tenant_id == tenant_id)
    )
    if of_workspace is None:
        return LinkRefused("other_workspace")
    holder = await session.scalar(
        select(AccountIdentity).where(
            AccountIdentity.tenant_id == tenant_id,
            AccountIdentity.provider == identity.provider,
            AccountIdentity.namespace == identity.namespace,
            AccountIdentity.subject == identity.subject,
        )
    )
    if holder is not None:
        held = _link(holder)
        return held if held.account_id == account_id else LinkRefused("taken_here", held)
    own = await session.scalar(
        select(AccountIdentity).where(
            AccountIdentity.tenant_id == tenant_id,
            AccountIdentity.account_id == account_id,
            AccountIdentity.provider == identity.provider,
            AccountIdentity.namespace == identity.namespace,
        )
    )
    return None if own is None else LinkRefused("has_one_already", _link(own))


async def unlink_account(
    session: AsyncSession,
    tenant_id: TenantId,
    account_id: AccountId,
    provider: str,
    namespace: str,
) -> bool:
    """Remove the account's link for `provider` and `namespace`; False when it had none."""
    result = await session.execute(
        delete(AccountIdentity)
        .where(
            AccountIdentity.tenant_id == tenant_id,
            AccountIdentity.account_id == account_id,
            AccountIdentity.provider == provider,
            AccountIdentity.namespace == namespace,
        )
        .returning(AccountIdentity.subject)
    )
    return result.first() is not None


async def list_links(
    session: AsyncSession, tenant_id: TenantId, account_id: AccountId | None = None
) -> list[Link]:
    """The workspace's links, or one account's, by account then outside account."""
    stmt = select(AccountIdentity).where(AccountIdentity.tenant_id == tenant_id)
    if account_id is not None:
        stmt = stmt.where(AccountIdentity.account_id == account_id)
    stmt = stmt.order_by(
        AccountIdentity.account_id,
        AccountIdentity.provider,
        AccountIdentity.namespace,
        AccountIdentity.subject,
    )
    return [_link(row) for row in (await session.scalars(stmt)).all()]


async def count_links_for_account(session: AsyncSession, account_id: AccountId) -> int:
    """How many links `delete_links_for_account` would delete: the privacy preview's count."""
    stmt = select(func.count()).where(AccountIdentity.account_id == account_id)
    return int((await session.execute(stmt)).scalar_one())


async def delete_links_for_account(session: AsyncSession, account_id: AccountId) -> int:
    """Delete every link of the account (a privacy purge); returns how many."""
    result = await session.execute(
        delete(AccountIdentity)
        .where(AccountIdentity.account_id == account_id)
        .returning(AccountIdentity.subject)
    )
    return len(result.all())
