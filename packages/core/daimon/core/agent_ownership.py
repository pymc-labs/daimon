"""Recording and changing who owns an agent, with an audit row for each change.

The owner may edit the agent (`daimon.core.channel_backend.AgentBackendService`,
`daimon.core.operation_policy`) without being a server admin. An agent with
no owner is edited by server admins only. Callers authorize: a creator is
recorded by the tool that created the agent; only an admin assigns or clears, or
adds and removes co-owners. An agent has one primary owner (`agent_owner`) and any
number of co-owners (`agent_co_owners`); both own it in every check.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

import anyio
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.db import allow_provider_lock_wait
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import (
    LEGACY_BUILTIN_AGENT_NAME,
    MA_METADATA_KEY_NAME,
    is_renamed_seeded_record,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.permissions import without_agent_rules
from daimon.core.stores import agent_owners, security_audit
from daimon.core.stores.access_policy import (
    hold_access_policy,
    load_access_policy,
    load_access_policy_to_change,
    set_access_policy,
)
from daimon.core.stores.agent_avatars import normalize_agent_name
from daimon.core.stores.agent_owners import ForeignOwnerError as ForeignOwnerError
from daimon.core.stores.agent_owners import InactiveOwnerError as InactiveOwnerError
from daimon.core.stores.identity import find_platform_principal
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


async def lock_agent_names(
    session: AsyncSession, *, tenant_id: uuid.UUID, names: Sequence[str]
) -> None:
    """Hold the tenant's name locks in sorted order until the transaction ends."""
    await allow_provider_lock_wait(session)
    for name in sorted({normalize_agent_name(name) for name in names}):
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"agent_name:{tenant_id}:{name}"},
        )


@asynccontextmanager
async def agent_name_lock(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    name: str,
    aliases: Sequence[str] = (),
) -> AsyncIterator[AsyncSession]:
    """Serialize changes to an agent name and its aliases, until the block ends."""
    session = sessionmaker()
    try:
        transaction = await session.begin()
        try:
            await lock_agent_names(session, tenant_id=tenant_id, names=(name, *aliases))
            yield session
        except BaseException:
            with anyio.CancelScope(shield=True):
                await transaction.rollback()
            raise
        else:
            await transaction.commit()
    finally:
        with anyio.CancelScope(shield=True):
            await session.close()


def own_agent_names(name: str, agent: BetaManagedAgentsAgent) -> tuple[str, ...]:
    config_name = agent.metadata.get(MA_METADATA_KEY_NAME)
    own = (name, agent.name, config_name)
    if any(n and is_renamed_seeded_record(n, agent.metadata) for n in (agent.name, config_name)):
        own = (*own, LEGACY_BUILTIN_AGENT_NAME)
    return tuple(dict.fromkeys(n for n in own if n))


async def names_used_after_archive(
    client: AsyncAnthropic,
    names: Sequence[str],
    *,
    tenant_id: uuid.UUID,
    archived_id: str,
    records: async_sessionmaker[AsyncSession],
    before: Sequence[BetaManagedAgentsAgent],
) -> set[str]:
    """The names the tenant's other live agents list as their own (`own_agent_names`).

    Call after the archive returns to protect names the new listing finds still in use. If the
    second listing raises an `Exception`, log a warning and use the earlier list. Cleanup still
    requires a usable transaction. A provider archive cannot be rolled back. A locally stored
    archive can.

    Both callers run the same listing before the archive, so a fault that fails every time stops
    them before anything irreversible happens. Undoing the cleanup of a provider archive would
    leave an archived agent whose keys stay active and whose channels may have no agent to
    answer."""
    try:
        active = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
    except Exception:  # the archive is done: the earlier list decides
        _log.warning(
            "agent_ownership.list_after_archive_failed",
            tenant_id=str(tenant_id),
            agent_names=names,
            ma_agent_id=archived_id,
            decided_from="the listing before the archive",
            exc_info=True,
        )
        active = before
    return {n for agent in active if agent.id != archived_id for n in own_agent_names("", agent)}


async def remove_archived_agent_rules(
    session: AsyncSession, *, tenant_id: uuid.UUID, names: Sequence[str]
) -> None:
    """Take the rules of an archived agent's `names` out of the access policy as it stands now.

    Under the policy write locks, and after the last provider call. With a rule to remove, the
    row is held from a second read to the write, so nothing that changes the policy meanwhile can
    keep the rule behind. Without one the row is not locked: a rename adds no rule, and every
    other writer waits for the policy write locks."""
    policy = await load_access_policy(session, tenant_id=tenant_id)
    if without_agent_rules(policy, names) == policy:
        return
    await hold_access_policy(session, tenant_id=tenant_id)
    policy, base = await load_access_policy_to_change(session, tenant_id=tenant_id)
    updated = without_agent_rules(policy, names)
    if updated != policy:
        await set_access_policy(session, tenant_id=tenant_id, policy=updated, base=base)


async def agent_records_in_transaction(
    session: AsyncSession,
) -> async_sessionmaker[AsyncSession]:
    """Give synchronous record operations savepoints on the caller's connection."""
    return async_sessionmaker(
        bind=await session.connection(),
        join_transaction_mode="create_savepoint",
        expire_on_commit=False,
    )


async def lock_member_copies(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> None:
    """Serialize a person's copy count and creation until the transaction ends."""
    await allow_provider_lock_wait(session)
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"member_copies:{tenant_id}:{account_id}"},
    )


async def record_agent_creator(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
) -> bool:
    """Make the creating person the owner, unless the agent already has one.

    An account outside the tenant is never recorded: the agent, already
    created, stays admin-only (fails closed) and the miss is logged.
    """
    try:
        async with sessionmaker.begin() as session:
            recorded = await agent_owners.record_creator(
                session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
            )
            if recorded:
                await _audit(session, tenant_id, agent_id, account_id, "create")
    except LookupError:
        _log.warning("agent_owner.creator_not_in_tenant", tenant_id=str(tenant_id))
        return False
    return recorded


async def assign_agent_owner(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner_account_id: uuid.UUID,
    by_account_id: uuid.UUID | None,
) -> None:
    """An admin's assignment. Raises LookupError for an account outside the tenant."""
    async with sessionmaker.begin() as session:
        await agent_owners.set_owner(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            owner_account_id=owner_account_id,
            source="admin_assigned",
        )
        await _audit(session, tenant_id, agent_id, by_account_id, "assign")


async def clear_agent_owner(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    by_account_id: uuid.UUID | None,
) -> bool:
    async with sessionmaker.begin() as session:
        cleared = await agent_owners.clear_owner(session, tenant_id=tenant_id, agent_id=agent_id)
        if cleared:
            await _audit(session, tenant_id, agent_id, by_account_id, "clear")
    return cleared


async def add_agent_co_owner(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    by_account_id: uuid.UUID | None,
) -> bool:
    """An admin's addition of a co-owner; false when the person already owns the agent.

    Raises LookupError for an account outside the tenant and `ForeignOwnerError`
    for a person from another organisation.
    """
    async with sessionmaker.begin() as session:
        added = await agent_owners.add_co_owner(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            added_by_account_id=by_account_id,
        )
        if added:
            await _audit(
                session, tenant_id, agent_id, by_account_id, "add_co_owner", subject=account_id
            )
    return added


async def remove_agent_co_owner(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    by_account_id: uuid.UUID | None,
) -> bool:
    async with sessionmaker.begin() as session:
        removed = await agent_owners.remove_co_owner(
            session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        )
        if removed:
            await _audit(
                session, tenant_id, agent_id, by_account_id, "remove_co_owner", subject=account_id
            )
    return removed


async def replace_agent_owners(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner_account_id: uuid.UUID | None,
    co_owner_account_ids: Sequence[uuid.UUID],
    by_account_id: uuid.UUID | None,
) -> bool:
    """Make the owner and co-owners exactly these, in the caller's transaction.

    An admin's change: a new owner is assigned, none clears it (also the row of an owner whose
    account is gone, so the agent is the admins' again), co-owners are added and removed to
    match. Whether anything changed. Raises LookupError for an
    account outside the tenant, `ForeignOwnerError` for a person from another
    organisation and `InactiveOwnerError` for a new owner who is not an active
    member; an owner who stays the same is not checked.
    """
    changed = False
    current = await agent_owners.owner_of(session, tenant_id, agent_id)
    gone = owner_account_id is None and await agent_owners.ownerless(session, tenant_id, agent_id)
    if owner_account_id != current or gone:
        if owner_account_id is None:
            await agent_owners.clear_owner(session, tenant_id=tenant_id, agent_id=agent_id)
            await _audit(session, tenant_id, agent_id, by_account_id, "clear")
        else:
            if await agent_owners.has_foreign_principal(session, tenant_id, owner_account_id):
                raise ForeignOwnerError("a person from another organisation cannot own an agent")
            if await agent_owners.has_inactive_web_person(session, tenant_id, owner_account_id):
                raise InactiveOwnerError("only an active member can own an agent")
            await agent_owners.set_owner(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                owner_account_id=owner_account_id,
                source="admin_assigned",
            )
            await _audit(session, tenant_id, agent_id, by_account_id, "assign")
        changed = True
    wanted = [a for a in dict.fromkeys(co_owner_account_ids) if a != owner_account_id]
    held = await agent_owners.co_owners_of(session, tenant_id, agent_id)
    for account_id in held:
        if account_id not in wanted and await agent_owners.remove_co_owner(
            session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        ):
            await _audit(
                session, tenant_id, agent_id, by_account_id, "remove_co_owner", subject=account_id
            )
            changed = True
    for account_id in wanted:
        if account_id not in held and await agent_owners.add_co_owner(
            session,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            added_by_account_id=by_account_id,
        ):
            await _audit(
                session, tenant_id, agent_id, by_account_id, "add_co_owner", subject=account_id
            )
            changed = True
    return changed


async def agent_co_owners(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[uuid.UUID]:
    async with sessionmaker() as session:
        return await agent_owners.co_owners_of(session, tenant_id, agent_id)


async def owns_agent(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str | None,
    account_id: uuid.UUID | None = None,
    platform: str | None = None,
    platform_user_id: str | None = None,
) -> bool:
    """Whether the person (by account, or by platform user) owns the agent.

    The primary owner and every co-owner own it. A platform user with no principal
    yet owns nothing; this never creates one.
    A person from another organisation (`foreign_home_id`) is never an owner,
    whichever way they are named.
    """
    if ma_agent_id is None:
        return False
    if account_id is None and platform is not None and platform_user_id is not None:
        principal = await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=platform_user_id
        )
        if principal is None or principal.foreign_home_id is not None:
            return False
        account_id = principal.account_id
    if account_id is None:
        return False
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)
    return await agent_owners.is_owner(session, tenant_id, agent_id, account_id)


async def account_owns_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, account_id: uuid.UUID
) -> bool:
    """Whether the account owns the agent named by its derived uuid, read now.

    For a caller that holds only the derived per-agent uuid (the MCP verifier,
    reading a key's row); `owns_agent` takes the provider id. Both use
    `agent_owners.is_owner`: the primary owner and every co-owner own the agent, and
    a person from another organisation (`foreign_home_id`) never does.
    """
    return await agent_owners.is_owner(session, tenant_id, agent_id, account_id)


async def agent_owner(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> uuid.UUID | None:
    async with sessionmaker() as session:
        return await agent_owners.owner_of(session, tenant_id, agent_id)


async def owner_is_gone(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> bool:
    """Whether the agent had an owner whose account is gone and has none yet."""
    async with sessionmaker() as session:
        return await agent_owners.ownerless(session, tenant_id, agent_id)


async def _audit(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID | None,
    operation: str,
    *,
    subject: uuid.UUID | None = None,
) -> None:
    """Record an ownership change by `account_id`.

    The person a co-owner change is about gets a row of their own, keyed by their
    account, never an identifier inside another row: account erasure clears it with
    the rest of their audit trail.
    """
    rows = [(account_id, "completed")]
    if subject is not None:
        rows.append((subject, "subject"))
    for row_account, reason in rows:
        await security_audit.append_event(
            session,
            tenant_id=tenant_id,
            account_id=row_account,
            agent_id=agent_id,
            platform=None,
            platform_user_id=None,
            tool_name="agent_owner",
            operation=operation,
            outcome="allowed",
            reason=reason,
            scope=f"agent_owner:{agent_id}",
        )
