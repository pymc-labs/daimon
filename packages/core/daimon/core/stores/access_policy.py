"""Async store for the per-tenant access policy.

Callers own the transaction; writes end with `await session.flush()`.
Caller-owned writes fail fast on contention and must unwind their transaction.
Use policy_write_transaction for bounded retries before any reads or writes.
A missing row is the open default. A row that no longer validates raises
`AccessPolicyUnreadable` so every caller refuses instead of falling open.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, cast

import structlog
from daimon.core._models import Tenant, TenantAccessPolicyRecord
from daimon.core.access_policy import AccessPolicyUnreadable as AccessPolicyUnreadable
from daimon.core.access_policy import (
    AudienceFacts,
    AudienceMode,
    PolicyFetch,
    PolicyNeed,
    PolicyRows,
    StoredPolicyRow,
    TenantAccessPolicy,
    WorkspaceRow,
    decide_policy,
    facts_usable,
    policy_write_fence,
    role_ids,
    roles_apply,
    stored_policy,
)
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.ids import TenantId
from daimon.core.provider_keys import default_enabled_backends
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences, try_fence
from daimon.core.stores.audience_facts import list_channel_facts, read_status, retire_facts
from mux.profiles import MANAGED_AGENTS
from sqlalchemy import CursorResult, delete, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)


class AudienceHoldNeedsInternalRoles(UserFacingError):
    """The change would leave `audience_hold` on with no internal roles to tell people apart."""

    reason = "audience_hold_needs_internal_roles"

    def __init__(self) -> None:
        super().__init__(
            "The audience hold is on, so the server needs its internal roles. "
            "Switch the audience hold off first, or keep at least one internal role."
        )


async def _role_lists_changed(
    session: AsyncSession, tenant_id: uuid.UUID, policy: TenantAccessPolicy
) -> None:
    """Make the server's room facts unknown when a role list or the marked team rooms that
    built them change.

    The facts say which rooms outsiders can read, from `internal_role_ids`, `team_role_ids`
    and `team_room_ids`. After a change they are no longer true, so they stop being trusted in
    this transaction; the next reconcile computes them again. Clearing `internal_role_ids`
    while `audience_hold` is `on` is refused: nobody could be told apart.
    """
    try:
        before = await load_access_policy(session, tenant_id=tenant_id)
    except AccessPolicyUnreadable:
        before = None
    if before is not None and (
        before.internal_role_ids == policy.internal_role_ids
        and before.team_role_ids == policy.team_role_ids
        and before.team_room_ids == policy.team_room_ids
    ):
        return
    if (
        not policy.internal_role_ids
        and (before is None or before.internal_role_ids)
        and await audience_mode(session, tenant_id) == "on"
    ):
        raise AudienceHoldNeedsInternalRoles
    await retire_facts(session, tenant_id=tenant_id, now=datetime.now(UTC))


def _policy_write_key(tenant_id: uuid.UUID) -> str:
    # Separate namespace from preparation, mutation, support and tidy fences.
    # Taken with schema_scoped=True, so the lock is per schema and tenant. The data store
    # holds the same fence by the same name (`daimon.data.store.hold_room_rule`).
    return policy_write_fence(TenantId(tenant_id))


# Longer than tidy's 15-second platform effect, but finite for all policy callers.
POLICY_WRITE_TIMEOUT_S = 20.0


class PolicyBusyError(DaimonError):
    """The policy fence could not be acquired within this caller's budget."""

    def __init__(self) -> None:
        super().__init__("policy is busy, try again")


async def lock_policy_writes_shared(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Try once; retry_fences must unwind the tidy transaction AND gate on a miss."""
    await try_fence(
        session,
        _policy_write_key(tenant_id),
        shared=True,
        timeout_s=POLICY_WRITE_TIMEOUT_S,
        schema_scoped=True,
    )


async def lock_policy_writes_exclusive(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Try BEFORE tenant/other rows, including before a policy read/merge.

    A caller-owned transaction cannot safely be replayed here. Contention fails
    fast with PolicyBusyError, so its owner unwinds without waiting in the pool.
    CLI/isolation use policy_write_transaction to retry acquisition before any
    work. Writers never take tidy, post, preparation/mutation or support fences.
    """
    try:
        await try_fence(
            session,
            _policy_write_key(tenant_id),
            timeout_s=POLICY_WRITE_TIMEOUT_S,
            schema_scoped=True,
        )
    except FenceUnavailable:
        raise PolicyBusyError() from None


#: An admin save that meets a short holder (a fact publish) tries again this often, this long.
#: A caller-owned transaction must not wait longer in the pool: a long holder still gets 409.
POLICY_LOCK_ATTEMPTS = 6
POLICY_LOCK_RETRY_S = 0.1


async def lock_policy_writes_exclusive_retrying(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    attempts: int | None = None,
    delay_s: float | None = None,
) -> None:
    """Take the exclusive policy fence, trying again a few times when a short holder has it.

    A failed try takes no lock and leaves the transaction intact, so trying again is safe
    when nothing else ran first. Gives up with `PolicyBusyError` after the last try.
    """
    tries = POLICY_LOCK_ATTEMPTS if attempts is None else attempts
    wait = POLICY_LOCK_RETRY_S if delay_s is None else delay_s
    for attempt in range(1, tries + 1):
        try:
            await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
            return
        except PolicyBusyError:
            if attempt == tries:
                raise
            await asyncio.sleep(wait)


@asynccontextmanager
async def policy_write_transaction(
    factory: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID
) -> AsyncIterator[AsyncSession]:
    """Acquire exclusive -> tenant row; release every failed transaction before backoff.

    Retry only acquisition, never the caller's writes or MA side effects. Store
    functions can reacquire this transaction's exclusive lock without waiting.
    """

    async def acquire() -> tuple[AsyncExitStack, AsyncSession]:
        stack = AsyncExitStack()
        session: AsyncSession | None = None
        try:
            session = await stack.enter_async_context(factory.begin())
            await try_fence(
                session,
                _policy_write_key(tenant_id),
                timeout_s=POLICY_WRITE_TIMEOUT_S,
                schema_scoped=True,
            )
        except BaseException:
            if session is not None:
                await session.rollback()
            await stack.aclose()
            raise
        return stack, session

    stack, session = await retry_fences(acquire, busy_error=PolicyBusyError)
    async with stack:
        yield session


async def lock_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Serialize operator policy edits, including when no policy row exists.

    Policy writers take lock_policy_writes_exclusive BEFORE this lock and
    before loading/merging or clearing, in the same transaction as the write.
    Non-policy mutations retain this row lock alone. A private form's consume
    takes it too, before its pin check. FOR NO KEY UPDATE: holders exclude
    each other, but rows keyed to the tenant can still
    be inserted (their foreign-key check only takes KEY SHARE), so a writer
    holding another lock before such an insert can't deadlock with a holder.
    """
    (
        await session.execute(
            select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True)
        )
    ).scalar_one()


async def _roles_supported(
    session: AsyncSession, tenant_id: uuid.UUID, policy: TenantAccessPolicy
) -> bool:
    """Role access needs a Discord tenant and never names @everyone (the guild id)."""
    if not role_ids(policy):
        return True
    tenant = await session.get(Tenant, tenant_id)
    workspace = None if tenant is None else WorkspaceRow(tenant.platform, tenant.external_id)
    return roles_apply(policy, workspace)


async def load_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> TenantAccessPolicy:
    """The tenant's stored policy, with the computed narrow-room rules when the server's
    audience mode is `on`. Writers save without them: they are never dumped.
    """
    return await _load_stored_policy(session, tenant_id=tenant_id, with_rules=True)


async def _load_stored_policy(
    session: AsyncSession, *, tenant_id: uuid.UUID, with_rules: bool = False
) -> TenantAccessPolicy:
    """The stored policy, with the computed rules when ``with_rules``.

    `policy_from_rows` decides; this reads the rows it needs in the session. The stored row is
    read on every load, and so is the workspace when the stored policy names roles. The rows of
    the computed rules (the mode, the workspace again and the room facts) are read once a
    transaction: a later load in it reuses them, and an `off` mode costs one read.
    """
    workspace = TenantId(tenant_id)
    kept = _Kept(await _stored_record(session, workspace))
    rows = PolicyRows(_stored_row(kept.stored), default_enabled_backends())
    fetch = _fetch(session, workspace, kept)
    if not with_rules:
        policy, _ = await decide_policy(workspace, rows, fetch, stored_policy)
        return policy
    known = _known(session, workspace)
    if known is not None:
        rows = known.onto(rows)
    policy, rows = await decide_policy(workspace, rows, fetch)
    if known is None:
        await _shadow_sample(session, workspace, rows)
        _keep(session, workspace, _Audience.of(rows))
    return policy


_SHADOW_LOGGED: dict[uuid.UUID, float] = {}
_SHADOW_EVERY = 60.0


async def audience_mode(session: AsyncSession, tenant_id: uuid.UUID) -> AudienceMode:
    """The server's `audience_hold` mode (`daimon.core.channel_audience`). Imported here, not
    at the top: the feature and config modules import this store."""
    from daimon.core.channel_audience import audience_mode as read_mode
    from daimon.core.features.snapshot import FeaturePlace

    return await read_mode(session, FeaturePlace(tenant_id, "discord"))


_CACHE_KEY = "audience_automatic_rules"
_AUDIENCE_NEEDS: frozenset[PolicyNeed] = frozenset({"mode", "audience_workspace", "facts"})


@dataclass(frozen=True)
class _Audience:
    """The rows a transaction's first load built the computed rules from: each of their needs
    it read, with its row. The stored row and the workspace its roles are checked against are
    not kept: every load reads them again."""

    read: frozenset[PolicyNeed]
    mode: AudienceMode
    workspace: WorkspaceRow | None
    facts: AudienceFacts | None

    @classmethod
    def of(cls, rows: PolicyRows) -> _Audience:
        return cls(rows.read & _AUDIENCE_NEEDS, rows.mode, rows.audience_workspace, rows.facts)

    def onto(self, rows: PolicyRows) -> PolicyRows:
        return replace(
            rows,
            read=rows.read | self.read,
            mode=self.mode,
            audience_workspace=self.workspace,
            facts=self.facts,
        )


@dataclass(frozen=True)
class _Held:
    """A transaction, and what each server's first load in it read for the computed rules."""

    transaction: object
    audiences: dict[uuid.UUID, _Audience]


def _known(session: AsyncSession, tenant_id: TenantId) -> _Audience | None:
    """What this transaction already read for the server's computed rules. Valid for one
    transaction only: a commit or rollback starts a new one, and facts can expire or turn
    narrow between them."""
    held = session.info.get(_CACHE_KEY)
    if not isinstance(held, _Held) or held.transaction is not session.get_transaction():
        return None
    return held.audiences.get(tenant_id)


def _keep(session: AsyncSession, tenant_id: TenantId, audience: _Audience) -> None:
    transaction = session.get_transaction()
    held = session.info.get(_CACHE_KEY)
    if not isinstance(held, _Held) or held.transaction is not transaction:
        held = _Held(transaction, {})
        session.info[_CACHE_KEY] = held
    held.audiences[tenant_id] = audience


@dataclass(slots=True)
class _Kept:
    """The records a load holds while it decides from them. The session's identity map keeps
    a record only while something holds it, and a later read of a record it keeps returns it
    as first read. So a caller that holds an error from a load sees, in its next load in the
    session, the records that error's load held. Each is held as long as before the decision
    was shared: the stored record until the stored policy is decided, and the workspace of
    the computed rules until they are."""

    stored: TenantAccessPolicyRecord | None
    workspace: Tenant | None = None


def _fetch(session: AsyncSession, tenant_id: TenantId, kept: _Kept) -> PolicyFetch:
    """Reads each row the decision needs in ``session``, when it asks for it."""

    async def fetch(rows: PolicyRows, need: PolicyNeed) -> PolicyRows:
        read = rows.read | {need}
        match need:
            case "workspace":
                tenant = await session.get(Tenant, tenant_id)
                return replace(rows, read=read, workspace=_workspace(tenant))
            case "mode":
                kept.stored = None  # the stored policy is decided
                # The mode first: it is the only read a server with the hold off pays for.
                return replace(rows, read=read, mode=await audience_mode(session, tenant_id))
            case "audience_workspace":
                kept.workspace = await session.get(Tenant, tenant_id)
                return replace(rows, read=read, audience_workspace=_workspace(kept.workspace))
            case "facts":
                return replace(rows, read=read, facts=await _stored_rooms(session, tenant_id))

    return fetch


def _workspace(tenant: Tenant | None) -> WorkspaceRow | None:
    return None if tenant is None else WorkspaceRow(tenant.platform, tenant.external_id)


async def _stored_record(
    session: AsyncSession, tenant_id: TenantId
) -> TenantAccessPolicyRecord | None:
    # Select the row, not just its payload: a JSON `null` payload would
    # otherwise read as "no row" and fall open.
    return (
        await session.execute(
            select(TenantAccessPolicyRecord).where(TenantAccessPolicyRecord.tenant_id == tenant_id)
        )
    ).scalar_one_or_none()


def _stored_row(record: TenantAccessPolicyRecord | None) -> StoredPolicyRow | None:
    if record is None:
        return None
    # Each column as the engine decoded it, whatever its shape: the decision checks it.
    payload: object = record.policy
    backends: object = record.enabled_backends
    return StoredPolicyRow(payload, backends, record.enabled_backends_explicit)


async def _stored_rooms(session: AsyncSession, tenant_id: uuid.UUID) -> AudienceFacts:
    now = datetime.now(UTC)
    status = await read_status(session, tenant_id=tenant_id, now=now)
    usable = status is not None and status.usable
    rooms = await list_channel_facts(session, tenant_id=tenant_id) if usable else []
    return AudienceFacts(
        complete=status is not None and status.complete,
        fresh_until=None if status is None else status.fresh_until,
        rooms={room.channel_id: room.narrow for room in rooms},
        now=now,
    )


async def _shadow_sample(session: AsyncSession, tenant_id: TenantId, rows: PolicyRows) -> None:
    """In mode `shadow` on a Discord server, compute and log at most once a minute for each
    server what `on` would seal; enforce nothing."""
    server = rows.audience_workspace
    if rows.mode != "shadow" or server is None or server.platform != "discord":
        return
    if not _shadow_due(tenant_id):
        return
    # Shadow enforces nothing: a failed facts read is logged, never a refusal.
    try:
        async with session.begin_nested():
            facts = await _stored_rooms(session, tenant_id)
    except Exception:
        log.warning("audience.shadow_facts_failed", tenant_id=str(tenant_id), exc_info=True)
    else:
        usable = facts_usable(facts.complete, facts.fresh_until, facts.now)
        _log_shadow(tenant_id, narrow=sum(facts.rooms.values()), usable=usable)


def _shadow_due(tenant_id: uuid.UUID) -> bool:
    last = _SHADOW_LOGGED.get(tenant_id)
    return last is None or time.monotonic() - last >= _SHADOW_EVERY


def _log_shadow(tenant_id: uuid.UUID, *, narrow: int, usable: bool) -> None:
    """One `audience.shadow` line a minute for each server: what the automatic rule would seal."""
    _SHADOW_LOGGED[tenant_id] = time.monotonic()
    log.info(
        "audience.shadow",
        kind="narrow_rule",
        tenant_id=str(tenant_id),
        channel_id=None,
        agent=None,
        reason=f"narrow_rooms={narrow} facts_usable={usable}",
    )


async def set_access_policy(
    session: AsyncSession, *, tenant_id: uuid.UUID, policy: TenantAccessPolicy
) -> None:
    await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    if not await _roles_supported(session, tenant_id, policy):
        raise ValueError(
            "Discord roles require a Discord tenant and cannot include @everyone (guild id)"
        )
    await _role_lists_changed(session, tenant_id, policy)
    payload = policy.model_dump(mode="json")
    # A list that differs from the deployment default is a choice even when the
    # caller rebuilt the policy from a defaulted one (a model_dump round trip).
    explicit = payload.pop("backends_explicit") or tuple(policy.enabled_backends) != (
        default_enabled_backends()
    )
    # A tenant on the deployment default keeps following it: its loaded default is
    # never written back as a choice, and older builds read Anthropic only.
    chosen = payload.pop("enabled_backends")
    backends = chosen if explicit else [MANAGED_AGENTS.provider]
    # Older readers already imply the default admin bypass and forbid unknown keys.
    if policy.invoker_admin_bypass:
        payload.pop("invoker_admin_bypass")
    # Leave empty keys out, so a build from before them still reads a row
    # that sets none of them.
    for key in (
        "channel_rules",
        "category_rules",
        "agent_rules",
        "agent_approvals",
        "invoker_role_ids",
        "internal_role_ids",
        "team_role_ids",
    ):
        if not payload.get(key):
            payload.pop(key, None)
    await session.execute(
        insert(TenantAccessPolicyRecord)
        .values(
            tenant_id=tenant_id,
            policy=payload,
            enabled_backends=backends,
            enabled_backends_explicit=explicit,
        )
        .on_conflict_do_update(
            index_elements=[TenantAccessPolicyRecord.tenant_id],
            set_={
                "policy": payload,
                "enabled_backends": backends,
                "enabled_backends_explicit": explicit,
                "updated_at": func.now(),
            },
        )
    )
    await session.flush()


async def clear_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> bool:
    """Delete the tenant's row, putting it back on the open default. True if one existed."""
    await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    await _role_lists_changed(session, tenant_id, TenantAccessPolicy())
    result = await session.execute(
        delete(TenantAccessPolicyRecord).where(TenantAccessPolicyRecord.tenant_id == tenant_id)
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount > 0
