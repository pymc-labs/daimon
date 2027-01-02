"""Async store for the per-tenant access policy.

Callers own the transaction; writes end with `await session.flush()`.
Caller-owned writes fail fast on contention and must unwind their transaction.
Use policy_write_transaction for bounded retries before any reads or writes.
A missing row is the open default. A row that no longer validates raises
`AccessPolicyUnreadable` so every caller refuses instead of falling open.

Every write is numbered in `access_policy_revisions`, with who wrote it, why and who
approved it. Every write names as `base` the `PolicyBase` of the policy it was made from, and is
refused with `PolicyMovedOn` when the stored row changed since, whoever changed it: an agent's
rename, or a release that numbers no revisions. The policy and revision are unchanged. Roll back
the transaction because room facts may already have been retired; a caller that goes on and
commits puts the write in a savepoint. An editor that showed a person the policy reads it with
`load_access_policy_and_revision`; a writer that reads, merges and writes at once, with
`load_access_policy_to_change`.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import structlog
from daimon.core._models import AccessPolicyRevision, Tenant, TenantAccessPolicyRecord
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    AutomaticRules,
    TenantAccessPolicy,
    attach_automatic_rules,
    room_fact_rules,
    tells_people_apart,
)
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.provider_keys import team_providers
from daimon.core.selfhosted_setup import harness_on
from daimon.core.session_fence_retry import (
    FenceUnavailable,
    retry_fences,
    try_fence,
    try_fence_or_busy,
)
from daimon.core.stores import selfhosted_catalog
from daimon.core.stores.audience_facts import (
    StoredChannelFact,
    list_channel_facts,
    read_status,
    retire_facts,
)
from daimon.core.stores.domain import TenantBackendPolicy
from mux.contracts.ids import Provider
from pydantic import ValidationError
from sqlalchemy import (
    CursorResult,
    Text,
    delete,
    false,
    func,
    literal,
    literal_column,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

if TYPE_CHECKING:
    from daimon.core.spaces import SpaceSpec

log = structlog.get_logger(__name__)


class AccessPolicyUnreadable(UserFacingError):
    """The stored policy does not parse; callers must refuse, never assume open."""

    def __init__(self, *, tenant_id: uuid.UUID, detail: str | None = None) -> None:
        # Adapters render this text as-is, so it names no tenant id.
        super().__init__(
            detail
            or (
                "the access settings here can't be read, so Daimon can't reply; "
                "ask an admin to fix them"
            )
        )
        self.tenant_id = tenant_id


class PolicyMovedOn(UserFacingError):
    """An edit made on access settings that changed since. The policy and revision are
    unchanged. Roll back the transaction because room facts may already have been retired."""

    reason = "policy_moved_on"

    def __init__(self, *, base: int, now: int) -> None:
        super().__init__(
            "The access settings changed since you opened them. Open them again and make "
            "your change there. Nothing was changed."
        )
        self.base, self.now = base, now


@dataclass(frozen=True)
class PolicyBase:
    """What a write was made from: the latest revision number and a digest of the stored
    row as it was read. No write replaces a row that changed since or brings back one that was
    deleted. At the write's check the digest catches a change that numbers nothing (a release
    from before revisions, a direct edit); no row has a digest of its own, so a clear counts.
    After the check the write's own condition catches the same."""

    rev: int
    digest: str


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
        not tells_people_apart(policy, spaces_on=await spaces_on(session, tenant_id))
        and (before is None or before.internal_role_ids)
        and await audience_mode(session, tenant_id) == "on"
    ):
        raise AudienceHoldNeedsInternalRoles
    await retire_facts(session, tenant_id=tenant_id, now=datetime.now(UTC))


def _policy_write_key(tenant_id: uuid.UUID) -> str:
    # Separate namespace from preparation, mutation, support and tidy fences.
    # Taken with schema_scoped=True, so the lock is per schema and tenant.
    return f"policy_writes:{tenant_id}"


# Longer than tidy's 15-second platform effect, but finite for all policy callers.
POLICY_WRITE_TIMEOUT_S = 20.0


class PolicyBusyError(DaimonError):
    """The policy fence could not be acquired within this caller's budget."""

    def __init__(self) -> None:
        super().__init__("policy is busy, try again")


async def lock_policy_writes_shared(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    await try_fence_or_busy(
        session,
        _policy_write_key(tenant_id),
        shared=True,
        timeout_s=POLICY_WRITE_TIMEOUT_S,
        schema_scoped=True,
    )


async def lock_policy_writes_shared_once(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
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
        await try_fence_or_busy(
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
            await try_fence_or_busy(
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
    role_ids = (
        *policy.invoker_role_ids,
        *policy.internal_role_ids,
        *policy.team_role_ids,
        *(role for rule in policy.agent_rules.values() for role in rule.invoker_role_ids),
    )
    if not role_ids:
        return True
    tenant = await session.get(Tenant, tenant_id)
    return (
        tenant is not None and tenant.platform == "discord" and tenant.external_id not in role_ids
    )


async def load_access_policy(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    report_shadow: bool = True,
    now: datetime | None = None,
) -> TenantAccessPolicy:
    """The tenant's stored policy, with the computed narrow-room rules when the server's
    audience mode is `on`. Writers save without them: they are never dumped.
    Protected transactions can skip the shadow report, which uses a savepoint.
    `now` is the time the room facts are judged fresh at; None is the current time.
    """
    return await _with_automatic_rules(
        session,
        tenant_id,
        await _load_stored_policy(session, tenant_id=tenant_id),
        report_shadow=report_shadow,
        now=now,
    )


async def internal_role_ids(session: AsyncSession, *, tenant_id: uuid.UUID) -> tuple[str, ...]:
    """The roles that make a Discord member internal, in one read: for a caller that asks
    about a person and needs none of the rules `load_access_policy` computes for rooms. It
    refuses every stored policy that one refuses."""
    found = (
        await session.execute(
            select(TenantAccessPolicyRecord, Tenant)
            .join(Tenant, Tenant.id == TenantAccessPolicyRecord.tenant_id)
            .where(TenantAccessPolicyRecord.tenant_id == tenant_id)
            .execution_options(populate_existing=True)
        )
    ).one_or_none()
    if found is None:
        return ()
    # Holding the tenant keeps it in the session, where the check of the roles finds it.
    record, _tenant = found
    return (await _stored_policy_of(session, tenant_id, record)).internal_role_ids


async def configured_providers(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[Provider, ...]:
    """The providers the team's agents may run on: every one the deployment has configured.
    Read apart from the policy, so a caller that needs no more never fails on an unreadable
    one."""
    setup = await selfhosted_catalog.get_setup(session, tenant_id=tenant_id)
    return team_providers(tenant_id, selfhosted=setup is not None and harness_on(None))


async def selfhosted_allowlist(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[str, ...] | None:
    """The tenant's self-hosted model allowlist; None: every model. Read apart from the
    policy, so it is listed even when the policy row is unreadable."""
    allowed = await session.scalar(
        select(TenantAccessPolicyRecord.selfhosted_models).where(
            TenantAccessPolicyRecord.tenant_id == tenant_id
        )
    )
    return None if allowed is None else tuple(allowed)


async def load_backend_policy(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> TenantBackendPolicy:
    """The tenant's providers and the self-hosted model list its admin chose.

    `revision` changes whenever the policy or that list does, so an editor can refuse a
    stale write; the providers are the deployment's, never written.
    """
    policy = await load_access_policy(session, tenant_id=tenant_id)
    models = await selfhosted_allowlist(session, tenant_id=tenant_id)
    providers = await configured_providers(session, tenant_id=tenant_id)
    facts = policy.model_dump(mode="json")
    if models is not None:
        facts["selfhosted_models"] = list(models)
    digest = json.dumps(facts, sort_keys=True, separators=(",", ":"), default=str)
    return TenantBackendPolicy(
        tenant_id=tenant_id,
        revision=hashlib.sha256(digest.encode()).hexdigest(),
        providers=providers,
        selfhosted_models=models,
    )


async def spaces_on(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
    """Whether the workspace's `spaces` switch is On. Imported here, not at the top: the
    feature modules import this store."""
    from daimon.core.features.staged import switch_on

    return await switch_on(session, tenant_id, "spaces")


def compiled_spaces(policy: TenantAccessPolicy) -> dict[str, SpaceSpec]:
    """Compile the Spaces, raising `ValueError` when they fail validation.
    Imported here: `daimon.core.spaces` imports this store through the permissions."""
    if not policy.spaces and not policy.excluded_room_ids:
        return {}
    from daimon.core.spaces import spaces_of

    return spaces_of(
        {
            "spaces": policy.spaces,
            "excluded_room_ids": policy.excluded_room_ids,
        }
    )


_SHADOW_LOGGED: dict[uuid.UUID, float] = {}
_SHADOW_EVERY = 60.0


async def audience_mode(session: AsyncSession, tenant_id: uuid.UUID) -> str:
    """The server's `audience_hold` mode (`daimon.core.channel_audience`). Imported here, not
    at the top: the feature and config modules import this store."""
    from daimon.core.channel_audience import audience_mode as read_mode
    from daimon.core.features.snapshot import FeaturePlace

    return await read_mode(session, FeaturePlace(tenant_id, "discord"))


_Automatic = AutomaticRules
_CACHE_KEY = "audience_automatic_rules"
_Held = tuple[object, dict[uuid.UUID, _Automatic | None]]
"""A transaction and what was read inside it."""


async def _with_automatic_rules(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    policy: TenantAccessPolicy,
    *,
    report_shadow: bool,
    now: datetime | None = None,
) -> TenantAccessPolicy:
    """Attach the computed rules, if the mode is `on`. Off costs one mode read, and a
    transaction reads each server once: a later load in it reuses the answer, judged at
    the first load's `now`."""
    # Valid for one transaction only: a commit or rollback starts a new one, and facts
    # can expire or turn narrow between them.
    transaction = session.get_transaction()
    held = cast(
        "tuple[object, dict[uuid.UUID, _Automatic | None]] | None", session.info.get(_CACHE_KEY)
    )
    if held is None or held[0] is not transaction:
        held = (transaction, dict[uuid.UUID, _Automatic | None]())
        session.info[_CACHE_KEY] = held
    cache = held[1]
    if tenant_id not in cache:
        cache[tenant_id] = await _automatic_rules(
            session, tenant_id, report_shadow=report_shadow, now=now
        )
    automatic = cache[tenant_id]
    if automatic is None:
        return policy
    rules, unknown_narrow, facts_missing, public_threads = automatic
    return attach_automatic_rules(
        policy,
        rules,
        unknown_narrow=unknown_narrow,
        facts_missing=facts_missing,
        public_threads=public_threads,
    )


async def _automatic_rules(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    report_shadow: bool,
    now: datetime | None = None,
) -> _Automatic | None:
    # The mode first: it is the only read a server with the hold off pays for.
    mode = await audience_mode(session, tenant_id)
    if mode == "off":
        return None
    tenant = await session.get(Tenant, tenant_id)
    if tenant is None or tenant.platform != "discord":
        return None
    if mode == "shadow":
        # Compute and log, at most once a minute for each server; enforce nothing.
        if report_shadow and _shadow_due(tenant_id):
            # Shadow enforces nothing: a failed facts read is logged, never a refusal.
            try:
                async with session.begin_nested():
                    rooms, usable = await _stored_rooms(session, tenant_id, now=now)
            except Exception:
                log.warning("audience.shadow_facts_failed", tenant_id=str(tenant_id), exc_info=True)
            else:
                _log_shadow(tenant_id, narrow=sum(room.narrow for room in rooms), usable=usable)
        return None
    rooms, usable = await _stored_rooms(session, tenant_id, now=now)
    # A public thread has its parent's audience: its parent's rule decides, so it has none.
    public_threads = {
        room.channel_id: room.parent_id
        for room in rooms
        if room.public_thread and room.parent_id is not None
    }
    narrow = {room.channel_id: room.narrow for room in rooms}
    return room_fact_rules(narrow, usable=usable, public_threads=public_threads)


async def _stored_rooms(
    session: AsyncSession, tenant_id: uuid.UUID, *, now: datetime | None = None
) -> tuple[list[StoredChannelFact], bool]:
    status = await read_status(session, tenant_id=tenant_id, now=now or datetime.now(UTC))
    usable = status is not None and status.usable
    return (await list_channel_facts(session, tenant_id=tenant_id) if usable else []), usable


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


async def _load_stored_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> TenantAccessPolicy:
    # Select the row, not just its payload: a JSON `null` payload would
    # otherwise read as "no row" and fall open.
    return await _stored_policy_of(session, tenant_id, await _stored_row(session, tenant_id))


async def _stored_policy_of(
    session: AsyncSession, tenant_id: uuid.UUID, record: TenantAccessPolicyRecord | None
) -> TenantAccessPolicy:
    """The stored row as the model reads it; no row is the open default."""
    if record is None:
        return OPEN_ACCESS_POLICY
    try:
        policy = TenantAccessPolicy.model_validate(record.policy)
        compiled_spaces(policy)
    except (ValidationError, ValueError) as exc:
        raise AccessPolicyUnreadable(tenant_id=tenant_id) from exc

    if not await _roles_supported(session, tenant_id, policy):
        raise AccessPolicyUnreadable(
            tenant_id=tenant_id,
            detail=("this space has unsupported role access settings; ask an admin to fix them"),
        )
    return policy


def _row_digest(record: TenantAccessPolicyRecord | None) -> str:
    """A digest of the stored row's content; no row is its own value."""
    if record is None:
        return "none"
    raw = json.dumps(record.policy, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


async def _stored_row(
    session: AsyncSession, tenant_id: uuid.UUID
) -> TenantAccessPolicyRecord | None:
    return (
        await session.execute(
            select(TenantAccessPolicyRecord)
            .where(TenantAccessPolicyRecord.tenant_id == tenant_id)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()


# The version of the policy row. Use the pair only within this transaction. Each update creates
# a new physical row version, including another update by the same transaction.
_row_xmin = literal_column("tenant_access_policies.xmin").cast(Text)
_row_ctid = literal_column("tenant_access_policies.ctid").cast(Text)


async def _revision_and_row(
    session: AsyncSession, tenant_id: uuid.UUID
) -> tuple[int, TenantAccessPolicyRecord | None, str | None, str | None]:
    """The latest revision, the stored row and the row's version (`xmin`, `ctid`), in one
    statement so they are of one moment."""
    latest = (
        select(func.coalesce(func.max(AccessPolicyRevision.rev), 0))
        .where(AccessPolicyRevision.tenant_id == tenant_id)
        .scalar_subquery()
    )
    one = select(literal(1).label("one")).subquery()
    rev, record, xmin, ctid = (
        await session.execute(
            select(latest, TenantAccessPolicyRecord, _row_xmin, _row_ctid)
            .select_from(one)
            .outerjoin(TenantAccessPolicyRecord, TenantAccessPolicyRecord.tenant_id == tenant_id)
            .execution_options(populate_existing=True)
        )
    ).one()
    return int(rev), record, xmin, ctid


def _newer_revision(tenant_id: uuid.UUID, base: PolicyBase) -> ColumnElement[bool]:
    """A revision numbered after `base` is stored, as of the start of the statement it is in."""
    return (
        select(AccessPolicyRevision.rev)
        .where(
            AccessPolicyRevision.tenant_id == tenant_id,
            AccessPolicyRevision.rev > base.rev,
        )
        .exists()
    )


async def _check_base(
    session: AsyncSession, tenant_id: uuid.UUID, base: PolicyBase
) -> ColumnElement[bool]:
    """Refuse an edit whose stored row or revision changed since it was read. Called under
    the policy write locks, before anything is written.

    An agent's rename (`rename_policy_keys`) takes none of those locks, so it can still change
    the row before the edit's own write reaches it. Returns the condition that write carries:
    the row is still the version checked here and no newer revision is stored. PostgreSQL
    judges the version on the row as it is once the write has it, a rename it waited for
    included; it judges the revision as of the statement's start."""
    latest = await policy_revision(session, tenant_id=tenant_id)
    if base.rev != latest:
        raise PolicyMovedOn(base=base.rev, now=latest)
    # The revision again, with the row: renames may have come and gone since the line above.
    latest, record, xmin, ctid = await _revision_and_row(session, tenant_id)
    if base.rev != latest or base.digest != _row_digest(record):
        raise PolicyMovedOn(base=base.rev, now=latest)
    if record is None:
        return false()
    return (_row_xmin == xmin) & (_row_ctid == ctid) & ~_newer_revision(tenant_id, base)


async def policy_revision(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    """The tenant's latest access policy revision; 0 before its first numbered write."""
    return (
        await session.execute(
            select(func.coalesce(func.max(AccessPolicyRevision.rev), 0)).where(
                AccessPolicyRevision.tenant_id == tenant_id
            )
        )
    ).scalar_one()


async def load_access_policy_and_revision(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[TenantAccessPolicy, PolicyBase]:
    """The stored policy and its `PolicyBase`, read in one statement so they are of one
    moment: what an editor shows a person, and the `base` its write names."""
    rev, record, *_ = await _revision_and_row(session, tenant_id)
    base = PolicyBase(rev=rev, digest=_row_digest(record))
    return await _stored_policy_of(session, tenant_id, record), base


async def load_access_policy_to_change(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> tuple[TenantAccessPolicy, PolicyBase]:
    """`load_access_policy` for a writer that merges its change into the policy and saves it in
    this transaction, with the `base` that write names. Call it under the policy write locks."""
    policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    return await _with_automatic_rules(session, tenant_id, policy, report_shadow=True), base


async def hold_access_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Lock the stored policy row to the end of the transaction: a write made from a read after
    this cannot be refused, because an agent's rename, which takes none of the policy write
    locks, waits for the row. Call it under those locks, and after the last provider call. It is
    a statement of its own, so the read after it sees the rename it may have waited for."""
    row = TenantAccessPolicyRecord
    await session.execute(select(row.tenant_id).where(row.tenant_id == tenant_id).with_for_update())


async def policy_base(session: AsyncSession, *, tenant_id: uuid.UUID) -> PolicyBase:
    """The `base` of a write that replaces the policy whatever it holds, one that no longer
    reads included. Take it before reading anything the write depends on."""
    rev, record, *_ = await _revision_and_row(session, tenant_id)
    return PolicyBase(rev=rev, digest=_row_digest(record))


async def record_policy_revision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    written_by: uuid.UUID | None = None,
    why: str | None = None,
    approved_by: str | None = None,
) -> int:
    """Number a write of the policy as its next revision; the new number.

    Call it after the write to `tenant_access_policies`, whose row lock then orders every
    writer, so two writes never take one number."""
    latest = await policy_revision(session, tenant_id=tenant_id)
    await session.execute(
        insert(AccessPolicyRevision).values(
            tenant_id=tenant_id,
            rev=latest + 1,
            parent=latest or None,
            written_by_account_id=written_by,
            why=why,
            approved_by=approved_by,
        )
    )
    return latest + 1


async def set_access_policy(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    policy: TenantAccessPolicy,
    base: PolicyBase,
    written_by: uuid.UUID | None = None,
    why: str | None = None,
    approved_by: str | None = None,
) -> int:
    """Write the tenant's policy and number it as a revision (`record_policy_revision`);
    the new revision. `base` is what the edit was made from: a stored row that
    changed since raises `PolicyMovedOn`. The policy and revision are unchanged. Roll back the
    transaction because room facts may already have been retired. Refuses Spaces that do not
    pass `daimon.core.spaces.spaces_of`."""
    await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    unchanged = await _check_base(session, tenant_id, base)
    if not await _roles_supported(session, tenant_id, policy):
        raise ValueError(
            "Discord roles require a Discord tenant and cannot include @everyone (guild id)"
        )
    spaces = compiled_spaces(policy)
    payload = policy.model_dump(mode="json")
    # Compilation preserves order but can normalize Space names. Keep the payload's keys.
    for stored_space, spec in zip(payload.get("spaces", {}).values(), spaces.values(), strict=True):
        if "mcp_servers" in stored_space:
            stored_space["mcp_servers"] = spec.to_json()["mcp_servers"]
    await _role_lists_changed(session, tenant_id, policy)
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
    if base.digest != _row_digest(None):
        # Not an upsert: it checks its condition only on a conflict, so it would put back a
        # row that was deleted since the check.
        written = await session.execute(
            update(TenantAccessPolicyRecord)
            .where(TenantAccessPolicyRecord.tenant_id == tenant_id, unchanged)
            .values(policy=payload, updated_at=func.now())
            .execution_options(synchronize_session=False)
        )
    else:
        # A row that came and went since the check leaves no conflict, only its revisions.
        row = TenantAccessPolicyRecord
        first = select(
            literal(tenant_id, row.tenant_id.type), literal(payload, row.policy.type)
        ).where(~_newer_revision(tenant_id, base))
        written = await session.execute(
            insert(TenantAccessPolicyRecord)
            .from_select([row.tenant_id, row.policy], first)
            .on_conflict_do_update(
                index_elements=[TenantAccessPolicyRecord.tenant_id],
                set_={
                    "policy": payload,
                    "updated_at": func.now(),
                },
                where=unchanged,
            )
        )
    if not cast(CursorResult[Any], written).rowcount:
        raise PolicyMovedOn(base=base.rev, now=await policy_revision(session, tenant_id=tenant_id))
    rev = await record_policy_revision(
        session,
        tenant_id=tenant_id,
        written_by=written_by,
        why=why,
        approved_by=approved_by,
    )
    await session.flush()
    return rev


async def set_selfhosted_models(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    patterns: tuple[str, ...] | None,
    base: PolicyBase,
) -> int:
    """Save the tenant's self-hosted model list (None: every model) and number it as a
    revision; the new revision. The policy itself is saved as it stands, so the row exists.
    `base` as for `set_access_policy`; a change of this list counts, as it is numbered."""
    policy, _ = await load_access_policy_to_change(session, tenant_id=tenant_id)
    await set_access_policy(session, tenant_id=tenant_id, policy=policy, base=base)
    await session.execute(
        update(TenantAccessPolicyRecord)
        .where(TenantAccessPolicyRecord.tenant_id == tenant_id)
        .values(selfhosted_models=None if patterns is None else list(patterns))
    )
    return await policy_revision(session, tenant_id=tenant_id)


async def clear_access_policy(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    base: PolicyBase,
    written_by: uuid.UUID | None = None,
    why: str | None = None,
) -> bool:
    """Delete the tenant's row, putting it back on the open default, and number that as a
    revision. True if one existed; clearing no row numbers nothing. `base` as for
    `set_access_policy`: a stored row that changed since raises `PolicyMovedOn`. The policy and
    revision are unchanged. Roll back the transaction because room facts may already have been
    retired."""
    await lock_policy_writes_exclusive(session, tenant_id=tenant_id)
    await lock_access_policy(session, tenant_id=tenant_id)
    unchanged = await _check_base(session, tenant_id, base)
    await _role_lists_changed(session, tenant_id, TenantAccessPolicy())
    result = await session.execute(
        delete(TenantAccessPolicyRecord).where(
            TenantAccessPolicyRecord.tenant_id == tenant_id, unchanged
        )
    )
    removed = cast(CursorResult[Any], result).rowcount > 0
    if not removed and base.digest != _row_digest(None):
        raise PolicyMovedOn(base=base.rev, now=await policy_revision(session, tenant_id=tenant_id))
    if removed:
        await record_policy_revision(session, tenant_id=tenant_id, written_by=written_by, why=why)
    await session.flush()
    return removed


def _notes_of(account_id: uuid.UUID) -> ColumnElement[bool]:
    return (AccessPolicyRevision.written_by_account_id == account_id) & or_(
        AccessPolicyRevision.why.is_not(None), AccessPolicyRevision.approved_by.is_not(None)
    )


async def count_notes_by_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Revisions this account wrote that still hold text it typed (`why`, `approved_by`)."""
    return (
        await session.execute(
            select(func.count()).select_from(AccessPolicyRevision).where(_notes_of(account_id))
        )
    ).scalar_one()


async def clear_notes_by_account(session: AsyncSession, *, account_id: uuid.UUID) -> int:
    """Clear the text this account typed on the revisions it wrote, for its erasure; the
    account's own deletion then clears who wrote them (ON DELETE SET NULL). A note another
    admin typed stays until the workspace is retired."""
    result = await session.execute(
        update(AccessPolicyRevision).where(_notes_of(account_id)).values(why=None, approved_by=None)
    )
    return cast(CursorResult[Any], result).rowcount
