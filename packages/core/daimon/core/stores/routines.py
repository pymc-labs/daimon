"""Routines store — CRUD plus concurrency-safe `claim_due_fireable` and
`advance_stale` helpers.

`claim_due_fireable` locks a batch of due routines and clears their
`next_fire_at`, then recomputes each next slot from cron in the same
transaction. `advance_stale` recovers rows left without a next slot
if recomputing it failed, and advances slots past the freshness cutoff.
"""

from __future__ import annotations

import hashlib
import uuid as _uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, cast

import structlog
from daimon.core._models import (
    Routine,
    Tenant,
    Workflow,
)
from daimon.core.channel_backend import agent_native_provider
from daimon.core.cron import next_slot_at_or_after
from daimon.core.errors import RoutineAlreadyRunning, StoreError
from daimon.core.permissions import limiting_ids_at
from daimon.core.private_job_words import (
    PRIVATE_JOB_REFUSALS,
    PRIVATE_OWNER_REFUSAL,
    private_destination_refusal,
    private_platform_refusal,
)
from daimon.core.provider_switch_rules import private_job_refusal
from daimon.core.routine_files import OUTBOX_FILES, PREFIX, plain_payload
from daimon.core.routine_move import routine_never_fired
from daimon.core.stores import connection_run_asks, locked_batch_ids
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.domain import (
    SANDBOX_KEY,
    CatchUpPolicy,
    FeatureTarget,
    RoutineDestinationKind,
    RoutineRow,
)
from daimon.core.stores.security_audit import append_event
from daimon.core.stores.tenants import background_tenant_ids, live_tenant_ids
from sqlalchemy import and_, case, delete, false, func, or_, select, text, true, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

log = structlog.get_logger(__name__)

LAST_RESULT_TAIL_MAX = 1000
"""Maximum length of the stored preview; delivery keeps the complete reply."""

FAILURE_NOTICE = "failure_notice"
"""`delivery_note` of a pending post that tells the destination a run failed.

The poster renders such a payload as a failure notice instead of a result.
Settling replaces the note as for any post."""

OWNER_LACKS_ROLE_ERROR = "owner_lacks_agent_role"
"""The `last_error` of a routine paused because its owner no longer holds a role its agent needs."""


@dataclass(frozen=True)
class PrivateRequester:
    """The authenticated person asking to change a routine's private delivery."""

    kind: Literal["owner", "operator"]
    identity: str
    attended_owner: bool = False


def require_private_requester(requester: PrivateRequester, *, owner: str | None) -> None:
    """Authorize a private switch by its owner in chat or the deployment operator."""
    if requester.kind == "owner":
        if not requester.attended_owner or owner is None or requester.identity != owner:
            raise StoreError(PRIVATE_OWNER_REFUSAL)
    elif requester.kind != "operator" or not requester.identity.strip():
        raise StoreError("Set cli.local_user, the operator's name. Nothing was changed.")


def _captured_routine(row: RoutineRow) -> ColumnElement[bool]:
    """The same owner, destination and configuration revision as the fire.

    Resolver healing changes only agent_id, without a configuration revision.
    Keep matching that fire's outcome even if its captured ID is now stale.
    """
    return and_(
        Routine.tenant_id == row.tenant_id,
        Routine.created_by_user_id.is_not_distinct_from(row.created_by_user_id),
        Routine.agent_name.is_not_distinct_from(row.agent_name),
        Routine.updated_at == row.updated_at,
        # A private fire stays fenced; a shared fire keeps main's edit behavior.
        Routine.private == row.private if row.private else true(),
        Routine.destination_kind.is_not_distinct_from(row.destination_kind),
        Routine.destination_id.is_not_distinct_from(row.destination_id),
    )


async def link_source_routine(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    routine_id: _uuid.UUID,
    source_routine_id: _uuid.UUID,
    apply: bool = False,
) -> RoutineRow:
    """Link a paused, never-fired routine; caller owns the transaction.

    Serialize competing links for the same tenant/source identity, then lock
    the target against resume, edits and scheduler claims. The unique constraint
    also protects against writers that do not take the advisory lock.
    """
    tenant = await session.scalar(
        select(Tenant).where(Tenant.id == tenant_id, Tenant.archived_at.is_(None))
    )
    if tenant is None:
        raise StoreError("Select an active team. Nothing was changed.")
    if apply:
        await session.execute(
            select(
                func.pg_advisory_xact_lock(
                    func.hashtextextended(f"routine-link:{tenant_id}:{source_routine_id}", 0)
                )
            )
        )
    statement = select(Routine).where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
    if apply:
        statement = statement.with_for_update()
    orm = await session.scalar(statement.execution_options(populate_existing=True))
    if orm is None:
        raise StoreError(f"{routine_id}: routine does not exist in the selected team.")
    row = RoutineRow.model_validate(orm)
    if row.source_routine_id is not None:
        raise StoreError(
            f"{routine_id}: already linked to source routine {row.source_routine_id}; no overwrite."
        )
    if row.enabled:
        raise StoreError(f"{routine_id}: routine is enabled; pause it before linking.")
    if not routine_never_fired(row):
        raise StoreError(f"{routine_id}: routine has execution or delivery state; cannot link.")
    linked_id = await session.scalar(
        select(Routine.id).where(
            Routine.tenant_id == tenant_id,
            Routine.source_routine_id == source_routine_id,
        )
    )
    if linked_id is not None:
        raise StoreError(
            f"{source_routine_id}: source id is already linked to routine {linked_id} "
            "in the selected team."
        )
    if apply:
        try:
            async with session.begin_nested():
                await session.execute(
                    update(Routine)
                    .where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
                    .values(source_routine_id=source_routine_id)
                )
        except IntegrityError as exc:
            if "uq_routines_tenant_source_id" not in str(exc.orig):
                raise
            raise StoreError(
                f"{source_routine_id}: source id was linked to another routine "
                "in the selected team concurrently. Nothing was changed."
            ) from exc
    return row


async def _private_can_run(
    session: AsyncSession,
    row: Routine | RoutineRow,
) -> None:
    tenant = await session.get(Tenant, row.tenant_id)
    if tenant is None:
        raise StoreError("Routine tenant no longer exists.")
    if refusal := private_platform_refusal(tenant.platform):
        raise StoreError(refusal)
    if row.destination_kind != "dm" or row.destination_id != row.created_by_user_id:
        raise StoreError(private_destination_refusal(row.destination_id))
    if refused := await private_job_save_refusal(session, row):
        raise StoreError(PRIVATE_JOB_REFUSALS[refused])


async def private_job_save_refusal(session: AsyncSession, row: Routine | RoutineRow) -> str | None:
    """Why a saved private job's agent may not hold that job (`private_job_refusal`)."""
    return await agent_private_job_refusal(
        session, tenant_id=row.tenant_id, agent_id=row.agent_id, agent_name=row.agent_name
    )


async def agent_private_job_refusal(
    session: AsyncSession, *, tenant_id: _uuid.UUID, agent_id: str, agent_name: str
) -> str | None:
    """Why an agent may not hold a private job, with or without a saved one; None when it may."""
    provider = await agent_native_provider(
        session, tenant_id=tenant_id, agent_id=agent_id, agent_name=agent_name
    )
    # No caller has the settings here: the process env answers, as it does for the fire.
    return private_job_refusal(provider, None)


async def create_routine(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    created_by_user_id: str | None,
    agent_id: str,
    agent_name: str,
    cron_expr: str,
    timezone_: str,
    trigger_message: str,
    source_routine_id: _uuid.UUID | None = None,
    enabled: bool = True,
    catch_up_policy: CatchUpPolicy = "skip",
    next_fire_at: datetime | None = None,
    destination_kind: RoutineDestinationKind | None = None,
    destination_id: str | None = None,
    channel_id: str | None = None,
    made_in_channel_id: str | None = None,
    source_thread_id: str | None = None,
    source_channel_id: str | None = None,
    source_provenance_known: bool | None = None,
    name: str | None = None,
    private: bool = False,
) -> RoutineRow:
    """`channel_id` is the channel the routine's spend counts against (see `Routine`);
    `made_in_channel_id` the one it was created from."""
    if catch_up_policy not in ("skip", "run-once"):
        raise StoreError("catch_up_policy must be skip or run-once")
    orm = Routine(
        tenant_id=tenant_id,
        source_routine_id=source_routine_id,
        created_by_user_id=created_by_user_id,
        agent_id=agent_id,
        agent_name=agent_name,
        name=(name or "").strip() or None,
        cron_expr=cron_expr,
        timezone=timezone_,
        trigger_message=trigger_message,
        enabled=enabled,
        catch_up_policy=catch_up_policy,
        next_fire_at=next_fire_at,
        destination_kind=destination_kind,
        destination_id=(
            created_by_user_id
            if destination_kind == "dm" and destination_id is None
            else destination_id
        ),
        channel_id=channel_id,
        made_in_channel_id=made_in_channel_id,
        source_thread_id=source_thread_id,
        source_channel_id=source_channel_id,
        source_provenance_known=source_provenance_known,
        private=private,
    )
    if private:
        await _private_can_run(session, orm)
    orm.destination_id = await _resolve_destination(
        session, tenant_id, destination_kind, destination_id, created_by_user_id
    )
    # Adapter-supplied provenance is an explicit creation snapshot, including
    # a verified source-free origin. Older host callers use their creation place.
    if source_provenance_known is None:
        orm.source_channel_id = source_channel_id or channel_id
        if destination_kind == "thread":
            orm.source_thread_id = source_thread_id or orm.destination_id
        elif destination_kind == "channel":
            orm.source_channel_id = orm.source_channel_id or orm.destination_id
        orm.source_provenance_known = (
            destination_kind != "thread" or orm.source_channel_id is not None
        )
    if destination_kind == "dm":
        if not orm.source_provenance_known:
            raise StoreError("Recreate the routine from the channel or thread to get DM delivery.")
        await validate_dm_source(session, tenant_id, orm.source_channel_id, orm.source_thread_id)
    session.add(orm)
    await session.flush()
    await session.refresh(orm)
    return RoutineRow.model_validate(orm)


async def get_routine(
    session: AsyncSession, routine_id: _uuid.UUID, *, tenant_id: _uuid.UUID
) -> RoutineRow | None:
    orm = (
        await session.execute(
            select(Routine).where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
        )
    ).scalar_one_or_none()
    if orm is None:
        return None
    return RoutineRow.model_validate(orm)


async def list_routines_for_tenant(
    session: AsyncSession, *, tenant_id: _uuid.UUID
) -> list[RoutineRow]:
    rows = (
        (await session.execute(select(Routine).where(Routine.tenant_id == tenant_id)))
        .scalars()
        .all()
    )
    return [RoutineRow.model_validate(r) for r in rows]


async def list_routines_for_channel(
    session: AsyncSession, *, tenant_id: _uuid.UUID, channel_id: str
) -> list[RoutineRow]:
    """Routines that post in `channel_id` (their destination's channel) or were made there."""
    rows = await session.scalars(
        select(Routine)
        .where(
            Routine.tenant_id == tenant_id,
            or_(
                and_(Routine.destination_kind.is_not(None), Routine.channel_id == channel_id),
                Routine.made_in_channel_id == channel_id,
            ),
        )
        .order_by(Routine.created_at, Routine.id)
    )
    return [RoutineRow.model_validate(r) for r in rows]


async def list_routine_channel_ids(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    agent_names: Collection[str],
    agent_id: str | None = None,
    caller_platform_user_id: str | None = None,
) -> list[str | None]:
    """The channels of the routines that run the agent, paused ones included.

    None stands for a routine with no channel. The caller's own routines are
    left out; None for `caller_platform_user_id` counts them all.
    """
    statement = select(Routine.channel_id).where(
        Routine.tenant_id == tenant_id,
        or_(Routine.agent_name.in_(agent_names), Routine.agent_id == agent_id),
    )
    if caller_platform_user_id is not None:
        statement = statement.where(
            Routine.created_by_user_id.is_distinct_from(caller_platform_user_id)
        )
    return list((await session.execute(statement.distinct())).scalars())


async def update_routine(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tenant_id: _uuid.UUID,
    cron_expr: str | None = None,
    timezone_: str | None = None,
    trigger_message: str | None = None,
    enabled: bool | None = None,
    catch_up_policy: CatchUpPolicy | None = None,
    agent_id: str | None = None,
    agent_name: str | None = None,
    name: str | None = None,
    next_fire_at: datetime | None = None,
    destination_kind: RoutineDestinationKind | None = None,
    destination_id: str | None = None,
    clear_destination: bool = False,
    channel_id: str | None = None,
    expected_updated_at: datetime | None = None,
    edited_by: str = "unknown",
    private: bool | None = None,
    private_asking: PrivateRequester | None = None,
) -> RoutineRow | None:
    """PATCH: `None` leaves a field alone. A destination is set as a pair, with
    the `channel_id` it resolves to; `clear_destination=True` removes the pair
    (and any pending delivery) but keeps the source channel/thread provenance
    and `channel_id`, so the routine's spend still counts toward the same budget.
    A concurrent edit raises StoreError; callers can also supply the revision
    used for authorization so a stale authorized view cannot be applied.
    `edited_by` must be the authenticated platform user id for behavior edits.
    Changing the message, agent or target transfers execution authority to
    that editor and audits the transfer atomically. Pause/resume retain it.
    """
    # Read exactly once: validation, erasure and the write share this revision.
    # A concurrent edit must fail the CAS rather than reuse stale classification.
    current = await get_routine(session, routine_id, tenant_id=tenant_id)
    if current is None:
        return None
    if expected_updated_at is not None and current.updated_at != expected_updated_at:
        raise StoreError("Routine changed while being edited; reload it and try again.")
    if private is not None:
        if private_asking is None:
            raise StoreError("A private change needs an authenticated requester.")
        require_private_requester(private_asking, owner=current.created_by_user_id)
    operator_asked = private_asking is not None and private_asking.kind == "operator"
    if operator_asked and (
        private is None
        or clear_destination
        or edited_by != "unknown"
        or any(
            value is not None
            for value in (
                cron_expr,
                timezone_,
                trigger_message,
                enabled,
                catch_up_policy,
                agent_id,
                agent_name,
                name,
                next_fire_at,
                destination_kind,
                destination_id,
                channel_id,
            )
        )
    ):
        raise StoreError("An operator can change only private delivery in this call.")
    values: dict[str, str | bool | datetime | None] = {}
    if clear_destination:
        if destination_kind is not None or destination_id is not None:
            raise StoreError("clear_destination cannot be combined with a new destination")
        values.update(destination_kind=None, destination_id=None)
    elif destination_kind is not None or destination_id is not None:
        destination_id = await _resolve_destination(
            session, tenant_id, destination_kind, destination_id, current.created_by_user_id
        )
        if destination_kind == "dm" and not current.source_provenance_known:
            raise StoreError("Recreate the routine from the channel or thread to get DM delivery.")
        values.update(
            destination_kind=destination_kind,
            destination_id=destination_id,
            channel_id=current.channel_id if destination_kind == "dm" else channel_id,
        )
    if catch_up_policy is not None:
        if catch_up_policy not in ("skip", "run-once"):
            raise StoreError("catch_up_policy must be skip or run-once")
        values["catch_up_policy"] = catch_up_policy
    if cron_expr is not None:
        values["cron_expr"] = cron_expr
    if timezone_ is not None:
        values["timezone"] = timezone_
    if trigger_message is not None:
        values["trigger_message"] = trigger_message
    if enabled is not None:
        values["enabled"] = enabled
    if agent_id is not None:
        values["agent_id"] = agent_id
    if agent_name is not None:
        values["agent_name"] = agent_name
    if name is not None:
        # An empty name clears it.
        values["name"] = name.strip() or None
    if next_fire_at is not None:
        values["next_fire_at"] = next_fire_at
    if private is not None and private != current.private:
        values["private"] = private
    if not values:
        return current

    changed = await _save_routine_edit(session, current, values, edited_by=edited_by)
    if (
        current.private != changed.private
        and private_asking is not None
        and private_asking.kind == "operator"
    ):
        tenant = await session.get(Tenant, tenant_id)
        if tenant is None:
            raise StoreError("Routine tenant no longer exists.")
        await append_event(
            session,
            tenant_id=tenant_id,
            account_id=None,
            agent_id=None,
            platform=tenant.platform,
            platform_user_id=f"operator:{private_asking.identity.strip()}",
            admin_subject_kind="user" if current.created_by_user_id is not None else None,
            admin_subject_id=current.created_by_user_id,
            tool_name="routines",
            operation="operator_private",
            outcome="allowed",
            reason="on" if changed.private else "off",
            turn_ref=f"routine:{routine_id}",
        )
    return changed


#: What an admin approved when opting a routine in to sandbox tools: who runs
#: it, what it is told, and where it posts. Changing any of them clears the opt-in,
#: except the operator's prompt replacement (`operator_reword_routine`).
_SANDBOX_MATERIAL: Final = (
    "agent_id",
    "agent_name",
    "trigger_message",
    "destination_kind",
    "destination_id",
    "channel_id",
)


async def _save_routine_edit(
    session: AsyncSession,
    current: RoutineRow,
    values: dict[str, str | bool | datetime | None],
    *,
    expected_updated_at: datetime | None = None,
    edited_by: str = "unknown",
    keep_owner: bool = False,
) -> RoutineRow:
    """All configuration writers share CAS, monotone revisions and erasure.

    An edit that changes what an admin approved (`_SANDBOX_MATERIAL`) clears
    the routine's own sandbox opt-in (`clear_pinned_on`) in the same
    transaction, so the owner cannot carry an opt-in over to a new agent,
    prompt or destination.

    `keep_owner` is only for `operator_reword_routine`: the owner, a DM recipient and
    the sandbox opt-in (as pinned, never refreshed) stay; a DM routine's output is still
    erased. It takes a new `trigger_message` and nothing else.
    """
    if keep_owner and set(values) != {"trigger_message"}:
        raise ValueError("keep_owner changes trigger_message and nothing else")
    pause_only = (
        values.get("enabled") is False
        and set(values) <= {"enabled", "next_fire_at"}
        and values.get("next_fire_at") is None
    )
    if "enabled" in values:
        values.update(
            handback_paused_at=None,
            handback_enabled=None,
            handback_next_fire_at=None,
        )
    material_changed = any(
        key in values and values[key] != getattr(current, key) for key in _SANDBOX_MATERIAL
    )
    if material_changed and (not edited_by.strip() or edited_by == "unknown"):
        raise StoreError("Changing a routine's behavior requires its editor's platform user id.")
    authority_transferred = (
        material_changed and not keep_owner and edited_by != current.created_by_user_id
    )
    if authority_transferred:
        values["created_by_user_id"] = edited_by
        if values.get("destination_kind", current.destination_kind) == "dm":
            # Private delivery follows the new author, never the prior author's
            # credential, inbox or personal memory.
            values["destination_id"] = await _resolve_destination(
                session, current.tenant_id, "dm", None, edited_by
            )
    recipient_changed = current.destination_kind == "dm" and (
        values.get("destination_kind", current.destination_kind) != "dm"
        or values.get("destination_id", current.destination_id) != current.destination_id
    )
    if current.private and (authority_transferred or recipient_changed):
        # Older writers can edit a private row saved by a newer server. Reclassify in the
        # same transaction, before that writer can give a new owner or recipient a run.
        values["private"] = False
    if expected_updated_at is not None and current.updated_at != expected_updated_at:
        raise StoreError("Routine changed while being edited; reload it and try again.")
    proposed = current.model_copy(update=values)
    if (
        proposed.private
        and proposed.destination_kind == "dm"
        and not pause_only
        and not proposed.source_provenance_known
    ):
        raise StoreError("Recreate the routine from the channel or thread to get DM delivery.")
    if proposed.destination_kind == "dm" and not pause_only:
        await validate_dm_source(
            session, current.tenant_id, current.source_channel_id, current.source_thread_id
        )
    if proposed.private and not pause_only:
        await _private_can_run(session, proposed)
    if (
        authority_transferred
        or current.destination_kind == "dm"
        or (
            "agent_id" in values
            or "agent_name" in values
            or "destination_kind" in values
            or "destination_id" in values
        )
    ):
        # Any private edit or producer/destination change invalidates content.
        # This also erases retained previews from legacy owner-only routines.
        # Agent reassignment and destination ABA cannot reclassify old content.
        cleared_public = (
            current.destination_kind != "dm"
            and "destination_kind" in values
            and values["destination_kind"] is None
        )
        values.update(
            last_result_tail=None,
            last_error=None,
            delivery_payload=None,
            delivery_hold=None,
            delivery_status=None if cleared_public else "skipped",
            delivery_note=(
                None
                if cleared_public
                else "private_revision_changed"
                if current.destination_kind == "dm"
                else "destination_changed"
                if "destination_kind" in values
                else "authority_changed"
                if authority_transferred
                else "agent_changed"
            ),
            delivery_lease_owner=None,
            delivery_lease_expires_at=None,
        )

    stmt = (
        update(Routine)
        .where(
            Routine.id == current.id,
            Routine.tenant_id == current.tenant_id,
            Routine.updated_at == current.updated_at,
        )
        .values(
            **values,
            updated_at=func.greatest(
                func.clock_timestamp(), Routine.updated_at + timedelta(microseconds=1)
            ),
        )
        .returning(Routine)
        .execution_options(synchronize_session=False)
    )
    result = await session.execute(stmt)
    orm = result.scalar_one_or_none()
    if orm is None:
        raise StoreError("Routine changed while being edited; reload it and try again.")
    if authority_transferred:
        tenant = await session.get(Tenant, current.tenant_id)
        if tenant is None:
            raise StoreError("Routine tenant no longer exists.")
        await append_event(
            session,
            tenant_id=current.tenant_id,
            account_id=None,
            agent_id=None,
            platform=tenant.platform,
            platform_user_id=edited_by,
            admin_subject_kind="user" if current.created_by_user_id is not None else None,
            admin_subject_id=current.created_by_user_id,
            tool_name="routines",
            operation="transfer_authority",
            outcome="allowed",
            reason="material_edit",
            turn_ref=f"routine:{current.id}",
        )
    if material_changed and not keep_owner:
        # Imported here: the feature service reads these stores.
        from daimon.core.features.service import clear_pinned_on

        if await clear_pinned_on(
            session,
            None,
            tenant_id=current.tenant_id,
            key=SANDBOX_KEY,
            target=FeatureTarget("routine", routine_id=current.id),
        ):
            log.info(
                "routine.sandbox_tools_cleared_by_edit",
                tenant_id=str(current.tenant_id),
                routine_id=str(current.id),
                edited_by=edited_by,
            )
    await session.flush()
    return RoutineRow.model_validate(orm).model_copy(
        update={"became_shared_because_owner_changed": authority_transferred and current.private}
    )


def prompt_sha256(text: str) -> str:
    """The SHA-256 hex digest of a routine's prompt as UTF-8, which an operator reword binds."""
    return hashlib.sha256(text.encode()).hexdigest()


def reword_blocked_by(row: RoutineRow) -> str | None:
    """Why an operator reword must wait, in the operator's words, or None.

    A result post is waiting or being posted, or a fire is claimed with no recorded finish.
    An edit now would drop that run's result, and for a DM routine erase its waiting post.
    A claim whose run crashed reads the same as one still running, so the wording says both
    and names what clears it; elapsed time alone never does.
    """
    if row.delivery_status in ("pending", "claimed"):
        return (
            "a result post is waiting or being posted; try again once it has been posted or skipped"
        )
    if row.last_fired_at is not None and row.last_finished_claim_at != row.last_fired_at:
        return (
            f"the run claimed at {row.last_fired_at.isoformat()} has no recorded finish: it is "
            "still running, or it stopped without finishing. The routine's next finished run "
            "clears this, and that run uses the current prompt. A paused routine runs "
            "again only after it is resumed"
        )
    return None


async def _locked_routine(
    session: AsyncSession, routine_id: _uuid.UUID, *, tenant_id: _uuid.UUID
) -> RoutineRow | None:
    """The row under `FOR UPDATE`, read fresh. No ORM instance outlives this call, so a
    later `UPDATE ... RETURNING` in the session maps the written row, not a stale one."""
    orm = await session.scalar(
        select(Routine)
        .where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return None if orm is None else RoutineRow.model_validate(orm)


#: `{routine_id}`: what an operator reword says when the routine has no row.
NO_ROUTINE_TO_REWORD: Final = (
    "{routine_id}: no routine with this id in the selected team. A routine moved to a "
    "workflow has none; change its prompt with `daimon workflows`. Nothing was changed."
)


async def operator_reword_routine(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tenant_id: _uuid.UUID,
    trigger_message: str,
    expected_sha256: str,
    expected_updated_at: datetime,
    operator: str,
    reason: str,
) -> RoutineRow:
    """Replace the prompt for the operator; the owner, destination and sandbox opt-in stay.

    Binds the revision the operator previewed (`expected_updated_at`, so also its owner,
    agent and destination) and the text they read (`expected_sha256`), under the row lock,
    and refuses while a run or delivery is unfinished (`reword_blocked_by`). A DM routine's
    stored output is erased as on any edit of it. One `security_audit` row in the same
    transaction keeps the reason and both hashes, never the text. Caller owns the
    transaction; only the CLI's `daimon routines reword` calls it
    (`test_routine_authority.py`).
    """
    reason = reason.strip()
    if not reason:
        raise StoreError("Give a reason; the audit log keeps it. Nothing was changed.")
    if not operator.strip():
        raise StoreError("Set cli.local_user, the operator's name. Nothing was changed.")
    if not trigger_message.strip():
        raise StoreError("The new prompt is empty. Nothing was changed.")
    current = await _locked_routine(session, routine_id, tenant_id=tenant_id)
    if current is None:
        raise StoreError(NO_ROUTINE_TO_REWORD.format(routine_id=routine_id))
    if current.updated_at != expected_updated_at:
        raise StoreError(
            f"{routine_id}: the routine changed after the preview (updated_at "
            f"{current.updated_at.isoformat()}); preview it again. Nothing was changed."
        )
    if why := reword_blocked_by(current):
        raise StoreError(f"{routine_id}: {why}. Nothing was changed.")
    before = prompt_sha256(current.trigger_message)
    if before != expected_sha256.strip().lower():
        raise StoreError(
            f"{routine_id}: the current prompt's SHA-256 is {before}, not the expected one; "
            "preview it again. Nothing was changed."
        )
    if trigger_message == current.trigger_message:
        raise StoreError(f"{routine_id}: the new prompt is the current one. Nothing was changed.")
    operator_id = f"operator:{operator.strip()}"
    row = await _save_routine_edit(
        session,
        current,
        {"trigger_message": trigger_message},
        expected_updated_at=expected_updated_at,
        edited_by=operator_id,
        keep_owner=True,
    )
    tenant = await session.get(Tenant, tenant_id)
    if tenant is None:
        raise StoreError("Routine tenant no longer exists.")
    await append_event(
        session,
        tenant_id=tenant_id,
        account_id=None,
        agent_id=None,
        platform=tenant.platform,
        platform_user_id=operator_id,
        admin_subject_kind="user" if current.created_by_user_id is not None else None,
        admin_subject_id=current.created_by_user_id,
        tool_name="routines",
        operation="operator_reword",
        outcome="allowed",
        reason=f"{reason} [before={before[:12]} after={prompt_sha256(trigger_message)[:12]}]",
        turn_ref=f"routine:{routine_id}",
    )
    return row


async def update_routine_agent_id(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    new_agent_id: str,
    *,
    expected_updated_at: datetime | None = None,
) -> bool:
    """Update only ``routines.agent_id``. Used by the scheduler resolver path
    when the resolver heals a stale id. Does NOT touch
    ``next_fire_at``, ``cron_expr``, ``agent_name``, etc.

    Returns True if a row was updated, False otherwise.
    """
    statement = update(Routine).where(Routine.id == routine_id)
    if expected_updated_at is not None:
        statement = statement.where(Routine.updated_at == expected_updated_at)
    result = await session.execute(statement.values(agent_id=new_agent_id))
    return cast(CursorResult[Any], result).rowcount > 0


async def delete_routine(
    session: AsyncSession, routine_id: _uuid.UUID, *, tenant_id: _uuid.UUID
) -> bool:
    result = await session.execute(
        delete(Routine).where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
    )
    rowcount = cast(CursorResult[Any], result).rowcount
    if rowcount:
        await connection_run_asks.delete_for_task(session, kind="routine", place_id=str(routine_id))
    await session.flush()
    return rowcount > 0


async def delete_for_principal(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    external_id: str,
) -> int:
    """Delete all routines created by `(tenant_id, external_id)`. Idempotent.

    Returns rowcount; never raises on 0. Used by the GDPR purge orchestrator.
    `created_by_user_id` is a Text column holding the platform `external_id`.
    """
    result = await session.execute(
        delete(Routine)
        .where(Routine.tenant_id == tenant_id, Routine.created_by_user_id == external_id)
        .returning(Routine.id)
    )
    gone = result.scalars().all()
    for routine_id in gone:
        await connection_run_asks.delete_for_task(session, kind="routine", place_id=str(routine_id))
    await session.flush()
    return len(gone)


async def count_routines_for_principal(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    external_id: str,
) -> int:
    """Count routines that `delete_for_principal` would delete. Read-only."""
    stmt = (
        select(func.count())
        .select_from(Routine)
        .where(
            Routine.tenant_id == tenant_id,
            Routine.created_by_user_id == external_id,
        )
    )
    return int((await session.execute(stmt)).scalar_one())


async def get_first_routine_for_principal(
    session: AsyncSession,
    *,
    tenant_id: _uuid.UUID,
    external_id: str,
) -> RoutineRow | None:
    """Return the first routine row for `(tenant_id, external_id)`, or None.

    Used for human-display "example" labels in /privacy cascade previews.
    Ordered by `created_at` so the example is stable.
    """
    stmt = (
        select(Routine)
        .where(
            Routine.tenant_id == tenant_id,
            Routine.created_by_user_id == external_id,
        )
        .order_by(Routine.created_at)
        .limit(1)
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    return None if orm is None else RoutineRow.model_validate(orm)


async def pause_routine(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tenant_id: _uuid.UUID,
    expected_updated_at: datetime | None = None,
) -> RoutineRow | None:
    """Pause the captured revision, erase private output and clear its next slot.

    Missing/cross-tenant rows return None. A stale authorized revision or a
    concurrent configuration edit raises StoreError rather than overwriting it.
    """
    row = await get_routine(session, routine_id, tenant_id=tenant_id)
    if row is None:
        return None
    return await _save_routine_edit(
        session,
        row,
        {"enabled": False, "next_fire_at": None},
        expected_updated_at=expected_updated_at,
    )


async def pause_for_lapsed_role(session: AsyncSession, row: RoutineRow, *, error: str) -> bool:
    """Pause the routine a fire was claimed as, recording `error`; caller owns the transaction.

    Fenced on the claimed revision, so only one fire pauses it. It stays paused
    until someone resumes it. Returns whether this call paused it. The fire is
    finished either way, as `record_result` records it, fenced on its claim time.
    """
    result = cast(
        "CursorResult[Any]",
        await session.execute(
            update(Routine)
            .where(
                Routine.id == row.id,
                Routine.enabled.is_(True),
                _writable_claim(row),
                _captured_routine(row),
            )
            .values(
                enabled=False,
                next_fire_at=None,
                last_error=error,
                handback_paused_at=None,
                handback_enabled=None,
                handback_next_fire_at=None,
            )
        ),
    )
    await complete_claim(session, row)
    await session.flush()
    return result.rowcount == 1


async def resume_routine(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tenant_id: _uuid.UUID,
    now: datetime,
    expected_updated_at: datetime | None = None,
) -> RoutineRow | None:
    """Resume only the revision whose cron/timezone supplied the next slot.

    Missing/cross-tenant rows return None. A concurrent edit raises StoreError;
    callers must reload/revalidate instead of saving an obsolete computed slot.
    """
    row = await get_routine(session, routine_id, tenant_id=tenant_id)
    if row is None:
        return None
    if row.enabled:
        raise RoutineAlreadyRunning("This routine is already on.")
    nxt = next_slot_at_or_after(row.cron_expr, row.timezone, now)
    return await _save_routine_edit(
        session,
        row,
        {
            "enabled": True,
            "next_fire_at": nxt,
            # A role pause's error would otherwise block failure notices until a success.
            **({"last_error": None} if row.last_error == OWNER_LACKS_ROLE_ERROR else {}),
        },
        expected_updated_at=expected_updated_at,
    )


async def mark_due(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tenant_id: _uuid.UUID,
    now: datetime,
) -> RoutineRow | None:
    """Make an enabled routine due at ``now``, so the next scheduler tick fires it.

    The tick claims it like any slot and stamps the next cron slot, so the schedule
    carries on. ``updated_at`` stays, so a run in flight is not treated as edited and
    still skips this mark. Returns ``None`` for a missing, other-tenant or paused routine.
    """
    stmt = (
        update(Routine)
        .where(Routine.id == routine_id, Routine.tenant_id == tenant_id, Routine.enabled.is_(True))
        .values(next_fire_at=now)
        .returning(Routine)
        .execution_options(synchronize_session=False)
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    if orm is None:
        return None
    await session.flush()
    return RoutineRow.model_validate(orm)


#: The error a run an update cut short records (`daimon.core.fire.run.fire`). It neither
#: starts nor ends a failing streak: its room is not told, so the next failure is still
#: told as the first, and inside a streak it keeps the streak's own error.
INTERRUPTED_ERROR: Final = "scheduler_shutdown"


@dataclass(frozen=True)
class _InFlightSkip:
    skipped_from: datetime
    finished_at: datetime
    next_fire_at: datetime

    def values(self) -> dict[str, datetime | str]:
        return {
            "next_fire_at": self.next_fire_at,
            "last_skipped_from": self.skipped_from,
            "last_skipped_until": self.finished_at,
            "last_skip_reason": "in_flight",
        }

    def log(self, routine_id: _uuid.UUID) -> None:
        log.info(
            "scheduler.slots_skipped",
            routine_id=str(routine_id),
            skipped_from=self.skipped_from,
            skipped_until=self.finished_at,
            reason="in_flight",
        )


async def record_result(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    tail: str | None,
    error: str | None,
    delivery: Literal["pending", "skipped"] | None = None,
    delivery_note: str | None = None,
    delivery_payload: str | None = None,
    delivery_hold: dict[str, Any] | None = None,
    expected_destination: tuple[str | None, str | None] | None = None,
    expected_private: RoutineRow | None = None,
    expected_row: RoutineRow | None = None,
    producing_agent_id: str | None = None,
    problem: str | None = None,
    finished_at: datetime | None = None,
) -> bool:
    """Set `last_result_tail` and `last_error` in a single UPDATE.

    `error=None` clears `last_error` (sets NULL); `error="..."` sets it, except that
    `INTERRUPTED_ERROR` keeps an earlier failure's error.
    `tail` accepts the complete final reply. The preview keeps its last 1000
    characters, with an explicit truncation marker when shortened.

    A finished run (`error=None`) that reported no problem clears `last_problem`. One that
    reported `problem`, what kept it from its task, sets it, with the run's claim in
    `last_problem_claim_at`, only when that UPDATE was accepted and it is NULL, in a second
    statement under the same row lock, and then returns True: the first problem of a streak,
    the one its owner hears of. Any other write returns False. A failure leaves it
    (`daimon.core.scheduler.tell_owner`).

    `delivery_payload` may override the reply with a versioned file-reference
    envelope; the preview always remains plain text.

    `delivery_hold` is the hold of the fire that produced a `pending` result
    (`daimon.core.routine_hold.delivery_hold_value`), written in the same UPDATE as
    `delivery_payload`. Omitted, a queued or skipped result stores NULL: the legacy
    value, which keeps today's delivery logic, and never an earlier fire's hold.

    `delivery` is only passed for a routine with a destination:
    `pending` queues this fire's complete reply for the adapter to post (copied into
    `delivery_payload`), `skipped` records why it will not be
    (`delivery_note`). Either replaces whatever an earlier fire left in the
    outbox, so only the newest result is ever posted. Omitted, the outbox
    columns are untouched — a routine without a destination, a failed fire,
    and an older scheduler all write exactly what they wrote before, and a
    result still pending from an earlier successful fire stays pending.

    A dispatched success with a finish time advances elapsed slots in its guarded
    completion write using the schedule returned from the locked content row.
    """
    preview = tail
    if tail is not None and len(tail) > LAST_RESULT_TAIL_MAX:
        marker = "… (truncated)\n"
        preview = tail[-(LAST_RESULT_TAIL_MAX - len(marker)) :]
        # Start at a whole word when the retained suffix begins inside one.
        cut = len(tail) - len(preview)
        if not tail[cut - 1].isspace() and not preview[0].isspace():
            first_space = next((i for i, char in enumerate(preview) if char.isspace()), None)
            if first_space is not None:
                preview = preview[first_space + 1 :]
        preview = marker + preview
    values: dict[str, object] = {
        "last_result_tail": preview,
        "last_error": func.coalesce(Routine.last_error, error)
        if error == INTERRUPTED_ERROR
        else error,
    }
    if error is None and problem is None:
        values["last_problem"] = None
    if delivery is not None:
        queued_payload = delivery_payload if delivery_payload is not None else plain_payload(tail)
        values.update(
            delivery_status=delivery,
            delivery_note=(
                OUTBOX_FILES
                if delivery == "pending"
                and queued_payload is not None
                and queued_payload.startswith(PREFIX)
                else delivery_note
            ),
            delivery_payload=queued_payload if delivery == "pending" else None,
            delivery_hold=delivery_hold if delivery == "pending" else None,
            delivery_lease_owner=None,
            delivery_lease_expires_at=None,
            delivered_at=None,
        )
    statement = update(Routine).where(Routine.id == routine_id)
    if expected_destination is not None:
        kind, recipient = expected_destination
        statement = statement.where(
            Routine.destination_kind.is_not_distinct_from(kind),
            Routine.destination_id.is_not_distinct_from(recipient),
        )
    if expected_row is not None:
        statement = statement.where(_captured_routine(expected_row))
    if expected_private is not None:
        statement = statement.where(
            Routine.tenant_id == expected_private.tenant_id,
            Routine.created_by_user_id == expected_private.created_by_user_id,
            Routine.agent_id == expected_private.agent_id,
            Routine.agent_name == expected_private.agent_name,
            Routine.updated_at == expected_private.updated_at,
            Routine.private == expected_private.private if expected_private.private else true(),
            Routine.destination_kind == "dm",
            Routine.destination_id == expected_private.destination_id,
        )
        if producing_agent_id is not None:
            # Persist the actual producer, including resolver self-healing, in
            # the same fenced write as its content. Delivery verifies THIS ID.
            values["agent_id"] = producing_agent_id
    fired_row = expected_row or expected_private
    if fired_row is not None:
        statement = statement.where(Routine.id == fired_row.id, _writable_claim(fired_row))
    statement = statement.values(**values)
    slot = expected_row.last_fired_slot if expected_row is not None else None
    skip = None
    completion_time = None
    if error is None and slot is not None and finished_at is not None:
        # `synchronize_session=False`: as in `retention._delete_batch`.
        stored = (
            await session.execute(
                statement.returning(Routine.next_fire_at, Routine.cron_expr, Routine.timezone),
                execution_options={"synchronize_session": False},
            )
        ).one_or_none()
        accepted = stored is not None
        if stored is not None:
            completion_time = finished_at
            due, cron_expr, timezone = stored
            if due is not None and slot < due <= finished_at:
                try:
                    next_fire_at = next_slot_at_or_after(cron_expr, timezone, finished_at)
                except Exception as exc:
                    log.warning(
                        "scheduler.completion_schedule_failed",
                        routine_id=str(routine_id),
                        error_class=type(exc).__name__,
                    )
                else:
                    skip = _InFlightSkip(due, finished_at, next_fire_at)
    else:
        content = await session.execute(statement)
        accepted = cast(CursorResult[Any], content).rowcount == 1
    first_problem = False
    if error is None and problem is not None and accepted:
        streak = await session.execute(
            update(Routine)
            .where(Routine.id == routine_id, Routine.last_problem.is_(None))
            .values(
                last_problem=problem,
                last_problem_claim_at=Routine.last_fired_at
                if fired_row is None
                else fired_row.last_fired_at,
            )
            .execution_options(synchronize_session=False)
        )
        first_problem = cast(CursorResult[Any], streak).rowcount == 1
    if fired_row is None:
        await session.execute(
            update(Routine)
            .where(Routine.id == routine_id)
            .values(
                last_finished_at=datetime.now(UTC), last_finished_claim_at=Routine.last_fired_at
            )
        )
    elif fired_row.id == routine_id:
        await complete_claim(session, fired_row, finished_at=completion_time, skip=skip)
    await session.flush()
    return first_problem


async def queue_failure_notice(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    notice: str,
    expected_row: RoutineRow | None = None,
) -> bool:
    """Queue `notice` for the destination if this failure starts a failing streak.

    Call it before `record_result` writes the failure, in the same transaction:
    the notice is queued only while `last_error` is still null, or holds only an
    update's cut (`INTERRUPTED_ERROR`), so a routine that keeps failing posts once
    and stays quiet until a run succeeds. It is
    also never queued for a routine without a destination, and never replaces
    a post already waiting or in flight, so an undelivered result still wins.
    Returns whether a notice was queued.
    """
    result = cast(
        "CursorResult[Any]",
        await session.execute(
            update(Routine)
            .where(
                Routine.id == routine_id,
                and_(_writable_claim(expected_row), _captured_routine(expected_row))
                if expected_row is not None
                else true(),
                Routine.destination_kind.is_not(None),
                or_(Routine.last_error.is_(None), Routine.last_error == INTERRUPTED_ERROR),
                or_(
                    Routine.delivery_status.is_(None),
                    Routine.delivery_status.not_in(("pending", "claimed")),
                ),
            )
            .values(
                delivery_status="pending",
                delivery_note=FAILURE_NOTICE,
                delivery_payload=notice,
                delivery_hold=None,
                delivery_lease_owner=None,
                delivery_lease_expires_at=None,
                delivered_at=None,
            )
        ),
    )
    await session.flush()
    return result.rowcount == 1


async def routine_platform(session: AsyncSession, routine_id: _uuid.UUID) -> str | None:
    """The platform of the routine's tenant, or None for an unknown routine."""
    return await session.scalar(
        select(Tenant.platform)
        .join(Routine, Routine.tenant_id == Tenant.id)
        .where(Routine.id == routine_id)
    )


async def validate_dm_source(
    session: AsyncSession,
    tenant_id: _uuid.UUID,
    channel_id: str | None,
    thread_id: str | None = None,
) -> None:
    """Shared save/dry-run source sealing check, including the original thread."""
    if thread_id is not None and channel_id is None:
        raise StoreError("a source thread requires its parent channel")
    policy = await load_access_policy(session, tenant_id=tenant_id)
    if channel_id is not None and limiting_ids_at(
        policy, channel_id=channel_id, thread_id=thread_id
    ):
        raise StoreError("a routine from a restricted source cannot deliver by DM")


async def _resolve_destination(
    session: AsyncSession,
    tenant_id: _uuid.UUID,
    kind: str | None,
    destination_id: str | None,
    owner: str | None,
) -> str | None:
    if kind == "dm":
        if owner is None or not owner.isdecimal():
            raise StoreError("a DM routine requires a Discord owner")
        if destination_id is not None and destination_id != owner:
            raise StoreError("a DM routine can deliver only to its owner")
        tenant = await session.get(Tenant, tenant_id)
        if tenant is None or tenant.platform != "discord":
            raise StoreError("DM routines are supported only on Discord")
        destination_id = owner
    _check_destination(kind, destination_id)
    return destination_id


def _check_destination(kind: str | None, destination_id: str | None) -> None:
    if (kind is None) != (destination_id is None):
        raise StoreError("destination_kind and destination_id are set together")
    if kind is not None and kind not in ("channel", "thread", "dm"):
        raise StoreError("destination_kind must be channel, thread or dm")
    if destination_id is not None and not destination_id.strip():
        raise StoreError("destination_id must not be empty")


async def claim_routine_deliveries(
    session: AsyncSession,
    *,
    platform: str,
    owner: str,
    now: datetime,
    lease: timedelta,
    limit: int = 20,
) -> list[RoutineRow]:
    """Claim pending result posts for `platform`'s tenants, oldest first.

    At most once: a claim whose lease ran out is never handed out again — the
    owner may have posted before it died — it is settled `skipped` with note
    `interrupted` first. Pending rows are then claimed with `FOR UPDATE SKIP
    LOCKED`, so two adapter processes never take the same row.
    """
    # Archived tenants are left alone: their rows stay pending and post if
    # the workspace comes back.
    tenant_ids = live_tenant_ids(platform)
    await session.execute(
        update(Routine)
        .where(
            Routine.delivery_status == "claimed",
            Routine.delivery_lease_expires_at < now,
            Routine.tenant_id.in_(tenant_ids),
        )
        .values(
            delivery_status="skipped",
            delivery_note="interrupted",
            delivery_lease_owner=None,
            delivery_lease_expires_at=None,
        )
    )
    due = (
        select(Routine.id)
        .where(Routine.delivery_status == "pending", Routine.tenant_id.in_(tenant_ids))
        .order_by(Routine.last_fired_at.asc().nulls_first())
    )
    result = await session.execute(
        update(Routine)
        .where(Routine.id.in_(locked_batch_ids(due, limit)))
        .values(
            delivery_status="claimed",
            delivery_lease_owner=owner,
            delivery_lease_expires_at=now + lease,
        )
        .returning(Routine)
        .execution_options(synchronize_session=False)
    )
    rows = [RoutineRow.model_validate(orm) for orm in result.scalars().all()]
    await session.flush()
    return rows


#: What a held owner notice is about. A failure (a cut run among them) and a problem the run
#: reported keep separate streaks (`daimon.core.scheduler.starts_streak`) but share one slot.
HeldNoticeKind = Literal["failure", "problem"]


async def queue_owner_notice(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    notice: dict[str, Any],
    *,
    owner: str,
    kind: HeldNoticeKind = "failure",
    claim: datetime | None = None,
) -> bool:
    """Hold a notice for `owner`, stamped with `owner` and the routine's revision now, so it
    is dropped once either changes (`held_notice_applies`), and with `claim`, the claim of
    the run it tells of. Returns whether it was held.

    The slot holds one notice: the latest of its kind replaces one not sent yet. A failure
    also replaces a problem; a problem never replaces a failure. A problem left out goes
    unsent (`release_unsent_problem`). A notice held by older code, with no kind, is a
    failure, as it was.
    """
    found = (
        await session.execute(
            select(Routine.updated_at, Routine.owner_notice)
            .where(Routine.id == routine_id)
            .with_for_update()
        )
    ).one_or_none()
    if found is None:
        return False
    revision, waiting = found
    held = {
        **notice,
        "owner": owner,
        "revision": revision.isoformat(),
        "kind": kind,
        "claim": None if claim is None else claim.isoformat(),
    }
    if kind == "problem" and waiting is not None and waiting.get("kind", "failure") == "failure":
        await release_unsent_problem(session, routine_id, held)
        return False
    await session.execute(
        update(Routine)
        .where(Routine.id == routine_id)
        .values(owner_notice=held)
        .execution_options(synchronize_session=False)
    )
    if waiting is not None:
        await release_unsent_problem(session, routine_id, waiting)
    return True


async def release_unsent_problem(
    session: AsyncSession, routine_id: _uuid.UUID, held: Mapping[str, Any]
) -> None:
    """End the streak of a held problem notice that goes unsent: replaced, left out for a
    failure, or dropped because its routine changed. Its owner never heard of it, so the
    routine's next problem is told. Only the streak of the run it recorded (`claim`) ends:
    one a newer run has started since keeps its `last_problem`. A failure ends nothing."""
    if held.get("kind") != "problem":
        return
    claim = held.get("claim")
    await session.execute(
        update(Routine)
        .where(
            Routine.id == routine_id,
            Routine.last_problem.is_not(None),
            Routine.last_problem_claim_at.is_not_distinct_from(
                None if claim is None else datetime.fromisoformat(claim)
            ),
        )
        .values(last_problem=None)
        .execution_options(synchronize_session=False)
    )


def held_notice_applies(row: RoutineRow, held: Mapping[str, Any]) -> bool:
    """Whether a held notice still applies: its routine has the owner it was made for and has
    not been edited, paused, resumed or moved since. One held before this stamp goes."""
    if "revision" not in held:
        return True
    return (
        held.get("owner") == row.created_by_user_id
        and held["revision"] == row.updated_at.isoformat()
    )


async def take_owner_notices(
    session: AsyncSession, *, platform: str, limit: int = 20
) -> list[tuple[RoutineRow, dict[str, Any]]]:
    """Take the held owner notices of `platform`'s live tenants, clearing each: at most once."""
    tenant_ids = live_tenant_ids(platform)
    held = (
        await session.scalars(
            select(Routine)
            .where(Routine.owner_notice.is_not(None), Routine.tenant_id.in_(tenant_ids))
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
    ).all()
    taken = [(RoutineRow.model_validate(orm), orm.owner_notice or {}) for orm in held]
    if held:
        await session.execute(
            update(Routine)
            .where(Routine.id.in_([orm.id for orm in held]))
            .values(owner_notice=None)
            .execution_options(synchronize_session=False)
        )
    return taken


async def settle_routine_delivery(
    session: AsyncSession,
    routine_id: _uuid.UUID,
    *,
    owner: str,
    status: Literal["delivered", "skipped"],
    now: datetime,
    note: str | None = None,
) -> bool:
    """Finish a claim `owner` still holds. False = the claim was lost."""
    result = cast(
        "CursorResult[Any]",
        await session.execute(
            update(Routine)
            .where(
                Routine.id == routine_id,
                Routine.delivery_status == "claimed",
                Routine.delivery_lease_owner == owner,
            )
            .values(
                delivery_status=status,
                delivery_note=note,
                delivered_at=now if status == "delivered" else None,
                delivery_lease_owner=None,
                delivery_lease_expires_at=None,
            )
        ),
    )
    await session.flush()
    return result.rowcount == 1


async def set_last_fired_at(
    session: AsyncSession, routine_id: _uuid.UUID, *, last_fired_at: datetime
) -> None:
    """Directly set `last_fired_at` on one routine.

    Test/seed support for building a routine that has already fired at a known
    timestamp — the scheduler's normal path sets this atomically as part of
    `claim_due_fireable`'s batch claim, which isn't suitable for seeding a
    single row at an arbitrary instant.
    """
    await session.execute(
        update(Routine).where(Routine.id == routine_id).values(last_fired_at=last_fired_at)
    )
    await session.flush()


async def claim_due_fireable(
    session: AsyncSession,
    *,
    now: datetime,
    max_age: timedelta = timedelta(minutes=15),
    limit: int = 20,
    exclude_ids: frozenset[_uuid.UUID] = frozenset(),
) -> list[RoutineRow]:
    """Step 1: atomically claim due rows. Step 2: recompute next_fire_at.

    Returned rows reflect the row state BEFORE step-2 recompute (matches
    predecessor): callers see `next_fire_at=None`, `last_fired_at=now`,
    the original scheduled slot in `last_fired_slot`, and no completion on
    each claimed row. The table itself has the freshly-computed next slot.
    Run-once coalescing retains the overdue slot selected, not the wall time.
    """
    window_start = now - max_age

    due = (
        select(Routine.id)
        .where(
            Routine.enabled.is_(True),
            Routine.tenant_id.in_(background_tenant_ids()),
            Routine.next_fire_at.is_not(None),
            or_(Routine.catch_up_policy == "run-once", Routine.next_fire_at >= window_start),
            Routine.id.not_in(exclude_ids),
            Routine.next_fire_at <= now,
        )
        .order_by(Routine.next_fire_at)
    )

    claim_stmt = (
        update(Routine)
        .where(Routine.id.in_(locked_batch_ids(due, limit)))
        .values(
            next_fire_at=None,
            last_fired_at=now,
            last_fired_slot=Routine.next_fire_at,
            last_finished_at=None,
            last_finished_claim_at=None,
        )
        .returning(Routine)
        .execution_options(synchronize_session=False)
    )
    claimed_orm = (await session.execute(claim_stmt)).scalars().all()
    claimed_rows = [RoutineRow.model_validate(r) for r in claimed_orm]

    # Step 2: per-row recompute. One bad routine must not block the others —
    # this is the documented predecessor pattern (named boundary catch).
    for row in claimed_rows:
        try:
            nxt = next_slot_at_or_after(row.cron_expr, row.timezone, now)
            await session.execute(
                update(Routine).where(Routine.id == row.id).values(next_fire_at=nxt)
            )
        except Exception:
            log.exception("claim_due_fireable step-2 recompute failed", routine_id=str(row.id))

    await session.flush()
    return claimed_rows


def _slot_moved_on(row: RoutineRow, slot: datetime) -> ColumnElement[bool]:
    """The routine as `claim_due_fireable` claimed it at `slot`, its schedule still moved on
    past that slot: unchanged since (its revision, as `skip_slots_during_fire` checks), not
    claimed again, and its slot not given back."""
    return and_(
        Routine.id == row.id,
        Routine.tenant_id == row.tenant_id,
        Routine.enabled.is_(True),
        Routine.updated_at == row.updated_at,
        Routine.last_fired_at == row.last_fired_at,
        Routine.last_fired_slot == slot,
        or_(Routine.next_fire_at.is_(None), Routine.next_fire_at > slot),
    )


def _unfinished() -> ColumnElement[bool]:
    return and_(
        Routine.last_finished_at.is_(None),
        Routine.last_finished_claim_at.is_(None),
    )


def _open_claim(row: RoutineRow) -> ColumnElement[bool]:
    """The same execution, still unfinished and not returned to the schedule."""
    if row.last_fired_at is None:
        return false()
    slot = row.last_fired_slot
    return and_(
        Routine.id == row.id,
        Routine.tenant_id == row.tenant_id,
        Routine.last_fired_at == row.last_fired_at,
        Routine.last_fired_slot.is_not_distinct_from(slot),
        Routine.next_fire_at.is_distinct_from(slot) if slot is not None else true(),
        _unfinished(),
    )


def _writable_claim(row: RoutineRow) -> ColumnElement[bool]:
    """Content can be written only for a current, enabled execution."""
    if row.last_fired_at is None:
        return Routine.last_fired_at.is_(None)
    return and_(_open_claim(row), Routine.enabled.is_(True))


async def lock_unfinished_claim(session: AsyncSession, row: RoutineRow) -> bool | None:
    """Lock the claim. Return None if lost, otherwise whether its content is current."""
    eligible = and_(Routine.enabled.is_(True), _captured_routine(row))
    return await session.scalar(select(eligible).where(_open_claim(row)).with_for_update())


async def complete_claim(
    session: AsyncSession,
    row: RoutineRow,
    *,
    finished_at: datetime | None = None,
    skip: _InFlightSkip | None = None,
) -> None:
    """Finish only this open claim, optionally advancing its locked schedule."""
    statement = (
        update(Routine)
        .where(_open_claim(row))
        .values(
            last_finished_at=finished_at or datetime.now(UTC),
            last_finished_claim_at=Routine.last_fired_at,
        )
    )
    if skip is not None:
        statement = statement.values(**skip.values())
    completed = await session.execute(statement)
    if skip is not None and cast(CursorResult[Any], completed).rowcount == 1:
        skip.log(row.id)


async def _return_slot(
    session: AsyncSession, row: RoutineRow, *conditions: ColumnElement[bool]
) -> bool:
    if row.last_fired_slot is None:
        return False
    result = await session.execute(
        update(Routine)
        .where(_slot_moved_on(row, row.last_fired_slot), *conditions)
        .values(next_fire_at=row.last_fired_slot)
        .execution_options(synchronize_session=False)
    )
    await session.flush()
    return cast(CursorResult[Any], result).rowcount == 1


async def release_claimed_slot(session: AsyncSession, row: RoutineRow) -> bool:
    """Return an unchanged slot, including a recorded feature-read failure."""
    return await _return_slot(session, row, _captured_routine(row))


async def release_unstarted_slot(session: AsyncSession, row: RoutineRow) -> bool:
    """A shutdown can return only an unfinished claim that still belongs to this fire."""
    return await _return_slot(session, row, _captured_routine(row), _unfinished())


async def _record_cut(session: AsyncSession, row: RoutineRow, finished_at: datetime) -> bool | None:
    """Return None for a lost claim, False for completion alone, True for a recorded cut."""
    slot = row.last_fired_slot
    if slot is None:
        return None
    eligible = and_(_slot_moved_on(row, slot), _captured_routine(row))
    result = await session.execute(
        update(Routine)
        .where(_open_claim(row))
        .values(
            last_result_tail=case((eligible, None), else_=Routine.last_result_tail),
            last_error=case(
                (eligible, func.coalesce(Routine.last_error, INTERRUPTED_ERROR)),
                else_=Routine.last_error,
            ),
            last_finished_at=finished_at,
            last_finished_claim_at=Routine.last_fired_at,
        )
        .returning(eligible)
        .execution_options(synchronize_session=False)
    )
    matched = result.scalar_one_or_none()
    await session.flush()
    return None if matched is None else bool(matched)


async def record_cut_unless_given_back(session: AsyncSession, row: RoutineRow) -> bool:
    """Offer a cut notice only for a matching, unchanged, unreturned execution."""
    return await _record_cut(session, row, datetime.now(UTC)) is True


async def recover_interrupted_completion(
    session: AsyncSession, row: RoutineRow, *, finished_at: datetime
) -> bool | None:
    """Complete an interrupted claim and report whether its content still belongs to it."""
    return await _record_cut(session, row, finished_at)


def _due_during_fire(through: datetime) -> ColumnElement[bool]:
    """A due slot other than the occurrence the current claim gave back.

    A dispatcher snapshot or an older settlement can outlive a committed return.
    Compare the stored slots in the locking query, independently of finish markers.
    A legacy NULL claimed slot supplies no evidence of a return.
    """
    return and_(
        Routine.next_fire_at <= through,
        Routine.next_fire_at.is_distinct_from(Routine.last_fired_slot),
    )


async def advance_stale(
    session: AsyncSession,
    *,
    now: datetime,
    max_age: timedelta = timedelta(minutes=15),
    limit: int = 200,
    in_flight_versions: Mapping[_uuid.UUID, datetime] | None = None,
) -> int:
    """Roll forward skipped-policy stale slots, active-run slots, and NULL orphans.

    Run-once stale slots remain due for claiming. Record skipped ranges without
    overwriting the result of an active run. Returns count touched.
    """
    cutoff = now - max_age
    versions = in_flight_versions or {}
    in_flight_ids = frozenset(versions)
    unchanged_active = or_(
        false(),
        *(
            and_(Routine.id == key, Routine.updated_at == version)
            for key, version in versions.items()
        ),
    )
    stmt = (
        select(Routine)
        .where(
            Routine.enabled.is_(True),
            or_(
                and_(
                    Routine.id.not_in(in_flight_ids),
                    or_(
                        and_(Routine.catch_up_policy == "skip", Routine.next_fire_at < cutoff),
                        Routine.next_fire_at.is_(None),
                    ),
                ),
                and_(unchanged_active, _due_during_fire(now)),
            ),
        )
        .order_by(
            Routine.id.in_(in_flight_ids).desc(),
            Routine.next_fire_at.asc().nullsfirst(),
            Routine.id,
        )
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    rows_orm = (await session.execute(stmt)).scalars().all()
    rows = [RoutineRow.model_validate(r) for r in rows_orm]

    touched = 0
    for row in rows:
        try:
            nxt = next_slot_at_or_after(row.cron_expr, row.timezone, now)
            values: dict[str, datetime | str] = {"next_fire_at": nxt}
            if row.next_fire_at is not None:
                reason = "in_flight" if row.id in in_flight_ids else "stale"
                values.update(
                    last_skipped_from=row.next_fire_at,
                    last_skipped_until=now,
                    last_skip_reason=reason,
                )
                log.info(
                    "scheduler.slots_skipped",
                    routine_id=str(row.id),
                    skipped_from=row.next_fire_at.isoformat(),
                    skipped_until=now.isoformat(),
                    reason=reason,
                )
            await session.execute(update(Routine).where(Routine.id == row.id).values(**values))
            touched += 1
        except Exception:
            log.exception("advance_stale recompute failed", routine_id=str(row.id))

    await session.flush()
    return touched


async def skip_slots_during_fire(
    session: AsyncSession,
    *,
    routine_id: _uuid.UUID,
    finished_at: datetime,
    expected_updated_at: datetime,
    expected_claim: RoutineRow | None = None,
) -> None:
    """Skip elapsed slots, checking claim ownership when a recovery claim is supplied."""
    statement = select(Routine).where(
        Routine.id == routine_id,
        Routine.enabled.is_(True),
        Routine.updated_at == expected_updated_at,
        _due_during_fire(finished_at),
    )
    if expected_claim is not None:
        slot = expected_claim.last_fired_slot
        if slot is None:
            return
        statement = statement.where(
            _slot_moved_on(expected_claim, slot),
            _captured_routine(expected_claim),
        )
    orm = (await session.execute(statement.with_for_update())).scalar_one_or_none()
    if orm is None:
        return
    skipped_from = orm.next_fire_at
    assert skipped_from is not None  # The due predicate excludes NULL.
    skip = _InFlightSkip(
        skipped_from, finished_at, next_slot_at_or_after(orm.cron_expr, orm.timezone, finished_at)
    )
    await session.execute(update(Routine).where(Routine.id == routine_id).values(**skip.values()))
    skip.log(routine_id)


SANDBOX_SETTER_ERASED: Final = "erased"


async def erase_sandbox_setter(
    session: AsyncSession,
    *,
    ids: Collection[str],
    platform_users: Collection[tuple[_uuid.UUID, str]] = (),
) -> None:
    """Privacy erasure: replace a purged person's id in the old sandbox opt-in columns.

    Migration 0212 keeps `routines.sandbox_tools_set_by` and `routine_sandbox_history` unmapped
    for the release still running during a deploy, so they are reached by name, and only where
    they exist (a schema built from the models has neither). `set_by` holds an account id, a CLI
    principal id or, for a panel edit, a platform user id. `ids` match anywhere; each
    `platform_users` pair only within its tenant. Drop this with the columns.
    """
    kept = (
        await session.execute(
            text(
                "SELECT table_name, column_name FROM information_schema.columns"
                " WHERE table_schema = current_schema() AND (table_name, column_name) IN"
                " (('routine_sandbox_history', 'set_by'), ('routines', 'sandbox_tools_set_by'))"
            )
        )
    ).all()
    for tenant_id, setter in [(None, i) for i in ids] + [(t, u) for t, u in platform_users]:
        for table, column in kept:
            await session.execute(
                text(
                    f"UPDATE {table} SET {column} = :erased WHERE {column} = :setter"
                    " AND (CAST(:only_in AS uuid) IS NULL OR tenant_id = CAST(:only_in AS uuid))"
                ),
                {"erased": SANDBOX_SETTER_ERASED, "setter": setter, "only_in": tenant_id},
            )


# --- conversion to workflows ---


async def migrated_workflows(
    session: AsyncSession,
    routine_ids: Collection[_uuid.UUID],
    *,
    tenant_id: _uuid.UUID | None = None,
    key: Literal["routine_id", "source_routine_id"] = "routine_id",
) -> dict[_uuid.UUID, tuple[_uuid.UUID, str]]:
    """The workflow (id, name) each of `routine_ids` was converted to, by the routine's id or
    its handback `source_routine_id`; absent ones never moved or converted back."""
    if not routine_ids:
        return {}
    origin = Workflow.converted_from[key].astext
    stmt = select(origin, Workflow.id, Workflow.name).where(
        origin.in_([str(r) for r in routine_ids])
    )
    if tenant_id is not None:
        stmt = stmt.where(Workflow.tenant_id == tenant_id)
    rows = await session.execute(stmt)
    return {_uuid.UUID(r): (w, name) for r, w, name in rows.tuples()}


async def get_routine_for_move(
    session: AsyncSession, routine_id: _uuid.UUID, *, tenant_id: _uuid.UUID
) -> tuple[RoutineRow, dict[str, Any] | None] | None:
    """The routine and its held owner notice, locked until the transaction ends, so no slot
    claim races the move."""
    orm = await session.scalar(
        select(Routine)
        .where(Routine.id == routine_id, Routine.tenant_id == tenant_id)
        .with_for_update()
    )
    return None if orm is None else (RoutineRow.model_validate(orm), orm.owner_notice)
