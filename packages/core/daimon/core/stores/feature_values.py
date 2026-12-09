"""Async store for `feature_values`: the features set at each tier of each place.

Unused place columns hold '' (`routine_id` NULL); a routine row's `channel_id` is its
routine id. Rows come back with them as stored. A
pinned feature's On carries its `pin`, written with the value. Every write bumps the
tenant's `feature_revision`, which keys the resolver's cache.
Callers own the transaction; every write ends with `await session.flush()`.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence
from typing import Any, cast

from daimon.core._models import FeatureValue, Tenant
from daimon.core.ids import ChatPlatform
from daimon.core.stores.domain import FeatureSurface, FeatureTarget, FeatureValueRow
from pydantic import JsonValue
from sqlalchemy import CursorResult, and_, case, delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement


def _ids(target: FeatureTarget) -> tuple[str, str, str, uuid.UUID | None]:
    channel = target.channel_id or ""
    thread = target.thread_key or ""
    routine = target.routine_id
    if target.tier == "agent" and not target.agent_id:
        raise ValueError("the agent tier needs an agent_id")
    if target.tier == "channel" and not channel:
        raise ValueError("the channel tier needs a channel_id")
    if target.tier == "thread" and not thread:
        raise ValueError("the thread tier needs a thread_key")
    if target.tier == "routine":
        if routine is None:
            raise ValueError("the routine tier needs a routine_id")
        # The id in `channel_id` keeps routine rows apart in `uq_feature_values_place`.
        return "", str(routine), "", routine
    return target.agent_id or "", channel if target.tier != "workspace" else "", thread, None


def _match(target: FeatureTarget) -> ColumnElement[bool]:
    agent, channel, thread, routine = _ids(target)
    if target.tier == "thread":
        return and_(
            FeatureValue.tier == "thread",
            FeatureValue.agent_id == agent,
            FeatureValue.thread_key == thread,
        )
    if target.tier == "routine":
        return and_(FeatureValue.tier == "routine", FeatureValue.routine_id == routine)
    return and_(
        FeatureValue.tier == target.tier,
        FeatureValue.agent_id == agent,
        FeatureValue.channel_id == channel,
    )


async def _bump(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    await session.execute(
        update(Tenant)
        .where(Tenant.id == tenant_id)
        .values(feature_revision=Tenant.feature_revision + 1)
    )


async def feature_revision(session: AsyncSession, *, tenant_id: uuid.UUID) -> int:
    """The tenant's revision, 0 for an unknown tenant."""
    found = await session.scalar(select(Tenant.feature_revision).where(Tenant.id == tenant_id))
    return found or 0


async def lock_tenant(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """Hold the workspace's row until the transaction ends, so a writer that reads a value
    before changing it is serial with every other writer of that workspace."""
    await session.scalar(select(Tenant.id).where(Tenant.id == tenant_id).with_for_update())


async def place_values(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str | None,
    channel_id: str | None,
    thread_key: str | None,
    routine_id: uuid.UUID | None = None,
    keys: Collection[str] | None = None,
) -> list[FeatureValueRow]:
    """One read for a place: its workspace, agent, channel, thread and routine rows."""
    targets = [FeatureTarget("workspace")]
    if agent_id:
        targets.append(FeatureTarget("agent", agent_id=agent_id))
    if channel_id:
        targets.append(FeatureTarget("channel", channel_id=channel_id))
    if thread_key:
        targets.append(FeatureTarget("thread", thread_key=thread_key))
    if routine_id is not None:
        targets.append(FeatureTarget("routine", routine_id=routine_id))
    stmt = select(FeatureValue).where(
        FeatureValue.tenant_id == tenant_id, or_(*(_match(t) for t in targets))
    )
    if keys is not None:
        stmt = stmt.where(FeatureValue.key.in_(keys))
    rows = (await session.scalars(stmt)).all()
    return [FeatureValueRow.model_validate(row) for row in rows]


async def keyed_values(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    key: str,
    agent_ids: Collection[str],
    routine_ids: Collection[uuid.UUID],
) -> list[FeatureValueRow]:
    """One feature's rows at the workspace, at each of the agents and at each of the routines,
    in one read, for a list of places."""
    stmt = select(FeatureValue).where(
        FeatureValue.tenant_id == tenant_id,
        FeatureValue.key == key,
        or_(
            FeatureValue.tier == "workspace",
            and_(FeatureValue.tier == "agent", FeatureValue.agent_id.in_(agent_ids)),
            and_(FeatureValue.tier == "routine", FeatureValue.routine_id.in_(routine_ids)),
        ),
    )
    return [FeatureValueRow.model_validate(row) for row in (await session.scalars(stmt)).all()]


async def get_feature_value(
    session: AsyncSession, *, tenant_id: uuid.UUID, target: FeatureTarget, key: str
) -> FeatureValueRow | None:
    row = await session.scalar(
        select(FeatureValue).where(
            FeatureValue.tenant_id == tenant_id, FeatureValue.key == key, _match(target)
        )
    )
    return None if row is None else FeatureValueRow.model_validate(row)


MODE_READS_KEY = "audience_mode_reads"
"""`session.info` key of the per-transaction `audience_hold` reads (`channel_audience`); a write
here drops them."""


async def set_feature_value(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    target: FeatureTarget,
    key: str,
    value: str,
    locked: bool = False,
    set_by: uuid.UUID | None,
    surface: FeatureSurface,
    pin: dict[str, JsonValue] | None = None,
) -> FeatureValueRow:
    """Upsert one tier's value and its pin; a thread row keeps its known channel when given
    none."""
    session.info.pop(MODE_READS_KEY, None)
    agent, channel, thread, routine = _ids(target)
    stmt = pg_insert(FeatureValue).values(
        tenant_id=tenant_id,
        tier=target.tier,
        agent_id=agent,
        channel_id=channel,
        thread_key=thread,
        routine_id=routine,
        key=key,
        value=value,
        locked=locked,
        pin=pin,
        set_by=set_by,
        surface=surface,
        set_at=func.now(),
    )
    excluded = stmt.excluded
    changes: dict[str, Any] = {
        "value": excluded.value,
        "locked": excluded.locked,
        "pin": excluded.pin,
        "set_by": excluded.set_by,
        "surface": excluded.surface,
        "set_at": func.now(),
        "revision": FeatureValue.revision + 1,
    }
    if target.tier == "thread":
        changes["channel_id"] = case(
            (excluded.channel_id != "", excluded.channel_id), else_=FeatureValue.channel_id
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=["tenant_id", "agent_id", "thread_key", "key"],
            index_where=text("tier = 'thread'"),
            set_=changes,
        )
    elif target.tier == "routine":
        stmt = stmt.on_conflict_do_update(index_elements=["routine_id", "key"], set_=changes)
    else:
        stmt = stmt.on_conflict_do_update(
            index_elements=["tenant_id", "tier", "agent_id", "channel_id", "key"],
            index_where=text("tier <> 'thread'"),
            set_=changes,
        )
    row = (await session.scalars(stmt.returning(FeatureValue))).one()
    await _bump(session, tenant_id)
    await session.flush()
    return FeatureValueRow.model_validate(row)


async def clear_feature_value(
    session: AsyncSession, *, tenant_id: uuid.UUID, target: FeatureTarget, key: str
) -> bool:
    """Drop the tier's value so it inherits again. Returns whether a row existed."""
    session.info.pop(MODE_READS_KEY, None)
    result = await session.execute(
        delete(FeatureValue).where(
            FeatureValue.tenant_id == tenant_id, FeatureValue.key == key, _match(target)
        )
    )
    existed = cast(CursorResult[Any], result).rowcount == 1
    if existed:
        await _bump(session, tenant_id)
    await session.flush()
    return existed


async def list_feature_values(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    keys: Sequence[str],
    tier: str | None = None,
    channel_id: str | None = None,
    agent_id: str | None = None,
) -> list[FeatureValueRow]:
    """Every row for `keys`, narrowed to a tier, a channel (its threads too) or an agent."""
    stmt = select(FeatureValue).where(
        FeatureValue.tenant_id == tenant_id, FeatureValue.key.in_(keys)
    )
    if tier is not None:
        stmt = stmt.where(FeatureValue.tier == tier)
    if channel_id is not None:
        stmt = stmt.where(FeatureValue.channel_id == channel_id)
    if agent_id is not None:
        stmt = stmt.where(FeatureValue.agent_id == agent_id)
    rows = (await session.scalars(stmt.order_by(FeatureValue.id))).all()
    return [FeatureValueRow.model_validate(row) for row in rows]


def _live_on(platform: ChatPlatform) -> ColumnElement[bool]:
    return and_(Tenant.platform == platform, Tenant.archived_at.is_(None))


async def workspace_rows_on(
    session: AsyncSession, *, key: str, platform: ChatPlatform
) -> list[FeatureValueRow]:
    """`key`'s workspace-tier rows in every workspace on `platform` that is not archived."""
    stmt = (
        select(FeatureValue)
        .join(Tenant, Tenant.id == FeatureValue.tenant_id)
        .where(FeatureValue.key == key, FeatureValue.tier == "workspace", _live_on(platform))
    )
    rows = (await session.scalars(stmt)).all()
    return [FeatureValueRow.model_validate(row) for row in rows]


async def any_workspace_unset_on(
    session: AsyncSession, *, key: str, platform: ChatPlatform
) -> bool:
    """Whether a workspace on `platform` that is not archived has no workspace-tier row of
    `key`, so the deployment's value holds there."""
    unset = (
        select(Tenant.id)
        .where(
            _live_on(platform),
            ~select(FeatureValue.id)
            .where(
                FeatureValue.tenant_id == Tenant.id,
                FeatureValue.key == key,
                FeatureValue.tier == "workspace",
            )
            .exists(),
        )
        .exists()
    )
    return bool(await session.scalar(select(unset)))


async def list_agent_rows_with_value(
    session: AsyncSession, *, key: str, value: str, tenant_ids: Collection[uuid.UUID] | None = None
) -> list[FeatureValueRow]:
    """Every agent-tier row of `key` that holds `value`, across workspaces (a background
    worker's question: which agents have this on). `tenant_ids` narrows it."""
    stmt = select(FeatureValue).where(
        FeatureValue.key == key, FeatureValue.tier == "agent", FeatureValue.value == value
    )
    if tenant_ids is not None:
        stmt = stmt.where(FeatureValue.tenant_id.in_(tenant_ids))
    rows = (await session.scalars(stmt.order_by(FeatureValue.id))).all()
    return [FeatureValueRow.model_validate(row) for row in rows]


async def replace_agent_values(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    values: dict[str, str],
) -> None:
    """Make an agent's spec-set rows match its spec's `features:`; a person's rows stay."""
    existing = await list_feature_values(
        session, tenant_id=tenant_id, keys=list(values) or [""], tier="agent", agent_id=agent_id
    )
    by_key = {row.key: row for row in existing}
    stale = await session.execute(
        delete(FeatureValue).where(
            FeatureValue.tenant_id == tenant_id,
            FeatureValue.tier == "agent",
            FeatureValue.agent_id == agent_id,
            FeatureValue.surface == "spec",
            FeatureValue.key.not_in(list(values) or [""]),
        )
    )
    changed = cast(CursorResult[Any], stale).rowcount > 0
    target = FeatureTarget("agent", agent_id=agent_id)
    for key, value in values.items():
        row = by_key.get(key)
        if row is not None and (row.surface != "spec" or row.value == value):
            continue
        await set_feature_value(
            session, tenant_id=tenant_id, target=target, key=key, value=value,
            set_by=None, surface="spec",
        )  # fmt: skip
    if changed:
        await _bump(session, tenant_id)
    await session.flush()
