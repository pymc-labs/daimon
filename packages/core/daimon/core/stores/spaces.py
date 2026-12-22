"""Async store for a workspace's Spaces, the rooms kept in them and the step that prepares
a workspace for them.

Every workspace has one `workspace` Space, made with it. A room set is the Space made from
an agent pinned to rooms; a `space` is one the access policy names. Rows keyed by a Space
name it in `space_id` beside their agent while both keys live; triggers from migration
`0258_spaces_stage_a` keep the two in step. Nothing reads these by Space while the `spaces`
switch is Off. `space_rows` reads what a Space holds for `daimon.core.space_access`;
`put_named_spaces` writes the Spaces an access policy names, for `daimon spaces apply`.

Callers own the transaction.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal, cast

from daimon.core._models import (
    AgentGitHubGrant,
    AgentMcpCredential,
    AgentToolRuleRecord,
    ChannelConfig,
    ConnectorToken,
    Space,
    SpaceAgent,
    SpaceRoom,
    SpaceStatus,
    SpaceSwitchDecision,
    TenantGitHubRepo,
)
from daimon.core.errors import StoreError
from sqlalchemy import Nullable, and_, delete, or_, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

Decision = Literal["keep", "move", "copy", "share_across_spaces", "drop"]
DECISIONS: Final[tuple[Decision, ...]] = ("keep", "move", "copy", "share_across_spaces", "drop")


def _md5_uuid(text: str) -> uuid.UUID:
    """Postgres's `md5(text)::uuid`, which the migration's triggers use for these ids."""
    return uuid.UUID(hashlib.md5(text.encode(), usedforsecurity=False).hexdigest())


def workspace_space_id(tenant_id: uuid.UUID) -> uuid.UUID:
    """The id of a workspace's own Space, the same in Python and in the database."""
    return _md5_uuid(f"ws:{tenant_id}")


def room_set_id(tenant_id: uuid.UUID, agent_name: str) -> uuid.UUID:
    """The id of the room set made from the agent named `agent_name` in a workspace."""
    return _md5_uuid(f"set:{tenant_id}:name:{agent_name}")


async def space_of_room(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> uuid.UUID | None:
    """The Space a room is kept in, or None for a room in its workspace's Space."""
    return await session.scalar(
        select(SpaceRoom.space_id).where(
            SpaceRoom.tenant_id == tenant_id, SpaceRoom.channel_id == channel_id
        )
    )


@dataclass(frozen=True)
class SpaceIds:
    """A workspace's Space rows by what names them."""

    workspace: uuid.UUID | None
    """The workspace's own Space."""
    named: dict[str, uuid.UUID] = field(default_factory=dict[str, uuid.UUID])
    """Each Space the access policy names, by its name."""
    pinned: dict[str, uuid.UUID] = field(default_factory=dict[str, uuid.UUID])
    """Each room kept in a Space of its own (a named Space's or a room set's), by room."""


async def space_ids(session: AsyncSession, *, tenant_id: uuid.UUID) -> SpaceIds:
    """The workspace's Space rows: its own, the named ones, and the rooms kept in one."""
    workspace: uuid.UUID | None = None
    named: dict[str, uuid.UUID] = {}
    for row in await session.execute(
        select(Space.id, Space.kind, Space.label).where(Space.tenant_id == tenant_id)
    ):
        if row.kind == "workspace":
            workspace = row.id
        elif row.kind == "space":
            named[row.label] = row.id
    rooms = await session.execute(
        select(SpaceRoom.channel_id, SpaceRoom.space_id).where(SpaceRoom.tenant_id == tenant_id)
    )
    return SpaceIds(workspace, named, {r.channel_id: r.space_id for r in rooms})


@dataclass(frozen=True)
class SpaceBinding:
    id: uuid.UUID
    kind: str
    label: str
    pinned_agent: str | None
    agent_id: str | None
    agent_name: str | None


async def space_bindings(session: AsyncSession, *, tenant_id: uuid.UUID) -> list[SpaceBinding]:
    """Every stored Space and its current agent claim, including retained room sets."""
    query = (
        select(Space, Nullable(SpaceAgent))
        .outerjoin(
            SpaceAgent,
            and_(SpaceAgent.space_id == Space.id, SpaceAgent.tenant_id == tenant_id),
        )
        .where(Space.tenant_id == tenant_id)
        .order_by(Space.kind, Space.label, Space.id)
    )
    return [
        SpaceBinding(
            space.id,
            space.kind,
            space.label,
            space.pinned_agent_name,
            claim.ma_agent_id if claim is not None else None,
            claim.agent_name if claim is not None else None,
        )
        for space, claim in (await session.execute(query)).tuples()
    ]


def named_space_id(tenant_id: uuid.UUID, name: str) -> uuid.UUID:
    """The id of the Space the access policy names `name` in a workspace."""
    return _md5_uuid(f"space:{tenant_id}:name:{name}")


@dataclass(frozen=True)
class Pin:
    """A room kept in a Space of its own: which kind of Space, and its name."""

    kind: Literal["space", "room_set"]
    label: str


def pin_default(status: SpaceStatus | None, deployment: str | None) -> str | None:
    """A prepared workspace records the default used to place its rooms."""
    if status is not None and status.prepared_at is not None:
        return status.default_agent_name
    return deployment


def competing_pin(agent: str | None, default: str | None, kind: str | None) -> bool:
    """A named Space competes with a nondefault agent outside an agent's room set."""
    return agent is not None and agent != default and kind != "room_set"


async def room_pins(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, Pin]:
    """Each room kept in a Space of its own, by room."""
    rows = await session.execute(
        select(SpaceRoom.channel_id, Space.kind, Space.label, Space.pinned_agent_name)
        .join(Space, Space.id == SpaceRoom.space_id)
        .where(SpaceRoom.tenant_id == tenant_id)
    )
    return {
        r.channel_id: Pin("space", r.label)
        if r.kind == "space"
        else Pin("room_set", r.pinned_agent_name or r.label)
        for r in rows
    }


async def agent_pins(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, str]:
    """Each room an agent is pinned to (`channel_config`), by room: that agent's name. A
    room pinned to a named Space keeps that pin whatever its agent pin says (migration
    `0263_named_space_pins_stay`), so `daimon spaces check` reads both to find the rooms
    pinned to two things."""
    rows = await session.execute(
        select(ChannelConfig.channel_id, ChannelConfig.agent_name).where(
            ChannelConfig.tenant_id == tenant_id, ChannelConfig.agent_name.is_not(None)
        )
    )
    return {r.channel_id: r.agent_name for r in rows}


class RoomKeptForAgent(StoreError):
    """A room `put_named_spaces` would pin to a named Space is kept in an agent's room set."""

    def __init__(self, room: str, agent: str) -> None:
        super().__init__(f"room {room} is kept for the agent {agent!r}")
        self.room, self.agent = room, agent


async def lock_rooms(
    session: AsyncSession, *, tenant_id: uuid.UUID, rooms: Collection[str]
) -> None:
    """Hold each room's pin for the rest of the transaction (`space_lock_rooms`, migration
    `0263_named_space_pins_stay`): a writer of named pins takes every room it pins or unpins,
    once, before it writes. An agent pin change on a held room leaves the room alone and
    marks the workspace stale instead of waiting, so the two never deadlock."""
    await session.execute(
        text("SELECT space_lock_rooms(:tenant_id, :rooms)"),
        {"tenant_id": tenant_id, "rooms": sorted(set(rooms))},
    )


async def put_named_spaces(
    session: AsyncSession, *, tenant_id: uuid.UUID, rooms: Mapping[str, Collection[str]]
) -> None:
    """Make the workspace's named Spaces what the access policy says: a row for each name in
    `rooms`, with exactly its pinned rooms. A Space no longer named keeps its row and what is
    kept in it, but no room.

    It first locks every room pinned to a named Space now and every room in `rooms`
    (`lock_rooms`), then reads again who holds each room it will pin: a room kept in an
    agent's room set raises `RoomKeptForAgent`, since pinning it would move it out of that
    set. The caller's earlier check of the same ran before the lock."""
    named = select(Space.id).where(Space.tenant_id == tenant_id, Space.kind == "space")
    held = await session.scalars(
        select(SpaceRoom.channel_id).where(
            SpaceRoom.tenant_id == tenant_id, SpaceRoom.space_id.in_(named)
        )
    )
    wanted = {room for kept in rooms.values() for room in kept}
    await lock_rooms(session, tenant_id=tenant_id, rooms={*held, *wanted})
    pins = await room_pins(session, tenant_id=tenant_id)
    for room in sorted(wanted):
        pin = pins.get(room)
        if pin is not None and pin.kind == "room_set":
            raise RoomKeptForAgent(room, pin.label)
    for name in rooms:
        await session.execute(
            insert(Space)
            .values(
                id=named_space_id(tenant_id, name), tenant_id=tenant_id, kind="space", label=name
            )
            .on_conflict_do_nothing(index_elements=[Space.id])
        )
    await session.execute(
        delete(SpaceRoom).where(SpaceRoom.tenant_id == tenant_id, SpaceRoom.space_id.in_(named))
    )
    values = [
        {"tenant_id": tenant_id, "channel_id": room, "space_id": named_space_id(tenant_id, name)}
        for name, kept in rooms.items()
        for room in kept
    ]
    if values:
        await session.execute(insert(SpaceRoom).values(values))
    await session.flush()


async def connected_repo_ids(session: AsyncSession, *, tenant_id: uuid.UUID) -> dict[str, int]:
    """The workspace's connected GitHub repositories: `owner/name` to its repository id."""
    rows = await session.execute(
        select(TenantGitHubRepo.repo_full_name, TenantGitHubRepo.repo_id).where(
            TenantGitHubRepo.tenant_id == tenant_id, TenantGitHubRepo.status == "active"
        )
    )
    return {r.repo_full_name: r.repo_id for r in rows}


# ---- What a Space holds, read by Space and never by agent -----------------------------------


@dataclass(frozen=True)
class KeyRow:
    """A shared key for one tool server: a saved key, or a sign-in for everyone."""

    space_id: uuid.UUID
    server_url: str
    version: str
    """Which saved copy this is: the row and when it last changed."""
    shared_across_spaces: bool = False


@dataclass(frozen=True)
class SignInRow:
    """A person's own sign-in to one tool server that Daimon holds and renews."""

    space_id: uuid.UUID
    account_id: uuid.UUID
    server_url: str
    version: str


RuleValue = Literal["allow", "ask", "deny"]
RuleScope = Literal["chat", "chat_and_routines"]


@dataclass(frozen=True)
class RuleRow:
    """A tool rule; with `channel_id`, one that holds in that room only. A cleared rule
    (`rule` None) is kept: it still hides the same tool's rule under its old name."""

    space_id: uuid.UUID | None
    """None: an agent's own rule that no Space holds yet (`rule_rows`)."""
    tool_key: str
    server_url: str
    channel_id: str | None
    rule: RuleValue | None
    rule_scope: RuleScope = "chat"


@dataclass(frozen=True)
class GrantRow:
    """A GitHub repository grant."""

    space_id: uuid.UUID
    repo_id: int
    baseline: str
    ceiling: str
    shared_across_spaces: bool = False


@dataclass(frozen=True)
class SpaceRows:
    keys: tuple[KeyRow, ...] = ()
    sign_ins: tuple[SignInRow, ...] = ()
    rules: tuple[RuleRow, ...] = ()
    grants: tuple[GrantRow, ...] = ()


def _version(row_id: object, updated_at: datetime) -> str:
    return f"{row_id}@{updated_at.isoformat()}"


async def space_rows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    person: uuid.UUID | None,
    visible: Collection[uuid.UUID],
    shared_from: Collection[uuid.UUID] = (),
    sign_ins_from: Collection[uuid.UUID] = (),
    rules_from: Collection[uuid.UUID] = (),
) -> SpaceRows:
    """The keys, sign-ins, tool rules and grants of the `visible` Spaces, plus those of
    `shared_from` that are shared across Spaces, the person's own sign-ins saved in
    `sign_ins_from`, and every tool rule of `rules_from`, cleared ones included.

    A sign-in Daimon does not renew (the provider's copy in its vault) is not read: the
    provider holds that one."""
    visible, shared_from = list(visible), list(shared_from)
    keys = await session.execute(
        select(
            AgentMcpCredential.space_id,
            AgentMcpCredential.mcp_server_url,
            AgentMcpCredential.id,
            AgentMcpCredential.updated_at,
            AgentMcpCredential.shared_across_spaces,
        ).where(
            AgentMcpCredential.tenant_id == tenant_id,
            or_(
                AgentMcpCredential.space_id.in_(visible),
                and_(
                    AgentMcpCredential.space_id.in_(shared_from),
                    AgentMcpCredential.shared_across_spaces,
                ),
            ),
        )
    )
    shared_sign_ins = await session.execute(
        select(
            ConnectorToken.space_id,
            ConnectorToken.server_url,
            ConnectorToken.id,
            ConnectorToken.updated_at,
        ).where(
            ConnectorToken.tenant_id == tenant_id,
            ConnectorToken.account_id.is_(None),
            ConnectorToken.space_id.in_(visible),
        )
    )
    own = (
        await session.execute(
            select(
                ConnectorToken.space_id,
                ConnectorToken.account_id,
                ConnectorToken.server_url,
                ConnectorToken.id,
                ConnectorToken.updated_at,
            ).where(
                ConnectorToken.tenant_id == tenant_id,
                ConnectorToken.account_id == person,
                ConnectorToken.space_id.in_(list(sign_ins_from)),
                ConnectorToken.refresh_owner == "daimon",
            )
        )
        if person is not None
        else ()
    )
    rules = await rule_rows(session, tenant_id=tenant_id, spaces=rules_from)
    grants = await session.execute(
        select(
            AgentGitHubGrant.space_id,
            AgentGitHubGrant.repo_id,
            AgentGitHubGrant.baseline_access,
            AgentGitHubGrant.ceiling_access,
            AgentGitHubGrant.shared_across_spaces,
        ).where(
            AgentGitHubGrant.tenant_id == tenant_id,
            AgentGitHubGrant.app_visible,
            or_(
                AgentGitHubGrant.space_id.in_(visible),
                and_(
                    AgentGitHubGrant.space_id.in_(shared_from),
                    AgentGitHubGrant.shared_across_spaces,
                ),
            ),
        )
    )
    return SpaceRows(
        keys=tuple(
            KeyRow(
                r.space_id, r.mcp_server_url, _version(r.id, r.updated_at), r.shared_across_spaces
            )
            for r in keys
            if r.space_id is not None
        )
        + tuple(
            KeyRow(r.space_id, r.server_url, "oauth:" + _version(r.id, r.updated_at))
            for r in shared_sign_ins
            if r.space_id is not None
        ),
        sign_ins=tuple(
            SignInRow(r.space_id, r.account_id, r.server_url, _version(r.id, r.updated_at))
            for r in own
            if r.space_id is not None and r.account_id is not None
        ),
        rules=rules,
        grants=tuple(
            GrantRow(
                r.space_id, r.repo_id, r.baseline_access, r.ceiling_access, r.shared_across_spaces
            )
            for r in grants
            if r.space_id is not None
        ),
    )


def rule_rows_for_agent(
    rows: Iterable[tuple[str, RuleRow]],
    *,
    agent: str | None,
    spaces: Collection[uuid.UUID] | None = None,
) -> tuple[RuleRow, ...]:
    """Keep placed rules in the requested Spaces and unclaimed rules of the calling agent."""
    return tuple(
        row
        for owner, row in rows
        if (owner == agent if row.space_id is None else spaces is None or row.space_id in spaces)
    )


async def rule_rows(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    spaces: Collection[uuid.UUID],
    agent: str | None = None,
) -> tuple[RuleRow, ...]:
    """Every tool rule of `spaces`, cleared ones included, and with `agent` (the provider's
    agent id) that agent's own rules that no Space holds yet."""
    record = AgentToolRuleRecord
    held = record.space_id.in_(list(spaces))
    rows = await session.execute(
        select(
            record.agent_id,
            record.space_id,
            record.tool_key,
            record.server_url,
            record.channel_id,
            record.rule,
            record.scope,
        ).where(
            record.tenant_id == tenant_id,
            held if agent is None else or_(held, record.agent_id == agent),
        )
    )
    return rule_rows_for_agent(
        (
            (
                owner,
                RuleRow(
                    space, key, url, room, cast("RuleValue | None", rule), cast("RuleScope", scope)
                ),
            )
            for owner, space, key, url, room, rule, scope in rows.tuples()
        ),
        agent=agent,
        spaces=spaces,
    )


async def status_of(session: AsyncSession, *, tenant_id: uuid.UUID) -> SpaceStatus | None:
    """What preparing the workspace did, or None before it ran."""
    return await session.get(SpaceStatus, tenant_id)


def ready(status: SpaceStatus | None) -> bool:
    """Whether a workspace's `spaces` switch may turn on: prepared, checked since, and
    nothing happened since that it must see again."""
    return (
        status is not None
        and status.prepared_at is not None
        and status.verified_at is not None
        and status.verified_at >= status.prepared_at
        and status.stale_reason is None
    )


async def mark_prepared(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    default_agent_name: str | None,
    now: datetime,
) -> None:
    """Record that a workspace's rows were given their Spaces, for this default agent. It
    must be checked again (`mark_verified`) before its switch can turn on."""
    values = {
        "default_agent_name": default_agent_name,
        "prepared_at": now,
        "verified_at": None,
        "stale_reason": None,
    }
    await session.execute(
        insert(SpaceStatus)
        .values(tenant_id=tenant_id, **values)
        .on_conflict_do_update(index_elements=[SpaceStatus.tenant_id], set_=values)
    )


async def mark_verified(session: AsyncSession, *, tenant_id: uuid.UUID, now: datetime) -> bool:
    """Record that the check before switching found every difference decided. False when
    the workspace is not prepared, or something it must see happened since."""
    status = await session.get(SpaceStatus, tenant_id, with_for_update=True)
    if status is None or status.prepared_at is None or status.stale_reason is not None:
        return False
    status.verified_at = now
    await session.flush()
    return True


async def record_decision(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    difference_key: str,
    decision: Decision,
    target_space_id: uuid.UUID | None,
    decided_by: str,
) -> None:
    """An operator's decision on one difference the check found; a later one replaces it.
    `decided_by` is a name the operator typed, never an account or chat user id: erasure
    leaves it, and it goes when the workspace is retired."""
    values = {
        "decision": decision,
        "target_space_id": target_space_id,
        "decided_by": decided_by,
    }
    await session.execute(
        insert(SpaceSwitchDecision)
        .values(tenant_id=tenant_id, difference_key=difference_key, **values)
        .on_conflict_do_update(
            index_elements=[SpaceSwitchDecision.tenant_id, SpaceSwitchDecision.difference_key],
            set_=values,
        )
    )


async def decisions(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> dict[str, SpaceSwitchDecision]:
    """Every decision recorded for a workspace, by difference."""
    rows = await session.scalars(
        select(SpaceSwitchDecision).where(SpaceSwitchDecision.tenant_id == tenant_id)
    )
    return {row.difference_key: row for row in rows}
