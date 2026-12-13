"""Async store for a workspace's Spaces, the rooms kept in them and the step that prepares
a workspace for them.

Every workspace has one `workspace` Space, made with it. A room set is the Space made from
an agent pinned to rooms; a `space` is one the access policy names. Rows keyed by a Space
name it in `space_id` beside their agent while both keys live; triggers from migration
`0258_spaces_stage_a` keep the two in step. Nothing reads these by Space while the `spaces`
switch is Off. `space_rows` reads what a Space holds for `daimon.core.space_access`.

Callers own the transaction.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import Final, Literal, cast

from daimon.core._models import (
    AgentGitHubGrant,
    AgentMcpCredential,
    AgentToolRuleRecord,
    ConnectorToken,
    Space,
    SpaceRoom,
    SpaceStatus,
    SpaceSwitchDecision,
)
from sqlalchemy import and_, or_, select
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

    space_id: uuid.UUID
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
    rules = await session.execute(
        select(
            AgentToolRuleRecord.space_id,
            AgentToolRuleRecord.tool_key,
            AgentToolRuleRecord.server_url,
            AgentToolRuleRecord.channel_id,
            AgentToolRuleRecord.rule,
            AgentToolRuleRecord.scope,
        ).where(
            AgentToolRuleRecord.tenant_id == tenant_id,
            AgentToolRuleRecord.space_id.in_(list(rules_from)),
        )
    )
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
        rules=tuple(
            RuleRow(
                r.space_id,
                r.tool_key,
                r.server_url,
                r.channel_id,
                cast("RuleValue | None", r.rule),
                cast("RuleScope", r.scope),
            )
            for r in rules
            if r.space_id is not None
        ),
        grants=tuple(
            GrantRow(
                r.space_id, r.repo_id, r.baseline_access, r.ceiling_access, r.shared_across_spaces
            )
            for r in grants
            if r.space_id is not None
        ),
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
