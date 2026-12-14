"""Tenant-scoped agent tool rules. Callers own and commit write transactions."""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection, Iterable, Sequence
from datetime import UTC, datetime
from typing import Literal

import structlog
from daimon.core._models import (
    AgentToolRuleHistoryRecord,
    AgentToolRuleRecord,
    SpaceAgent,
    Tenant,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Action, AgentRef, Place, Subject, authorize
from daimon.core.own_tools import REPLACED_BY
from daimon.core.permissions import SEALED_REFUSAL
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    RENAMED_DAIMON_TOOLS,
    WILDCARD_TOOL,
    ResolvedAgentToolRule,
    stricter_agent_tool_rule,
)
from pydantic import BaseModel
from sqlalchemy import Select, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

_log = structlog.get_logger(__name__)

Rule = Literal["allow", "ask", "deny"]
Scope = Literal["chat", "chat_and_routines"]

#: `daimon-mcp/<new name>` to the key the same tool's rules had before it was renamed,
#: and back. A release that still calls the tool by its old name reads and writes the
#: old key, so both keys can hold a rule while the two releases run side by side.
_OLD_KEY: dict[str, str] = {
    f"{DAIMON_SERVER_NAME}/{new}": f"{DAIMON_SERVER_NAME}/{old}"
    for old, new in RENAMED_DAIMON_TOOLS.items()
}
_NEW_KEY: dict[str, str] = {old: new for new, old in _OLD_KEY.items()}


def _with_old_keys(tool_keys: Collection[str]) -> list[str]:
    return [*tool_keys, *(_OLD_KEY[key] for key in tool_keys if key in _OLD_KEY)]


def _current(rows: Sequence[AgentToolRuleRecord]) -> list[AgentToolRuleRecord]:
    """`rows` as the current tool names see them.

    A rule stored under a renamed tool's old key stands for the tool until the same
    agent and place has a row under the new key, set or cleared. So a deny written
    before the rename keeps denying on both releases, and an admin's later change
    under the new name is the one that counts. The two keys are not kept in step after
    the migration copies them: a change the older release makes under the old key
    during a deploy is not seen once the new key has a row. `rows` must hold both
    keys, whatever their rule, for the places being judged.
    """
    held = {(row.tenant_id, row.agent_id, row.channel_id, row.tool_key) for row in rows}
    return [
        row
        for row in rows
        if (new := _NEW_KEY.get(row.tool_key)) is None
        or (row.tenant_id, row.agent_id, row.channel_id, new) not in held
    ]


class StaleAgentToolRule(Exception):
    """The rule revision changed since the caller read it."""


class AgentToolRule(BaseModel):
    tenant_id: uuid.UUID
    agent_id: str
    agent_name: str
    tool_key: str
    channel_id: str | None
    server_url: str
    rule: Rule | None
    scope: Scope
    revision: int
    set_by: str
    set_at: datetime


class AgentToolRuleChange(BaseModel):
    """One change to a tool rule, as `agent_tool_rule_history` keeps it."""

    agent_name: str
    tool_key: str
    channel_id: str | None
    set_by: str
    set_at: datetime
    before_rule: str | None
    before_scope: str | None
    after_rule: str | None
    after_scope: str | None


async def list_channel_rule_history(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str, limit: int = 200
) -> list[AgentToolRuleChange]:
    """Tool rule changes for one channel, newest first."""
    rows = await session.scalars(
        select(AgentToolRuleHistoryRecord)
        .where(
            AgentToolRuleHistoryRecord.tenant_id == tenant_id,
            AgentToolRuleHistoryRecord.channel_id == channel_id,
        )
        .order_by(AgentToolRuleHistoryRecord.set_at.desc(), AgentToolRuleHistoryRecord.id.desc())
        .limit(limit)
    )
    return [
        AgentToolRuleChange(
            agent_name=row.after_agent_name,
            tool_key=row.tool_key,
            channel_id=row.channel_id,
            set_by=row.set_by,
            set_at=row.set_at,
            before_rule=row.before_rule,
            before_scope=row.before_scope,
            after_rule=row.after_rule,
            after_scope=row.after_scope,
        )
        for row in rows
    ]


def _view(row: AgentToolRuleRecord) -> AgentToolRule:
    return AgentToolRule(
        tenant_id=row.tenant_id,
        agent_id=row.agent_id,
        agent_name=row.agent_name,
        tool_key=row.tool_key,
        channel_id=row.channel_id,
        server_url=row.server_url,
        rule=row.rule,  # type: ignore[arg-type]
        scope=row.scope,  # type: ignore[arg-type]
        revision=row.revision,
        set_by=row.set_by,
        set_at=row.set_at,
    )


async def list_rules(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str | None = None,
    agent_ids: Collection[str] | None = None,
    channel_id: str | None = None,
) -> list[AgentToolRule]:
    """The tenant's rules, narrowed to one agent, to several, or to a channel."""
    query = select(AgentToolRuleRecord).where(AgentToolRuleRecord.tenant_id == tenant_id)
    if agent_id is not None:
        query = query.where(AgentToolRuleRecord.agent_id == agent_id)
    if agent_ids is not None:
        query = query.where(AgentToolRuleRecord.agent_id.in_(list(agent_ids)))
    if channel_id is not None:
        query = query.where(AgentToolRuleRecord.channel_id == channel_id)
    rows = (
        await session.scalars(
            query.order_by(
                AgentToolRuleRecord.agent_name,
                AgentToolRuleRecord.tool_key,
                AgentToolRuleRecord.channel_id,
            )
        )
    ).all()
    # One row a tool: an old-name row is listed only while nothing replaces it.
    return [_view(row) for row in _current(rows)]


async def list_space_rules(
    session: AsyncSession, *, tenant_id: uuid.UUID, space_ids: Collection[uuid.UUID]
) -> dict[uuid.UUID, list[AgentToolRule]]:
    """The tenant's rules kept in each of `space_ids`, by Space, as `list_rules` shows
    them."""
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord)
            .where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.space_id.in_(list(space_ids)),
            )
            .order_by(
                AgentToolRuleRecord.agent_name,
                AgentToolRuleRecord.tool_key,
                AgentToolRuleRecord.channel_id,
            )
        )
    ).all()
    found: dict[uuid.UUID, list[AgentToolRule]] = {}
    for row in _current(rows):
        if row.space_id is not None:
            found.setdefault(row.space_id, []).append(_view(row))
    return found


async def get_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    channel_id: str | None = None,
) -> AgentToolRule | None:
    row = await session.scalar(
        select(AgentToolRuleRecord).where(
            AgentToolRuleRecord.tenant_id == tenant_id,
            AgentToolRuleRecord.agent_id == agent_id,
            AgentToolRuleRecord.tool_key == tool_key,
            AgentToolRuleRecord.channel_id.is_not_distinct_from(channel_id),
        )
    )
    return _view(row) if row is not None else None


async def get_for_call(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    server_url: str,
    channel_id: str | None = None,
) -> ResolvedAgentToolRule | None:
    channel_match = (
        AgentToolRuleRecord.channel_id.is_(None)
        if channel_id is None
        else or_(
            AgentToolRuleRecord.channel_id == channel_id,
            AgentToolRuleRecord.channel_id.is_(None),
        )
    )
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.agent_id == agent_id,
                AgentToolRuleRecord.tool_key.in_(_with_old_keys([tool_key])),
                channel_match,
            )
        )
    ).all()
    rows = [row for row in _current(rows) if row.server_url == server_url and row.rule is not None]
    resolved: ResolvedAgentToolRule | None = None
    for row in rows:
        resolved = stricter_agent_tool_rule(
            resolved, ResolvedAgentToolRule.model_validate({"rule": row.rule, "scope": row.scope})
        )
    return resolved


async def deny_rules_for_trusted_tool(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    tool_keys: Sequence[str],
) -> list[AgentToolRule]:
    """Every agent-wide `deny` row for any of `tool_keys` in a tenant, whichever agent holds it.

    The MCP server cannot turn a chat credential's derived agent uuid back into
    the Managed Agents id the rows are keyed by, so it reads the tenant's few
    deny rows for these keys (the tool's own and the `daimon-mcp/*` wildcard)
    and compares each by `derive_agent_uuid`. One query on
    `uq_agent_tool_rules_global` (leading `tenant_id`). Channel rules are left
    out: the server does not know the channel. Tombstones (`rule IS NULL`),
    `allow` and `ask` rows are read only to tell whether a renamed tool's old
    key still stands for it (`_current`), then left out. A deny holds in every
    scope, so scope is not read.
    """
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.tool_key.in_(_with_old_keys(tool_keys)),
                AgentToolRuleRecord.channel_id.is_(None),
            )
        )
    ).all()
    return [_view(row) for row in _current(rows) if row.rule == "deny"]


async def gate_rules_for_trusted_tool(
    session: AsyncSession, *, tenant_id: uuid.UUID, tool_key: str
) -> list[AgentToolRule]:
    """Every `ask` row and channel `deny` row for `tool_key` in a tenant, whichever agent holds it.

    The rules a provider turn's call goes to the host call gate for, which reads the
    call's channel from its turn origin; an agent-wide `deny` is the backstop's
    (`deny_rules_for_trusted_tool`). One query on the tenant's rows for the key.
    """
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.tool_key.in_(_with_old_keys([tool_key])),
            )
        )
    ).all()
    return [
        _view(row)
        for row in _current(rows)
        if row.rule == "ask" or (row.rule == "deny" and row.channel_id is not None)
    ]


#: A tool name MA accepts in a toolset config, and a daimon tool name in practice.
_TOOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}")


def valid_tool_name(name: str) -> bool:
    """A plain tool name, or `*` (only meaningful as `daimon-mcp/*`)."""
    return name == WILDCARD_TOOL or _TOOL_NAME.fullmatch(name) is not None


async def daimon_rule_tools(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> frozenset[str]:
    """The daimon tools this agent has a non-null ask or deny rule on.

    Any scope, agent-wide or channel, any channel: a chat session names no
    channel until a call arrives, so the session asks on every tool any channel
    could restrict and the driver applies the rule that fits the call. One
    indexed read per bind. A row whose key is not `daimon-mcp/<tool>` is not
    daimon's and is not counted. `*` appears only for an agent-wide `deny` of
    `daimon-mcp/*` (`WILDCARD_TOOL`), the one wildcard that means something;
    any other `*` row is ignored. A name that is not a plain tool name becomes
    a toolset config MA would refuse, so it is logged and skipped.
    """
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.agent_id == agent_id,
                AgentToolRuleRecord.tool_key.startswith(f"{DAIMON_SERVER_NAME}/"),
            )
        )
    ).all()
    return daimon_rule_names((r.tool_key, r.rule, r.channel_id) for r in _current(rows))


def daimon_rule_names(rows: Iterable[tuple[str, str | None, str | None]]) -> frozenset[str]:
    """The daimon tools rules hold an ask or deny on (`daimon_rule_tools`), from each rule's
    `(tool_key, rule, channel_id)` as the current tool names see them. Shared with the
    Spaces read (`daimon.core.space_reads.rule_tools`)."""
    prefix = f"{DAIMON_SERVER_NAME}/"
    names: set[str] = set()
    for tool_key, rule, channel_id in rows:
        if rule not in ("ask", "deny") or not tool_key.startswith(prefix):
            continue
        # A rule still under a renamed tool's old key holds the tool by its new name.
        key = _NEW_KEY.get(tool_key, tool_key)
        name = key.removeprefix(prefix)
        if name == WILDCARD_TOOL:
            if rule != "deny" or channel_id is not None:
                continue
        elif not valid_tool_name(name):
            _log.warning("tool_safety.rule_name_skipped", tool=key[:160])
            continue
        names.add(name)
    # A new own tool asks wherever a tool it replaced would: Managed Agents pauses by
    # the name the model calls, and the decider applies the rule of the part called.
    names.update(new for new, olds in REPLACED_BY.items() if olds & names)
    return frozenset(names)


async def set_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    agent_name: str,
    tool_key: str,
    channel_id: str | None = None,
    server_url: str,
    rule: Rule | None,
    scope: Scope = "chat",
    set_by: str,
    actor: Subject,
    expected_revision: int | None = None,
) -> AgentToolRule:
    """Write a rule or tombstone and append history, serialized per tenant.

    `expected_revision=None` is an unconditional admin edit. For CAS, zero
    means no row yet. A clear of a missing row still writes revision one.
    """
    await _may_write(session, tenant_id, actor, AgentRef.of(agent_name), channel_id)
    _check(tool_key, server_url, rule, scope)
    await _lock(session, tenant_id)
    row = await session.scalar(
        select(AgentToolRuleRecord).where(
            AgentToolRuleRecord.tenant_id == tenant_id,
            AgentToolRuleRecord.agent_id == agent_id,
            AgentToolRuleRecord.tool_key == tool_key,
            AgentToolRuleRecord.channel_id.is_not_distinct_from(channel_id),
        )
    )
    return await _write(
        session,
        row,
        AgentToolRuleRecord(
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            tool_key=tool_key,
            channel_id=channel_id,
            server_url=server_url,
        ),
        rule=rule,
        scope=scope,
        set_by=set_by,
        expected_revision=expected_revision,
    )


async def get_space_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    tool_key: str,
    channel_id: str | None = None,
) -> AgentToolRule | None:
    """`get_rule` for the rule a Space holds (`set_space_rule`)."""
    row = await session.scalar(_space_row(tenant_id, space_id, tool_key, channel_id))
    return _view(row) if row is not None else None


async def set_space_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    tool_key: str,
    channel_id: str | None = None,
    server_url: str,
    rule: Rule | None,
    scope: Scope = "chat",
    set_by: str,
    actor: Subject,
    expected_revision: int | None = None,
) -> AgentToolRule:
    """`set_rule` for the rule a Space holds, with Spaces On: one row a Space, room and
    tool, whatever agent runs there. A new row names the Space's agent (`space_agents`),
    or its stand-in `space:<id>`, as the `spaces_stage_a` trigger would, so the release
    still reading by agent sees the same row."""
    mapped = await session.execute(
        select(SpaceAgent.ma_agent_id, SpaceAgent.agent_name).where(
            SpaceAgent.tenant_id == tenant_id, SpaceAgent.space_id == space_id
        )
    )
    agent = mapped.first()
    agent_id, agent_name = (agent[0], agent[1]) if agent else (f"space:{space_id}", "space")
    await _may_write(
        session, tenant_id, actor, AgentRef.of(agent_name) if agent else None, channel_id
    )
    _check(tool_key, server_url, rule, scope)
    await _lock(session, tenant_id)
    row = await session.scalar(_space_row(tenant_id, space_id, tool_key, channel_id))
    return await _write(
        session,
        row,
        AgentToolRuleRecord(
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            space_id=space_id,
            tool_key=tool_key,
            channel_id=channel_id,
            server_url=server_url,
        ),
        rule=rule,
        scope=scope,
        set_by=set_by,
        expected_revision=expected_revision,
    )


def _space_row(
    tenant_id: uuid.UUID, space_id: uuid.UUID, tool_key: str, channel_id: str | None
) -> Select[tuple[AgentToolRuleRecord]]:
    return select(AgentToolRuleRecord).where(
        AgentToolRuleRecord.tenant_id == tenant_id,
        AgentToolRuleRecord.space_id == space_id,
        AgentToolRuleRecord.tool_key == tool_key,
        AgentToolRuleRecord.channel_id.is_not_distinct_from(channel_id),
    )


async def _may_write(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    actor: Subject,
    agent: AgentRef | None,
    channel_id: str | None,
) -> None:
    action = (
        Action.SET_AGENT_TOOL_RULE if channel_id is None else Action.SET_CHANNEL_AGENT_TOOL_RULE
    )
    if not authorize(TenantAccessPolicy(), subject=actor, action=action):
        raise PermissionError("only an admin may edit its tool rules")
    decision = authorize(
        await load_access_policy(session, tenant_id=tenant_id),
        subject=actor,
        action=action,
        agent=agent,
        place=Place(channel_id=channel_id),
    )
    if not decision:
        raise PermissionError(
            SEALED_REFUSAL
            if decision.reason == "sealed_channel"
            else "only an admin may edit its tool rules"
        )
    if channel_id is not None and not channel_id:
        raise ValueError("channel_id must name a parent channel")


def _check(tool_key: str, server_url: str, rule: Rule | None, scope: Scope) -> None:
    server, separator, tool = tool_key.partition("/")
    if (
        not separator
        or not server
        or not tool
        or "/" in tool
        or not server_url
        # Only daimon's own names become tool settings in a session; a third
        # party's keep the shape-only check.
        or (server == DAIMON_SERVER_NAME and not valid_tool_name(tool))
    ):
        raise ValueError("tool_key must be exactly server/tool with a server URL")
    if rule not in (None, "allow", "ask", "deny") or scope not in ("chat", "chat_and_routines"):
        raise ValueError("invalid agent tool rule or scope")


async def _lock(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True)
    )


async def _write(
    session: AsyncSession,
    row: AgentToolRuleRecord | None,
    new: AgentToolRuleRecord,
    *,
    rule: Rule | None,
    scope: Scope,
    set_by: str,
    expected_revision: int | None,
) -> AgentToolRule:
    """Write `row` (None: `new`, not yet added) as `rule` and `scope`, after the revision
    check, and append its history."""
    revision = row.revision if row is not None else 0
    if expected_revision is not None and revision != expected_revision:
        raise StaleAgentToolRule(f"expected revision {expected_revision}, found {revision}")
    before_rule = row.rule if row is not None else None
    before_scope = row.scope if row is not None else None
    before_agent_name = row.agent_name if row is not None else None
    before_server_url = row.server_url if row is not None else None
    now = datetime.now(UTC)
    if row is None:
        row = new
        row.rule, row.scope, row.revision, row.set_by, row.set_at = rule, scope, 1, set_by, now
        session.add(row)
    else:
        row.agent_name = new.agent_name if new.space_id is None else row.agent_name
        row.server_url = new.server_url
        row.rule = rule
        row.scope = scope
        row.revision += 1
        row.set_by = set_by
        row.set_at = now
    session.add(
        AgentToolRuleHistoryRecord(
            tenant_id=row.tenant_id,
            agent_id=row.agent_id,
            space_id=row.space_id,
            tool_key=row.tool_key,
            channel_id=row.channel_id,
            revision=row.revision,
            set_by=set_by,
            set_at=now,
            before_rule=before_rule,
            before_scope=before_scope,
            before_agent_name=before_agent_name,
            before_server_url=before_server_url,
            after_rule=rule,
            after_scope=scope,
            after_agent_name=row.agent_name,
            after_server_url=row.server_url,
        )
    )
    await session.flush()
    return _view(row)


async def clear_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    agent_name: str,
    tool_key: str,
    channel_id: str | None = None,
    server_url: str,
    set_by: str,
    actor: Subject,
    expected_revision: int | None = None,
) -> AgentToolRule:
    return await set_rule(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        agent_name=agent_name,
        tool_key=tool_key,
        channel_id=channel_id,
        server_url=server_url,
        rule=None,
        set_by=set_by,
        actor=actor,
        expected_revision=expected_revision,
    )


async def copy_rules(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    source_agent_id: str,
    agent_id: str,
    agent_name: str,
    set_by: str,
) -> int:
    """Give a new copy every live rule its source has (agent-wide and per channel).

    The copy then runs no looser than its source. In the caller's transaction, for a
    copy that has no rules yet (it was just created); each row gets its history entry.
    Returns how many rules were copied.
    """
    await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True)
    )
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.agent_id == source_agent_id,
                AgentToolRuleRecord.rule.is_not(None),
            )
        )
    ).all()
    now = datetime.now(UTC)
    for row in rows:
        session.add(
            AgentToolRuleRecord(
                tenant_id=tenant_id,
                agent_id=agent_id,
                agent_name=agent_name,
                tool_key=row.tool_key,
                channel_id=row.channel_id,
                server_url=row.server_url,
                rule=row.rule,
                scope=row.scope,
                revision=1,
                set_by=set_by,
                set_at=now,
            )
        )
        session.add(
            AgentToolRuleHistoryRecord(
                tenant_id=tenant_id,
                agent_id=agent_id,
                tool_key=row.tool_key,
                channel_id=row.channel_id,
                revision=1,
                set_by=set_by,
                set_at=now,
                before_rule=None,
                before_scope=None,
                before_agent_name=None,
                before_server_url=None,
                after_rule=row.rule,
                after_scope=row.scope,
                after_agent_name=agent_name,
                after_server_url=row.server_url,
            )
        )
    await session.flush()
    return len(rows)
