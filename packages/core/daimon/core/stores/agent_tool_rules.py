"""Tenant-scoped agent tool rules. Callers own and commit write transactions."""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Collection, Hashable, Iterable, Sequence
from datetime import UTC, datetime
from typing import Literal, Protocol

import structlog
from daimon.core._models import AgentToolRuleHistoryRecord, AgentToolRuleRecord, Tenant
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
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import ColumnElement, Select, Uuid, func, or_, select, update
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


class RuleRecord(Protocol):
    @property
    def tenant_id(self) -> uuid.UUID: ...
    @property
    def agent_id(self) -> str: ...
    @property
    def channel_id(self) -> str | None: ...
    @property
    def tool_key(self) -> str: ...
    @property
    def server_url(self) -> str: ...
    @property
    def rule(self) -> str | None: ...
    @property
    def scope(self) -> str: ...


def current_rows[R, P: Hashable](
    rows: Iterable[R], *, key: Callable[[R], tuple[P, str]]
) -> list[R]:
    keyed = [(key(row), row) for row in rows]
    held = {k for k, _ in keyed}
    return [
        row
        for (place, name), row in keyed
        if (new := _NEW_KEY.get(name)) is None or (place, new) not in held
    ]


def current_agent_rows[Record: RuleRecord | AgentToolRuleRecord](
    rows: Iterable[Record],
) -> list[Record]:
    """`rows` as the current tool names see them.

    A rule stored under a renamed tool's old key stands for the tool until the same
    agent and place has a row under the new key, set or cleared. So a deny written
    before the rename keeps denying on both releases, and an admin's later change
    under the new name is the one that counts. The two keys are not kept in step after
    the migration copies them: a change the older release makes under the old key
    during a deploy is not seen once the new key has a row. `rows` must hold both
    keys, whatever their rule, for the places being judged.
    """
    return current_rows(
        rows, key=lambda row: ((row.tenant_id, row.agent_id, row.channel_id), row.tool_key)
    )


class StaleAgentToolRule(Exception):
    """The rule revision changed since the caller read it."""


class AgentToolRule(BaseModel):
    id: int = Field(default=0, exclude=True)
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


class StoredAgentToolRule(AgentToolRule):
    model_config = ConfigDict(frozen=True)

    space_id: uuid.UUID | None


class AgentToolRuleChange(BaseModel):
    """One change to a tool rule, as `agent_tool_rule_history` keeps it."""

    agent_name: str
    tool_key: str
    server_url: str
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
            server_url=row.after_server_url,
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
        id=row.id,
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
    return [_view(row) for row in current_agent_rows(rows)]


_STORED_RULE_COLUMNS = (
    AgentToolRuleRecord.tenant_id,
    AgentToolRuleRecord.space_id,
    AgentToolRuleRecord.agent_id,
    AgentToolRuleRecord.agent_name,
    AgentToolRuleRecord.tool_key,
    AgentToolRuleRecord.channel_id,
    AgentToolRuleRecord.server_url,
    AgentToolRuleRecord.rule,
    AgentToolRuleRecord.scope,
    AgentToolRuleRecord.revision,
    AgentToolRuleRecord.set_by,
    AgentToolRuleRecord.set_at,
)


async def list_stored_rules(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[StoredAgentToolRule]:
    """Include both saved aliases and tombstones with their original placement."""
    row = AgentToolRuleRecord
    query = select(*_STORED_RULE_COLUMNS).where(row.tenant_id == tenant_id).order_by(row.id)
    with session.no_autoflush:
        rows = (await session.execute(query)).mappings()
    return [StoredAgentToolRule.model_validate(saved) for saved in rows]


async def get_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    channel_id: str | None = None,
) -> AgentToolRule | None:
    row = await session.scalar(_agent_key(tenant_id, agent_id, tool_key, channel_id))
    return _view(row) if row is not None else None


def _agent_key(
    tenant_id: uuid.UUID, agent_id: str, tool_key: str, channel_id: str | None
) -> Select[tuple[AgentToolRuleRecord]]:
    row = AgentToolRuleRecord
    return select(row).where(
        row.tenant_id == tenant_id,
        row.agent_id == agent_id,
        row.tool_key == tool_key,
        row.channel_id.is_not_distinct_from(channel_id),
    )


async def get_space_rule(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    space_id: uuid.UUID,
    tool_key: str,
    channel_id: str | None = None,
) -> StoredAgentToolRule | None:
    row = AgentToolRuleRecord
    query = select(*_STORED_RULE_COLUMNS).where(
        row.tenant_id == tenant_id,
        row.space_id == space_id,
        row.tool_key == tool_key,
        row.channel_id.is_not_distinct_from(channel_id),
    )
    with session.no_autoflush:
        held = (await session.execute(query)).mappings().one_or_none()
    return StoredAgentToolRule.model_validate(held) if held is not None else None


async def rule_writer_space(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> uuid.UUID | None:
    return await session.scalar(select(func.space_of_rule_agent(tenant_id, agent_id, type_=Uuid())))


def _call_channels(channel_id: str | None) -> tuple[str | None, ...]:
    return (None,) if channel_id is None else (None, channel_id)


def call_matches[Record: RuleRecord | AgentToolRuleRecord](
    rows: Sequence[Record],
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    server_url: str,
    channel_id: str | None = None,
) -> tuple[Record, ...]:
    keys = _with_old_keys((tool_key,))
    channels = _call_channels(channel_id)
    candidates = [
        row
        for row in rows
        if row.tenant_id == tenant_id
        and row.agent_id == agent_id
        and row.tool_key in keys
        and row.channel_id in channels
    ]
    return tuple(
        row
        for row in current_agent_rows(candidates)
        if row.server_url == server_url and row.rule is not None
    )


def resolve_call(
    matches: Iterable[RuleRecord | AgentToolRuleRecord],
) -> ResolvedAgentToolRule | None:
    resolved: ResolvedAgentToolRule | None = None
    for row in matches:
        resolved = stricter_agent_tool_rule(
            resolved, ResolvedAgentToolRule.model_validate({"rule": row.rule, "scope": row.scope})
        )
    return resolved


async def get_for_call(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    tool_key: str,
    server_url: str,
    channel_id: str | None = None,
) -> ResolvedAgentToolRule | None:
    row = AgentToolRuleRecord
    rooms = _call_channels(channel_id)
    rows = (
        await session.scalars(
            select(row).where(
                row.tenant_id == tenant_id,
                row.agent_id == agent_id,
                row.tool_key.in_(_with_old_keys((tool_key,))),
                or_(
                    row.channel_id.is_(None),
                    *(row.channel_id == room for room in rooms if room is not None),
                ),
            )
        )
    ).all()
    return resolve_call(
        call_matches(
            rows,
            tenant_id=tenant_id,
            agent_id=agent_id,
            tool_key=tool_key,
            server_url=server_url,
            channel_id=channel_id,
        )
    )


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
    key still stands for it (`current_agent_rows`), then left out. A deny holds in every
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
    return [_view(row) for row in current_agent_rows(rows) if row.rule == "deny"]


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
        for row in current_agent_rows(rows)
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
    prefix = f"{DAIMON_SERVER_NAME}/"
    rows = (
        await session.scalars(
            select(AgentToolRuleRecord).where(
                AgentToolRuleRecord.tenant_id == tenant_id,
                AgentToolRuleRecord.agent_id == agent_id,
                AgentToolRuleRecord.tool_key.startswith(prefix),
            )
        )
    ).all()
    names: set[str] = set()
    for row in current_agent_rows(rows):
        if row.rule not in ("ask", "deny"):
            continue
        # A rule still under a renamed tool's old key holds the tool by its new name.
        key = _NEW_KEY.get(row.tool_key, row.tool_key)
        name = key.removeprefix(prefix)
        if name == WILDCARD_TOOL:
            if row.rule != "deny" or row.channel_id is not None:
                continue
        elif not valid_tool_name(name):
            _log.warning("tool_safety.rule_name_skipped", tool=key[:160])
            continue
        names.add(name)
    # A new own tool asks wherever a tool it replaced would: Managed Agents pauses by
    # the name the model calls, and the decider applies the rule of the part called.
    names.update(new for new, olds in REPLACED_BY.items() if olds & names)
    return frozenset(names)


async def validate_rule_edit(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    tool_key: str,
    channel_id: str | None,
    server_url: str,
    rule: Rule | None,
    scope: Scope,
    actor: Subject,
) -> None:
    """Check authorization and inputs on a clean session without flushing or locking."""
    # Even inside no_autoflush, the policy's shadow read can flush when it starts a savepoint.
    if session.new or session.dirty or session.deleted:
        raise ValueError("Rule edit validation requires a session without pending changes.")
    await _check_rule_edit(
        session,
        tenant_id=tenant_id,
        agent_name=agent_name,
        tool_key=tool_key,
        channel_id=channel_id,
        server_url=server_url,
        rule=rule,
        scope=scope,
        actor=actor,
    )


async def _check_rule_edit(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    tool_key: str,
    channel_id: str | None,
    server_url: str,
    rule: Rule | None,
    scope: Scope,
    actor: Subject,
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
        agent=AgentRef.of(agent_name),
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
    refresh_actor: Callable[[AsyncSession], Awaitable[Subject]] | None = None,
) -> AgentToolRule:
    """Write a rule or tombstone and append history, serialized per tenant.

    `expected_revision=None` is an unconditional admin edit. For CAS, zero
    means no row yet. A clear of a missing row still writes revision one.
    """
    await _check_rule_edit(
        session,
        tenant_id=tenant_id,
        agent_name=agent_name,
        tool_key=tool_key,
        channel_id=channel_id,
        server_url=server_url,
        rule=rule,
        scope=scope,
        actor=actor,
    )
    await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True)
    )
    row = await session.scalar(_agent_key(tenant_id, agent_id, tool_key, channel_id))
    revision = row.revision if row is not None else 0
    if expected_revision is not None and revision != expected_revision:
        raise StaleAgentToolRule(f"expected revision {expected_revision}, found {revision}")
    if refresh_actor is not None:
        current = await refresh_actor(session)
        if current.platform_user_id != set_by:
            raise PermissionError("the approving account changed")
        await _check_rule_edit(
            session,
            tenant_id=tenant_id,
            agent_name=agent_name,
            tool_key=tool_key,
            channel_id=channel_id,
            server_url=server_url,
            rule=rule,
            scope=scope,
            actor=current,
        )
    before_rule = row.rule if row is not None else None
    before_scope = row.scope if row is not None else None
    before_agent_name = row.agent_name if row is not None else None
    before_server_url = row.server_url if row is not None else None
    now = datetime.now(UTC)
    if row is None:
        row = AgentToolRuleRecord(
            tenant_id=tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            tool_key=tool_key,
            channel_id=channel_id,
            server_url=server_url,
            rule=rule,
            scope=scope,
            revision=1,
            set_by=set_by,
            set_at=now,
        )
        session.add(row)
    else:
        row.agent_name = agent_name
        row.server_url = server_url
        row.rule = rule
        row.scope = scope
        row.revision += 1
        row.set_by = set_by
        row.set_at = now
    session.add(
        AgentToolRuleHistoryRecord(
            tenant_id=tenant_id,
            agent_id=agent_id,
            tool_key=tool_key,
            channel_id=channel_id,
            revision=row.revision,
            set_by=set_by,
            set_at=now,
            before_rule=before_rule,
            before_scope=before_scope,
            before_agent_name=before_agent_name,
            before_server_url=before_server_url,
            after_rule=rule,
            after_scope=scope,
            after_agent_name=agent_name,
            after_server_url=server_url,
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


async def follow_server(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    server_name: str,
    old_url: str,
    new_url: str,
) -> None:
    """The agent's server `server_name` answers at another address now (`connections.move`): its
    rules, which hold for one address, hold for that one. No rule changes, so no history."""
    await session.execute(
        update(AgentToolRuleRecord)
        .where(
            AgentToolRuleRecord.tenant_id == tenant_id,
            AgentToolRuleRecord.agent_id == agent_id,
            AgentToolRuleRecord.tool_key.startswith(f"{server_name}/", autoescape=True),
            AgentToolRuleRecord.server_url == old_url,
        )
        .values(server_url=new_url)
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
    rows = await _live_rules(session, tenant_id, AgentToolRuleRecord.agent_id == source_agent_id)
    for row in rows:
        _add_copy(
            session, row, agent_id=agent_id, agent_name=agent_name, tool_key=row.tool_key,
            set_by=set_by,
        )  # fmt: skip
    await session.flush()
    return len(rows)


async def copy_server_rules(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    server: str,
    server_url: str,
    to: str,
    set_by: str,
) -> int:
    """Give the server at `server_url` that agents called `server` the same rules under the name
    `to`, which has none yet (`rule_servers`). The old ones stay, for an agent that still has a
    server of that name. In the caller's transaction."""
    rows = await _live_rules(
        session,
        tenant_id,
        AgentToolRuleRecord.tool_key.startswith(f"{server}/", autoescape=True),
        AgentToolRuleRecord.server_url == server_url,
    )
    for row in rows:
        _add_copy(
            session, row, agent_id=row.agent_id, agent_name=row.agent_name,
            tool_key=f"{to}/{row.tool_key.partition('/')[2]}", set_by=set_by,
        )  # fmt: skip
    await session.flush()
    return len(rows)


async def rule_servers(session: AsyncSession, *, tenant_id: uuid.UUID) -> set[str]:
    """Every server name a rule of the workspace is kept under."""
    keys = await session.scalars(
        select(AgentToolRuleRecord.tool_key)
        .where(AgentToolRuleRecord.tenant_id == tenant_id)
        .distinct()
    )
    return {key.partition("/")[0] for key in keys}


async def _live_rules(
    session: AsyncSession, tenant_id: uuid.UUID, *which: ColumnElement[bool]
) -> Sequence[AgentToolRuleRecord]:
    await session.scalar(
        select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True)
    )
    found = await session.scalars(
        select(AgentToolRuleRecord).where(
            AgentToolRuleRecord.tenant_id == tenant_id,
            AgentToolRuleRecord.rule.is_not(None),
            *which,
        )
    )
    return found.all()


def _add_copy(
    session: AsyncSession,
    row: AgentToolRuleRecord,
    *,
    agent_id: str,
    agent_name: str,
    tool_key: str,
    set_by: str,
) -> None:
    now = datetime.now(UTC)
    session.add(
        AgentToolRuleRecord(
            tenant_id=row.tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            tool_key=tool_key,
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
            tenant_id=row.tenant_id,
            agent_id=agent_id,
            tool_key=tool_key,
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
