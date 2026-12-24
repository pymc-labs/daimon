"""Sessions tools: list / get / events.

``register_sessions_tools(mcp, runtime)`` wires the ``@mcp.tool`` closures for
this group; each closure delegates to a module-private ``_*_impl`` function
that can be unit-tested without a FastMCP Context.

Tenant scope: a session belongs to the caller's tenant iff its ``agent.id`` is
in ``{a.id for a in list_agents_by_tenant(...)}``. Cross-tenant ``get`` /
``events`` raise ``ToolError("conversation not found")`` — terse and identical for
unknown vs. forbidden so existence isn't leaked.
"""

from __future__ import annotations

import datetime
from typing import Any, Literal, cast

from anthropic.types.beta import BetaManagedAgentsSession
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.resource_ports import (
    list_session_events as list_events_page,
)
from daimon.adapters.mcp.resource_ports import (
    mcp_scope,
    retrieve_session,
    walk_sessions,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._agent_chat_safety import turn_status
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._pagination import Page
from daimon.adapters.mcp.tools._session_access import (
    require_session_outside_seals,
    session_belongs_to_caller,
    sessions_outside_seals,
)
from daimon.core.agent_chat_turns import handle_of
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag, list_agents_by_tenant
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_chat_conversations import AgentChatConversationRow
from daimon.core.turn_origin import redact_turn_origin_ids
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.events import Event
from mux.errors import ScopeViolation
from pydantic import BaseModel, ConfigDict


class SessionInfo(BaseModel):
    id: str
    agent_id: str
    agent_name: str
    title: str | None
    # Plain str, NOT Literal[...] — MA is free to ship a status value the
    # pinned SDK does not model (upstream-controlled value set).
    status: str
    created_at: datetime.datetime
    updated_at: datetime.datetime
    archived_at: datetime.datetime | None
    # Set with status "paused": what the caller must do for the turn to go on.
    hint: str | None = None

    @classmethod
    def from_ma(cls, s: BetaManagedAgentsSession) -> SessionInfo:
        return cls(
            id=s.id,
            agent_id=s.agent.id,
            agent_name=s.agent.name,
            title=s.title,
            status=s.status,
            created_at=s.created_at,
            updated_at=s.updated_at,
            archived_at=s.archived_at,
        )

    @classmethod
    def from_conversation(cls, row: AgentChatConversationRow) -> SessionInfo:
        """An agent chat conversation on another provider, under its `chat_` handle: idle
        once its turn ended, a failed turn's error as the hint."""
        running = row.status == "running"
        return cls(
            id=handle_of(row.id),
            agent_id=row.agent_id,
            agent_name=row.agent_name,
            title=row.title,
            status="running" if running else "idle",
            created_at=row.created_at,
            updated_at=row.updated_at,
            archived_at=row.archived_at,
            hint=None if running else row.error,
        )


class SessionEventOut(BaseModel):
    """Permissive projection of an MA session event for ``list_session_events``
    output.

    Deliberately NOT the SDK's ``BetaManagedAgentsSessionEvent`` discriminated
    union: the MA API emits event types a pinned SDK version does not model
    (e.g. ``session.thread_status_running`` / ``session.thread_status_idle``,
    present on every completed turn). Pinning the tool's OUTPUT schema to that
    union made FastMCP reject the whole transcript with an output-validation
    error. ``type`` is a plain ``str`` and unknown fields are preserved
    (``extra="allow"``) so new upstream event types pass through untouched
    instead of failing the read.

    Lives here (not in ``agent_chat.py``) because ``agent_chat.py`` already
    imports ``SessionInfo`` FROM this module — importing the other direction
    would create a cycle.
    """

    model_config = ConfigDict(extra="allow")

    id: str
    type: str
    # Heterogeneous per event kind (text/tool_use/thinking/image blocks on
    # agent.message; None on status events). Kept as raw JSON blocks rather than
    # the SDK's typed content union — the caller folds agent.message text itself.
    content: list[dict[str, Any]] | None = None

    @classmethod
    def from_event(cls, event: BaseModel) -> SessionEventOut:
        """An event as the model may read it: turn-origin ids redacted.

        An origin id proves a call comes from one live turn, and it sits in that turn's
        prompt and its tool calls. Another session's transcript must not hand it over.
        """
        raw = redact_turn_origin_ids(event.model_dump(mode="json"))
        return cls.model_validate(raw)

    @classmethod
    def from_journal(cls, event: Event) -> SessionEventOut | None:
        """A provider journal event as the Managed Agents event it stands for (a turn's end
        reads as `session.status_idle`); None for a streamed preview, which is no history."""
        if event.authority == "preview":
            return None
        at = (event.occurred_at or event.observed_at).isoformat()
        payload: dict[str, Any] = event.model_dump(mode="json")["payload"]
        content: object = payload.pop("content", None)
        kind = event.type
        if kind == "session.turn_ended":
            kind, payload["stop_reason"] = "session.status_idle", {"type": "end_turn"}
        raw: dict[str, Any] = {
            **payload,
            "id": event.id,
            "type": kind,
            "content": cast("list[Any]", content) if isinstance(content, list) else None,
            "created_at": at,
            "processed_at": at,
        }
        return cls.model_validate(redact_turn_origin_ids(raw))


def _session_belongs_to_caller(session: BetaManagedAgentsSession, auth: AuthIdentity) -> bool:
    """True for this account and, when agent-scoped, this executing agent.

    ``create_session`` stamps ``daimon_account`` on every session it opens
    (``core/sessions.py``), and the privacy deletion path already keys on it.
    Fail closed when the stamp is absent: an unstamped session predates the
    metadata and cannot be attributed, and a transcript is not something to
    hand over on a maybe.
    """
    executing = auth.chat_agent_id or auth.agent_id
    if executing is not None and executing != derive_agent_uuid(
        tenant_id=auth.tenant_id, ma_agent_id=session.agent.id
    ):
        return False
    return session_belongs_to_caller(session, auth)


async def _verify_caller_owns_session(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session_id: str,
    *,
    origin_context_id: str | None = None,
) -> BetaManagedAgentsSession:
    """Retrieve a session and assert this caller opened it.

    Tenant ownership is necessary but nowhere near sufficient: a session
    transcript can come from a private channel or a DM, so "same guild" is the
    wrong grain. Everyone in an install shares a tenant, so a tenant-only check
    let any member read any other member's transcript — bypassing the
    per-channel visibility the Discord read tools enforce.

    Deliberately not relaxed for admins. Manage Server is a permission over the
    server's configuration, not over other people's conversations.

    Raises ``ToolError("conversation not found")`` for every rejection — the same
    message used for a genuinely missing session, so neither existence nor
    ownership is leaked. A session of the caller's own that ran in a sealed
    channel is then refused unless ``origin_context_id`` names a turn inside
    that channel: the transcript holds everything the seal keeps in.
    """
    try:
        s = await retrieve_session(runtime.client, session_id, scope=mcp_scope(auth))
    except ScopeViolation:
        raise ToolError("conversation not found") from None
    tenant_agent_ids = {
        a.id
        for a in await list_agents_by_tenant(
            runtime.client, tenant_id=auth.tenant_id, records=runtime.session_factory
        )
    }
    if s.agent.id not in tenant_agent_ids:
        raise ToolError("conversation not found")
    if not _session_belongs_to_caller(s, auth):
        raise ToolError("conversation not found")
    await require_session_outside_seals(runtime, auth, s, origin_context_id=origin_context_id)
    return s


async def _list_sessions_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    page: str | None,
    agent_name: str | None,
    origin_context_id: str | None = None,
) -> list[SessionInfo]:
    if agent_name is not None:
        agent = await find_agent_by_daimon_tag(
            runtime.client,
            tenant_id=auth.tenant_id,
            name=agent_name,
            records=runtime.session_factory,
        )
        if agent is None:
            raise ToolError(f"agent {agent_name!r} not found")
        owned: list[BetaManagedAgentsSession] = []
        async for s in walk_sessions(
            runtime.client, agent_id=agent.id, page=page, scope=mcp_scope(auth)
        ):
            if _session_belongs_to_caller(s, auth):
                owned.append(s)
        visible = await sessions_outside_seals(
            runtime, auth, owned, origin_context_id=origin_context_id
        )
        return [SessionInfo.from_ma(s) for s in visible]

    # Unfiltered: drain across every tenant agent. Cross-agent cursors are
    # not coherent, so we ignore the caller's `page` arg in this branch.
    del page
    agents = await list_agents_by_tenant(
        runtime.client, tenant_id=auth.tenant_id, records=runtime.session_factory
    )
    owned_all: list[BetaManagedAgentsSession] = []
    for agent in agents:
        async for s in walk_sessions(runtime.client, agent_id=agent.id, scope=mcp_scope(auth)):
            if _session_belongs_to_caller(s, auth):
                owned_all.append(s)
    drained = [
        SessionInfo.from_ma(s)
        for s in await sessions_outside_seals(
            runtime, auth, owned_all, origin_context_id=origin_context_id
        )
    ]
    drained.sort(key=lambda r: r.created_at, reverse=True)
    return drained


async def _get_session_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session_id: str,
    origin_context_id: str | None = None,
) -> SessionInfo:
    s = await _verify_caller_owns_session(
        runtime, auth, session_id, origin_context_id=origin_context_id
    )
    info = SessionInfo.from_ma(s)
    # A read: reports a pause on tool confirmations, never answers one.
    paused = await turn_status(runtime, auth, s)
    if paused is not None:
        status, hint = paused
        return info.model_copy(update={"status": status, "hint": hint})
    return info


async def _list_session_events_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session_id: str,
    page: str | None,
    limit: int | None,
    order: Literal["asc", "desc"] | None,
    origin_context_id: str | None = None,
) -> Page[SessionEventOut]:
    await _verify_caller_owns_session(
        runtime, auth, session_id, origin_context_id=origin_context_id
    )
    list_kwargs: dict[str, Any] = {}
    if page is not None:
        list_kwargs["page"] = page
    if limit is not None:
        list_kwargs["limit"] = limit
    if order is not None:
        list_kwargs["order"] = order
    cursor = await list_events_page(
        runtime.client, session_id, query=list_kwargs, scope=mcp_scope(auth)
    )
    return Page[SessionEventOut](
        items=[SessionEventOut.from_event(event) for event in cursor.data],
        next_page=cursor.next_page,
    )


def register_sessions_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_sessions(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        page: str | None = None,
        agent_name: str | None = None,
        origin_context_id: str | None = None,
    ) -> list[SessionInfo]:
        """List your sessions in the tenant pool. ``agent_name`` narrows to one agent.

        Conversations from a sealed channel are listed only when
        ``origin_context_id`` is this turn's origin inside that channel.
        """
        return await _list_sessions_impl(
            runtime, await _auth(ctx), page, agent_name, origin_context_id
        )

    @mcp.tool
    async def get_session(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, session_id: str, origin_context_id: str | None = None
    ) -> SessionInfo:
        """Look up one of your sessions by id (tenant-scoped).

        ``status`` ``paused`` means the turn waits on tool confirmations;
        ``hint`` says who can let it go on. List tools report the provider's
        own status, so a paused turn lists as ``idle``.

        A conversation from a sealed channel is refused unless
        ``origin_context_id`` is this turn's origin inside that channel.
        """
        return await _get_session_impl(runtime, await _auth(ctx), session_id, origin_context_id)

    @mcp.tool
    async def list_session_events(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        session_id: str,
        page: str | None = None,
        limit: int | None = None,
        order: Literal["asc", "desc"] | None = None,
        origin_context_id: str | None = None,
    ) -> Page[SessionEventOut]:
        """List events for one of your sessions (SDK pass-through, single page).

        A conversation from a sealed channel is refused unless
        ``origin_context_id`` is this turn's origin inside that channel.
        """
        return await _list_session_events_impl(
            runtime, await _auth(ctx), session_id, page, limit, order, origin_context_id
        )
