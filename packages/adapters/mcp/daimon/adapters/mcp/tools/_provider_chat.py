"""Agent chat with an agent on a provider other than Claude, for agent keys and the hub.

A `chat_` handle is a conversation of the process's `AgentChats`; a `thread_` handle is
one of the agent's chat threads on that provider, which only a hub read opens. Both are
checked as a Managed Agents session is (`session_belongs_to_caller`, the seals), on a
stamp built from where they run.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._pagination import Page
from daimon.adapters.mcp.tools._session_access import (
    hub_access_mode,
    hub_admin,
    require_session_outside_seals,
    session_belongs_to_caller,
    sessions_outside_seals,
)
from daimon.adapters.mcp.tools.sessions import SessionEventOut, SessionInfo
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.agent_chat_turns import (
    AgentChats,
    ChatCaller,
    conversation_of,
    conversation_of_scope,
    handle_of,
)
from daimon.core.authz import Surface
from daimon.core.billing import BillingConfig
from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT, MA_METADATA_KEY_SEALED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.session_seal import origin_stamp, seal_ids_from_value
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.agent_chat_conversations import AgentChatConversationRow
from daimon.core.stores.identity import list_platform_principals_for_account
from daimon.core.stores.mux_state import AgentThread
from fastmcp.exceptions import ToolError
from mux.contracts.config import DEFAULT_BACKEND

THREAD_PREFIX = "thread_"
NOT_FOUND = "conversation not found"
READ_ONLY = (
    "This conversation runs in chat: it can be read here, not continued. "
    "Answer it in chat. Nothing was sent."
)
NO_PERSON = (
    "This agent runs on another provider, and this caller has no chat account to run it as. "
    "Nothing was started."
)
# Enough for any one conversation a caller pages through; older events are not listed.
_MAX_EVENTS = 5000


def install(runtime: McpRuntime, billing_config: BillingConfig | None) -> None:
    """Give `runtime` its agent chat engine, once, when the first chat tools register."""
    if runtime.agent_chats is not None:
        return
    from daimon.core.turn.deps import build_turn_deps

    deps = build_turn_deps(
        runtime.settings,
        runtime.client,
        runtime.session_factory,
        deployment_default=runtime.deployment_default,
        resolver_cache=runtime.resolver_cache,
        billing_config=billing_config,
    )
    object.__setattr__(runtime, "agent_chats", AgentChats(deps))


def engine(runtime: McpRuntime) -> AgentChats:
    if runtime.agent_chats is None:
        raise ToolError("Agent chat with this agent is not set up on this server.")
    return runtime.agent_chats


async def runs_elsewhere(runtime: McpRuntime, auth: AuthIdentity, ma_agent_id: str) -> bool:
    """Whether the agent's backend is a provider other than Claude."""
    async with runtime.session_factory() as db:
        revision = await agent_backends.current(
            db, auth.tenant_id, derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=ma_agent_id)
        )
    return revision is not None and revision.backend != DEFAULT_BACKEND


async def caller(runtime: McpRuntime, auth: AuthIdentity) -> ChatCaller:
    """The caller's own account on its platform; a caller with no person behind it runs as
    its account's chat identity and is not charged."""
    platform, external = auth.platform, auth.platform_user_id
    if platform is None or external is None:
        async with runtime.session_factory() as db:
            principals = await list_platform_principals_for_account(db, account_id=auth.account_id)
        if not principals:
            raise ToolError(NO_PERSON)
        platform, external = principals[0].platform, principals[0].external_id
    return ChatCaller(
        tenant_id=auth.tenant_id,
        platform=platform,
        external_user_id=external,
        channel_id=token_channel_id(auth),
        # A hub admin is pin-exempt on the hub, as at `_admit`.
        surface=Surface.HUB if hub_admin() else Surface.AGENT_CHAT,
        billing_exempt="mcp-internal-caller" if auth.platform_user_id is None else None,
        role=auth.role,
        role_ids=auth.verified_role_ids,
    )


@dataclass(frozen=True)
class _Stamp:
    """Where a conversation runs, in the metadata a session's seal checks read."""

    id: str
    metadata: Mapping[str, str] | None


def _stamp(handle: str, account: str, channel_id: str, thread_id: str | None, seal: str) -> _Stamp:
    metadata = {MA_METADATA_KEY_ACCOUNT: account}
    # A conversation's own scope is no channel: it carries no channel content.
    if not channel_id.startswith(CHANNEL_SCOPE_PREFIX):
        metadata |= origin_stamp(channel_id=channel_id, thread_id=thread_id)
    if seal:
        metadata[MA_METADATA_KEY_SEALED] = seal
    return _Stamp(handle, metadata)


def _conversation_stamp(handle: str, row: AgentChatConversationRow) -> _Stamp:
    return _stamp(handle, str(row.account_id), row.channel_id, None, row.seal_ids)


def _thread_stamp(handle: str, thread: AgentThread) -> _Stamp:
    return _stamp(handle, thread.account_id or "", thread.channel_id, thread.thread_id, "")


async def conversation(
    runtime: McpRuntime, auth: AuthIdentity, handle: str
) -> AgentChatConversationRow:
    """The `chat_` conversation of the caller's agent it may reach, else `NOT_FOUND`."""
    conversation_id = conversation_of(handle)
    row = (
        await engine(runtime).get(auth.tenant_id, conversation_id)
        if conversation_id is not None
        else None
    )
    if (
        row is None
        or auth.agent_id is None
        or derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=row.agent_id) != auth.agent_id
    ):
        raise ToolError(NOT_FOUND)
    stamp = _conversation_stamp(handle, row)
    if not session_belongs_to_caller(stamp, auth):
        raise ToolError(NOT_FOUND)
    await require_session_outside_seals(runtime, auth, stamp)
    return row


def owned(row: AgentChatConversationRow, auth: AuthIdentity) -> AgentChatConversationRow:
    """Only its own account drives a conversation; anyone else reads it at most."""
    if row.account_id != auth.account_id:
        raise ToolError(NOT_FOUND)
    return row


async def thread(runtime: McpRuntime, auth: AuthIdentity, handle: str) -> AgentThread:
    """The agent's chat thread a hub read may open, else `NOT_FOUND`; read-only."""
    mode = hub_access_mode()
    if mode == "continue":
        raise ToolError(READ_ONLY)
    if mode is None or auth.agent_id is None or not handle.startswith(THREAD_PREFIX):
        raise ToolError(NOT_FOUND)
    async with runtime.session_factory() as db:
        found = await mux_state.agent_threads(
            db,
            tenant_id=auth.tenant_id,
            agent_id=auth.agent_id,
            session_id=handle.removeprefix(THREAD_PREFIX),
        )
    found = [t for t in found if conversation_of_scope(t.thread_id) is None]
    if not found or not session_belongs_to_caller(_thread_stamp(handle, found[0]), auth):
        raise ToolError(NOT_FOUND)
    await require_session_outside_seals(runtime, auth, _thread_stamp(handle, found[0]))
    return found[0]


def thread_info(thread: AgentThread, agent_id: str, agent_name: str) -> SessionInfo:
    return SessionInfo(
        id=THREAD_PREFIX + thread.session_id,
        agent_id=agent_id,
        agent_name=agent_name,
        title=None,
        status="idle",
        created_at=thread.created_at,
        updated_at=thread.last_appended_at,
        archived_at=None,
    )


async def listed(
    runtime: McpRuntime, auth: AuthIdentity, *, agent_id: str, agent_name: str
) -> list[SessionInfo]:
    """The caller's conversations with the agent and, in a hub read, the agent's chat
    threads it may read, outside the seals."""
    async with runtime.session_factory() as db:
        rows = await conversations.list_owned(
            db, tenant_id=auth.tenant_id, account_id=auth.account_id, agent_id=agent_id
        )
        threads = (
            await mux_state.agent_threads(db, tenant_id=auth.tenant_id, agent_id=auth.agent_id)
            if hub_access_mode() == "read" and auth.agent_id is not None
            else []
        )
    chats = {handle_of(row.id): row for row in rows}
    stamps = [_conversation_stamp(handle, row) for handle, row in chats.items()]
    by_thread = {
        THREAD_PREFIX + t.session_id: t
        for t in threads
        if conversation_of_scope(t.thread_id) is None
    }
    stamps += [
        stamp
        for handle, t in by_thread.items()
        if session_belongs_to_caller(stamp := _thread_stamp(handle, t), auth)
    ]
    return [
        SessionInfo.from_conversation(chats[s.id])
        if s.id in chats
        else thread_info(by_thread[s.id], agent_id, agent_name)
        for s in await sessions_outside_seals(runtime, auth, stamps)
    ]


async def journal(runtime: McpRuntime, session_id: str | None) -> list[SessionEventOut]:
    """A provider session's history as Managed Agents events, oldest first."""
    if session_id is None:
        return []
    async with runtime.session_factory() as db:
        events = await mux_state.read_events(db, session_id, after=-1, limit=_MAX_EVENTS)
    return [out for event in events if (out := SessionEventOut.from_journal(event)) is not None]


def page_of(
    events: list[SessionEventOut],
    *,
    page: str | None,
    limit: int | None,
    order: Literal["asc", "desc"] | None,
    created_at_gte: str | None = None,
    types: list[str] | None = None,
) -> Page[SessionEventOut]:
    """One page of `events`, filtered as the Managed Agents listing is; `page` is an offset."""
    since = _when(created_at_gte) if created_at_gte is not None else None
    kept = [
        e
        for e in events
        if (types is None or e.type in types)
        and (since is None or (_when((e.model_extra or {}).get("created_at")) or since) >= since)
    ]
    if order == "desc":
        kept.reverse()
    start = int(page) if page is not None and page.isdigit() else 0
    end = start + (limit or 100)
    return Page[SessionEventOut](
        items=kept[start:end], next_page=str(end) if end < len(kept) else None
    )


def _when(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def newest_turn(events: list[SessionEventOut]) -> tuple[tuple[str, str], ...]:
    """(event id, text) of what the agent said since the newest turn's own message."""
    start = 0
    for index, event in enumerate(events):
        if event.type == "user.message" and (event.model_extra or {}).get("mode") != "steer":
            start = index + 1
    said: list[tuple[str, str]] = []
    for event in events[start:]:
        if event.type != "agent.message":
            continue
        text = "\n".join(
            str(block["text"])
            for block in (event.content or [])
            if block.get("type") == "text" and block.get("text") is not None
        )
        if text:
            said.append((event.id, text))
    return tuple(said)


def seal_of(row: AgentChatConversationRow) -> frozenset[str]:
    return seal_ids_from_value(row.seal_ids)


def started(row: AgentChatConversationRow) -> dict[str, str]:
    """`start_turn`'s three keys for the conversation's latest turn."""
    at = row.turn_started_at or datetime.now(UTC)
    return {
        "handle": handle_of(row.id),
        "turn_event_id": row.turn_id or "",
        "turn_started_at": at.isoformat(),
    }
