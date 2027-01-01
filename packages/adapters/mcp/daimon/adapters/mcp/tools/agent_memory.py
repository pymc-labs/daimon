"""Memory tools for agents whose backend has no memory stores of its own.

Hidden unless the credential is a provider or self-hosted turn's (`HOST_MEMORY_TAG`); the
store is chosen from the credential and turn origin (`daimon.core.host_memory`).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.setup_target import require_turn_origin
from daimon.core.agent_chat_turns import conversation_of_scope
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.host_memory import (
    HOST_MEMORY_TAG,
    HostMemory,
    HostMemoryError,
    HostMemoryPlace,
    audience_memory_read_only,
    choose_store,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_resource import PRIVATE_SHARED_MEMORY_READ_ONLY
from daimon.core.memory_store import ANTHROPIC_MEMORY_UNAVAILABLE, keeps_daimon_memory
from daimon.core.provider_routine import routine_of_scope
from daimon.core.routines import mounts_personal_memory
from daimon.core.session_snapshot import private_chat_shared_memory_read_only
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.routines import get_routine
from daimon.core.turn_origin import origin_place
from daimon.core.workflows.place import BoundStep, bound_step
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError


@dataclass(frozen=True)
class MemoryTurn:
    """A turn whose memory tools work, whatever they are asked."""

    origin: TurnOriginRow
    daimon_memory: bool
    chat: conversations.AgentChatConversationRow | None
    step: BoundStep | None


async def memory_turn(
    runtime: McpRuntime, auth: AuthIdentity, origin_now: Callable[[], Awaitable[TurnOriginRow]]
) -> MemoryTurn:
    """The caller's turn, refused where its memory tools can do nothing: asked by each of them,
    and by the list a contained run gets."""
    # A hosted turn's routine reads memory under the rules below, by its own thread.
    if (auth.routine_id is not None and not auth.daimon_builtins) or auth.is_external_agent:
        raise ToolError("Memory tools need a conversation.")
    if not auth.anthropic_disabled and not auth.no_confirmation_surface:
        raise ToolError("Memory is not available for this agent.")
    origin = await origin_now()
    # One memory per agent: its record decides the store, never the reply's model.
    daimon_memory = keeps_daimon_memory(origin.responder_ma_agent_id)
    if not daimon_memory and not anthropic_configured(runtime.client):
        raise ToolError(ANTHROPIC_MEMORY_UNAVAILABLE)
    chat = None
    if (conversation_id := conversation_of_scope(origin.thread_id)) is not None:
        async with runtime.session_factory() as session:
            chat = await conversations.get(
                session, tenant_id=auth.tenant_id, conversation_id=conversation_id
            )
        if chat is None or chat.account_id != auth.account_id:
            raise ToolError("Memory is not available for this agent.")
    step = None
    if auth.workflow_run_id is not None or (
        auth.execution_id is not None and auth.routine_id is None
    ):
        # A workflow step reads memory as a Claude step mounts it (`agent_step.tools_of`): with
        # its granted built-ins or `memory: personal`, read-only.
        if auth.workflow_run_id is not None:
            async with runtime.session_factory() as session:
                step = await bound_step(
                    session,
                    tenant_id=auth.tenant_id,
                    run_id=auth.workflow_run_id,
                    execution_id=auth.execution_id,
                )
        if step is None:
            raise ToolError("Memory tools need a conversation.")
    # An agent chat reads memory as its Claude session mounts it: read-only, built-ins off.
    if (
        not origin.attended
        and not auth.host_builtins
        and chat is None
        and not (step is not None and step.personal)
    ):
        # Memory is a built-in on Claude too: off unattended unless policy allows it.
        raise ToolError("Memory is off when nobody is in the conversation.")
    return MemoryTurn(origin, daimon_memory, chat, step)


async def open_host_memory(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    origin_context_id: str,
    personal: bool,
) -> HostMemory:
    """The turn's memory store, refused where a Claude session would mount none."""
    turn = await memory_turn(
        runtime, auth, lambda: require_turn_origin(runtime, auth, origin_context_id)
    )
    origin, chat, step = turn.origin, turn.chat, turn.step
    feature_place = FeaturePlace.of(
        auth.tenant_id,
        origin.platform,
        origin.parent_channel_id,
        origin.thread_id,
        agent_id=origin.responder_ma_agent_id,
        backend="selfhosted" if auth.anthropic_disabled else None,
    )
    features = await resolve_features(
        runtime.session_factory,
        runtime.settings,
        feature_place,
        keys=("memory_shared", "memory_personal", "memory_channel", "dm_memory_read_only"),
    )
    is_dm = origin_place(origin) == "dm"
    read_only = (
        origin.memory_read_only is not False
        or (is_dm and features.on("dm_memory_read_only"))
        or chat is not None
        or step is not None
    )
    if is_dm and origin.platform == "discord":
        # The audience mode adds to the switch above: `on` makes a DM turn read-only.
        async with runtime.session_factory() as session:
            read_only = (
                await audience_memory_read_only(
                    session,
                    feature_place,
                    agent=origin.responder_name,
                    already_read_only=read_only,
                )
                or read_only
            )
    private_shared_read_only = (
        not personal
        and auth.hold is None
        and private_chat_shared_memory_read_only(channel_id=origin.parent_channel_id, is_dm=is_dm)
    )
    if personal and chat is not None and not chat.personal_memory:
        # Mounted only for a conversation opened with it (the hub's), as on Claude.
        raise ToolError("This conversation was started without personal memory.")
    routine_posts = False
    if (personal or (private_shared_read_only and not read_only)) and (
        routine_id := routine_of_scope(origin.thread_id)
    ) is not None:
        # As a Claude fire mounts it (`headless_runner`): only for a result nobody else sees.
        async with runtime.session_factory() as session:
            routine = await get_routine(session, routine_id, tenant_id=auth.tenant_id)
        routine_posts = routine is None or not mounts_personal_memory(routine)
    elif personal and step is not None:
        # A provider step's, as `HeadlessLaneTurn` mounts it: `memory: personal`, unposted.
        routine_posts = not (step.personal and mounts_personal_memory(step.subject))
    place = HostMemoryPlace(
        tenant_id=auth.tenant_id,
        agent_id=derive_agent_uuid(
            tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id
        ),
        agent_name=origin.responder_name,
        account_id=auth.account_id,
        hold=auth.hold,
        shared_thread=auth.requester_account_id is not None,
        read_only=read_only or private_shared_read_only,
        routine_posts=routine_posts,
        daimon_memory=turn.daimon_memory,
    )
    try:
        kind = choose_store(
            place,
            personal=personal,
            shared_on=features.on("memory_shared"),
            personal_on=features.on("memory_personal"),
            channel_on=features.on("memory_channel"),
        )
    except HostMemoryError as exc:
        raise ToolError(str(exc)) from exc
    read_only_message = None
    if kind == "shared" and private_shared_read_only and not read_only:
        read_only_message = PRIVATE_SHARED_MEMORY_READ_ONLY
        if features.on("memory_personal") and not (place.shared_thread or routine_posts):
            read_only_message += " Use personal memory for durable details about this person."
    return HostMemory(
        runtime.client,
        runtime.session_factory,
        place,
        kind,
        read_only_message=read_only_message,
        settings=runtime.settings,
    )


async def _open(
    ctx: Context, runtime: McpRuntime, origin_context_id: str, personal: bool
) -> HostMemory:
    return await open_host_memory(
        runtime, await _auth(ctx), origin_context_id=origin_context_id, personal=personal
    )


async def _answer(call: Awaitable[str]) -> str:
    try:
        return await call
    except HostMemoryError as exc:
        raise ToolError(str(exc)) from exc


def register_agent_memory_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    tags = {HOST_MEMORY_TAG}

    @mcp.tool(tags=tags)
    async def memory_view(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, path: str = "/", personal: bool = False
    ) -> str:
        """Read a memory file, or list the memory paths under a directory.

        Memory persists across conversations. `personal` selects the caller's own
        memory instead of the agent's shared memory. Shared memory is read-only in private chats.
        """
        memory = await _open(ctx, runtime, origin_context_id, personal)
        return await _answer(memory.view(path))

    @mcp.tool(tags=tags)
    async def memory_create(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, path: str, content: str, personal: bool = False
    ) -> str:
        """Save a new memory file at `path` (for example `/notes/project.md`).

        Shared memory is read-only in private chats. Use `personal=True` for durable
        details about this person when their personal memory is writable. Save shared
        team knowledge from a room where shared memory is writable.
        """
        memory = await _open(ctx, runtime, origin_context_id, personal)
        return await _answer(memory.create(path, content))

    @mcp.tool(tags=tags)
    async def memory_str_replace(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        origin_context_id: str,
        path: str,
        old_str: str,
        new_str: str,
        personal: bool = False,
    ) -> str:
        """Replace the one occurrence of `old_str` with `new_str` in a writable memory file."""
        memory = await _open(ctx, runtime, origin_context_id, personal)
        return await _answer(memory.str_replace(path, old_str, new_str))

    @mcp.tool(tags=tags)
    async def memory_delete(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str, path: str, personal: bool = False
    ) -> str:
        """Delete a file from writable memory."""
        memory = await _open(ctx, runtime, origin_context_id, personal)
        return await _answer(memory.delete(path))
