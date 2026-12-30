"""The caller's own data: what Daimon holds for them, and letting it go.

Every tool acts only on the person making the call. An agent's own key is refused, and a
change runs only on the person's card in chat.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._card import require_card
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.agent_coding_keys import revoke_coding_key
from daimon.core import profile
from daimon.core.connections import sign_in
from daimon.core.connections.model import Person
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError

_GONE = "Nothing like that is connected to this account."


@dataclass(frozen=True)
class MyConnection:
    kind: str
    label: str
    key: str


@dataclass(frozen=True)
class MyData:
    connections: list[MyConnection]
    memory_agents: list[profile.ErasableMemoryAgent]


@dataclass(frozen=True)
class MyDataChange:
    action: Literal["forgot_memory", "disconnected", "revoked_key"]
    removed: int


def _own(auth: AuthIdentity) -> None:
    if auth.is_external_agent or auth.hold is not None or auth.client:
        raise ToolError("This tool acts only on a person's own data.")


def _person(auth: AuthIdentity) -> Person:
    return Person(auth.tenant_id, auth.account_id, auth.platform or "", auth.platform_user_id or "")


def _uuid(raw: str) -> uuid.UUID:
    try:
        return uuid.UUID(raw)
    except ValueError:
        raise ToolError(_GONE) from None


async def _list_impl(runtime: McpRuntime, auth: AuthIdentity) -> MyData:
    _own(auth)
    subject = mcp_subject(auth)
    try:
        async with runtime.session_factory() as session:
            memory_agents = await profile.list_erasable_memory_agents(
                session,
                runtime.client,
                subject=subject,
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                records=runtime.session_factory,
            )
            connections = await profile.list_connections(
                session, subject=subject, tenant_id=auth.tenant_id, account_id=auth.account_id
            )
            signed_in = await sign_in.held(session, _person(auth))
    except DaimonError as err:
        raise ToolError(str(err)) from err
    return MyData(
        connections=[
            *(MyConnection(c.kind, c.label, "") for c in connections),
            *(MyConnection("connection", c.name, str(c.id)) for c in signed_in),
        ],
        memory_agents=memory_agents,
    )


async def _forget_impl(
    runtime: McpRuntime, auth: AuthIdentity, agent_id: str, origin_context_id: str | None = None
) -> MyDataChange:
    _own(auth)
    await require_card(
        runtime, auth, tool_name="remove_my_data", origin_context_id=origin_context_id
    )
    try:
        resolved_agent_id = uuid.UUID(agent_id)
    except ValueError:
        resolved_agent_id = derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=agent_id)
    try:
        async with runtime.session_factory.begin() as session:
            removed = await profile.forget_personal_memory(
                session,
                runtime.client,
                subject=mcp_subject(auth),
                tenant_id=auth.tenant_id,
                account_id=auth.account_id,
                agent_id=resolved_agent_id,
            )
    except DaimonError as err:
        raise ToolError(str(err)) from err
    return MyDataChange("forgot_memory", removed)


async def _disconnect_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    kind: Literal["microsoft", "slack", "connection"],
    key: str = "",
    origin_context_id: str | None = None,
) -> MyDataChange:
    _own(auth)
    await require_card(
        runtime, auth, tool_name="remove_my_data", origin_context_id=origin_context_id
    )
    subject = mcp_subject(auth)
    try:
        async with runtime.session_factory.begin() as session:
            if kind == "connection":
                person, wanted = _person(auth), _uuid(key)
                mine = [c for c in await sign_in.held(session, person) if c.id == wanted]
                count = sum([await sign_in.end(session, person, conn) for conn in mine])
            else:
                count = await profile.disconnect_token(
                    session,
                    subject=subject,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    kind=kind,
                )
    except DaimonError as err:
        raise ToolError(str(err)) from err
    if not count:
        raise ToolError(_GONE)
    return MyDataChange("disconnected", count)


def register_my_data_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_my_data(ctx: Context) -> MyData:  # pyright: ignore[reportUnusedFunction]
        """List your connected accounts, sign-ins and agents holding your own notes.
        The listed ids can be used with remove_my_data; note paths and contents are not shown."""
        return await _list_impl(runtime, await _auth(ctx))

    @mcp.tool
    async def remove_my_data(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        kind: Literal["memory", "microsoft", "slack", "connection", "coding_key"],
        origin_context_id: str,
        agent_id: str = "",
        key: str = "",
    ) -> MyDataChange:
        """Remove your own data: all your notes with an agent, a connected account,
        a sign-in to a connection or a coding key. For notes, pass an id from
        list_my_data.memory_agents as agent_id; use its connection kind or sign-in key. For a coding
        key, pass key; an admin also passes agent_id for another person's key."""
        auth = await _auth(ctx)
        if kind == "memory":
            if not agent_id:
                raise ToolError("agent_id is needed.")
            return await _forget_impl(runtime, auth, agent_id, origin_context_id)
        if kind == "coding_key":
            if not key:
                raise ToolError("key is needed.")
            await revoke_coding_key(runtime, auth, key, agent_id or None, origin_context_id)
            return MyDataChange("revoked_key", 1)
        return await _disconnect_impl(
            runtime,
            auth,
            kind=kind,
            key=key,
            origin_context_id=origin_context_id,
        )


__all__ = ["register_my_data_tools"]
