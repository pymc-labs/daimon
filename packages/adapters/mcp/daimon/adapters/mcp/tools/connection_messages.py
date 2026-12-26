"""Chat tool for the private messages of Connections: what a person gets, turn a kind off or on for
themselves, and, for an admin, who gets the kinds admins pick. The rules are the core's
(`daimon.core.connections.messages`); the tool works out who asks and words what changed.
Nobody's choice is changed but the asker's own: an unattended turn may not change it
(`never_tag` says why), and an admin never turns a kind back on for someone else.
"""

from __future__ import annotations

import uuid
from typing import Annotated

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools.connections import (
    _asker,  # pyright: ignore[reportPrivateUsage]
    _persons,  # pyright: ignore[reportPrivateUsage]
    _unknown,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.connections import messages
from daimon.core.connections.messages import Kind
from daimon.core.connections.model import Done, Refused
from daimon.core.stores.identity import find_platform_principal
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_OFF_HERE = "This team does not allow private messages from Daimon, so there are none to choose."
_NAME_A_KIND = "Say which kind of message."
_ONLY_THREE = "Only share requests, new and changed tools, and tasks with no owner are picked."


class Gets(BaseModel):
    kind: str
    name: str
    on: bool
    """Whether the person gets it now."""
    can_switch: bool
    """False for an admin kind they are not picked for."""


class Person(BaseModel):
    name: str
    turned_off: bool


class WhoGets(BaseModel):
    kind: str
    name: str
    people: list[Person]


class MessageSettings(BaseModel):
    you_get: list[Gets]
    who_gets: list[WhoGets] | None
    """Only for an admin: who gets each kind admins pick. Empty means nobody."""
    done: str | None = None


async def _accounts(
    runtime: McpRuntime, auth: AuthIdentity, said: tuple[str, ...]
) -> list[uuid.UUID]:
    """The accounts of the people named, as a share names them."""
    platform = auth.platform or ""
    found = await _persons(runtime, auth, platform, said)
    ids: list[uuid.UUID] = []
    async with runtime.session_factory() as session:
        for person in found:
            principal = await find_platform_principal(
                session, tenant_id=auth.tenant_id, platform=platform, external_id=person.user_id
            )
            if principal is None:
                raise ToolError(_unknown(platform))
            ids.append(principal.account_id)
    return ids


async def connection_messages_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    kind: Kind | None,
    on: bool | None,
    pick: tuple[str, ...],
    drop: tuple[str, ...],
) -> MessageSettings:
    deps, actor, _ = await _asker(runtime, auth)
    changing = on is not None or bool(pick) or bool(drop)
    if changing and kind is None:
        raise ToolError(_NAME_A_KIND)
    if (pick or drop) and not (kind is not None and messages.is_admin_kind(kind)):
        raise ToolError(_ONLY_THREE)
    picks, drops = await _accounts(runtime, auth, pick), await _accounts(runtime, auth, drop)
    said: list[str] = []
    async with runtime.session_factory.begin() as session:
        if not await messages.available(session, actor.person.tenant_id):
            raise ToolError(_OFF_HERE)
        if kind is not None and on is not None:
            said.append((await messages.turn(session, actor, kind, on=on)).text)
        if kind is not None and messages.is_admin_kind(kind):
            for account_id in picks:
                said.append(
                    _say(await messages.pick(session, deps.settings, actor, kind, account_id))
                )
            for account_id in drops:
                said.append(_say(await messages.drop(session, actor, kind, account_id)))
        shown = await messages.overview(session, actor)
    assert shown is not None, "checked above"
    return MessageSettings(
        you_get=[Gets(kind=m.kind, name=m.label, on=m.on, can_switch=m.shown) for m in shown.mine],
        who_gets=None
        if shown.who is None
        else [
            WhoGets(
                kind=row.kind,
                name=row.label,
                people=[Person(name=p.name, turned_off=p.off) for p in row.people],
            )
            for row in shown.who
        ],
        done=" ".join(said) or None,
    )


def _say(outcome: Done | Refused) -> str:
    if isinstance(outcome, Refused):
        raise ToolError(outcome.text)
    return outcome.text


def register_connection_message_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool()
    async def connection_messages(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        kind: Annotated[
            Kind | None,
            Field(
                description="share (requests to share), review (new and changed tools and "
                "skills), ownerless (tasks with no owner), answers (answers to the person's "
                "requests), routines (their own routines, watches and workflows)."
            ),
        ] = None,
        on: Annotated[
            bool | None, Field(description="Turn this kind on or off for the person asking.")
        ] = None,
        pick: Annotated[
            tuple[str, ...],
            Field(description="Admin only, for the first three kinds: admins who get it."),
        ] = (),
        drop: Annotated[
            tuple[str, ...],
            Field(description="Admin only, for the first three kinds: admins who stop getting it."),
        ] = (),
    ) -> MessageSettings:
        """Show which private messages about connections the person gets, and for an admin who gets
        the ones admins pick, or turn a kind off or on for the person themselves. Nobody else's own
        choice changes. Name people as in share_connection."""
        return await connection_messages_impl(
            runtime, await _auth(ctx), kind=kind, on=on, pick=pick, drop=drop
        )
