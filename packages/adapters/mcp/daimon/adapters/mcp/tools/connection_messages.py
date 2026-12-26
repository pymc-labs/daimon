"""Chat tools for the private messages about connections and publish requests: what a person
gets, turned off or on for themselves, and, for an admin, who gets the kinds admins pick. The
rules are the core's (`daimon.core.connections.messages`); the tools work out who asks and word
what changed. An unattended turn changes nobody's choice (`never_tag` says why), and an admin
picks people only on their own press.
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
from daimon.core.connections.manage_card import WHICH_ADMINS
from daimon.core.connections.messages import AdminKind, Kind
from daimon.core.connections.model import ADMIN_ONLY, Done, Refused
from daimon.core.connections.people import with_asker
from daimon.core.stores.identity import find_platform_principal
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, Field

_OFF_HERE = "This team does not allow private messages from Daimon, so there are none to choose."
_NAME_A_KIND = "Say which kind of message."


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
    """The accounts of the admins named, as a share names people."""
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
    runtime: McpRuntime, auth: AuthIdentity, *, kind: Kind | None, on: bool | None
) -> MessageSettings:
    _, actor, _ = await _asker(runtime, auth)
    if on is not None and kind is None:
        raise ToolError(_NAME_A_KIND)
    done: str | None = None
    async with runtime.session_factory.begin() as session:
        if not await messages.available(session, actor.person.tenant_id):
            raise ToolError(_OFF_HERE)
        if kind is not None and on is not None:
            done = _say(await messages.turn(session, actor, kind, on=on))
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
        done=done,
    )


async def pick_message_admins_impl(
    runtime: McpRuntime, auth: AuthIdentity, *, kind: AdminKind, people: tuple[str, ...], stop: bool
) -> str:
    deps, actor, _ = await _asker(runtime, auth, card="pick_message_admins")
    if not actor.admin:
        raise ToolError(ADMIN_ONLY)
    if not people:
        raise ToolError(WHICH_ADMINS)
    named = with_asker(people, actor.person.platform_user_id)
    accounts = await _accounts(runtime, auth, named)
    async with runtime.session_factory.begin() as session:
        if not await messages.available(session, actor.person.tenant_id):
            raise ToolError(_OFF_HERE)
        return " ".join(
            [
                _say(
                    await messages.drop(session, actor, kind, account_id)
                    if stop
                    else await messages.pick(session, deps.settings, actor, kind, account_id)
                )
                for account_id in accounts
            ]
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
                "skills), ownerless (tasks with no owner), publish (requests to publish a "
                "workflow), answers (answers to the person's requests), routines (their own "
                "routines, watches and workflows)."
            ),
        ] = None,
        on: Annotated[
            bool | None, Field(description="Turn this kind on or off for the person asking.")
        ] = None,
    ) -> MessageSettings:
        """Show which private messages the person gets about connections and workflow publish
        requests, and for an admin who gets the ones admins pick, or turn a kind off or on for the
        person themselves."""
        return await connection_messages_impl(runtime, await _auth(ctx), kind=kind, on=on)

    @mcp.tool()
    async def pick_message_admins(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        kind: Annotated[
            AdminKind,
            Field(
                description="share (requests to share), review (new and changed tools and "
                "skills), ownerless (tasks with no owner), publish (requests to publish a "
                "workflow)."
            ),
        ],
        people: Annotated[
            tuple[str, ...],
            Field(description='The admins, named as in share_connection, or "me".'),
        ],
        stop: Annotated[
            bool, Field(description="True for these admins to stop getting it.")
        ] = False,
    ) -> str:
        """Choose which admins get a kind of private message about connections or workflow publish
        requests. Admin only. Nobody gets these until picked, and an admin who turned a kind off
        stays without it."""
        return await pick_message_admins_impl(
            runtime, await _auth(ctx), kind=kind, people=people, stop=stop
        )
