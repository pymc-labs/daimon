"""The demo chat's read tool: the newest stored days the person asking may read where they ask,
or those that match words to look for.

`CapabilityGateMiddleware` hides and refuses it where `demo_workspace` is Off, and the server
registers it only with a data store. Who asks and from which room come from the turn origin the
call's signed session names (`get_session_turn_origin`), never from an argument, and only a
turn a person started reads. The tool decides nothing about who may read: the audience it
builds goes through the data store's read entry, which reads main's per-room rule (as a live
read of each source room obeys it, `ChannelReadPolicy`) inside the read's own transaction and
narrows the audience by it. An audience that went stale before it was used is built again
(`StaleRead`); the person never sees that as an error.

Each call leaves one read receipt (`receipted`): the read writes it with its rows, and a call
that reads nothing because no caller is built, or because every attempt went stale, leaves a
`refused` or `stale` one.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import refuse_unreadable
from daimon.adapters.mcp.tools._ctx import caller_auth
from daimon.adapters.mcp.tools.receipted import receipted
from daimon.core.audience import AudienceContext
from daimon.core.directory import AskedFrom
from daimon.core.ids import AccountId, IdentityRef, Platform, RoomKey, TenantId
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import TurnOriginRow
from daimon.data.store import CallReceipt, StaleRead
from fastmcp import Context, FastMCP
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "ATTEMPTS",
    "MOVING",
    "NOTHING",
    "NO_MATCH",
    "READ_TOOL",
    "Caller",
    "caller_of",
    "read_for_caller",
    "register_demo_workspace_tools",
]

NOTHING = "Nothing in the demo chat is readable for the person asking, here."
NO_MATCH = "Nothing in the demo chat that the person asking may read here matches that."
MOVING = "The demo chat was changing while I read it, so nothing was read. Ask again."
ATTEMPTS = 3
"""How many times a call builds its audience again after a stale read before it gives up."""
READ_TOOL = "read_demo_records"
"""The read's tool name, as the server registers it and its receipts name it."""


@dataclass(frozen=True)
class Caller:
    """Who is asking and what they may read, as the server learned it from the call: the
    turn origin it came from, the asker's account, and the room they ask in (``place``)."""

    engine: AsyncEngine
    tenant_id: TenantId
    person: IdentityRef
    audience: AudienceContext
    origin_id: uuid.UUID
    account_id: AccountId
    place: RoomKey


def _platform(name: str) -> Platform | None:
    match name:
        case "discord" | "cli" | "slack" | "teams" | "web" as platform:
            return platform
        case _:
            return None


def _room_place(room: RoomKey) -> tuple[str, str | None]:
    """A Discord room key's (channel id, parent channel id), as `ChannelReadPolicy` takes them."""
    channel, _, thread = room.rsplit(":", 1)[1].partition("/")
    return (thread, channel) if thread else (channel, None)


async def _asked_from(runtime: McpRuntime, origin: TurnOriginRow) -> AskedFrom | None:
    """Where the origin's person asks: their platform user id and the workspace's id there come
    from their account, the room and thread from the origin."""
    platform = _platform(origin.platform)
    async with runtime.session_factory() as session:
        asker = await get_account_with_tenant(session, account_id=origin.account_id)
    if (
        platform is None
        or asker is None
        or asker.platform_user_id is None
        or asker.tenant_id != origin.tenant_id
    ):
        return None
    in_thread = origin.thread_id != origin.parent_channel_id
    thread = origin.thread_id if in_thread else None
    user = asker.platform_user_id
    return AskedFrom(platform, asker.external_id, origin.parent_channel_id, thread, user)


async def caller_of(runtime: McpRuntime, auth: AuthIdentity) -> Caller | None:
    """The person and the place come from the turn origin the call's signed session names; the
    rooms they read come from the directory, and main's read rule for this place is attached
    for the read to apply in its own transaction. None: no live turn, one in another workspace,
    one its origin does not say a person started (a routine, a key, or no starter recorded), no
    person, or a place the directory does not know. Only a Discord room or DM is built; every
    other path reads nothing (``test_each_path_that_is_not_built_reads_nothing``)."""
    engine, ports = runtime.data_engine, runtime.demo
    if engine is None:
        return None
    origin = await ports.session_origin(runtime, auth)
    if origin is None or origin.started_by != "person" or origin.tenant_id != auth.tenant_id:
        return None
    asked = await _asked_from(runtime, origin)
    if asked is None:
        return None
    tenant_id = TenantId(origin.tenant_id)
    audience = await ports.build_audience(
        engine, tenant_id, asked, now=ports.now(), clock=ports.clock
    )
    if audience is None:
        return None
    # A stored day obeys the rule of the room it came from as a live read does. Who asks and
    # from where (the verified origin, the executing agent, a hold) is settled here; the rules
    # themselves are read again by the store's read entry, on the read's own connection inside
    # its transaction. The directory's answer is not the caller's own live check in this call,
    # so own-DM reach does not open a stored copy, and there is no reach to latch.
    asking = await ports.read_policy(
        runtime, auth, origin_context_id=str(origin.id), resolve_without_seals=True
    )

    async def room_rule(conn: AsyncConnection, now: datetime) -> Callable[[RoomKey], bool]:
        with refuse_unreadable():
            policy = await ports.room_policy(conn, tenant_id, now=now)
        read = replace(asking, policy=policy)
        return lambda room: read.allows(*_room_place(room))

    return Caller(
        engine,
        tenant_id,
        audience.asker,
        audience.with_room_rule(room_rule),
        origin.id,
        AccountId(origin.account_id),
        audience.place,
    )


async def _as_caller(
    runtime: McpRuntime,
    auth: AuthIdentity,
    call: CallReceipt,
    use: Callable[[Caller], Awaitable[str]],
    *,
    exhausted: str = MOVING,
) -> str:
    """Run ``use`` for the caller, building the caller again when a read meets a moved content
    epoch or directory generation, or an expired audience; what the stale read gathered is
    dropped with its transaction, receipt and all. Each caller built names who asks and from
    where on the call's receipt, and the attempt it is. No caller: ``NOTHING``, and the
    receipt says ``refused``. When the attempts run out: ``exhausted``, and it says
    ``stale``. Neither is an error."""
    for attempt in range(1, ATTEMPTS + 1):
        caller = await caller_of(runtime, auth)
        if caller is None:
            call.outcome = "refused"
            return NOTHING
        call.account_id, call.turn_origin_id = caller.account_id, caller.origin_id
        call.place, call.attempts = caller.place, attempt
        try:
            return await use(caller)
        except StaleRead:
            continue
    call.outcome = "stale"
    return exhausted


async def read_for_caller(
    runtime: McpRuntime, auth: AuthIdentity, limit: int = 5, query: str | None = None
) -> str:
    """What the caller's turn may read: each day's title, then its messages; with a ``query``,
    the days that match it, each with the part that matched. The call leaves one receipt."""
    searching = bool(query and query.strip())

    async def body(call: CallReceipt) -> str:
        async def read(caller: Caller) -> str:
            records = await runtime.demo.read_records(
                caller.engine,
                caller.audience,
                receipt=call,
                limit=limit,
                query=query,
                embedder=runtime.data_embedder,
            )
            if not records:
                return NO_MATCH if searching else NOTHING
            return "\n\n".join(f"{r.title}\n{r.text}".rstrip() for r in records)

        return await _as_caller(runtime, auth, call, read)

    return await receipted(runtime, auth, READ_TOOL, body)


def register_demo_workspace_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Register the demo chat's read; with no data store there is nothing to register."""
    if runtime.data_engine is None:
        return

    async def read_demo_records(ctx: Context, limit: int = 5, query: str | None = None) -> str:
        """Read saved days of the demo chat that the person asking may read here.

        With `query` (words to look for, such as "the launch budget"), returns the days
        that match best, best first, each as a title line and the part that matched.
        Without it, returns the newest days, each as a title line and its messages. At
        most `limit` days (up to 20). In a room it shows only what everyone in the room may
        read; in the person's own direct messages with Daimon, all they may read. If
        nothing comes back, say that nothing they may read here matches, or that nothing
        in the demo chat is readable for them here.
        """
        return await read_for_caller(runtime, await caller_auth(ctx), limit, query)

    mcp.tool(read_demo_records)
