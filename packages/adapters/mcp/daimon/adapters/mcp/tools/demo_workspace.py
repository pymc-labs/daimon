"""The demo chat's tools: read the newest stored days the person asking may read where they
ask, or those that match words to look for; give one of those days a new title; and undo that.

`CapabilityGateMiddleware` hides and refuses them where `demo_workspace` is Off, and the server
registers them only with a data store. Who asks and from which room come from the turn origin
the call's signed session names (`get_session_turn_origin`), never from an argument, and only a
turn a person started reads or changes anything. The tools decide nothing about who may read: the
audience they build goes through the data store's read entry, which reads main's per-room rule
(as a live read of each source room obeys it, `ChannelReadPolicy`) inside the read's own
transaction and narrows the audience by it. A rename and its undo go through the change runner
(`daimon.core.changes`), which decides from the tool's declaration, makes the change and
journals it in one transaction, and lets only the person who made a change undo it. An audience
that went stale before it was used is built again (`StaleRead`); the person never sees that as
an error.

Each call leaves one read receipt (`receipted`). The read writes it with its rows, and a
rename or undo that answers with the day's title writes it in the change's own transaction. A
call refused for no caller, its input or the change runner leaves a `refused` one; a call whose
attempts all went stale, or whose day moved under its change, leaves a `stale` one.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import refuse_unreadable
from daimon.adapters.mcp.tools._ctx import caller_auth
from daimon.adapters.mcp.tools._maker import maker_of
from daimon.adapters.mcp.tools.notebook_undo import undo_notebook
from daimon.adapters.mcp.tools.receipted import receipted
from daimon.core.audience import AudienceContext
from daimon.core.changes import (
    NO_SUCH_CHANGE,
    NOT_FOUND,
    CallActor,
    ChangeRequest,
    Receipt,
    UndoRequest,
)
from daimon.core.directory import AskedFrom
from daimon.core.ids import (
    AccountId,
    ChangeId,
    IdentityRef,
    RecordId,
    RoomKey,
    TenantId,
    platform_of,
)
from daimon.core.notebooks import take_down
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import TurnOriginRow
from daimon.data.demo_edit import RENAME_DAY, RENAME_NOUN, NewTitle, RenameDay, TitleRefused
from daimon.data.store import CallReceipt, StaleRead
from fastmcp import Context, FastMCP
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "ATTEMPTS",
    "MOVING",
    "NOTHING",
    "NO_MATCH",
    "NO_SUCH",
    "READ_TOOL",
    "UNDO_TOOL",
    "Caller",
    "as_caller",
    "caller_of",
    "read_for_caller",
    "register_demo_workspace_tools",
    "rename_for_caller",
    "undo_for_caller",
]

NOTHING = "Nothing in the demo chat is readable for the person asking, here."
NO_MATCH = "Nothing in the demo chat that the person asking may read here matches that."
MOVING = "The demo chat was changing while I read it, so nothing was read. Ask again."
NO_SUCH = take_down.NO_SUCH
"""The undo's one answer for every change it cannot undo, naming no kind of change."""
_NO_SUCH_RENAME = NO_SUCH_CHANGE.format(noun=RENAME_NOUN)
"""How the change runner words a missing rename, which the undo answers with `NO_SUCH`."""
ATTEMPTS = 3
"""How many times a call builds its audience again after a stale read before it gives up."""
READ_TOOL = "read_demo_records"
"""The read's tool name, as the server registers it and its receipts name it."""
UNDO_TOOL = "undo_change"
"""The undo's tool name, as the server registers it and its receipts name it; the rename's
is its declaration's (`RENAME_DAY`)."""


@dataclass(frozen=True)
class Caller:
    """Who is asking and what they may read, as the server learned it from the call."""

    engine: AsyncEngine
    tenant_id: TenantId
    person: IdentityRef
    audience: AudienceContext


def _room_place(room: RoomKey) -> tuple[str, str | None]:
    """A Discord room key's (channel id, parent channel id), as `ChannelReadPolicy` takes them."""
    channel, _, thread = room.rsplit(":", 1)[1].partition("/")
    return (thread, channel) if thread else (channel, None)


async def _asked_from(runtime: McpRuntime, origin: TurnOriginRow) -> AskedFrom | None:
    """Where the origin's person asks: their platform user id and the workspace's id there come
    from their account, the room and thread from the origin."""
    platform = platform_of(origin.platform)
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


async def caller_of(runtime: McpRuntime, auth: AuthIdentity, call: CallReceipt) -> Caller | None:
    """The person and the place come from the turn origin the call's signed session names; the
    rooms they read come from the directory, and main's read rule for this place is attached
    for the read to apply in its own transaction. None: no live turn, one in another workspace,
    one its origin does not say a person started (a routine, a key, or no starter recorded), no
    person, or a place the directory does not know. Only a Discord room or DM is built; every
    other path reads nothing (``test_each_path_that_is_not_built_reads_nothing``).

    The call's receipt names the origin's account and turn as soon as the origin is verified as
    this workspace's, so a call refused after that, or one whose audience fails to build, still
    says who asked; it names the room once the directory gives the audience one."""
    engine, ports = runtime.data_engine, runtime.demo
    if engine is None:
        return None
    origin = await ports.session_origin(runtime, auth)
    if origin is None or origin.tenant_id != auth.tenant_id:
        return None
    call.account_id, call.turn_origin_id = AccountId(origin.account_id), origin.id
    if origin.started_by != "person":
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
    call.place = audience.place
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

    return Caller(engine, tenant_id, audience.asker, audience.with_room_rule(room_rule))


async def as_caller(
    runtime: McpRuntime,
    auth: AuthIdentity,
    call: CallReceipt,
    use: Callable[[Caller], Awaitable[str]],
    *,
    refused: str = NOTHING,
    exhausted: str = MOVING,
) -> str:
    """Run ``use`` for the caller, building the caller again when a read meets a moved content
    epoch or directory generation, or an expired audience; what the stale read gathered is
    dropped with its transaction, receipt and all. The receipt names the attempt it is. No
    caller: ``refused``, and the receipt says ``refused``. When the attempts run out:
    ``exhausted``, and it says ``stale``. Neither is an error."""
    for attempt in range(1, ATTEMPTS + 1):
        call.attempts = attempt
        caller = await caller_of(runtime, auth, call)
        if caller is None:
            call.outcome = "refused"
            return refused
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
            return "\n\n".join(f"{r.title} (day {r.id})\n{r.text}".rstrip() for r in records)

        return await as_caller(runtime, auth, call, read)

    return await receipted(runtime, auth, READ_TOOL, body)


def _number(raw: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw.strip())
    except ValueError:
        return None


def _said(call: CallReceipt, receipt: Receipt) -> str:
    """The receipt's words; a change that can be undone ends with its number in brackets, beside
    the person's word for it ("that rename"), which the undo tool takes. A change that wrote no
    read receipt in its transaction showed nothing: the call's receipt says ``stale`` when the
    day moved under it, as a read whose context went stale does, and ``refused`` otherwise."""
    if not call.written:
        call.outcome = "stale" if receipt.outcome == "failed" else "refused"
    if receipt.undo_offered and receipt.change_id is not None:
        return f"{receipt.words} That rename: (change {receipt.change_id})"
    return receipt.words


async def rename_for_caller(runtime: McpRuntime, auth: AuthIdentity, day: str, title: str) -> str:
    """Give the day the caller may read where they ask a new title, for the caller. A day that
    is missing or not readable here, a malformed day number and retries that ran out all get
    the one answer for a day not found."""

    async def body(call: CallReceipt) -> str:
        async def rename(caller: Caller) -> str:
            target = _number(day)
            if target is None:
                call.outcome = "refused"
                return NOT_FOUND
            try:
                intent = NewTitle.of(title)
            except TitleRefused as refused:
                call.outcome = "refused"
                return str(refused)
            act = RenameDay(caller.audience)
            request = ChangeRequest(
                RENAME_DAY, CallActor(caller.person), caller.tenant_id, RecordId(target), intent,
                act, runtime.demo.now(), partial(act.record_and_commit, call=call),
            )  # fmt: skip
            return _said(call, await runtime.demo.run_change(caller.engine, request))

        return await as_caller(runtime, auth, call, rename, exhausted=NOT_FOUND)

    return await receipted(runtime, auth, RENAME_DAY.name, body)


async def undo_for_caller(runtime: McpRuntime, auth: AuthIdentity, change: str) -> str:
    """Undo the caller's own change: the journal names the tool that made it. A notebook's
    take-down is undone for its maker and leaves no read receipt, since it shows no stored
    company data. Anything else is a rename, put back only where the caller can read the day
    now, and the call leaves one receipt. A change that is missing, someone else's or
    unreadable here, a malformed number and retries that ran out all get the one answer for
    a change not found (`NO_SUCH`)."""
    number = _number(change)
    if number is not None:
        deadline = asyncio.get_running_loop().time() + take_down.IN_CALL
        async with asyncio.timeout_at(deadline):
            maker = await maker_of(runtime, auth)
            tool = None
            if maker is not None:
                async with maker.engine.connect() as conn:
                    tool = await take_down.tool_of(
                        conn, maker.tenant_id, ChangeId(number), maker.person
                    )
        if maker is not None and tool == take_down.TOOL:
            return await undo_notebook(runtime, maker, ChangeId(number), deadline)

    async def body(call: CallReceipt) -> str:
        async def undo(caller: Caller) -> str:
            if number is None:
                call.outcome = "refused"
                return NO_SUCH
            act = RenameDay(caller.audience)
            request = UndoRequest(
                RENAME_DAY, CallActor(caller.person), caller.tenant_id, ChangeId(number),
                act, runtime.demo.now(), partial(act.record_and_commit, call=call),
            )  # fmt: skip
            said = _said(call, await runtime.demo.undo_change(caller.engine, request))
            return NO_SUCH if said == _NO_SUCH_RENAME else said

        return await as_caller(runtime, auth, call, undo, refused=NO_SUCH, exhausted=NO_SUCH)

    return await receipted(runtime, auth, UNDO_TOOL, body)


def register_demo_workspace_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Register the demo chat's read, rename and undo; with no data store there is nothing to
    register."""
    if runtime.data_engine is None:
        return

    async def read_demo_records(ctx: Context, limit: int = 5, query: str | None = None) -> str:
        """Read saved days of the demo chat that the person asking may read here.

        With `query` (words to look for, such as "the launch budget"), returns the days
        that match best, best first, each as a title line and the part that matched.
        Without it, returns the newest days, each as a title line and its messages. At
        most `limit` days (up to 20). Each title line ends with the day's number in
        brackets, for `rename_demo_record`: speak of a day by its title, never by its
        number. In a room it shows only what everyone in the room may read; in the
        person's own direct messages with Daimon, all they may read. If nothing comes back,
        say that nothing they may read here matches, or that nothing in the demo chat is
        readable for them here.
        """
        return await read_for_caller(runtime, await caller_auth(ctx), limit, query)

    async def rename_demo_record(ctx: Context, day: str, title: str) -> str:
        """Give a saved day of the demo chat a new title, for the person asking.

        `day` is the day's number from `read_demo_records`; `title` is the new title, plain
        text of 1 to 120 characters. Only a day the person may read here can be renamed, and
        everyone who may read the day sees the new title. The rename is made at once. The
        reply says what changed and ends with that rename's number in brackets: keep it for
        `undo_change`, and speak of it as "that rename", never by its number. The person
        undoes it by asking you to.
        """
        return await rename_for_caller(runtime, await caller_auth(ctx), day, title)

    async def undo_change(ctx: Context, change: str) -> str:
        """Undo a change made for the person asking, when they ask you to ("undo that"): a
        rename in the demo chat, or a notebook published read-only for them.

        `change` is the number that change's reply gave: a rename's in brackets, a
        notebook's in its `change` field. Never ask the person for it, and never show it.
        Only the person who made the change can undo it, once, within 30 days. A rename is
        put back only where they can still read the day, and only if it was not renamed
        again since. A notebook is taken down only while it is still the version that
        change published: a newer one is left alone, and no earlier one comes back. Say
        what the reply says and nothing more.
        """
        return await undo_for_caller(runtime, await caller_auth(ctx), change)

    mcp.tool(read_demo_records)
    mcp.tool(rename_demo_record)
    mcp.tool(undo_change)
