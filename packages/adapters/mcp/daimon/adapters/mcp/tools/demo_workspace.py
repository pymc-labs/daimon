"""The demo chat's tools: read the newest stored days the person asking may read where they
ask, or those that match words to look for; give one of those days a new title; and undo that.

`CapabilityGateMiddleware` hides and refuses them where `demo_workspace` is Off, each build of
the caller checks it again, and the server registers them only with a data store. Who asks and
from which room come from the turn origin the call's signed session names
(`get_session_turn_origin`), never from an argument, and only a turn a person started reads or
changes anything. The tools decide nothing about who may read: the audience they build goes
through the data store's read entry, which reads main's per-room rule (as a live read of each
source room obeys it, `ChannelReadPolicy`) inside the read's own transaction and narrows the
audience by it, and builds the caller again at the read's release. A rename and its undo go
through the change runner (`daimon.core.changes`), which decides from the tool's declaration,
makes the change and journals it in one transaction, and lets only the person who made a change
undo it. An audience that went stale before it was used is built again (`StaleRead`); the
person never sees that as an error. While room permissions are changing (the directory does
not hold main's facts as they stand: `MainMoved`) a call waits up to 3.5 s for them (`Retry`),
then is refused with one sentence: try again (`REFRESHING`) only while that can help, else who
must act (`demo_refusals`, which classes every answer without content). An app asking reads
nothing, by design (`APP`); a read that finds nothing says so, or that the copy is still being
set up or no longer kept. A read of copied history takes at most 15 s (`READ_DEADLINE_S`),
building included, and ends in one `demo.read` log line, with the reason of an answer without
content. A rename or an undo waits for locks no longer than what is left of the call's
`Retry.bound_s` when it starts (`Caller.wait_s`).
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal, NamedTuple

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.demo_ports import DemoPorts
from daimon.adapters.mcp.middleware.capability_gate import capability_refusal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    AccessSettingsUnreadable,
    executing_agent,
    refuse_unreadable,
)
from daimon.adapters.mcp.tools._copied_content import copied_content_tool
from daimon.adapters.mcp.tools._ctx import caller_auth
from daimon.adapters.mcp.tools.demo_refusals import (
    ALONE,
    APP,
    CLASSES,
    HERE_IN_DM,
    MOVING,
    NO_MATCH,
    NOT_A_PERIOD,
    NOT_A_ROOM,
    NOT_KEPT,
    NOTHING,
    POLICY_UNREADABLE,
    REFRESHING,
    SEARCH_TOO_WIDE,
    SETTING_UP,
    WORDS,
    Reason,
    refused,
)
from daimon.core.access_policy import AccessPolicyUnreadable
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
from daimon.core.executing_agent import needs_executing_agent
from daimon.core.ids import (
    ChangeId,
    IdentityRef,
    Platform,
    RecordId,
    RoomKey,
    TenantId,
    check_room,
    discord_room,
    room_workspace,
)
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import TurnOriginRow
from daimon.data.demo_edit import RENAME_DAY, RENAME_NOUN, NewTitle, RenameDay, TitleRefused
from daimon.data.read_tool import (
    COPYING,
    MAX_QUERY,
    NOT_COPIED_YET,
    TIMES_IN_UTC,
    DemoRecord,
    Period,
)
from daimon.data.store import MainMoved, StaleRead
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "MOVING",
    "NOTHING",
    "NO_MATCH",
    "NO_SUCH_RENAME",
    "NOT_A_PERIOD",
    "NOT_A_ROOM",
    "QUERY_SHORTENED",
    "REFRESHING",
    "ReadRequest",
    "SEARCH_TOO_WIDE",
    "Caller",
    "caller_of",
    "read_for_caller",
    "register_demo_workspace_tools",
    "rename_for_caller",
    "undo_for_caller",
]

READ_TOOL, RENAME_TOOL, UNDO_TOOL = "read_demo_records", "rename_demo_record", "undo_change"
"""The tools' names, which Demo chat's switch is checked for (`caller_of`)."""

QUERY_SHORTENED = "The request was long, so only its first part was searched."
NO_SUCH_RENAME = NO_SUCH_CHANGE.format(noun=RENAME_NOUN)
"""The undo's one answer for a rename that is missing, someone else's or unreadable here, for
a malformed number and for retries that ran out, as the change runner words it."""

log = structlog.get_logger(__name__)

Outcome = Literal["passed", "nothing", "refused", "moving", "too_wide", "error"]
"""How a read ended, in its log line: read, nothing to read here, refused for main's room
facts, the tool's own answer after its retries, past the deadline, or an error."""


class Answer(NamedTuple):
    """A call's answer, and why it holds no copied content (None: it may)."""

    text: str
    reason: Reason | None = None


@dataclass(frozen=True)
class Caller:
    """Who is asking and what they may read, as the server learned it from the call."""

    engine: AsyncEngine
    tenant_id: TenantId
    person: IdentityRef
    audience: AudienceContext
    wait_s: float | None = None
    """How long a change in this call may wait for locks, in seconds: what is left of the
    call's `Retry.bound_s` when the caller was built."""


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
    from their account, the room and thread from the origin, and whether the thread is public
    from the platform's word recorded on the origin."""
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
    public = in_thread and origin.public_thread
    return AskedFrom(platform, asker.external_id, origin.parent_channel_id, thread, user, public)


def _supported(asked: AskedFrom) -> bool:
    """A place the directory publishes: a Discord room or direct chat, or a public thread of
    a room, which reads as the room. A private thread is its own place, which no room is."""
    return asked.platform == "discord" and (asked.thread_id is None or asked.public_thread)


async def caller_of(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, conn: AsyncConnection | None = None
) -> Caller | None:
    """The person and the place come from the turn origin the call's signed session names; the
    rooms they read come from the directory, and main's read rule for this place is attached
    for the read to apply in its own transaction, with this same build to run again at the
    read's release. None: no live turn, one in another workspace, one its origin does not say
    a person started (a routine, a key, or no starter recorded), no person, or a place the
    directory does not know. Only a Discord room or DM is built, and a public thread, which
    reads as its room; a private thread, or one its origin does not record as public, reads
    nothing, and so does every other path
    (``test_an_origin_recorded_public_reads_as_its_room_and_one_recorded_private_reads_nothing``,
    ``test_each_origin_that_is_not_built_reads_nothing``). A place the directory supports but
    has no audience for reads nothing only while the directory holds main's facts as they
    stand; otherwise it raises ``MainMoved``, as a read would.

    Demo chat's switch is checked first, as the server checks ``tool`` before the call runs
    (`capability_refusal`): Off raises its refusal. ``conn`` is the read's own connection at
    its release, which the directory is read on; None builds on a connection of its own."""
    if (refused := await capability_refusal(runtime, auth, tool, None)) is not None:
        raise ToolError(refused)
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
        engine if conn is None else conn, tenant_id, asked, now=ports.now(), clock=ports.clock
    )
    if audience is None:
        # At a release the read is refused for it anyway, and its connection is taken.
        if _supported(asked) and conn is None:
            await ports.check_directory(engine, tenant_id, clock=ports.now)
        return None
    # A stored day obeys the rule of the room it came from as a live read does. Who asks and
    # from where (the verified origin, a hold) is settled here; the rules themselves are read
    # again by the store's read entry, on the read's own connection inside its transaction.
    # The directory's answer is not the caller's own live check in this call, so own-DM reach
    # does not open a stored copy, and there is no reach to latch.
    asking = await ports.read_policy(
        runtime, auth, origin_context_id=str(origin.id), resolve_without_seals=True
    )

    async def room_rule(conn: AsyncConnection, now: datetime) -> Callable[[RoomKey], bool]:
        with refuse_unreadable():
            policy = await ports.room_policy(conn, tenant_id, now=now)
        # The agent is looked up only while a rule reads it: one the policy read above did
        # not need is looked up against the rule this read is judged by.
        agent = asking.agent
        if not agent.present:
            agent = await executing_agent(runtime, auth, policy)
        if not agent.resolved and needs_executing_agent(policy):
            # A rule that binds the agent can't be judged without it: no room is readable.
            return lambda _room: False
        read = replace(asking, policy=policy, agent=agent)
        return lambda room: read.allows(*_room_place(room))

    async def rebuild(conn: AsyncConnection) -> AudienceContext | None:
        again = await caller_of(runtime, auth, tool, conn)
        return None if again is None else again.audience

    return Caller(engine, tenant_id, audience.asker, audience.with_rules(room_rule, rebuild))


@dataclass
class _Tally:
    """What one read did, for its log line."""

    outcome: Outcome = "error"
    cause: Reason | None = None
    builds: int = 0
    wait_requested_s: float = 0.0
    wait_measured_s: float = 0.0
    err_type: str | None = None


@dataclass
class _Builds:
    """One call's builds of its caller: when it started, its deadline (a read's only), and
    what it did."""

    ports: DemoPorts
    tool: str
    start: float
    deadline: float | None
    tally: _Tally = field(default_factory=_Tally)

    def late(self, at: float) -> bool:
        return self.deadline is not None and at >= self.deadline

    def too_wide(self) -> str:
        self.tally.outcome = "too_wide"
        return SEARCH_TOO_WIDE

    async def attempt(
        self,
        runtime: McpRuntime,
        auth: AuthIdentity,
        use: Callable[[Caller], Awaitable[str | Answer]],
    ) -> str | None:
        """One build and its work: the answer, or None when the work met a stale read that a
        wait may get past. No caller reads nothing, and an app asking reads nothing, by design;
        main's facts refused for a reason that needs a person, or access settings that cannot
        be read, answer at once."""
        if self.late(self.ports.clock()):
            return self.too_wide()
        self.tally.builds += 1
        try:
            left = None if self.deadline is None else self.deadline - self.ports.clock()
            async with asyncio.timeout(left):
                caller = await caller_of(runtime, auth, self.tool)
                if caller is not None:
                    left = self.ports.retry.bound_s - (self.ports.clock() - self.start)
                    caller = replace(caller, wait_s=left)
                if caller is None:
                    answer = Answer(NOTHING, "no_caller")
                elif caller.audience.app:
                    answer = Answer(APP, "app")
                else:
                    answer = await use(caller)
        except TimeoutError:
            if self.deadline is None:
                raise
            return self.too_wide()
        # The room rules' read, or the store's when no audience could be built: stays so
        # until the settings are saved again.
        except (AccessSettingsUnreadable, AccessPolicyUnreadable):
            self.tally.outcome = "refused"
            self.tally.cause = "policy_unreadable"
            return POLICY_UNREADABLE
        except StaleRead as stale:
            moved = isinstance(stale, MainMoved)
            self.tally.cause = refused(stale.cause, lasting=stale.lasting) if moved else "stale"
            if CLASSES[self.tally.cause] == "needs_person":  # no wait will help
                self.tally.outcome = "refused"
                return WORDS[self.tally.cause][0]
            return None
        if self.late(self.ports.clock()):
            return self.too_wide()
        said = answer if isinstance(answer, Answer) else Answer(answer)
        self.tally.outcome = "passed" if said.reason is None else "nothing"
        if said.reason is not None:  # else the last stale read's cause, if any, stays
            self.tally.cause = said.reason
        return said.text

    async def waited(self) -> bool:
        """Wait before the next build; False when none may start: the builds ran out, or the
        wait would end past the retry's bound or the deadline, or it reached the deadline
        (a stalled wait is cut off there). The time it took is counted however it ends."""
        retry, clock = self.ports.retry, self.ports.clock
        wait = retry.waits[min(self.tally.builds, len(retry.waits)) - 1]
        now = clock()
        if (
            self.tally.builds >= retry.attempts
            or now + wait - self.start >= retry.bound_s
            or self.late(now + wait)
        ):
            return False
        self.tally.wait_requested_s += wait
        try:
            async with asyncio.timeout(None if self.deadline is None else self.deadline - now):
                await self.ports.sleep(wait)
        except TimeoutError:
            if self.deadline is None:
                raise
            return False
        finally:
            self.tally.wait_measured_s += clock() - now
        return clock() - self.start < retry.bound_s and not self.late(clock())

    def ran_out(self, exhausted: str) -> str:
        """The answer once no build may start: ``exhausted`` when the directory or the
        content moved last, else the words for why main's facts refused the last build."""
        cause = self.tally.cause
        if cause == "stale" or cause is None:
            self.tally.outcome = "moving"
            return exhausted
        self.tally.outcome = "refused"
        return WORDS[cause][0]

    def log(self, tenant_id: TenantId) -> None:
        t = self.tally
        log.info(
            "demo.read",
            tenant_id=str(tenant_id),
            outcome=t.outcome,
            cause=t.cause,
            builds=t.builds,
            wait_requested_s=round(t.wait_requested_s, 3),
            wait_measured_s=round(t.wait_measured_s, 3),
            elapsed_s=round(self.ports.clock() - self.start, 3),
            **({"err_type": t.err_type} if t.err_type else {}),
        )


async def _as_caller(
    runtime: McpRuntime,
    auth: AuthIdentity,
    use: Callable[[Caller], Awaitable[str | Answer]],
    *,
    tool: str,
    exhausted: str = MOVING,
    reads: bool = False,
) -> str:
    """Run ``use`` for the caller, building the caller again when it meets a moved content
    epoch, directory generation or main's facts; what the stale read gathered is dropped with
    its transaction. No caller: ``NOTHING``; an app: ``APP``; main's facts refused for a
    reason that needs a person: its words at once. A build starts only within
    ``Retry.bound_s`` of the call's start and ``Retry.attempts`` builds, after its wait; once
    they run out the answer is the words for why main's facts refused the last build
    (`demo_refusals`) when they were what moved, else ``exhausted``.

    ``reads``: a read of copied history, bounded whole by the deadline (``deadline_s``):
    checked before each build and each wait, enforced around build, work and release (the
    transaction rolls back) and around each wait, and checked once more before returning. Met
    in a wait, the answer is as when the builds run out; met anywhere else,
    ``SEARCH_TOO_WIDE``. A read ends in one ``demo.read`` line, whatever happens. A rename or
    an undo is never cut off mid-change."""
    ports = runtime.demo
    start = ports.clock()
    builds = _Builds(ports, tool, start, start + ports.deadline_s if reads else None)
    try:
        while (answer := await builds.attempt(runtime, auth, use)) is None:
            if not await builds.waited():
                return builds.ran_out(exhausted)
        return answer
    except BaseException as err:
        builds.tally.err_type = type(err).__name__
        raise
    finally:
        if reads:
            builds.log(TenantId(auth.tenant_id))


def _period(since: str | None, until: str | None) -> Period | None:
    """The days from ``since`` to ``until``, both included, each a date like 2026-03-01 read
    as midnight UTC; either may be left out. None when one is not a date or ``since`` comes
    after ``until``."""

    def day(raw: str | None, after: int) -> datetime | None:
        if not raw or not raw.strip():
            return None
        return datetime.combine(
            date.fromisoformat(raw.strip()) + timedelta(days=after), time(), UTC
        )

    try:
        start, end = day(since, 0), day(until, 1)
    except (ValueError, OverflowError):
        return None
    if start is not None and end is not None and start >= end:
        return None
    return Period(start, end)


#: A room as the agent names it: a `<#id>` mention, or the id alone.
_ROOM_ID = re.compile(r"<#(\d+)>|(\d+)", re.ASCII)


class _Chosen(NamedTuple):
    """A room the agent named: one of the server asked in, by its id, or the room asked in
    (``channel`` None, "here")."""

    channel: str | None


def _room(raw: str) -> _Chosen | None:
    """The room the agent named: ``"here"``, or a room's or thread's id, from the id or a
    ``<#id>`` mention. None for anything else, a blank and a room's name among them: the tool
    looks no room up."""
    raw = raw.strip()
    if raw.lower() == "here":
        return _Chosen(None)
    named = _ROOM_ID.fullmatch(raw)
    return None if named is None else _Chosen(named[1] or named[2])


def _room_key(chosen: _Chosen, audience: AudienceContext) -> RoomKey | None:
    """The key of the room the agent named, in the server asked in. ``"here"`` is the room of
    the turn's recorded place; a thread's key gives its parent, of which the thread is one of
    the threads. An id is keyed as a room of the server; a thread's id needs no parent, as the
    read takes a key that ends with it for that thread's (`read_demo`). None for ``"here"`` in
    a direct message, which is no room. The place is the turn's, fixed for the call, so every
    build of the call gives the same key."""
    if chosen.channel is not None:
        return discord_room(room_workspace(audience.place), chosen.channel)
    if audience.in_dm:
        return None
    return check_room(audience.place.partition("/")[0])


@dataclass(frozen=True, slots=True)
class ReadRequest:
    """The read tool's arguments, as the agent wrote them: how many days, the words to look
    for, the period's first and last day, and the room to keep to."""

    limit: int = 5
    query: str | None = None
    since: str | None = None
    until: str | None = None
    room: str | None = None


PLAIN_READ = ReadRequest()
"""The read with no argument given: the newest five days, of any time and room."""


async def read_for_caller(
    runtime: McpRuntime, auth: AuthIdentity, request: ReadRequest = PLAIN_READ
) -> str:
    """What the caller's turn may read, as ``request`` asks: one line that its times are in UTC
    (`TIMES_IN_UTC`), then each day's title, then its messages; with a ``query``, the days that
    match it, each with the part that matched; with ``since`` or ``until``, only the days in
    that period (`_period`); with ``room``, only the days of that room and its threads
    (`_room`, `_room_key`). After them, what part is missing, then, when the asker holds a room
    this room's audience may not read, that they may read more in a direct message (`ALONE`).
    Nothing found where the copy is not readable at all says why instead, still being set up
    or no longer kept, and still that a direct message may read more.

    A room changes what is read, never who may read it, or what the answer says is missing: a
    room that does not exist, is not copied, or that the asker or this room's audience may not
    read answers as a read that found nothing, with the same notices and log line."""
    period = _period(request.since, request.until)
    if period is None:
        return NOT_A_PERIOD
    # Only a room not given reads every room: a blank one names none, and is sent back.
    chosen = None if request.room is None else _room(request.room)
    if request.room is not None and chosen is None:
        return NOT_A_ROOM
    words = (request.query or "").strip()

    async def read(caller: Caller) -> str | Answer:
        selected = None if chosen is None else _room_key(chosen, caller.audience)
        if chosen is not None and selected is None:
            return Answer(HERE_IN_DM, "not_a_room")
        found = await runtime.demo.read(
            caller.engine,
            caller.audience,
            limit=request.limit,
            query=words,
            period=period,
            room=selected,
        )
        lines = list(found.notice())
        if len(words) > MAX_QUERY:
            lines.append(QUERY_SHORTENED)
        if caller.audience.reads_more_alone:  # the asker's rooms, never what was found
            lines.append(ALONE)
        if found.records:
            days = (f"{_title_line(r)}\n{r.text}".rstrip() for r in found.records)
            body = "\n\n".join([TIMES_IN_UTC, *days])
            return "\n\n".join([body, "\n".join(lines)]) if lines else body
        if found.copy != "kept":
            told = SETTING_UP if found.copy == "setting_up" else NOT_KEPT
            alone = [ALONE] if caller.audience.reads_more_alone else []
            return Answer("\n".join([told, *alone]), found.copy)
        # Part still being copied is the reason, search or not: nothing found may be in it.
        reason: Reason = "copying" if found.coverage.copying else "nothing"
        if words:
            lines.insert(0, NO_MATCH)
        elif found.coverage.copying:  # the cause first, then that nothing is copied yet
            lines.insert(lines.index(COPYING) + 1, NOT_COPIED_YET)
        else:
            lines.insert(0, NOTHING)
        return Answer("\n".join(lines), reason)

    return await _as_caller(runtime, auth, read, tool=READ_TOOL, reads=True)


def _title_line(day: DemoRecord) -> str:
    """A day's title, its number in brackets, then its link in Discord where it has one."""
    line = f"{day.title} (day {day.id})"
    return f"{line} {day.link}" if day.link else line


def _number(raw: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(raw.strip())
    except ValueError:
        return None


def _said(receipt: Receipt) -> str:
    """The receipt's words; a change that can be undone ends with its number in brackets, beside
    the person's word for it ("that rename"), which the undo tool takes."""
    if receipt.undo_offered and receipt.change_id is not None:
        return f"{receipt.words} That rename: (change {receipt.change_id})"
    return receipt.words


async def rename_for_caller(runtime: McpRuntime, auth: AuthIdentity, day: str, title: str) -> str:
    """Give the day the caller may read where they ask a new title, for the caller. A day that
    is missing or not readable here, a malformed day number and retries that ran out all get
    the one answer for a day not found."""

    async def rename(caller: Caller) -> str:
        target = _number(day)
        if target is None:
            return NOT_FOUND
        try:
            intent = NewTitle.of(title)
        except TitleRefused as refused:
            return str(refused)
        request = ChangeRequest(
            RENAME_DAY, CallActor(caller.person), caller.tenant_id, RecordId(target), intent,
            RenameDay(caller.audience), runtime.demo.now(), wait_s=caller.wait_s,
        )  # fmt: skip
        return _said(await runtime.demo.run_change(caller.engine, request))

    return await _as_caller(runtime, auth, rename, tool=RENAME_TOOL, exhausted=NOT_FOUND)


async def undo_for_caller(runtime: McpRuntime, auth: AuthIdentity, change: str) -> str:
    """Undo the caller's own change, where they can read what it changed now. A change that is
    missing, someone else's, unreadable here, a malformed number and retries that ran out all
    get the one answer for a change not found."""

    async def undo(caller: Caller) -> str:
        change_id = _number(change)
        if change_id is None:
            return NO_SUCH_RENAME
        request = UndoRequest(
            RENAME_DAY, CallActor(caller.person), caller.tenant_id, ChangeId(change_id),
            RenameDay(caller.audience), runtime.demo.now(), wait_s=caller.wait_s,
        )  # fmt: skip
        return _said(await runtime.demo.undo_change(caller.engine, request))

    return await _as_caller(runtime, auth, undo, tool=UNDO_TOOL, exhausted=NO_SUCH_RENAME)


def register_demo_workspace_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Register the demo chat's read, rename and undo; with no data store there is nothing to
    register."""
    if runtime.data_engine is None:
        return

    async def read_demo_records(
        ctx: Context,
        limit: int = 5,
        query: str | None = None,
        since: str | None = None,
        until: str | None = None,
        room: str | None = None,
    ) -> str:
        """Read saved days of the demo chat that the person asking may read here.

        With `query` (words to look for, such as "the launch budget"), returns the days
        that match best, best first, each as a title line and the part that matched.
        A match may be another form of the word ("deploy" finds "deployed"), and a name
        that is also a word can match the word. Without it, returns the newest days, each
        as a title line and its messages. At most `limit` days (up to 20). Each title line
        gives the day's number in brackets, for `rename_demo_record`, then, where the day has
        one, a link that opens it where it was written: speak of a day by its title, never by
        its number. In a room it shows only what everyone in the room may read; in the person's
        own direct messages with Daimon, all they may read. Lines after the days say what
        part of the history is missing here, for example that part is still being copied:
        say them in your answer. A line may say the person may read more in a direct
        message: tell them only when little or nothing was found, or when they ask for more.
        If nothing comes back, say that nothing they may read here matches, or that nothing
        in the demo chat is readable for them here.

        If the person names a period (a month, "since March", "last week"), pass its
        first and last day as `since` and `until`, dates like 2026-03-01; both days are
        included. Do not invent a period they did not name. If the answer says the search
        took too long, ask which period matters.

        For one room's past days, pass `room`: "here" for the room the person is asking in,
        or a room's or thread's id or <#id> mention, never its name; a room's threads come
        with it. For a room's latest messages, read the room live instead.
        """
        auth = await caller_auth(ctx)
        request = ReadRequest(limit, query, since, until, room)
        return await read_for_caller(runtime, auth, request)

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
        """Undo a rename in the demo chat made for the person asking, when they ask you to
        ("undo that").

        `change` is the number in brackets at the end of that rename's reply; never ask the
        person for it. Only the person who made the rename can undo it, once, within 30 days,
        and only where they can still read the day. If the day was renamed again since,
        nothing is undone and the reply says so.
        """
        return await undo_for_caller(runtime, await caller_auth(ctx), change)

    # They read copied content: what they raise reaches FastMCP as fixed words alone.
    mcp.tool(copied_content_tool(read_demo_records), name=READ_TOOL)
    mcp.tool(copied_content_tool(rename_demo_record), name=RENAME_TOOL)
    mcp.tool(copied_content_tool(undo_change), name=UNDO_TOOL)
