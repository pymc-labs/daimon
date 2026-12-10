"""Server history's tools: read the newest stored days the person asking may read where they
ask, or those that match words to look for; give one of those days a new title; and undo that.

`CapabilityGateMiddleware` hides and refuses them where `server_history` is Off, each build of
the caller checks it again, and the server registers them only with a data store. Who asks and
from which room come from the turn origin the call's signed session names
(`get_session_turn_origin`), never from an argument, and only a turn a person started reads or
changes anything. Each build takes the call's signed claims from its identity and reads the
stored facts about the caller that can change again itself (`read_again`); what the call's
doors decided when it arrived is not decided again (`_caller_facts`). The tools decide nothing
about who may read: the audience they build goes through the data store's read entry, which
reads main's per-room rule (as a live read of each source room obeys it, `ChannelReadPolicy`)
inside the read's own transaction and narrows the audience by it, and builds the caller again
at the read's release. A rename and its undo go
through the change runner (`daimon.core.changes`), which decides from the tool's declaration,
makes the change and journals it in one transaction, and lets only the person who made a change
undo it. An audience that went stale before it was used is built again (`StaleRead`); the
person never sees that as an error. While room permissions are changing (the directory does
not hold main's facts as they stand: `MainMoved`) a call waits up to 3.5 s for them (`Retry`),
then is refused with one sentence: try again (`REFRESHING`) only while that can help, else who
must act (`demo_refusals`, which classes every answer without content). An app asking reads
nothing, by design (`APP`); a read that finds nothing says so, or that the copy is still being
set up or no longer kept. Each call has one deadline from its receipt (`receipted`): 15 s for
a read of copied history (`READ_DEADLINE_S`), 25 s for a rename or an undo
(`CALL_DEADLINE_S`). Work still running then is cut off, and the deadline's one check, just
before the commit that carries the receipt, rolls a late call back; a rename or an undo waits
for locks no longer than what is left of it when the change starts (`ChangeRequest.wait_s`). A
read ends in one `demo.read` log line, with the reason of an answer without content.

The undo also takes down a notebook its maker published read-only (`undo_notebook`): the
journal names the tool that made the change, and only a rename goes through the caller here.
The deadline covers finding that change and the wait for the host, not the take-down: it
commits its claim itself and may finish after the call, its receipt best effort (`Kept`), a
stated exception listed in `test_deadline_commits`.

Each call of a Server history tool leaves one read receipt (`receipted`). The read writes it with
its rows once the read's last check passed, and a rename or undo that answers with the day's
title writes it in the change's own transaction. A call refused for no caller, its input or the
change runner leaves a `refused` one; a call whose builds all went stale, or whose day moved
under its change, leaves a `stale` one. A notebook's take-down shows no stored company data and
leaves none.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time, timedelta
from functools import partial
from typing import Annotated, Final, Literal, NamedTuple

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.demo_ports import DemoPorts
from daimon.adapters.mcp.middleware.capability_gate import capability_refusal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._caller_facts import read_again
from daimon.adapters.mcp.tools._channel_policy import (
    AccessSettingsUnreadable,
    ChannelReadPolicy,
    executing_agent,
    refuse_unreadable,
)
from daimon.adapters.mcp.tools._copied_content import copied_content_tool
from daimon.adapters.mcp.tools._ctx import caller_auth
from daimon.adapters.mcp.tools._maker import Maker, maker_of
from daimon.adapters.mcp.tools.demo_refusals import (
    ALONE,
    APP,
    CLASSES,
    LASTING,
    MOVING,
    NO_MATCH,
    NO_ROLES,
    NOT_A_PERIOD,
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
from daimon.adapters.mcp.tools.notebook_undo import undo_notebook
from daimon.adapters.mcp.tools.receipted import Kept, receipted
from daimon.core.access_policy import AccessPolicyUnreadable
from daimon.core.audience import AudienceContext, RoomRule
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
from daimon.data.read_tool import COPYING, MAX_QUERY, NOT_COPIED_YET, Period
from daimon.data.store import CallLate, CallReceipt, Deadline, MainMoved, StaleRead
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = [
    "MOVING",
    "NOTHING",
    "NO_MATCH",
    "NO_SUCH",
    "NOT_A_PERIOD",
    "QUERY_SHORTENED",
    "READ_TOOL",
    "REFRESHING",
    "RENAME_TOOL",
    "SEARCH_TOO_WIDE",
    "UNDO_TOOL",
    "Caller",
    "as_caller",
    "caller_of",
    "read_for_caller",
    "register_demo_workspace_tools",
    "rename_for_caller",
    "undo_for_caller",
]

READ_TOOL, RENAME_TOOL, UNDO_TOOL = (
    "search_server_history",
    "rename_server_history_day",
    "undo_change",
)
"""The tools' names, as the server registers them, which Server history's switch is checked for
(`caller_of`) and the calls' receipts name."""

QUERY_SHORTENED = "The request was long, so only its first part was searched."
NO_SUCH = take_down.NO_SUCH
"""The undo's one answer for every change it cannot undo, naming no kind of change: one that
is missing, someone else's or unreadable here, a malformed number and retries that ran out."""
_NO_SUCH_RENAME = NO_SUCH_CHANGE.format(noun=RENAME_NOUN)
"""How the change runner words a missing rename, which the undo answers with `NO_SUCH`."""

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


def _room_place(room: RoomKey) -> tuple[str, str | None]:
    """A Discord room key's (channel id, parent channel id), as `ChannelReadPolicy` takes them."""
    channel, _, thread = room.rsplit(":", 1)[1].partition("/")
    return (thread, channel) if thread else (channel, None)


async def _asked_from(runtime: McpRuntime, origin: TurnOriginRow) -> AskedFrom | None:
    """Where the origin's person asks: their platform user id and the workspace's id there come
    from their account, the room and thread from the origin, and whether the thread is public
    from the platform's word recorded on the origin."""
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
    public = in_thread and origin.public_thread
    return AskedFrom(platform, asker.external_id, origin.parent_channel_id, thread, user, public)


def _supported(asked: AskedFrom) -> bool:
    """A place the directory publishes: a Discord room or direct chat, or a public thread of
    a room, which reads as the room. A private thread is its own place, which no room is."""
    return asked.platform == "discord" and (asked.thread_id is None or asked.public_thread)


async def caller_of(
    runtime: McpRuntime,
    auth: AuthIdentity,
    tool: str | None,
    conn: AsyncConnection | None = None,
    call: CallReceipt | None = None,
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

    Server history's switch is checked first, as the server checks ``tool`` before the call runs
    (`capability_refusal`): Off raises its refusal. ``tool`` is None for an add-on's tool,
    whose admission checks the switch (`admitted`). ``conn`` is the read's own connection at
    its release, which the directory is read on; None builds on a connection of its own.

    Of ``auth`` it takes the signed claims and the stored facts no code changes; the stored
    facts that can change are read again (`read_again`), and the account gone reads nothing.

    ``call`` is the call's receipt, which the first build fills in: it names the origin's
    account and turn as soon as the origin is verified as this workspace's, so a call refused
    after that, or one whose audience fails to build, still says who asked; it names the room
    once the directory gives the audience one. The build at a release passes none."""
    if tool is not None and (refused := await capability_refusal(runtime, auth, tool, None)):
        raise ToolError(refused)
    engine, ports = runtime.data_engine, runtime.demo
    if engine is None:
        return None
    facts = await read_again(runtime, auth)
    if facts is None:
        return None
    origin = await ports.session_origin(runtime, facts)
    if origin is None or origin.tenant_id != facts.tenant_id:
        return None
    if call is not None:
        call.account_id, call.turn_origin_id = AccountId(origin.account_id), origin.id
    if origin.started_by != "person":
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
    if call is not None:
        call.place = audience.place
    # A stored day obeys the rule of the room it came from as a live read does. Who asks and
    # from where (the verified origin, a hold) is settled here; the rules themselves are read
    # again by the store's read entry, on the read's own connection inside its transaction.
    # The directory's answer is not the caller's own live check in this call, so own-DM reach
    # does not open a stored copy, and there is no reach to latch.
    asking = await ports.read_policy(
        runtime, facts, origin_context_id=str(origin.id), resolve_without_seals=True
    )
    room_rule = _room_rule(runtime, facts, tenant_id, asking)

    async def rebuild(conn: AsyncConnection) -> AudienceContext | None:
        again = await caller_of(runtime, auth, tool, conn)
        return None if again is None else again.audience

    return Caller(engine, tenant_id, audience.asker, audience.with_rules(room_rule, rebuild))


def _room_rule(
    runtime: McpRuntime, auth: AuthIdentity, tenant_id: TenantId, asking: ChannelReadPolicy
) -> RoomRule:
    """Main's per-room rule for who asks and from where (``asking``), read at the time of use
    on the read's own connection."""

    async def room_rule(conn: AsyncConnection, now: datetime) -> Callable[[RoomKey], bool]:
        with refuse_unreadable():
            policy = await runtime.demo.room_policy(conn, tenant_id, now=now)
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

    return room_rule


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
    """One call's builds of its caller: how it builds and answers (``built``), its one
    deadline, and what it did."""

    ports: DemoPorts
    built: Built
    call: CallReceipt
    deadline: Deadline
    tally: _Tally = field(default_factory=_Tally)

    def cut_off(self) -> str:
        self.tally.outcome = "too_wide"
        built = self.built
        return built.exhausted if built.late is None else built.late

    async def attempt(
        self,
        runtime: McpRuntime,
        auth: AuthIdentity,
        use: Callable[[Caller], Awaitable[str | Answer]],
    ) -> str | None:
        """One build and its work: the answer, or None when the work met a stale read that a
        wait may get past. No caller: ``refused``, and the receipt says ``refused``; an app
        asking reads nothing, by design. Main's facts refused for a reason that needs a person,
        or access settings that cannot be read, answer at once. The receipt names the build it
        is. None starts past the deadline; one cut off by it, or late at its commit
        (``CallLate``), answers ``late``."""
        built = self.built
        if self.deadline.passed():
            return self.cut_off()
        self.tally.builds += 1
        self.call.attempts = self.tally.builds
        try:
            async with self.deadline.bound():
                gate = built.tool if built.gated else None
                caller = await caller_of(runtime, auth, gate, call=self.call)
                if caller is None:
                    self.call.outcome = "refused"
                    answer = Answer(built.refused, "no_caller")
                elif caller.audience.app:
                    self.call.outcome = "refused"
                    answer = Answer(built.app, "app")
                else:
                    answer = await use(caller)
        except CallLate:
            return self.cut_off()
        # The room rules' read, or the store's when no audience could be built: stays so
        # until the settings are saved again.
        except (AccessSettingsUnreadable, AccessPolicyUnreadable):
            self.call.outcome = "refused"
            self.tally.outcome = "refused"
            self.tally.cause = "policy_unreadable"
            return built.unreadable
        except StaleRead as stale:
            moved = isinstance(stale, MainMoved)
            self.tally.cause = refused(stale.cause, lasting=stale.lasting) if moved else "stale"
            if CLASSES[self.tally.cause] == "needs_person":  # no wait will help
                self.call.outcome = "refused"
                self.tally.outcome = "refused"
                return built.words(self.tally.cause)
            return None
        said = answer if isinstance(answer, Answer) else Answer(answer)
        self.tally.outcome = "passed" if said.reason is None else "nothing"
        if said.reason is not None:  # else the last stale read's cause, if any, stays
            self.tally.cause = said.reason
        return said.text

    async def waited(self) -> bool:
        """Wait before the next build; False when none may start: the builds ran out, or the
        wait would end past the retry's bound or the deadline, or it reached the deadline
        (a stalled wait is cut off there). The time it took is counted however it ends."""
        retry, clock, deadline = self.ports.retry, self.ports.clock, self.deadline
        wait = retry.waits[min(self.tally.builds, len(retry.waits)) - 1]
        now = clock()
        if (
            self.tally.builds >= retry.attempts
            or now + wait - deadline.start >= retry.bound_s
            or deadline.passed(now + wait)
        ):
            return False
        self.tally.wait_requested_s += wait
        try:
            async with deadline.bound():
                await self.ports.sleep(wait)
        except CallLate:
            return False
        finally:
            self.tally.wait_measured_s += clock() - now
        return clock() - deadline.start < retry.bound_s and not deadline.passed()

    def ran_out(self, exhausted: str) -> str:
        """The answer once no build may start: ``exhausted`` when the directory or the
        content moved last, else the words for why main's facts refused the last build.
        Either way the receipt says ``stale``."""
        self.call.outcome = "stale"
        cause = self.tally.cause
        if cause == "stale" or cause is None:
            self.tally.outcome = "moving"
            return exhausted
        self.tally.outcome = "refused"
        return self.built.words(cause)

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
            elapsed_s=round(self.ports.clock() - self.deadline.start, 3),
            **({"err_type": t.err_type} if t.err_type else {}),
        )


@dataclass(frozen=True, slots=True)
class Built:
    """How ``as_caller`` builds the caller for one call of ``tool`` and answers when it cannot:
    ``refused`` with no caller, ``exhausted`` once the builds run out, ``late`` past the call's
    deadline (as when the builds run out where it says none). The words for what refuses a
    build before anything is read, each in the class of its reason (`demo_refusals`): ``app``
    for an app asking, ``unreadable`` for access settings that cannot be read, ``no_roles``
    and ``lasting`` for main's facts that need a person, and ``refreshing`` once the builds
    run out while main's facts are still changing. The defaults are copied history's; an
    add-on's read gives its own. ``reads`` for a read of copied history; ``gated`` while the
    build checks Server history's switch for ``tool`` itself, which an add-on's admission
    does instead (`admitted`)."""

    tool: str
    refused: str = NOTHING
    exhausted: str = MOVING
    late: str | None = None
    app: str = APP
    unreadable: str = POLICY_UNREADABLE
    no_roles: str = NO_ROLES
    lasting: str = LASTING
    refreshing: str = REFRESHING
    reads: bool = False
    gated: bool = True

    def words(self, reason: Reason) -> str:
        """The words this call answers with for a refusal of main's facts (``reason``): its
        own for a reason it carries words for, else the table's."""
        own: dict[Reason, str] = {"no_roles": self.no_roles, "lasting": self.lasting}
        said = own.get(reason, WORDS[reason][0])
        return self.refreshing if said == REFRESHING else said


async def as_caller(
    runtime: McpRuntime,
    auth: AuthIdentity,
    call: CallReceipt,
    use: Callable[[Caller], Awaitable[str | Answer]],
    built: Built,
) -> str:
    """Run ``use`` for the caller, building the caller again when it meets a moved content
    epoch, directory generation or main's facts; what the stale read gathered is dropped with
    its transaction, receipt and all. ``call`` is the call's receipt, which each build fills
    in (`caller_of`) and which names the build it is. No caller: ``refused``, and the receipt
    says ``refused``; an app: ``APP``; main's facts refused for a reason that needs a person:
    its words at once. A build starts only within ``Retry.bound_s`` of the call's start and
    ``Retry.attempts`` builds, after its wait; once they run out the answer is the words for
    why main's facts refused the last build (`demo_refusals`) when they were what moved, else
    ``exhausted``, and the receipt says ``stale``.

    The call's one deadline is its receipt's (``call.deadline``, `receipted`). No build or
    wait starts past it, and build, work and each wait are cut off at it; its one check is at
    the commit that carries the receipt (`commit_with_receipt`), which rolls a late call back
    and lifts the cut-off once it passes, so an answer committed in time is returned whole.
    Met in a wait, the answer is as when the builds run out; met anywhere else, ``late``. A
    read ends in one ``demo.read`` line, whatever happens."""
    deadline = call.deadline
    assert deadline is not None  # `receipted` gives every call one
    builds = _Builds(runtime.demo, built, call, deadline)
    try:
        while (answer := await builds.attempt(runtime, auth, use)) is None:
            if not await builds.waited():
                return builds.ran_out(built.exhausted)
        return answer
    except BaseException as err:
        builds.tally.err_type = type(err).__name__
        raise
    finally:
        if built.reads:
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


async def read_for_caller(
    runtime: McpRuntime,
    auth: AuthIdentity,
    limit: int = 5,
    query: str | None = None,
    since: str | None = None,
    until: str | None = None,
) -> str:
    """What the caller's turn may read: each day's title, then its messages; with a ``query``,
    the days that match it, each with the part that matched; with ``since`` or ``until``, only
    the days in that period (`_period`). After them, what part is missing, then, when the
    asker holds a room this room's audience may not read, that they may read more in a direct
    message (`ALONE`). Nothing found where the copy is not readable at all says why instead,
    still being set up or no longer kept, and still that a direct message may read more. The
    call leaves one receipt; a period the agent wrote wrong leaves a ``refused`` one."""
    period = _period(since, until)
    words = (query or "").strip()

    async def read(caller: Caller, call: CallReceipt, period: Period) -> str | Answer:
        found = await runtime.demo.read(
            caller.engine,
            caller.audience,
            receipt=call,
            limit=limit,
            query=words,
            period=period,
        )
        lines = list(found.notice())
        if len(words) > MAX_QUERY:
            lines.append(QUERY_SHORTENED)
        if caller.audience.reads_more_alone:  # the asker's rooms, never what was found
            lines.append(ALONE)
        if found.records:
            body = "\n\n".join(f"{r.title} (day {r.id})\n{r.text}".rstrip() for r in found.records)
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

    async def body(call: CallReceipt) -> str:
        if period is None:
            call.outcome = "refused"
            return NOT_A_PERIOD
        use = partial(read, call=call, period=period)
        built = Built(READ_TOOL, late=SEARCH_TOO_WIDE, reads=True)
        return await as_caller(runtime, auth, call, use, built)

    return await receipted(runtime, auth, READ_TOOL, body, seconds=runtime.demo.read_deadline_s)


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
            act, deadline = RenameDay(caller.audience), call.deadline
            assert deadline is not None  # `receipted` gives every call one
            request = ChangeRequest(
                RENAME_DAY, CallActor(caller.person), caller.tenant_id, RecordId(target), intent,
                act, runtime.demo.now(), partial(act.record_and_commit, call=call),
                wait_s=deadline.left(),
            )  # fmt: skip
            return _said(call, await runtime.demo.run_change(caller.engine, request))

        return await as_caller(runtime, auth, call, rename, Built(RENAME_TOOL, exhausted=NOT_FOUND))

    seconds = runtime.demo.call_deadline_s
    return await receipted(runtime, auth, RENAME_TOOL, body, seconds=seconds)


async def undo_for_caller(runtime: McpRuntime, auth: AuthIdentity, change: str) -> str:
    """Undo the caller's own change: the journal names the tool that made it. A notebook's
    take-down is undone for its maker, and its receipt says ``nothing``, since it shows no
    stored company data; that receipt is best effort, so a take-down that happened, or was
    accepted and is not confirmed yet, keeps its own answer (`Kept`). Anything else is a
    rename, put back only where the caller can read the day now. Either way the call leaves
    one receipt and has one deadline, which covers finding the change. A change that is
    missing, someone else's or unreadable here, a malformed number, retries that ran out and a
    call past its deadline all get the one answer for a change not found (`NO_SUCH`)."""
    number = _number(change)

    async def body(call: CallReceipt) -> str | Kept:
        deadline = call.deadline
        assert deadline is not None  # `receipted` gives every call one
        if number is not None:
            try:
                async with deadline.bound():
                    maker, tool = await _made_with(runtime, auth, ChangeId(number))
            except CallLate:
                return NO_SUCH
            if maker is not None and tool == take_down.TOOL:
                call.outcome = "nothing"
                ends = asyncio.get_running_loop().time() + deadline.at - deadline.clock()
                return Kept(await undo_notebook(runtime, maker, ChangeId(number), ends))

        async def undo(caller: Caller) -> str:
            if number is None:
                call.outcome = "refused"
                return NO_SUCH
            act = RenameDay(caller.audience)
            request = UndoRequest(
                RENAME_DAY, CallActor(caller.person), caller.tenant_id, ChangeId(number),
                act, runtime.demo.now(), partial(act.record_and_commit, call=call),
                wait_s=deadline.left(),
            )  # fmt: skip
            said = _said(call, await runtime.demo.undo_change(caller.engine, request))
            return NO_SUCH if said == _NO_SUCH_RENAME else said

        return await as_caller(
            runtime, auth, call, undo, Built(UNDO_TOOL, refused=NO_SUCH, exhausted=NO_SUCH)
        )

    return await receipted(runtime, auth, UNDO_TOOL, body, seconds=runtime.demo.call_deadline_s)


async def _made_with(
    runtime: McpRuntime, auth: AuthIdentity, change: ChangeId
) -> tuple[Maker | None, str | None]:
    """The person the call is made for, as a maker, and the tool that made ``change`` for them
    (None when there is no such person or change)."""
    maker = await maker_of(runtime, auth)
    if maker is None:
        return None, None
    async with maker.engine.connect() as conn:
        return maker, await take_down.tool_of(conn, maker.tenant_id, change, maker.person)


READ_INPUTS: Final = {
    "limit": "At most this many days, up to 20.",
    "query": (
        'Words to look for, such as "the launch budget". A word also finds its other forms, '
        'so "deploy" finds "deployed". Leave it out for the newest days.'
    ),
    "since": (
        "First day of a period the person named, such as a month, since March or last week, "
        "as a date like 2026-03-01. Do not invent a period they did not name."
    ),
    "until": "Last day of that period, as a date like 2026-03-31; it is included.",
}
"""What the read tool's arguments say to the model (its tool search reads them too)."""


def register_demo_workspace_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    """Register server history's read, rename and undo; with no data store there is nothing to
    register."""
    if runtime.data_engine is None:
        return

    async def search_server_history(
        ctx: Context,
        limit: Annotated[int, Field(description=READ_INPUTS["limit"])] = 5,
        query: Annotated[str | None, Field(description=READ_INPUTS["query"])] = None,
        since: Annotated[str | None, Field(description=READ_INPUTS["since"])] = None,
        until: Annotated[str | None, Field(description=READ_INPUTS["until"])] = None,
    ) -> str:
        """Search this Discord server's past messages, from Daimon's copy of its rooms, which
        can be some minutes behind. Use it for what was discussed over days or weeks, what
        happened on a date or in a period, and where something was mentioned across rooms. For
        a room's latest messages, one exact message, or a search by author, mention or
        attachment, read live with read_channel or search_messages. In a room it shows only
        what everyone who will see the answer may read; in the person's direct messages with
        Daimon, all they may read. If the answer says they may read more in a direct message,
        tell them only when little or nothing was found or they ask for more, and never fetch
        it here with a live read. Results are days, best match or newest first: speak of a day
        by its title, never by the number in brackets, which is for rename_server_history_day.
        Lines after the days say what part of the history is missing here, for example that
        part is still being copied: say them in your answer, then read live if the person
        still needs it. If nothing comes back, say that nothing they may read here matches, or
        that nothing in server history is readable for them here.
        """
        auth = await caller_auth(ctx)
        return await read_for_caller(runtime, auth, limit, query, since, until)

    async def rename_server_history_day(ctx: Context, day: str, title: str) -> str:
        """Give a saved day of server history a new title, for the person asking.

        `day` is the day's number from `search_server_history`; `title` is the new title, plain
        text of 1 to 120 characters. Only a day the person may read here can be renamed, and
        everyone who may read the day sees the new title. The rename is made at once. The
        reply says what changed and ends with that rename's number in brackets: keep it for
        `undo_change`, and speak of it as "that rename", never by its number. The person
        undoes it by asking you to.
        """
        return await rename_for_caller(runtime, await caller_auth(ctx), day, title)

    async def undo_change(ctx: Context, change: str) -> str:
        """Undo a change made for the person asking, when they ask you to ("undo that"): a
        rename in server history, or a notebook published read-only for them.

        `change` is the number that change's reply gave: a rename's in brackets, a
        notebook's in its `change` field. Never ask the person for it, and never show it.
        Only the person who made the change can undo it, once, within 30 days. A rename is
        put back only where they can still read the day, and only if it was not renamed
        again since. A notebook is taken down only while it is still the version that
        change published: a newer one is left alone, and no earlier one comes back. Say
        what the reply says and nothing more.
        """
        return await undo_for_caller(runtime, await caller_auth(ctx), change)

    # They read copied content: what they raise reaches FastMCP as fixed words alone.
    mcp.tool(copied_content_tool(search_server_history), name=READ_TOOL)
    mcp.tool(copied_content_tool(rename_server_history_day), name=RENAME_TOOL)
    mcp.tool(copied_content_tool(undo_change), name=UNDO_TOOL)
