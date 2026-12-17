"""Who a relayed call comes from, as Daimon verifies it: the one reader of a credential's bindings.

The identity relay authenticates a session's relay credential and parses the request
(`RelayEvidence`); this module gives its bindings their meaning. `verify_caller` reads the
records the binding names and returns one of:

- `VerifiedCaller`: the turn, routine or run the credential is bound to, with its kind, the
  account and person it is for, the agent its record runs, what it is bound to (its turn,
  fire, lease, watch) and where its answer goes (`Posting`).
- `Pending`: the session's row, or the turn holding its grant, is not written yet.
- `Invalid`: nothing the binding names holds: no turn, no routine, a caller from another
  organisation, or, checked again, a binding that changed.
- `ReadFailed`: a read the store reports as unreadable, checked again.

Called once by the relay, in the order and with the reads it has always made, so a call
signs what it signed before. The Spaces decision (`daimon.core.place_decision`) calls it a
second time inside its own snapshot, bound to the first answer (`bound`; the relay's own
check passes `FIRST`): only that kind's
checks run, for the same turn, fire and destination, with the decision's one clock, and any
difference is `Invalid`. It never follows a session to a newer turn, and a turn a wake
started is that wake's caller or `Invalid`, never a plain turn.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Final, Literal

from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.call_place import CallPlace, of_posting, of_turn
from daimon.core.errors import WatchFeatureUnreadable
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import (
    DM_ROUTINE_DESTINATION,
    RelayBinding,
    matching_turn,
    routine_conversation,
    routine_destination_key,
)
from daimon.core.routine_approval import revision_now
from daimon.core.stores import watches
from daimon.core.stores.lead_intake import execution_is_active, fire_revision
from daimon.core.stores.routines import get_routine
from daimon.core.stores.task_continuations import get_wake_row, running
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.core.stores.turn_origins import get_session_origin, list_active_origins
from daimon.core.turn_origin import origin_place

if TYPE_CHECKING:
    from daimon.core.stores.domain import (
        ContinuationReason,
        RoutineRow,
        TaskContinuationRow,
        TurnOriginRow,
    )
    from sqlalchemy.ext.asyncio import AsyncSession

#: Platforms whose rooms have facts, so a signed call there can name its room.
ROOM_PLATFORMS: Final = frozenset({"discord"})

CallerKind = Literal[
    "person", "helper", "turn", "routine", "dm_routine", "continuation", "watch_report"
]
"""`person`: a person's own turn, still running. `helper`: a turn an agent asked another
agent for. `turn`: any other turn the session runs (a continuation the checks below do not
vouch for, or one on a server that signs no wakes). `routine`: a routine's run posting to a
channel or thread, in its live fire. `dm_routine`: a routine's run posting to its owner's DM.
`continuation`: a queued continuation running in its thread (a timer, a hand-off, a watch
report in the thread its firing made). `watch_report`: a watch's report in its owner's DM."""


@dataclass(frozen=True, slots=True)
class Signs:
    """Which unattended callers the receiving server signs: its claim settings."""

    routines: bool = False
    dm: bool = False
    wakes: bool = False


@dataclass(frozen=True, slots=True)
class RelayEvidence:
    """What the relay authenticated and parsed for one request."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform: str
    person: str | None
    """The credential account's platform user id, as the token verifier read it."""
    agent_id: uuid.UUID
    """The credential's agent (`derive_agent_uuid` of its provider id)."""
    held: str | None
    """The room the credential is held to."""
    foreign: bool
    """The caller is a member of another organisation."""
    binding: RelayBinding
    """Every binding the credential carries, its fire and destination included."""
    signs: Signs


@dataclass(frozen=True, slots=True)
class Posting:
    """Where the caller's answer goes. `channel` is the channel a claim names: a turn's
    message channel, a routine's room or thread, a DM. `room` is the parent room whose things
    apply (None in a DM); `thread` the thread under it."""

    platform: str
    kind: str | None
    """The place kind, as `spaces.PATHS` names it."""
    channel: str | None
    room: str | None
    thread: str | None = None
    public_thread: bool = False


@dataclass(frozen=True, slots=True)
class VerifiedCaller:
    """A caller every binding of its credential was checked for. Two verifications agree
    when they are equal; the rows it carries for signing are not compared."""

    kind: CallerKind
    agent: str
    """The provider agent id its record runs: the credential's agent."""
    principal: uuid.UUID
    """The credential's account, the one its record names."""
    beneficiary: str | None
    """The platform user the call is for: the asker, a routine's owner, a run's requester."""
    granted: bool
    """The session's turn was found through the credential's own grant."""
    origin_id: uuid.UUID | None
    execution: str | None
    """What the run is bound to: a routine's fire, a continuation's row and lease holder."""
    revision: str | None
    """A routine's edit; a watch's id, revision, delivery and recorded delivery place."""
    posting: Posting
    held: str | None
    reason: ContinuationReason | None = None
    origin: TurnOriginRow | None = field(default=None, compare=False)
    routine: RoutineRow | None = field(default=None, compare=False)

    @property
    def signs_room(self) -> bool:
        """Whether its claim names a room: a Discord place with a channel. Read from the
        verified caller alone, before anything else is read or decided."""
        return self.posting.platform in ROOM_PLATFORMS and bool(self.posting.channel)

    @property
    def turn(self) -> bool:
        """Its claim is its turn's own (`person`, `helper`, `turn`)."""
        return self.kind in ("person", "helper", "turn")


@dataclass(frozen=True, slots=True)
class Pending:
    """The session's row, or the turn holding its grant, is not written yet."""

    reason: str


@dataclass(frozen=True, slots=True)
class Invalid:
    """Nothing the binding names holds, or, checked again, a binding changed."""

    reason: str


@dataclass(frozen=True, slots=True)
class ReadFailed:
    """A read the store reports as unreadable, on the check bound to an earlier answer."""

    reason: str


CallerCheck = VerifiedCaller | Pending | Invalid | ReadFailed


@dataclass(frozen=True, slots=True)
class FirstCheck:
    """No earlier answer to hold a check to: the relay's own check of a request (`FIRST`)."""


FIRST: Final = FirstCheck()


async def verify_caller(
    session: AsyncSession,
    evidence: RelayEvidence,
    *,
    now: datetime,
    bound: VerifiedCaller | FirstCheck,
) -> CallerCheck:
    """Who `evidence` is, read in `session` at `now`.

    With `FIRST`, every check the server's claim settings ask for runs in the relay's order
    and the first that holds names the caller; one whose watch cannot be read does not hold.
    Bound to an earlier answer, only that kind's checks run, for the same turn, and the
    identity links a placement needs too (a channel routine's owner is the credential's
    person): an answer that differs is `Invalid`, a watch that cannot be read `ReadFailed`.
    Every caller says which it is: nothing skips the bound check by leaving it out."""
    try:
        only = None if isinstance(bound, FirstCheck) else bound.kind
        found = await _verify(session, evidence, now=now, only=only)
    except WatchFeatureUnreadable:
        return ReadFailed("the watch feature could not be read")
    if isinstance(bound, FirstCheck):
        return found
    if isinstance(found, Pending | Invalid):
        return Invalid(found.reason)
    if isinstance(found, ReadFailed):
        return found
    if found != bound:
        return Invalid("the caller's binding changed")
    if found.kind == "routine" and found.beneficiary != evidence.person:
        return Invalid("the routine's owner is not the credential's person")
    return found


def place_of(evidence: RelayEvidence, caller: VerifiedCaller) -> CallPlace:
    """The place a Spaces decision judges for `caller`: a turn's own (`call_place.of_turn`),
    else where the run posts, for the person it is for (`call_place.of_posting`)."""
    if caller.origin is not None and caller.turn:
        return of_turn(
            caller.origin,
            person=caller.principal,
            asker_user_id=caller.beneficiary,
            held=caller.held,
        )
    posting = caller.posting
    return of_posting(
        evidence.tenant_id,
        platform=posting.platform,
        kind=posting.kind,
        person=caller.principal,
        asker_user_id=caller.beneficiary,
        room=posting.room,
        thread=posting.thread,
        held=caller.held,
        routine_id=caller.routine.id if caller.routine is not None else None,
    )


# ---- The checks, in the relay's order -------------------------------------------------------


async def _verify(
    session: AsyncSession, e: RelayEvidence, *, now: datetime, only: CallerKind | None
) -> CallerCheck:
    found = await _session_turn(session, e, now=now)
    if isinstance(found, Pending):
        return found
    origin, granted = found
    if origin is not None and (origin.sender_foreign or e.foreign):
        # Another organisation's member: never one of the workspace's own people.
        return Invalid("a caller from another organisation")
    b, signs, person = e.binding, e.signs, e.person
    if origin is None:
        if (
            only in (None, "routine")
            and signs.routines
            and b.routine_id is not None
            and b.session_key is None
            and not e.foreign
        ):
            return await _routine(session, e, now=now, strict=only is not None)
        return Invalid("nothing the credential is bound to is running")
    strict = only is not None
    if (
        only in (None, "dm_routine")
        and signs.routines
        and signs.dm
        and granted
        and b.session_key is not None
        and b.dm_channel is not None
        and person
        and (row := await _dm_routine(session, e, origin, person=person, now=now)) is not None
    ):
        return _caller(e, "dm_routine", origin, granted, _dm_posting(b.dm_channel), routine=row)
    if signs.wakes and granted and person and not _live(origin, now=now):
        wake = await _wake(session, e, origin, now=now, strict=strict)
        if isinstance(wake, VerifiedCaller) and only in (None, wake.kind):
            return wake
        if strict and wake is not None:
            # A turn a wake started is that wake's caller or nothing, never a plain turn.
            return wake if isinstance(wake, Invalid) else Invalid(f"the caller is not a {only}")
    kind = "person" if _live(origin, now=now) else "helper" if origin.helper_of else "turn"
    if only is not None and only != kind:
        return Invalid(f"the caller is no longer a {only}")
    return _caller(e, kind, origin, granted, _turn_posting(origin))


async def _session_turn(
    session: AsyncSession, e: RelayEvidence, *, now: datetime
) -> tuple[TurnOriginRow | None, bool] | Pending:
    """The turn the calling session runs now, if any, and whether its grant found it.

    The binding names the session's `thread_sessions` row. With the session's execution
    grant, the turn is the one holding it now (`bind_origin_session`), so each call names the
    turn that made it, beside a queued turn or after the row was replaced. Without one a turn
    counts only while that row is the caller's live session and runs one turn in its thread.
    Pending while that row is missing, or with a grant while no turn holds it."""
    b = e.binding
    if b.session_key is None:
        return None, False
    row = await get_thread_session_by_id(session, id=b.session_key)
    if row is None:
        return Pending("the credential's conversation is not recorded yet")
    if (row.tenant_id, row.account_id, row.platform) != (e.tenant_id, e.account_id, e.platform):
        return None, False
    if b.grant is not None:
        held = await get_session_origin(
            session,
            tenant_id=e.tenant_id,
            account_id=e.account_id,
            platform=e.platform,
            chat_session_id=b.grant,
            now=now,
        )
        if held is None:
            return Pending("nothing holds the credential's grant yet")
        origins = [held]
    elif row.status != "live":
        return None, False
    else:
        origins = await list_active_origins(
            session, tenant_id=e.tenant_id, account_id=e.account_id, platform=e.platform, now=now
        )
    turn = matching_turn(
        origins, tenant_id=e.tenant_id, agent_id=e.agent_id, thread_id=row.thread_id
    )
    return turn, turn is not None and b.grant is not None


def _live(origin: TurnOriginRow, *, now: datetime) -> bool:
    """A person's own turn still running: started by their message, not a helper's, not
    expired. It proves the turn runs, not how old its message is."""
    return (
        origin.human_invocation is True
        and bool(origin.platform_message_id)
        and origin.helper_of is None
        and origin.expires_at > now
    )


async def routine_run(
    session: AsyncSession, e: RelayEvidence, *, now: datetime, live: bool
) -> RoutineRow | None:
    """The routine a scheduled run's credential names, or None.

    Only a routine of this tenant that runs this agent (by id) and is still owned by the
    user the run started for counts; a routine since deleted, handed to someone else or aimed
    at another agent names nobody. With `live`, also only while the fire the credential was
    minted in still runs at `now` (`routine_execution`): a finished, timed-out or cancelled
    run, or a credential that names no fire, names nobody."""
    b = e.binding
    if b.routine_id is None or (live and b.execution is None):
        return None
    row = await get_routine(session, b.routine_id, tenant_id=e.tenant_id)
    if (
        row is None
        or not row.created_by_user_id
        or row.created_by_user_id != b.owner
        or derive_agent_uuid(tenant_id=e.tenant_id, ma_agent_id=row.agent_id) != e.agent_id
    ):
        return None
    if live:
        assert b.execution is not None
        if not await execution_is_active(session, e.tenant_id, b.routine_id, b.execution, now=now):
            return None
    return row


async def _routine(
    session: AsyncSession, e: RelayEvidence, *, now: datetime, strict: bool
) -> CallerCheck:
    """A channel or thread routine's run: in a fire still running, still posting where it
    did when the run started, to a room a claim can name; the room from the routine's own
    row, never from the request. Bound to an earlier answer, the routine is also still at
    the revision its fire began with (`fire_revision`), which a fire that could not read it
    has none of."""
    row = await routine_run(session, e, now=now, live=True)
    if row is None or routine_destination_key(row) != e.binding.destination:
        return Invalid("no routine run")
    if strict:
        assert e.binding.execution is not None  # `routine_run` with `live` requires one
        began = await fire_revision(session, e.tenant_id, row.id, e.binding.execution, now=now)
        if began is None or began != await revision_now(session, row):
            return Invalid("the routine is not at the revision its fire began with")
    where = routine_conversation(row)
    if e.platform not in ROOM_PLATFORMS or where is None or not where.get("channel_id"):
        return Invalid("the routine posts to no room")
    channel, parent = where["channel_id"], where.get("parent_channel_id")
    thread = where.get("place_type") == "thread"
    posting = Posting(
        e.platform,
        "thread" if thread else "channel",
        channel,
        parent if thread else channel,
        channel if thread else None,
    )
    return VerifiedCaller(
        "routine",
        row.agent_id,
        e.account_id,
        row.created_by_user_id,
        False,
        None,
        str(e.binding.execution),
        row.updated_at.isoformat(),
        posting,
        e.held,
        routine=row,
    )


async def _dm_routine(
    session: AsyncSession, e: RelayEvidence, origin: TurnOriginRow, *, person: str, now: datetime
) -> RoutineRow | None:
    """The routine whose live fire posting to its owner's DM a call comes from, or None.

    `origin` is the turn holding the credential's own grant. It must be that routine's
    unattended turn in a fresh `dm:` scope: no person's message, not a helper's, not a
    watch's or timer's (they never reach the owner). The owner is the signed-in person, the
    credential's and the routine's, which still posts to that person's DM, runs this agent,
    is enabled and unedited since the fire began; and the fire is still running."""
    b = e.binding
    if (
        b.execution is None
        or b.revision is None
        or b.dm_channel is None
        or b.routine_id is None
        or b.destination != DM_ROUTINE_DESTINATION
        or b.owner != person
        or origin.helper_of is not None
        or origin.human_invocation is not False
        or origin.attended
        or not origin.own_dm_reach
        or origin.platform != "discord"
        or not origin.thread_id.startswith(DM_SCOPE_PREFIX)
        or origin.parent_channel_id != origin.thread_id
        or origin.platform_channel_id is not None
        or origin.platform_message_id is not None
        or origin.expires_at <= now
    ):
        return None
    row = await get_routine(session, b.routine_id, tenant_id=e.tenant_id)
    if (
        row is None
        or not row.enabled
        or row.destination_kind != "dm"
        or not row.created_by_user_id == row.destination_id == person
        or routine_destination_key(row) != DM_ROUTINE_DESTINATION
        or derive_agent_uuid(tenant_id=e.tenant_id, ma_agent_id=row.agent_id) != e.agent_id
        or row.updated_at != datetime.fromisoformat(b.revision)
        or not await execution_is_active(session, e.tenant_id, b.routine_id, b.execution, now=now)
    ):
        return None
    return row


async def _wake(
    session: AsyncSession, e: RelayEvidence, origin: TurnOriginRow, *, now: datetime, strict: bool
) -> VerifiedCaller | Invalid | None:
    """The wake `origin`'s turn runs for: a watch report in its owner's DM, else a queued
    continuation in its thread. None when no wake started the turn, or it is not in such a
    place; `Invalid` when one did and does not hold at `now`. The first check then signs the
    turn as a turn, as it always has; a check bound to an earlier answer never does."""
    if e.signs.dm and e.binding.dm_channel is not None:
        report = await _watch_report(session, e, origin, now=now, strict=strict)
        if report is not None:
            return report
    return await _continuation(session, e, origin, now=now, strict=strict)


async def _wake_row(
    session: AsyncSession, e: RelayEvidence, origin: TurnOriginRow
) -> TaskContinuationRow | None:
    """The continuation row claimed under the id `origin`'s turn took
    (`turn_origin.wake_turn`), whatever became of its lease since: only a wake's turn has one."""
    return await get_wake_row(
        session, tenant_id=e.tenant_id, platform=e.platform, owner=origin.id.hex
    )


def _runs_for(
    row: TaskContinuationRow, e: RelayEvidence, origin: TurnOriginRow, *, now: datetime
) -> bool:
    """`row` still runs `origin`'s turn at `now` (`running`), for this requester and agent."""
    return (
        running(row, now=now)
        and row.requester_account_id == origin.account_id == e.account_id
        and row.requester_external_user_id == e.person
        and row.target_ma_agent_id == origin.responder_ma_agent_id
    )


async def _watch(
    session: AsyncSession, row: TaskContinuationRow, *, now: datetime, strict: bool
) -> watches.WatchRun | None:
    """The watch behind a report row, still running it where the row names
    (`stores.watches.watch_runs`). Unreadable: on the first check it does not run, as
    before; on a check bound to an earlier answer it raises."""
    try:
        return await watches.watch_runs(session, row, now=now)
    except WatchFeatureUnreadable:
        if strict:
            raise
        return None


def _watch_revision(run: watches.WatchRun, delivered: str | None) -> str:
    watch, firing = run.watch, run.firing
    return (
        f"watch {watch.id} r{watch.revision} {watch.delivery} {delivered} fired r{firing.revision}"
    )


async def _watch_report(
    session: AsyncSession, e: RelayEvidence, origin: TurnOriginRow, *, now: datetime, strict: bool
) -> VerifiedCaller | Invalid | None:
    """A watch report's live turn in its owner's fresh DM scope; None when the turn is not
    in such a scope or no report started it, `Invalid` when one did and does not hold.

    The credential binds only its session, grant and the owner's DM, opened by the report
    before its turn. The turn holds that grant, is no person's and no helper's, and took its
    claim's owner as its id; that claim is a `watch_report` still running under its lease for
    this owner and agent, its watch still reports to the owner's DM (`watch_runs`), and the
    firing recorded this session as the one it runs on. The continuation and its lease, the
    firing and its revision, the watch, its owner, agent, expiry and delivery, the DM and the
    recorded session are checked together, in one read."""
    b = e.binding
    if (
        b.dm_channel is None
        or b.routine_id is not None
        or b.session_key is None
        or origin.helper_of is not None
        or origin.human_invocation is not False
        or origin.attended
        or origin.platform != "discord"
        or not origin.thread_id.startswith(DM_SCOPE_PREFIX)
        or origin.parent_channel_id != origin.thread_id
        or origin.platform_channel_id is not None
        or origin.platform_message_id is not None
        or origin.expires_at <= now
    ):
        return None
    row = await _wake_row(session, e, origin)
    if row is None or row.reason != "watch_report":
        return None
    if not _runs_for(row, e, origin, now=now):
        return Invalid("the watch report no longer runs this turn")
    firing = await watches.get_firing(session, row.idempotency_key)
    watch = None if firing is None else await watches.get_watch(session, firing.watch_id)
    mapping = await get_thread_session_by_id(session, id=b.session_key)
    if (
        firing is None
        or watch is None
        or watch.delivery != "dm"
        or watch.owner_external_id != e.person
        or mapping is None
        or firing.delivery_session_id != mapping.ma_session_id
        or (run := await _watch(session, row, now=now, strict=strict)) is None
    ):
        return Invalid("the watch does not report to this DM on this session")
    return _caller(
        e,
        "watch_report",
        origin,
        True,
        _dm_posting(b.dm_channel),
        execution=f"{row.id} {row.lease_owner}",
        revision=_watch_revision(run, firing.delivery_session_id),
        reason="watch_report",
    )


async def _continuation(
    session: AsyncSession, e: RelayEvidence, origin: TurnOriginRow, *, now: datetime, strict: bool
) -> VerifiedCaller | Invalid | None:
    """The queued continuation `origin` runs in its thread; None when the turn is not in a
    thread or no wake started it, `Invalid` when one did and does not hold.

    Its origin and signed channel must be one thread under the row's parent: the row's own
    thread, or for a watch report the new thread its firing made (the watch is checked again,
    `watch_runs`). Bound to an earlier answer, a watch's report in the thread it watches is
    checked too: its watch still runs it (`watch_runs`: firing, revision, delivery, expiry)
    on the calling session. A turn in the channel itself, a DM or channel scope, a helper,
    and a thread off a platform whose rooms have facts find none. It posts there as a
    routine would, for the requester."""
    thread = origin.thread_id
    if (
        origin.helper_of is not None
        or origin_place(origin) == "dm"
        or thread.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX))
        or origin.platform_channel_id != thread
        or thread == origin.parent_channel_id
    ):
        return None
    row = await _wake_row(session, e, origin)
    if row is None:
        return None
    if not _runs_for(row, e, origin, now=now) or row.parent_channel_id != origin.parent_channel_id:
        return Invalid("the continuation no longer runs this turn")
    revision: str | None = None
    if row.thread_id != thread:
        if row.reason != "watch_report":
            return Invalid("the continuation runs in another thread")
        firing = await watches.get_firing(session, row.idempotency_key)
        if firing is None or firing.delivery_thread_id != thread:
            return Invalid("the report's firing made another thread")
        run = await _watch(
            session, row.model_copy(update={"thread_id": thread}), now=now, strict=strict
        )
        if run is None:
            return Invalid("the watch no longer runs its report here")
        revision = _watch_revision(run, thread)
    elif strict and row.reason in ("watch_fired", "watch_report"):
        # Only bound, so Off reads what it always read.
        run = await _watch(session, row, now=now, strict=True)
        key = e.binding.session_key
        mapping = None if key is None else await get_thread_session_by_id(session, id=key)
        if run is None or mapping is None or run.watch.session_id != mapping.ma_session_id:
            return Invalid("the watch no longer runs its report on this session")
    if e.platform not in ROOM_PLATFORMS:
        return None
    return _caller(
        e,
        "continuation",
        origin,
        True,
        Posting(e.platform, "thread", thread, row.parent_channel_id, thread),
        execution=f"{row.id} {row.lease_owner}",
        revision=revision,
        reason=row.reason,
    )


def _caller(
    e: RelayEvidence,
    kind: CallerKind,
    origin: TurnOriginRow,
    granted: bool,
    posting: Posting,
    *,
    routine: RoutineRow | None = None,
    execution: str | None = None,
    revision: str | None = None,
    reason: ContinuationReason | None = None,
) -> VerifiedCaller:
    if routine is not None:
        execution, revision = str(e.binding.execution), routine.updated_at.isoformat()
    return VerifiedCaller(
        kind,
        origin.responder_ma_agent_id,
        e.account_id,
        e.person,
        granted,
        origin.id,
        execution if execution is not None else e.binding.grant,
        revision,
        posting,
        e.held,
        reason,
        origin=origin,
        routine=routine,
    )


def _dm_posting(channel: str) -> Posting:
    return Posting("discord", "dm", channel, None)


def _turn_posting(origin: TurnOriginRow) -> Posting:
    """A turn's own place: the channel its message can be read in, the room and thread its
    answer goes to."""
    kind = origin_place(origin)
    thread = origin.thread_id if origin.thread_id != origin.parent_channel_id else None
    return Posting(
        origin.platform,
        kind,
        origin.platform_channel_id,
        None if kind == "dm" else origin.parent_channel_id,
        None if kind == "dm" else thread,
        origin.public_thread,
    )


__all__ = [
    "ROOM_PLATFORMS",
    "CallerCheck",
    "CallerKind",
    "FIRST",
    "FirstCheck",
    "Invalid",
    "Pending",
    "Posting",
    "ReadFailed",
    "RelayEvidence",
    "Signs",
    "VerifiedCaller",
    "place_of",
    "routine_run",
    "verify_caller",
]
