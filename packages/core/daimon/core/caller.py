"""Who a relayed call comes from: the records a session's relay credential is bound to.

The identity relay (`daimon.adapters.mcp.identity_relay`) authenticates a session's relay
credential and signs who is calling. These readers say which turn, routine run or wake the
credential's binding (`mcp_identity.RelayBinding`) names now. Each opens its own database
sessions and only reads. Expiries are judged at the `now` the caller passes, except a
routine fire's, which `stores.lead_intake.execution_is_active` judges at the current time
once it has read the fire.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, assert_never

from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.agent_chat_requester import driver_signed_in
from daimon.core.call_place import of_turn
from daimon.core.config import SignedIdentityServer
from daimon.core.errors import WatchFeatureUnreadable
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import (
    DM_ROUTINE_DESTINATION,
    REQUESTER_PLATFORMS,
    UNOPENED_DM_PLACE,
    IdentityClaims,
    RelayBinding,
    RequesterKind,
    TurnPlace,
    WakeReason,
    caller_claims,
    matching_turn,
    origin_turn_place,
    relay_url,
    requester_conversation,
    routine_conversation,
    routine_destination_key,
    routine_revision,
    watch_conversation,
    workflow_revision,
)
from daimon.core.mcp_server_url import same_ascii_mcp_url
from daimon.core.place_decision import Off, Operation, decide_operation
from daimon.core.signed_room import (
    SignedRoom,
    decided_room,
    routine_room,
    signs_room,
    turn_room,
)
from daimon.core.stores import watches
from daimon.core.stores.domain import (
    ContinuationReason,
    RoutineRow,
    TaskContinuationRow,
    TurnOriginRow,
    WatchRow,
)
from daimon.core.stores.lead_intake import execution_is_active
from daimon.core.stores.routines import get_routine
from daimon.core.stores.task_continuations import get_running_wake_row
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.core.stores.turn_origins import get_session_origin, list_active_origins
from daimon.core.turn_origin import origin_place
from daimon.core.workflows.place import BoundStep, bound_step
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class SessionTurn:
    #: The person's turn the calling session runs now, or None.
    origin: TurnOriginRow | None = None
    #: Whether it was found through the credential's own grant.
    granted: bool = False
    #: Whether the session's row, or with a grant the turn holding it, is not written yet.
    pending: bool = False
    #: The queued turn that asked for a call its person approved, when this is the turn the
    #: press woke (`pressed_call.pressed_turn`): the call keeps that turn's reason.
    asked_as: FollowUpReason | None = None


type Sessions = async_sessionmaker[AsyncSession]
type Lookup = Callable[[], Awaitable[SessionTurn]]


@dataclass(frozen=True)
class AuthenticatedSource:
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    agent_id: uuid.UUID
    binding: RelayBinding
    platform: str
    workspace: str | None
    person: str | None
    foreign_home: bool
    held_channel: Callable[[], str | None]


@dataclass(frozen=True)
class EvidenceReader:
    sessions: Sessions
    clock: Callable[[], datetime]
    turn: Callable[[datetime], Awaitable[SessionTurn]]
    chat_session: Callable[[str], Awaitable[str | None]]
    wait: Callable[[Lookup], Awaitable[tuple[SessionTurn, float | None]]]
    turn_awaited: Callable[[float], None]
    operation: Callable[[TurnOriginRow], Operation]
    poll_message: Callable[[str], bool]


@dataclass(frozen=True)
class Chat:
    turn: TurnOriginRow


@dataclass(frozen=True)
class RoutineFire:
    routine: RoutineRow
    turn: TurnOriginRow | None


FollowUpReason = Literal[
    "task_handoff",
    "private_input_applied",
    "timer",
    "github_access_ready",
    "github_person_continuing",
    "job_finished",
    "confirmed_call",
]
WatchReportReason = Literal["watch_fired", "watch_report"]


@dataclass(frozen=True)
class FollowUp:
    turn: TurnOriginRow
    reason: FollowUpReason


@dataclass(frozen=True)
class WatchReport:
    turn: TurnOriginRow
    reason: WatchReportReason


@dataclass(frozen=True)
class WatchPoll:
    watch: WatchRow


@dataclass(frozen=True)
class WorkflowStep:
    step: BoundStep


@dataclass(frozen=True)
class AgentChat:
    managed_session_id: str


@dataclass(frozen=True)
class FallbackTurn:
    turn: TurnOriginRow
    granted: bool


@dataclass(frozen=True)
class Unknown:
    pass


type Matched = Chat | RoutineFire | FollowUp | WatchReport | WatchPoll | WorkflowStep | AgentChat
type Origin = Matched | FallbackTurn | Unknown


@dataclass(frozen=True)
class LegacyAttribution:
    place: TurnPlace | None
    room: SignedRoom | None


@dataclass(frozen=True)
class LateRoutine:
    binding: RelayBinding


@dataclass(frozen=True)
class LateStep:
    binding: RelayBinding


@dataclass(frozen=True)
class LateDriver:
    managed_session_id: str


type RequesterEvidence = TurnOriginRow | WatchRow | LateRoutine | LateStep | LateDriver | None


@dataclass(frozen=True)
class Observation:
    source: AuthenticatedSource
    legacy: LegacyAttribution
    requester: RequesterEvidence
    now: datetime
    held: float


@dataclass(frozen=True)
class Verified[O: Matched](Observation):
    origin: O


@dataclass(frozen=True)
class LegacyOnly(Observation):
    origin: FallbackTurn | Unknown


@dataclass(frozen=True)
class Pending:
    lookup: Literal["turn", "driver"]


@dataclass(frozen=True)
class MissingStart:
    pass


@dataclass(frozen=True)
class Revoked:
    pass


@dataclass(frozen=True)
class ReadFailed:
    pass


@dataclass(frozen=True)
class Refused:
    reason: Literal["watch_poll_refused", "watch_poll_tool_refused", "bad_body"]


type Attributed = Verified[Matched] | LegacyOnly
type Check = Attributed | Pending | MissingStart | Revoked | ReadFailed | Refused


@dataclass(frozen=True)
class RequesterStamp:
    person: str | None
    conversation: Mapping[str, str | None] | None
    kind: RequesterKind | None
    wake_origin: TurnOriginRow | None


async def session_turn(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    platform: str,
    now: datetime,
) -> SessionTurn:
    """The person's turn the calling session is running now, if any.

    The binding names the session's `thread_sessions` row. With the session's
    execution grant, the turn is the one holding it now (`bind_origin_session`),
    so each call names the turn that made it, beside a queued turn or after the
    row was replaced. Without one (a session with no grant) a turn counts only
    while that row is the caller's live session and runs one turn in its thread.

    It is pending while that row is missing, or with a grant while no turn holds it:
    the session was made for a turn that is not written yet, or has let it go.
    """
    if binding.session_key is None:
        return SessionTurn()
    async with sessionmaker() as session:
        row = await get_thread_session_by_id(session, id=binding.session_key)
        if row is None:
            return SessionTurn(pending=True)
        if (row.tenant_id, row.account_id, row.platform) != (tenant_id, account_id, platform):
            return SessionTurn()
        if binding.grant is not None:
            held = await get_session_origin(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                platform=platform,
                chat_session_id=binding.grant,
                now=now,
            )
            if held is None:
                return SessionTurn(pending=True)
            origins = [held]
        elif row.status != "live":
            return SessionTurn()
        else:
            origins = await list_active_origins(
                session, tenant_id=tenant_id, account_id=account_id, platform=platform, now=now
            )
    turn = matching_turn(origins, tenant_id=tenant_id, agent_id=agent_id, thread_id=row.thread_id)
    return SessionTurn(turn, granted=turn is not None and binding.grant is not None)


def is_live_person_turn(origin: TurnOriginRow, *, now: datetime) -> bool:
    """Whether `origin` is a person's own turn still running: started by their message,
    not a helper's, and not expired. It proves the turn runs, not how old its message is."""
    return (
        origin.human_invocation is True
        and bool(origin.platform_message_id)
        and origin.helper_of is None
        and origin.expires_at > now
    )


async def thread_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> tuple[ContinuationReason, str, SignedRoom] | None:
    """The reason, thread and room kind of the queued continuation `origin` runs, or None.

    A wake's turn takes its claim's owner as its origin id (`turn_origin.wake_turn`), so
    the row is found from the turn alone: claimed by that owner, started and inside its
    lease, for this workspace, platform, requester and agent. Its origin and signed channel
    must be one thread under the row's parent: the row's own thread, or for a watch report
    the new thread its firing made (`stores.watches.watch_runs` rechecks the watch). A turn
    in the channel itself, a DM or channel scope and a helper find none. The room is judged
    as a routine posting there judges it (`routine_room`), never as the turn's own. Reads only.
    """
    thread = origin.thread_id
    if (
        origin.helper_of is not None
        or origin_place(origin) == "dm"
        or thread.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX))
        or origin.platform_channel_id != thread
        or thread == origin.parent_channel_id
    ):
        return None
    async with sessionmaker() as session:
        row = await _running_wake(
            session, origin, tenant_id=tenant_id, account_id=account_id, person=person,
            platform=platform, now=now,
        )  # fmt: skip
        if row is None or row.parent_channel_id != origin.parent_channel_id:
            return None
        if row.thread_id != thread and not (
            row.reason == "watch_report"
            and (firing := await watches.get_firing(session, row.idempotency_key)) is not None
            and firing.delivery_thread_id == thread
            and await _watch_still_runs(session, row.model_copy(update={"thread_id": thread}), now)
        ):
            return None
    destination = {
        "place_type": "thread",
        "channel_id": thread,
        "parent_channel_id": row.parent_channel_id,
    }
    found = await routine_room(
        sessionmaker, tenant_id=tenant_id, platform=platform, destination=destination,
        person=person, now=now,
    )  # fmt: skip
    return None if found is None else (row.reason, found[0], found[1])


async def _running_wake(
    session: AsyncSession,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> TaskContinuationRow | None:
    """The wake row `origin`'s turn runs, in any thread, for this requester and agent."""
    row = await get_running_wake_row(
        session, tenant_id=tenant_id, platform=platform, thread_id=None,
        owner=origin.id.hex, now=now,
    )  # fmt: skip
    if (
        row is None
        or not row.requester_account_id == origin.account_id == account_id
        or row.requester_external_user_id != person
        or row.target_ma_agent_id != origin.responder_ma_agent_id
    ):
        return None
    return row


async def _watch_still_runs(session: AsyncSession, row: TaskContinuationRow, now: datetime) -> bool:
    """Whether the watch behind a report still runs it in the place `row` names. A watch
    whose feature cannot be read does not."""
    try:
        return await watches.watch_runs(session, row, now=now) is not None
    except WatchFeatureUnreadable:
        return False


async def is_dm_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> bool:
    """Whether `origin` is a watch report's live turn in its owner's fresh DM scope.

    The credential binds only its session, grant and the owner's DM, opened by the report
    before its turn. The turn holds that grant, is no person's and no helper's, and took
    its claim's owner as its id; that claim is a `watch_report` still running under its
    lease for this owner and agent, its watch still reports to the owner's DM
    (`stores.watches.watch_runs`), and the firing recorded this session as the one it runs on.
    """
    if (
        binding.dm_channel is None
        or binding.routine_id is not None
        or binding.session_key is None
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
        return False
    async with sessionmaker() as session:
        row = await _running_wake(
            session, origin, tenant_id=tenant_id, account_id=account_id, person=person,
            platform=platform, now=now,
        )  # fmt: skip
        if row is None or row.reason != "watch_report":
            return False
        firing = await watches.get_firing(session, row.idempotency_key)
        watch = None if firing is None else await watches.get_watch(session, firing.watch_id)
        mapping = await get_thread_session_by_id(session, id=binding.session_key)
        return (
            firing is not None
            and watch is not None
            and watch.delivery == "dm"
            and watch.owner_external_id == person
            and mapping is not None
            and firing.delivery_session_id == mapping.ma_session_id
            and await _watch_still_runs(session, row, now)
        )


async def routine_run(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    live: bool = False,
) -> RoutineRow | None:
    """The routine a scheduled run's credential names, or None.

    Only a routine of this tenant that runs this agent (by id) and is still owned by
    the user the run started for counts; a routine since deleted, handed to someone
    else or aimed at another agent names nobody. With `live`, also only while the fire
    the credential was minted in still runs (`routine_execution`): a finished, timed-out
    or cancelled run, or a credential that names no fire, names nobody.
    """
    if binding.routine_id is None or (live and binding.execution is None):
        return None
    async with sessionmaker() as session:
        row = await get_routine(session, binding.routine_id, tenant_id=tenant_id)
        if (
            row is None
            or not row.created_by_user_id
            or row.created_by_user_id != binding.owner
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) != agent_id
        ):
            return None
        if live:
            assert binding.execution is not None
            if not await execution_is_active(
                session, tenant_id, binding.routine_id, binding.execution
            ):
                return None
    return row


def is_dm_routine_turn(origin: TurnOriginRow, *, now: datetime) -> bool:
    """Whether an origin has the shape and reach of a running owner's DM fire."""
    return (
        origin.helper_of is None
        and origin.human_invocation is False
        and not origin.attended
        and origin.own_dm_reach
        and origin.platform == "discord"
        and origin.thread_id.startswith(DM_SCOPE_PREFIX)
        and origin.parent_channel_id == origin.thread_id
        and origin.platform_channel_id is None
        and origin.platform_message_id is None
        and origin.expires_at > now
    )


async def dm_routine_run(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    person: str,
    now: datetime,
) -> RoutineRow | None:
    """The routine whose live fire posting to its owner's DM a call comes from, or None.

    `origin` is the turn holding the credential's own grant. It must be that routine's
    unattended turn in a fresh `dm:` scope: no person's message, not a helper's, not a
    watch's or timer's (they never reach the owner). The owner is the signed-in person,
    the credential's and the routine's, which still posts to that person's DM, runs this
    agent, is enabled and unedited since the fire began; and the fire is still running
    (`routine_execution`). Checked on every call, so a pause or an edit stops the next.
    """
    if (
        binding.execution is None
        or binding.revision is None
        or binding.dm_channel is None
        or binding.routine_id is None
        or binding.destination != DM_ROUTINE_DESTINATION
        or binding.owner != person
        or not is_dm_routine_turn(origin, now=now)
    ):
        return None
    async with sessionmaker() as session:
        row = await get_routine(session, binding.routine_id, tenant_id=tenant_id)
        if (
            row is None
            or not row.enabled
            or row.destination_kind != "dm"
            or not row.created_by_user_id == row.destination_id == person
            or routine_destination_key(row) != DM_ROUTINE_DESTINATION
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) != agent_id
            or row.updated_at != datetime.fromisoformat(binding.revision)
            or not await execution_is_active(
                session, tenant_id, binding.routine_id, binding.execution
            )
        ):
            return None
        return row


async def _workflow_step_run(
    sessions: Sessions, binding: RelayBinding, *, tenant_id: uuid.UUID
) -> BoundStep | None:
    if binding.workflow_run_id is None or binding.owner is None:
        return None
    async with sessions() as session:
        step = await bound_step(
            session,
            tenant_id=tenant_id,
            run_id=binding.workflow_run_id,
            execution_id=binding.execution,
            agent_name=binding.agent_name,
        )
    return step if step is not None and step.subject.created_by_user_id == binding.owner else None


async def _watch_poll(
    sessions: Sessions,
    source: AuthenticatedSource,
    entry: SignedIdentityServer,
    public_url: str | None,
) -> WatchRow | None:
    binding = source.binding
    if binding.watch_id is None or public_url is None:
        return None
    async with sessions() as session:
        row = await watches.get_watch(session, binding.watch_id)
    if (
        row is None
        or row.status != "active"
        or row.source != "mcp_poll"
        or (row.tenant_id, row.owner_account_id) != (source.tenant_id, source.account_id)
        or row.owner_external_id != binding.owner
        or derive_agent_uuid(tenant_id=source.tenant_id, ma_agent_id=row.agent_id)
        != source.agent_id
        or row.source_state.get("credential") != "relay"
        or not same_ascii_mcp_url(
            str(row.source_state.get("server_url")), relay_url(public_url, entry.name)
        )
    ):
        return None
    return row


async def verify(
    source: AuthenticatedSource,
    reads: EvidenceReader,
    entry: SignedIdentityServer,
    *,
    public_url: str | None,
    post: bool,
    listing: bool,
    unreadable: bool,
    on_provider: bool = False,
) -> Check:
    binding = source.binding

    def lookup() -> Awaitable[SessionTurn]:
        return reads.turn(reads.clock())

    held = 0.0
    if entry.auth == "signed" and binding.session_key is not None and listing:
        found, waited = await reads.wait(lookup)
        if found.pending:
            return Pending("turn")
        if waited is not None:
            held += waited
            reads.turn_awaited(waited)
    else:
        found = await lookup()
    chat = binding.agent_chat
    if entry.auth == "signed" and chat is None and (grant := binding.chat_grant) is not None:
        chats: list[str] = []

        async def recorded() -> SessionTurn:
            row = await reads.chat_session(grant)
            if row is not None:
                chats.append(row)
            return SessionTurn(pending=row is None)

        if listing:
            bound, waited = await reads.wait(recorded)
            held += waited or 0.0
            if bound.pending:
                return Pending("driver")
        else:
            await recorded()
        chat = chats[-1] if chats else None
    origin, granted = found.origin, found.granted
    now = reads.clock()
    if origin is not None and (origin.sender_foreign or source.foreign_home):
        origin = None
    watch: WatchRow | None = None
    if binding.watch_id is not None:
        watch = await _watch_poll(reads.sessions, source, entry, public_url)
        if watch is None or not post:
            return Refused("watch_poll_refused")
    if (watch is not None or (entry.requester_meta and post)) and unreadable:
        return Refused("bad_body")
    if watch is not None and not reads.poll_message(str(watch.source_state.get("tool"))):
        return Refused("watch_poll_tool_refused")

    place: TurnPlace | None = None
    room: SignedRoom | None = None
    matched: Origin = WatchPoll(watch) if watch is not None else Unknown()
    if on_provider and binding.routine_id is not None and binding.dm_channel is not None:
        # This binding has one possible meaning. Decide it before any routine, chat or
        # wake path can interpret the same origin as another caller.
        fire = (
            await dm_routine_run(
                reads.sessions,
                binding,
                origin,
                tenant_id=source.tenant_id,
                agent_id=source.agent_id,
                person=source.person,
                now=now,
            )
            if origin is not None and granted and bool(source.person)
            else None
        )
        if fire is None:
            return LegacyOnly(source, LegacyAttribution(None, None), None, now, held, Unknown())
        return Verified(
            source,
            LegacyAttribution(TurnPlace(binding.dm_channel, None), "dm"),
            origin if entry.requester_meta and post else None,
            now,
            held,
            RoutineFire(fire, origin),
        )
    if entry.auth == "signed":
        place = origin_turn_place(origin) if origin is not None else None
        decision = (
            await decide_operation(
                reads.sessions,
                of_turn(
                    origin,
                    person=source.account_id,
                    asker_user_id=source.person,
                    held=source.held_channel(),
                ),
                reads.operation(origin),
                clock=reads.clock,
            )
            if origin is not None and signs_room(origin) and is_live_person_turn(origin, now=now)
            else None
        )
        room = (
            decided_room(decision)
            if decision is not None and not isinstance(decision, Off)
            else await turn_room(reads.sessions, origin, person=source.person, now=now)
            if origin is not None and origin.platform_channel_id
            else None
        )
        if (
            origin is None
            and binding.routine_id is not None
            and binding.session_key is None
            and not source.foreign_home
        ):
            routine = await routine_run(
                reads.sessions,
                binding,
                tenant_id=source.tenant_id,
                agent_id=source.agent_id,
                live=True,
            )
            if routine is not None and routine_destination_key(routine) != binding.destination:
                routine = None
            destination = (
                await routine_room(
                    reads.sessions,
                    tenant_id=source.tenant_id,
                    platform=source.platform,
                    destination=routine_conversation(routine),
                    person=source.person,
                    now=now,
                )
                if routine is not None
                else None
            )
            if destination is not None:
                assert routine is not None
                matched = RoutineFire(routine, None)
                place, room = TurnPlace(destination[0], None), destination[1]
        elif (
            origin is not None
            and granted
            and binding.session_key is not None
            and binding.dm_channel is not None
            and bool(source.person)
            and (
                dm_routine := await dm_routine_run(
                    reads.sessions,
                    binding,
                    origin,
                    tenant_id=source.tenant_id,
                    agent_id=source.agent_id,
                    person=source.person,
                    now=now,
                )
            )
            is not None
        ):
            matched = RoutineFire(dm_routine, origin)
            place, room = TurnPlace(binding.dm_channel, None), "dm"
        elif (
            origin is None
            and binding.workflow_run_id is not None
            and not source.foreign_home
            and (
                step := await _workflow_step_run(
                    reads.sessions, binding, tenant_id=source.tenant_id
                )
            )
            is not None
        ):
            destination = await routine_room(
                reads.sessions,
                tenant_id=source.tenant_id,
                platform=source.platform,
                destination=routine_conversation(step.subject),
                person=source.person,
                now=now,
            )
            if destination is not None:
                matched = WorkflowStep(step)
                place, room = TurnPlace(destination[0], None), destination[1]
            elif (
                step.at is None
                and binding.dm_channel is not None
                and source.person == binding.owner
            ):
                matched = WorkflowStep(step)
                place, room = TurnPlace(binding.dm_channel, None), "dm"
        if (
            not isinstance(matched, (RoutineFire, WorkflowStep))
            and origin is not None
            and granted
            and bool(source.person)
        ):
            if is_live_person_turn(origin, now=now):
                matched = Chat(origin)
            elif binding.dm_channel is not None and await is_dm_wake(
                reads.sessions,
                binding,
                origin,
                tenant_id=source.tenant_id,
                account_id=source.account_id,
                person=source.person,
                platform=source.platform,
                now=now,
            ):
                matched = WatchReport(origin, "watch_report")
                place, room = TurnPlace(binding.dm_channel, None), "dm"
            elif (
                running := await thread_wake(
                    reads.sessions,
                    origin,
                    tenant_id=source.tenant_id,
                    account_id=source.account_id,
                    person=source.person,
                    platform=source.platform,
                    now=now,
                )
            ) is not None:
                reason, channel, room = running
                if reason == "confirmed_call" and found.asked_as is not None:
                    reason = found.asked_as
                match reason:
                    case "watch_fired" | "watch_report":
                        matched = WatchReport(origin, reason)
                    case (
                        "task_handoff"
                        | "private_input_applied"
                        | "timer"
                        | "github_access_ready"
                        | "github_person_continuing"
                        | "job_finished"
                        | "confirmed_call"
                    ):
                        matched = FollowUp(origin, reason)
                    case _ as never:
                        assert_never(never)
                place = TurnPlace(channel, None)
        if (
            chat is not None
            and origin is None
            and room is None
            and isinstance(matched, Unknown)
            and source.platform in REQUESTER_PLATFORMS
            and not source.foreign_home
            and bool(source.person)
            and source.workspace is not None
            and await driver_signed_in(reads.sessions, managed_session_id=chat, unplaced=True)
        ):
            matched = AgentChat(chat)
    if isinstance(matched, Unknown) and origin is not None:
        matched = FallbackTurn(origin, granted)

    evidence: RequesterEvidence = None
    if entry.requester_meta and post and source.platform in REQUESTER_PLATFORMS:
        if origin is not None and source.person:
            evidence = origin
        elif (
            binding.routine_id is not None
            and binding.session_key is None
            and not source.foreign_home
        ):
            evidence = LateRoutine(binding)
        elif binding.workflow_run_id is not None and not source.foreign_home:
            evidence = LateStep(binding)
        elif watch is not None and not source.foreign_home:
            evidence = watch
        elif (
            binding.agent_chat is not None
            and entry.agent_chat_requester
            and not source.foreign_home
            and source.person
        ):
            evidence = LateDriver(binding.agent_chat)
    legacy = LegacyAttribution(place, room)
    if isinstance(matched, (FallbackTurn, Unknown)):
        return LegacyOnly(source, legacy, evidence, now, held, matched)
    return Verified(source, legacy, evidence, now, held, matched)


def turn_of(who: Attributed) -> TurnOriginRow | None:
    match who.origin:
        case Chat(turn) | FollowUp(turn, _) | WatchReport(turn, _) | FallbackTurn(turn, _):
            return turn
        case RoutineFire(_, turn):
            return turn
        case WatchPoll() | WorkflowStep() | AgentChat() | Unknown():
            return None
        case _ as never:  # pyright: ignore[reportUnnecessaryComparison]  # exhaustive
            assert_never(never)


def plain_claims(who: Attributed, entry: SignedIdentityServer) -> IdentityClaims:
    source = who.source
    routine: RoutineRow | None = None
    step: BoundStep | None = None
    routine_id: str | None = None
    wake: WakeReason | None = None
    chat = False
    match who.origin:
        case RoutineFire(row, _):
            routine, routine_id = row, str(source.binding.routine_id)
        case WorkflowStep(bound):
            step = bound
        case Chat():
            wake = "turn"
        case WatchReport(_, reason) | FollowUp(_, reason):
            wake = reason
        case AgentChat():
            chat = True
        case WatchPoll() | FallbackTurn() | Unknown():
            pass
        case _ as never:  # pyright: ignore[reportUnnecessaryComparison]  # exhaustive
            assert_never(never)
    signed_workspace = f"{source.platform}:{source.workspace}" if source.workspace else None
    owned = routine or (step.subject if step is not None else None)
    turn = turn_of(who)
    return caller_claims(
        issuer=entry.issuer,
        audience=entry.audience,
        agent_id=str(source.agent_id),
        platform=source.platform,
        workspace_id=source.workspace,
        platform_user_id=source.person,
        agent_name=turn.responder_name if turn is not None else source.binding.agent_name,
        place=who.legacy.place,
        room=who.legacy.room,
        routine=routine_id,
        wake=wake,
        agent_chat=chat,
        rev=routine_revision(routine, workspace=signed_workspace)
        if routine is not None and routine.enabled
        else None,
        routine_name=routine.name if routine is not None else None,
        workflow=str(step.workflow.id) if step is not None else None,
        workflow_rev=workflow_revision(
            step.workflow.tenant_id, step.workflow.id, step.version, workspace=signed_workspace
        )
        if step is not None and step.workflow.status == "active" and step.version is not None
        else None,
        workflow_name=step.workflow.name if step is not None else None,
        routine_owner=owned.created_by_user_id
        if owned is not None and who.legacy.room != "dm"
        else None,
    )


async def requester(
    who: Attributed,
    entry: SignedIdentityServer,
    *,
    sessions: Sessions,
    tool: str | None,
) -> RequesterStamp:
    source = who.source
    person: str | None = None
    conversation: Mapping[str, str | None] | None = None
    kind: RequesterKind | None = None
    match who.requester:
        case TurnOriginRow() as turn:
            kind = "person" if turn.human_invocation is True else "routine"
            person = source.person
            conversation = requester_conversation(turn, unattended=kind == "routine")
        case LateRoutine(binding):
            row = await routine_run(
                sessions, binding, tenant_id=source.tenant_id, agent_id=source.agent_id
            )
            if row is not None:
                person, conversation, kind = (
                    row.created_by_user_id,
                    routine_conversation(row),
                    "routine",
                )
        case LateStep(binding):
            step = await _workflow_step_run(sessions, binding, tenant_id=source.tenant_id)
            if step is not None:
                person = step.subject.created_by_user_id
                conversation = routine_conversation(step.subject) or (
                    dict(UNOPENED_DM_PLACE) if binding.dm_channel else None
                )
                kind = "routine"
        case WatchRow() as watch:
            person, conversation, kind = (
                watch.owner_external_id,
                watch_conversation(watch),
                "routine",
            )
        case LateDriver(managed_session_id):
            if await driver_signed_in(sessions, managed_session_id=managed_session_id):
                person, kind = source.person, "agent_chat"
        case None:
            pass
        case _ as never:  # pyright: ignore[reportUnnecessaryComparison]  # exhaustive
            assert_never(never)
    wake_origin = (
        (who.requester if isinstance(who.requester, TurnOriginRow) else None)
        if kind == "person" and person is not None and conversation and tool in entry.wake_tools
        else None
    )
    return RequesterStamp(person, conversation, kind, wake_origin)
