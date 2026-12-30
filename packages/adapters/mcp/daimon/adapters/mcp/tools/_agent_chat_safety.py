"""Answer the tool confirmations of agent-chat turns, which nobody watches.

The process that sent a turn answers its pauses: `watch_turn` starts a
bounded worker for that one turn boundary, right after an authorized
`start_turn` or `continue_turn` send, and `record_turn` notes in the database
that agent chat started that turn and under which channel's tool rules. Each
pause is decided at call time by `unattended_posture` from the current
policy. A read (`turn_status`) only reports. After a restart the session
stays paused and gated until its owner calls `continue_turn` or waits with
`await_turn`, which re-gates it and starts a worker on the paused turn
(`resume_paused`), only if agent chat started that turn: a chat card is left
to the person it asks.

Nothing here polls every second. The worker and every waiting call sleep on the
session's event stream (`TurnFeed`) and read the session when it brings news, and
otherwise once every `RECHECK_S` so that no missed event can leave a turn waiting.
After an event the turn's standing is read from the event list, once the list
shows that event (`caught_up`), never from the session's `status`: a status read
right after an idle event can still say running.
A worker is a background task, and a host that gives the process no CPU
between requests (Cloud Run's default) freezes it there, so a call that waits
for a turn keeps a worker running in its own process (`local_worker`).
"""

from __future__ import annotations

import asyncio
import contextvars
from collections import OrderedDict
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsSession
from anthropic.types.beta.sessions import BetaManagedAgentsSessionEvent
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.resource_ports import (
    list_session_events,
    mcp_scope,
    retrieve_session,
)
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import (
    MembershipUnknown,
    _policy_gate,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._session_access import hub_access_mode
from daimon.core.after_company_data import after_company_data_refusal, connection_used
from daimon.core.agent_chat_requester import UNREAD, EarlierTurn
from daimon.core.compute_sessions import agent_chat_owner
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_AGENT_CHAT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_PRIVATE_DM,
)
from daimon.core.headless_runner import unattended_ceiling_s
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_tool_annotations import relay_catalogues, session_relay_token
from daimon.core.stores import session_settle_state
from daimon.core.stores.session_memory_records import set_turn_state
from daimon.core.tool_safety import COMPUTE_APPROVAL_TOOLS, ToolCall
from daimon.core.turn.approvals import (
    AnnotationLookup,
    build_decision_events,
    channel_for_tool_rules,
    pending_confirmation_ids,
    tool_calls_for,
)
from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.io import TurnEvent, TurnStream, turn_io
from daimon.core.turn.posture import ToolConfirmationResult
from daimon.core.turn.reducers import apply
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended import (
    gate_session_snapshot,
    session_annotations,
    unattended_posture,
)
from fastmcp.exceptions import ToolError

log = structlog.get_logger(__name__)

PAUSED_HINT = "paused: call continue_turn to resume"
"""What a read reports for an agent-chat turn waiting on confirmations nobody answers."""

AWAITING_CARD_HINT = "paused: waiting for approval where it was asked"
"""What a read reports for a turn paused on someone's confirmation card."""

NOT_RESUMABLE_MSG = (
    "this conversation is waiting for an approval in the chat where it was asked; "
    "agent chat can't answer it. Ask the person to approve or deny it there."
)

# Newest-first pages read back to a turn's boundary before giving up.
_MAX_TURN_PAGES = 20
# How long a silent stream is trusted before the session is read again.
_QUIET_S = 120.0
# The pause before a stream that closed, or never opened, is opened again.
_REOPEN_S = 1.0
# How long a subscription may take to open before the caller goes on without it.
_OPEN_S = 10.0
#: The longest a wait sleeps on the stream before it reads the session's state again,
#: news or none. The stream saves reads; this bounds what a missed event can cost.
RECHECK_S = 20.0
# How long, and how often, a wake waits for the event list to show the event that
# caused it. Past that the state is read as it is, and again on the next recheck.
_CATCH_UP_TRIES = 20
_CATCH_UP_GAP_S = 0.25

_STATUS_EVENTS = (
    "session.status_idle",
    "session.status_running",
    "session.status_rescheduled",
    "session.status_terminated",
)
# The waits before each new try of a membership check Discord did not answer.
_UNANSWERED_WAITS_S: tuple[float, ...] = (2.0, 5.0, 15.0, 30.0, 60.0)

#: The events that end a wait on a turn: it paused or ended, or its session is gone.
TURN_STOPPED: frozenset[str] = frozenset(
    {"session.status_idle", "session.status_terminated", "session.deleted"}
)


@dataclass(frozen=True)
class Woke:
    """The stream event that ended a wait. `stop` is an idle event's stop reason."""

    type: str
    id: str
    stop: str | None = None


class TurnFeed:
    """A session's live events, for code that waits for a turn instead of polling it.

    Open it BEFORE reading the session's state: an event that lands between that
    read and the wait is then still delivered. The stream has no cursor and replays
    nothing, so what happened before `open` is read from the event list, never here.

    The stream only saves reads. Whatever goes wrong with it (it will not open, it
    drops, an event will not parse) ends the wait a moment later, and the state
    read that follows says what the stream could not. So no fault here fails a turn.
    """

    def __init__(self, runtime: McpRuntime, auth: AuthIdentity, handle: str) -> None:
        self._runtime = runtime
        self._auth = auth
        self._handle = handle
        self._stream: TurnStream | None = None
        # The read in flight. It outlives a `next` that timed out, so a recheck
        # neither cancels a read mid-event nor reopens the stream.
        self._reading: asyncio.Future[TurnEvent] | None = None

    async def open(self) -> None:
        """Subscribe, unless already subscribed. A failure leaves it closed: `next`
        then waits a moment and returns, and the caller reads the state again."""
        if self._stream is not None:
            return
        try:
            async with asyncio.timeout(_OPEN_S):
                self._stream = await turn_io(
                    self._runtime.client,
                    self._handle,
                    scope=mcp_scope(self._auth),
                    read_timeout_s=_QUIET_S,
                ).open_stream(read_timeout_s=_QUIET_S)
        except Exception as err:
            # Named boundary: without a stream the caller reads the state after a moment.
            log.info(
                "mcp.agent_chat.stream_unavailable",
                session_id=self._handle,
                error_class=type(err).__name__,
            )

    async def next(
        self,
        kinds: Collection[str],
        *,
        within: float | None = None,
        or_done: asyncio.Future[Any] | None = None,
    ) -> Woke | None:
        """The next event in `kinds`, or None.

        None when `within` seconds passed, `or_done` finished, or the stream went
        quiet, closed or was never open. On None the caller reads the session's
        state, which says what the stream could not.
        """
        loop = asyncio.get_running_loop()
        deadline = None if within is None else loop.time() + within
        first = True
        while True:
            left = None if deadline is None else max(0.0, deadline - loop.time())
            # Checked before each read, so events that keep arriving outside `kinds`
            # cannot carry the wait past its time or past a finished `or_done`.
            if not first and (left == 0.0 or (or_done is not None and or_done.done())):
                return None
            first = False
            stream = self._stream
            if stream is None:
                await asyncio.sleep(_REOPEN_S if left is None else min(_REOPEN_S, left))
                return None
            if self._reading is None:
                self._reading = asyncio.ensure_future(stream.__anext__())
            reading = self._reading
            waiting: set[asyncio.Future[Any]] = {reading} if or_done is None else {reading, or_done}
            done, _ = await asyncio.wait(waiting, timeout=left, return_when=asyncio.FIRST_COMPLETED)
            if reading not in done:
                return None
            self._reading = None
            try:
                native = reading.result().native
            except StopAsyncIteration:
                await self.close()
                continue
            except Exception as err:
                # Named boundary: a quiet or dropped stream, read again after a moment.
                log.info(
                    "mcp.agent_chat.stream_dropped",
                    session_id=self._handle,
                    error_class=type(err).__name__,
                )
                await self.close()
                continue
            if native is not None and native.type in kinds:
                event_id: object = getattr(native, "id", None)
                stop: object = getattr(getattr(native, "stop_reason", None), "type", None)
                if isinstance(event_id, str):
                    return Woke(native.type, event_id, stop if isinstance(stop, str) else None)
                # An event with no id cannot be looked up in the list: read the state.
                return None

    async def close(self) -> None:
        reading, self._reading = self._reading, None
        if reading is not None and not reading.done():
            reading.cancel()
            # The read is dropped with its stream; its own end is not an error here.
            await asyncio.gather(reading, return_exceptions=True)
        stream, self._stream = self._stream, None
        if stream is not None:
            try:
                await stream.close()
            except Exception:
                # Named boundary: the stream is being dropped either way.
                log.info("mcp.agent_chat.stream_close_failed", session_id=self._handle)


async def caught_up(
    runtime: McpRuntime, auth: AuthIdentity, handle: str, woke: Woke | None
) -> None:
    """Wait until the event list shows the event a stream wake brought.

    The list can trail the stream by a moment, and a state read taken in that
    moment misses the very event that caused it. Bounded: past the tries the caller
    reads what there is, and reads again at its next recheck.
    """
    if woke is None:
        return
    for _ in range(_CATCH_UP_TRIES):
        listed = await list_session_events(
            runtime.client,
            handle,
            scope=mcp_scope(auth),
            query={"order": "desc", "limit": 10, "types": [woke.type]},
        )
        if any(event.id == woke.id for event in listed.data):
            return
        await asyncio.sleep(_CATCH_UP_GAP_S)
    log.info("mcp.agent_chat.list_behind_stream", session_id=handle, event_type=woke.type)


async def _newest_status(
    runtime: McpRuntime, auth: AuthIdentity, handle: str
) -> BetaManagedAgentsSessionEvent | None:
    """The session's newest status event: where its turn stands, as the events say.

    The session's own `status` can say running for a moment after the idle event,
    so code that waits on events reads the standing here.
    """
    result = await list_session_events(
        runtime.client,
        handle,
        scope=mcp_scope(auth),
        query={"order": "desc", "limit": 1, "types": list(_STATUS_EVENTS)},
    )
    return result.data[0] if result.data else None


@dataclass(frozen=True)
class _Worker:
    """This process's confirmation worker for a handle, and the turn it owns."""

    task: asyncio.Task[bool]
    turn_event_id: str

    def owns(self, turn_event_id: str | None) -> bool:
        return not self.task.done() and self.turn_event_id == turn_event_id


_workers: dict[tuple[int, str], _Worker] = {}


# Why this process's last worker for a handle left its turn paused, in words the
# caller can be given. Newest last; the oldest are dropped.
_stopped: OrderedDict[tuple[int, str], str] = OrderedDict()
_STOPPED_KEPT = 256

RUN_LIMIT_MSG = "it reached the time limit for a run nobody is watching"
_FAILED_MSG = "Daimon could not decide a tool call"


def local_worker(runtime: McpRuntime, handle: str) -> asyncio.Task[bool] | None:
    """This process's live confirmation worker for `handle`, if it has one."""
    worker = _workers.get((id(runtime), handle))
    return worker.task if worker is not None and not worker.task.done() else None


def why_stopped(runtime: McpRuntime, handle: str) -> str | None:
    """Why this process's last worker for `handle` left its turn paused; None if it
    did not, or another process ran it."""
    return _stopped.get((id(runtime), handle))


def _note_stopped(runtime: McpRuntime, handle: str, why: str) -> None:
    key = (id(runtime), handle)
    _stopped[key] = why
    _stopped.move_to_end(key)
    while len(_stopped) > _STOPPED_KEPT:
        _stopped.popitem(last=False)


async def recorded_turn_id(runtime: McpRuntime, handle: str) -> str | None:
    """The boundary of the latest turn agent chat sent on `handle`, if it was recorded."""
    recorded = await _recorded_turn(runtime, handle)
    return recorded.turn_event_id if recorded is not None else None


def single_attempt(runtime: McpRuntime) -> AsyncAnthropic:
    """The client for a send that changes a session: one attempt, no SDK retry.

    A retried message or confirmation would go out after its gate and its
    decision, under whatever policy or rule changed meanwhile. A failed or
    ambiguous attempt raises instead, and is never resent blindly.
    """
    return runtime.client.with_options(max_retries=0)


def require_session_driver(session: BetaManagedAgentsSession, auth: AuthIdentity) -> None:
    """Require the headless creation surface and owning account, outside a hub read.

    `_verify_agent_owns_session` already holds this for a continue; it is
    checked again where pauses get answered, so a read grant (an admin's hub
    read of a channel session) can never reach that code.
    """
    if (session.metadata or {}).get(MA_METADATA_KEY_AGENT_CHAT) != "true":
        raise ToolError(
            "Only conversations opened through agent chat can be driven here. "
            "Open a new conversation."
        )
    if (session.metadata or {}).get(MA_METADATA_KEY_ACCOUNT) != str(
        auth.account_id
    ) or hub_access_mode() == "read":
        raise ToolError("conversation not found")


async def gate(runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession) -> None:
    """Rewrite `session`'s tool config from the current policy before a send.

    A session the unattended gate cannot constrain (a coordinator agent, or
    a capability this release does not know) is refused as a tool error
    naming what was refused.
    """
    try:
        await gate_session_snapshot(
            single_attempt(runtime),
            session,
            runtime.settings.tool_safety,
            scope=mcp_scope(auth),
            public_url=_public_url(runtime),
            session_factory=runtime.session_factory,
            tenant_id=auth.tenant_id,
            entry_point="mcp_chat",
        )
    except AdmissionDenied as err:
        raise ToolError(unconstrained_message(err)) from err


def unconstrained_message(err: AdmissionDenied) -> str:
    """The refusal for a session the unattended gate cannot constrain, naming what."""
    what = err.detail or "capabilities this release has not reviewed"
    return f"This agent cannot run here: an agent chat nobody watches cannot limit {what}."


def rules_channel(auth: AuthIdentity, session: BetaManagedAgentsSession) -> str | None:
    """The channel whose tool rules a send by `auth` on `session` runs under.

    A channel-bound key's own channel, else the channel the session is a
    conversation in; never a DM's source channel, and a Slack thread's
    parent channel (`channel_for_tool_rules`).
    """
    metadata = session.metadata or {}
    return channel_for_tool_rules(
        platform=auth.platform or "",
        channel_id=token_channel_id(auth) or metadata.get(MA_METADATA_KEY_CHANNEL),
        private_dm_id=metadata.get(MA_METADATA_KEY_PRIVATE_DM),
    )


async def record_turn(
    runtime: McpRuntime,
    handle: str,
    *,
    turn_event_id: str,
    rules_channel_id: str | None,
    send: int | None,
) -> None:
    """Note that agent chat started `turn_event_id`, after its send was accepted.

    `send` is the number `record_driver` gave that send, under the same fence.
    Without this record nobody can resume the turn after a restart, and the next
    send names nobody, which fails closed; the sending worker does not need it.
    """
    try:
        async with runtime.session_factory.begin() as db:
            await session_settle_state.record_unattended_turn(
                db,
                managed_session_id=handle,
                turn_event_id=turn_event_id,
                rules_channel_id=rules_channel_id,
                send=send,
            )
    except Exception:
        # Named boundary: the message was accepted; only a later resume is lost.
        log.exception("mcp.agent_chat.turn_record_failed", session_id=handle)


async def _recorded_turn(
    runtime: McpRuntime, handle: str
) -> session_settle_state.UnattendedTurn | None:
    async with runtime.session_factory() as db:
        return await session_settle_state.unattended_turn(db, managed_session_id=handle)


async def _agent_chat_sends(
    runtime: McpRuntime, handle: str
) -> session_settle_state.AgentChatSends | None:
    async with runtime.session_factory() as db:
        return await session_settle_state.count_agent_chat_sends(db, managed_session_id=handle)


def _public_url(runtime: McpRuntime) -> str | None:
    url = runtime.settings.mcp.public_url
    return str(url) if url is not None else None


def _annotations_for(
    runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession
) -> AnnotationLookup | None:
    """Read only trusted catalogues from this session, using its agent's credential, or
    for a signed relay server a twin of the session's own relay credential."""
    return session_annotations(
        runtime.settings.tool_safety,
        session,
        session_factory=runtime.session_factory,
        tenant_id=auth.tenant_id,
        fernet=runtime.fernet,
        relays=relay_catalogues(
            runtime.settings.mcp_identity,
            public_url=_public_url(runtime),
            workspace=f"{auth.platform}:{auth.external_id}",
            agent_name=session.agent.name,
            # The session's own agent: `auth.agent_id` is the calling key's, or none for a
            # signed-in person, and a server's list is read for the agent that will call it.
            agent_id=derive_agent_uuid(tenant_id=auth.tenant_id, ma_agent_id=session.agent.id),
        ),
        relay_token=session_relay_token(
            runtime.client,
            vault_ids=session.vault_ids,
            account_id=auth.account_id,
            agent_id=auth.agent_id,
            jwt_secret=runtime.settings.mcp.jwt_secret,
            sessionmaker=runtime.session_factory,
            scope=mcp_scope(auth),
        )
        if auth.agent_id is not None
        else None,
    )


@dataclass
class _Turn:
    boundary_id: str | None = None
    state: TurnState = field(default_factory=TurnState)
    confirmed: set[str] = field(default_factory=set[str])
    #: The provider's `processed_at` of the boundary and of the turn's latest idle, as
    #: listed: None while a message is queued, so possibly not a datetime at all.
    boundary_processed_at: object = None
    idle_processed_at: object = None


async def _read_turn(runtime: McpRuntime, auth: AuthIdentity, handle: str) -> _Turn:
    """The newest turn, folded oldest-first from its `user.message` boundary.

    Reads newest-first back to the boundary, so a previous turn's end can
    never hide the current pause. Raises past the page ceiling: no evidence
    is no answer.
    """
    events: list[BetaManagedAgentsSessionEvent] = []
    turn = _Turn()
    page: str | None = None
    for _ in range(_MAX_TURN_PAGES):
        query: dict[str, object] = {"order": "desc", "limit": 100}
        if page is not None:
            query["page"] = page
        result = await list_session_events(
            runtime.client, handle, query=query, scope=mcp_scope(auth)
        )
        for event in result.data:
            if event.type == "user.message":
                turn.boundary_id = event.id
                turn.boundary_processed_at = event.processed_at
                break
            events.append(event)
        if turn.boundary_id is not None or result.next_page is None:
            break
        page = result.next_page
    else:
        raise RuntimeError("MCP turn history exceeds the confirmation page limit")
    for event in reversed(events):
        turn.state = apply(turn.state, event)
        if event.type == "session.status_idle":
            turn.idle_processed_at = event.processed_at
        if event.type == "user.tool_confirmation":
            turn.confirmed.add(event.tool_use_id)
    return turn


async def earlier_turn_open(
    runtime: McpRuntime, auth: AuthIdentity, handle: str, *, new_session: bool
) -> EarlierTurn:
    """Whether a turn sent earlier on `handle` may still be running.

    Read from Daimon's own count of the sends (`record_driver`, `record_turn`), written
    only under the session fence, not from the session's status or transcript alone:
    the status can still read idle, and the transcript may not list the message yet,
    just after a send was accepted.

    - On a session this caller just created, any send begun is another caller's.
    - Otherwise the latest send begun must be the one whose turn was recorded; a send
      that may have been accepted unrecorded (a 5xx or a timeout) is open and logged.
      The recorded turn then counts as ended only once the transcript's newest
      boundary is that turn, processed, and an idle that is not a pause was processed
      after it. Anything else, or an unreadable transcript, is open.

    Nothing is read for a caller who is not a signed-in person, or while no server
    names the agent-chat requester: the send then names nobody (counted as open), so
    with the option off a send does what it did before it existed. The count of sends
    read is returned with the answer, for the write to check it is unchanged.
    """
    if not (auth.signed_in_person and runtime.settings.mcp_identity.names_agent_chat_requester):
        return UNREAD
    sends = await _agent_chat_sends(runtime, handle)
    if new_session:
        return EarlierTurn(open=sends is not None and sends.begun is not None)
    if sends is None or sends.turn_event_id is None:
        return UNREAD
    if sends.begun is None or sends.recorded != sends.begun:
        log.info(
            "agent_chat.requester_withheld",
            session_id=handle,
            reason="unrecorded_send",
            sends_begun=sends.begun,
            send_recorded=sends.recorded,
        )
        return UNREAD
    try:
        turn = await _read_turn(runtime, auth, handle)
    except RuntimeError:
        return UNREAD
    stop = turn.state.stop_reason
    ended = (
        turn.boundary_id == sends.turn_event_id
        and stop is not None
        and stop.type != "requires_action"
        and _processed_in_order(turn.boundary_processed_at, turn.idle_processed_at)
    )
    return EarlierTurn(open=not ended, sends=sends.begun)


def _processed_in_order(boundary: object, idle: object) -> bool:
    """Whether the idle was processed after the boundary message.

    The list order alone does not show it: a message queued behind a running turn is
    listed with no `processed_at` and may sort before that turn's idle. Equal times
    show no order either: a queued message picked up as the earlier turn ends may share
    its idle's time. A missing or unparsed timestamp is not in order.
    """
    if not (isinstance(boundary, datetime) and isinstance(idle, datetime)):
        return False
    try:
        return idle > boundary
    except TypeError:  # one naive, one aware
        return False


def watch_turn(
    runtime: McpRuntime,
    auth: AuthIdentity,
    handle: str,
    *,
    turn_event_id: str,
    rules_channel_id: str | None,
) -> asyncio.Task[bool]:
    """Answer the pauses of the turn that starts at `turn_event_id`, and no other.

    One worker per handle: a newer turn's worker replaces the older one. The
    task runs in a fresh context, outside the request that started it.
    """
    key = (id(runtime), handle)
    if (previous := _workers.get(key)) is not None:
        previous.task.cancel()
    _stopped.pop(key, None)

    async def watched() -> bool:
        ended = await _watch(
            runtime, auth, handle, turn_event_id=turn_event_id, rules_channel_id=rules_channel_id
        )
        if ended:
            async with runtime.session_factory.begin() as db:
                await set_turn_state(db, session_id=handle, state="idle")
        return ended

    task = asyncio.create_task(watched(), context=contextvars.Context())
    _workers[key] = _Worker(task=task, turn_event_id=turn_event_id)

    def finished(done: asyncio.Task[bool]) -> None:
        if (current := _workers.get(key)) is not None and current.task is done:
            _workers.pop(key, None)

    task.add_done_callback(finished)
    return task


async def _watch(
    runtime: McpRuntime,
    auth: AuthIdentity,
    handle: str,
    *,
    turn_event_id: str,
    rules_channel_id: str | None,
) -> bool:
    """True once the turn ended; False if it was left paused (it stays gated)."""
    answered: set[str] = set()
    annotations_for: AnnotationLookup | None = None
    annotations_bound = False
    unanswered = 0
    started = asyncio.get_running_loop().time()
    feed = TurnFeed(runtime, auth, handle)
    limit = asyncio.timeout(LONGEST_TURN_CEILING_S)
    woke: Woke | None = None
    try:
        async with limit:
            while True:
                # Subscribed before the state is read, so no pause falls between them.
                await feed.open()
                session = await retrieve_session(runtime.client, handle, scope=mcp_scope(auth))
                if not annotations_bound:
                    annotations_for = _annotations_for(runtime, auth, session)
                    annotations_bound = True
                    # Nobody watches this turn: it runs to the unattended run limit at its place.
                    ceiling_s = await unattended_ceiling_s(
                        runtime.session_factory,
                        runtime.settings,
                        tenant_id=auth.tenant_id,
                        agent_id=session.agent.id,
                        platform=auth.platform,
                        channel_id=rules_channel_id,
                        thread_id=None,
                    )
                    limit.reschedule(started + ceiling_s)
                if session.status == "terminated" or session.archived_at is not None:
                    return True
                await caught_up(runtime, auth, handle, woke)
                # The events, not `session.status`, which can still say running here.
                standing = await _newest_status(runtime, auth, handle)
                if standing is not None and standing.type == "session.status_idle":
                    turn = await _read_turn(runtime, auth, handle)
                    # Any other boundary: not listed yet, or a newer turn whose sender
                    # answers it. Either way the next idle is read again.
                    if turn.boundary_id == turn_event_id:
                        stop = turn.state.stop_reason
                        ids = pending_confirmation_ids(stop, confirmed=turn.confirmed | answered)
                        if ids:
                            try:
                                await _answer_pause(
                                    runtime,
                                    auth,
                                    session,
                                    turn,
                                    ids,
                                    rules_channel_id,
                                    annotations_for,
                                )
                            except MembershipUnknown:
                                # Discord did not answer: nothing was decided, so the
                                # same pause is tried again instead of being left.
                                if unanswered == len(_UNANSWERED_WAITS_S):
                                    raise
                                log.info(
                                    "mcp.agent_chat.membership_unanswered",
                                    session_id=handle,
                                    attempt=unanswered + 1,
                                )
                                await asyncio.sleep(_UNANSWERED_WAITS_S[unanswered])
                                unanswered += 1
                                continue
                            unanswered = 0
                            answered.update(ids)
                        elif stop is not None and stop.type != "requires_action":
                            if answered:
                                await _keep_settle_request(runtime, handle, turn_event_id)
                            return True
                woke = await feed.next(TURN_STOPPED, within=RECHECK_S)
    except Exception as err:
        if isinstance(err, TimeoutError) and limit.expired():
            # The run limit: later pauses wait for the owner's `continue_turn` or `await_turn`.
            log.info("mcp.agent_chat.run_limit_reached", session_id=handle)
            _note_stopped(runtime, handle, RUN_LIMIT_MSG)
            async with runtime.session_factory.begin() as db:
                await set_turn_state(db, session_id=handle, state="paused")
            return False
        # The session stays gated on any failure; no failure path allows a call.
        log.exception("mcp.agent_chat.confirmation_worker_failed", session_id=handle)
        _note_stopped(
            runtime,
            handle,
            str(err).removeprefix("TERMINAL ERROR: ")
            if isinstance(err, ToolError)
            else _FAILED_MSG,
        )
        return False
    finally:
        await feed.close()


async def _answer_pause(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session: BetaManagedAgentsSession,
    turn: _Turn,
    ids: list[str],
    rules_channel_id: str | None,
    annotations_for: AnnotationLookup | None,
) -> None:
    """Gate `session`, then decide `ids` on the snapshot that gate left.

    A confirmation resumes the turn, so it is gated as a message would be. A second
    worker for this turn (another instance, after a resume) may answer the same
    pause first; a refused send whose calls all read as confirmed is that, not a
    failure.
    """
    await gate(runtime, auth, session)
    session = await retrieve_session(runtime.client, session.id, scope=mcp_scope(auth))
    try:
        await _answer(runtime, auth, session, turn, ids, rules_channel_id, annotations_for)
    except anthropic.BadRequestError:
        if set(ids) - (await _read_turn(runtime, auth, session.id)).confirmed:
            raise


async def owner_tools(
    runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession
) -> frozenset[str]:
    """The protected tools whose owner counts as present in this turn: starting a cloud
    computer and giving it more time, where the agent-chat rule holds for the session
    (`agent_chat_owner`), read from the grant Daimon stamped on it; none otherwise.

    The sender drives the session (`require_session_driver`) as a person's account. The
    session's own credential is checked again when the call reaches the server."""
    grant = (session.metadata or {}).get(MA_METADATA_KEY_CHAT_SESSION)
    if not grant or not auth.platform_user_id or auth.client or auth.hold is not None:
        return frozenset()
    async with runtime.session_factory() as db:
        place = await agent_chat_owner(
            db,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            chat_session_id=grant,
            platform=auth.platform or "mcp",
            agent_id=session.agent.id,
            agent_name=session.agent.name,
        )
    return COMPUTE_APPROVAL_TOOLS if place is not None else frozenset()


async def _answer(
    runtime: McpRuntime,
    auth: AuthIdentity,
    session: BetaManagedAgentsSession,
    turn: _Turn,
    ids: list[str],
    rules_channel_id: str | None,
    annotations_for: AnnotationLookup | None,
) -> None:
    posture = unattended_posture(
        runtime.settings.tool_safety,
        session=session,
        public_url=_public_url(runtime),
        session_factory=runtime.session_factory,
        tenant_id=auth.tenant_id,
        channel_id=rules_channel_id,
        annotations_for=annotations_for,
        entry_point="mcp_chat",
        owner_tools=await owner_tools(runtime, auth, session),
    )
    async with runtime.session_factory() as db:
        read = await session_settle_state.has_read_company_data(db, managed_session_id=session.id)

    async def decide(call: ToolCall) -> ToolConfirmationResult:
        # Every MCP call of an agent chat pauses for this answer, Daimon's own included.
        # A connection's use is judged on arrival, where what its name means here is known.
        if (
            read
            and connection_used(call) is None
            and (refusal := after_company_data_refusal(call)) is not None
        ):
            return ToolConfirmationResult(allow=False, deny_message=refusal)
        return await posture.decide(call)

    decisions = [(call.tool_use_id, await decide(call)) for call in tool_calls_for(turn.state, ids)]

    async def names() -> tuple[str | None, ...]:
        from daimon.adapters.mcp.tools.agent_chat import (
            _resolve_ma_agent,  # pyright: ignore[reportPrivateUsage]
            agent_pin_names,
        )

        target = await _resolve_ma_agent(runtime, auth)
        return (*agent_pin_names(target), session.agent.name)

    await _policy_gate(
        auth,
        sessionmaker=runtime.session_factory,
        membership_resolver=runtime.membership_resolver,
        tool_name="continue_turn",
        agent_names=names,
        pin_exempt=False,
        require_fresh=True,
    )
    # The session port carries only messages and interrupts; confirmations go
    # through the turn codec the routine driver answers with.
    await turn_io(single_attempt(runtime), session.id, scope=mcp_scope(auth)).send(
        build_decision_events(decisions)
    )


async def _keep_settle_request(runtime: McpRuntime, handle: str, turn_event_id: str) -> None:
    """Leave a settle request for a turn that ran on after a pause.

    A read or the drain may settle at a pause (an idle after the boundary)
    and clear the request; the calls made after it are billed by this one.
    A request already pending, this turn's or a newer send's, is left alone.
    """
    try:
        async with runtime.session_factory.begin() as db:
            if await session_settle_state.settle_request(db, managed_session_id=handle) is not None:
                return
            _, requested_at = await session_settle_state.request_settle(
                db, managed_session_id=handle
            )
            await session_settle_state.name_settle_turn(
                db,
                managed_session_id=handle,
                requested_at=requested_at,
                turn_event_id=turn_event_id,
            )
    except Exception:
        # Named boundary: the turn has ended; billing it never reopens it.
        log.exception("billing.settle_request_failed", managed_session_id=handle)


@dataclass(frozen=True)
class _Pause:
    """A turn whose newest status event is a pause on tool confirmations.

    `waiting` is False once every call of that pause is confirmed: nothing waits for
    anybody then, and the turn is about to run on, whatever the session's status
    still says.
    """

    turn: _Turn
    waiting: bool


async def _pause(
    runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession
) -> _Pause | None:
    """The pause the session's turn stands at, read from its events; None at no pause.

    A status of idle says so, and so may running: it can trail the idle event by a
    moment. Any other status is taken as the provider reports it.
    """
    if session.status not in ("idle", "running") or session.archived_at is not None:
        return None
    event = await _newest_status(runtime, auth, session.id)
    if (
        event is None
        or event.type != "session.status_idle"
        or event.stop_reason.type != "requires_action"
    ):
        return None
    turn = await _read_turn(runtime, auth, session.id)
    pending = pending_confirmation_ids(turn.state.stop_reason, confirmed=turn.confirmed)
    return _Pause(turn, waiting=bool(pending))


async def turn_status(
    runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession
) -> tuple[Literal["running", "paused"], str | None] | None:
    """What a read reports for a turn paused on confirmations; never answers one.

    `running` while this process's worker is answering it, or once every call of
    the pause is confirmed and the turn is about to run on; otherwise `paused`
    with a hint: resume with `continue_turn` when agent chat started that
    turn, approve where it was asked when it did not. None for any session
    not paused, which reads as MA reports it.
    """
    pause = await _pause(runtime, auth, session)
    if pause is None:
        return None
    if not pause.waiting:
        return ("running", None)
    turn = pause.turn
    worker = _workers.get((id(runtime), session.id))
    if worker is not None and worker.owns(turn.boundary_id):
        return ("running", None)
    recorded = await _recorded_turn(runtime, session.id)
    ours = recorded is not None and recorded.turn_event_id == turn.boundary_id
    return ("paused", PAUSED_HINT if ours else AWAITING_CARD_HINT)


@dataclass(frozen=True)
class Resumed:
    worker: asyncio.Task[bool]
    turn_event_id: str


async def resume_paused(
    runtime: McpRuntime, auth: AuthIdentity, session: BetaManagedAgentsSession
) -> Resumed | None:
    """Answer `session`'s paused turn from the current policy; None if not paused.

    Only for the owner's `continue_turn`, after `gate`, inside its fence, and
    only for a turn agent chat started (`record_turn`): its tool rules are
    that send's channel's. A pause on any other turn is refused.
    """
    require_session_driver(session, auth)
    pause = await _pause(runtime, auth, session)
    if pause is None or not pause.waiting:
        return None
    turn = pause.turn
    recorded = await _recorded_turn(runtime, session.id)
    if turn.boundary_id is None or recorded is None or recorded.turn_event_id != turn.boundary_id:
        raise ToolError(NOT_RESUMABLE_MSG)
    worker = _workers.get((id(runtime), session.id))
    # Reuse only the worker that owns this very turn; one left watching an
    # older turn is replaced (`watch_turn` cancels it).
    task = (
        worker.task
        if worker is not None and worker.owns(turn.boundary_id)
        else watch_turn(
            runtime,
            auth,
            session.id,
            turn_event_id=turn.boundary_id,
            rules_channel_id=recorded.rules_channel_id,
        )
    )
    return Resumed(worker=task, turn_event_id=turn.boundary_id)
