"""Scope and audience documents for reads in Discord rooms."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_STEP_READERS,
    REFUSE_STEP_RULES,
    REFUSE_STEP_SPACE,
    CallerProof,
    CallerRefused,
)
from daimon.core.discord_admission import LiveGuild
from daimon.core.door_document import member_space
from daimon.core.fire.subject import RoutineFacts
from daimon.core.place_decision import Operation
from daimon.core.session_fence_retry import FenceUnavailable
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    evidence_window_live,
    routine_room_evidence_in,
    signed_evidence_in,
)
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy_and_revision,
    lock_policy_writes_shared_once,
    spaces_on,
)
from daimon_door import (
    Document,
    GateOff,
    History,
    LiveCaller,
    ObserverCaller,
    Placed,
    Read,
    Space,
    UnattendedCaller,
)
from sqlalchemy.ext.asyncio import AsyncSession

_READ = Read()
_NO_SPACE = CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
#: Why a workflow step's call is refused, for the person who has to fix its workflow.
_STEP_REFUSALS = {
    "policy_denied": CallerRefused("policy_denied", REFUSE_STEP_RULES),
    "space_denied": CallerRefused("no_eligible_space", REFUSE_STEP_SPACE),
    "not_internal": CallerRefused("not_internal", REFUSE_STEP_READERS),
}
_UNAVAILABLE = CallerRefused("discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)


@dataclass(frozen=True, slots=True)
class RoomReadScope:
    server: str
    room_id: str
    thread_id: str | None
    policy_rev: int
    space: Space
    history: History
    caller: LiveCaller | UnattendedCaller | ObserverCaller
    deadline: float
    live: LiveGuild
    all_readers_internal: bool
    candidate: EvidenceCandidate | None = None


def routine_thread_parent(routine: RoutineFacts, live: LiveGuild) -> str | None:
    """Get the routine's public thread parent from the observation for the classifier."""
    if routine.destination_kind != "thread":
        return None
    return next(
        (
            channel.parent_id
            for channel in live.raw.channels
            if channel.id == routine.destination_id and channel.type in (10, 11)
        ),
        None,
    )


async def room_read_scope(
    session: AsyncSession,
    *,
    proof: CallerProof,
    room_id: str,
    thread_id: str | None,
    operation: Operation,
    live: LiveGuild,
    test_run: bool = False,
) -> RoomReadScope | CallerRefused:
    """Resolve scope in the caller's read-only snapshot for later dispatch confirmation.
    A workflow's `test_run` is signed as one that only reads."""
    if (
        proof.place != "space"
        or proof.room_id != room_id
        or proof.thread_id != thread_id
        or proof.call_place.held is not None
    ):
        return _NO_SPACE

    caller: LiveCaller | UnattendedCaller | ObserverCaller
    candidate = None
    if proof.caller_kind != "live":
        facts = await routine_room_evidence_in(
            session, caller=proof.call_place, operation=operation, live=live
        )
        if isinstance(facts, EvidenceRefused):
            if facts.reason == "unavailable":
                return _UNAVAILABLE
            step = proof.caller_kind == "run"
            return _STEP_REFUSALS.get(facts.reason, _NO_SPACE) if step else _NO_SPACE
        caller = (
            ObserverCaller("run", None) if test_run else UnattendedCaller(proof.caller_kind, None)
        )
        deadline = facts.deadline
    else:
        candidate = await signed_evidence_in(
            session, caller=proof.call_place, operation=operation, live=live
        )
        if isinstance(candidate, EvidenceRefused):
            return _UNAVAILABLE if candidate.reason == "unavailable" else _NO_SPACE
        facts = candidate.facts
        caller = LiveCaller(facts.person)
        deadline = candidate.deadline
        if not evidence_window_live(deadline):
            return _UNAVAILABLE

    history = facts.history
    return RoomReadScope(
        facts.receiver,
        facts.parent_id,
        facts.thread_id,
        facts.policy_rev,
        member_space(facts.space_name, facts.settings_json),
        History(history.rooms, history.closed_threads, history.open_threads, "closed"),
        caller,
        deadline,
        live,
        facts.all_readers_internal,
        candidate,
    )


async def current_read_policy(
    session: AsyncSession, *, tenant_id: UUID, revision: int
) -> TenantAccessPolicy | None:
    """Hold the policy that was used to calculate the read's Spaces."""
    try:
        await lock_policy_writes_shared_once(session, tenant_id=tenant_id)
        policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    except (FenceUnavailable, AccessPolicyUnreadable):
        return None
    return policy if base.rev == revision and await spaces_on(session, tenant_id) else None


def room_read_document(scope: RoomReadScope, operation: Read | GateOff = _READ) -> Document:
    """Describe a room read, or a workflow step's granted write, to the attached data server."""
    return Document(
        scope.server,
        scope.caller,
        operation,
        Placed(
            "space",
            scope.room_id,
            scope.thread_id,
            scope.policy_rev,
            spaces=(scope.space,),
            history=scope.history,
            all_readers_internal=scope.all_readers_internal,
        ),
    )
