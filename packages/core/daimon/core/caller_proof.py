"""Classify the person and destination of a call from verified execution evidence.

The live audience check still decides membership, attached Spaces and who can read
the destination. This module does no I/O and grants no data access on its own.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Literal

from daimon.core import call_place, caller
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.door_approval import REFUSE_WRITE_NEEDS_PERSON as REFUSE_WRITE_NEEDS_PERSON
from daimon.core.door_selection import PERSONAL_GOOGLE_READS, PERSONAL_GOOGLE_TOOLS
from daimon.core.fire.subject import RoutineFacts
from daimon.core.private_job_words import SHARED_JOB_HINT
from daimon.core.stores.domain import RoutineRow, TurnOriginRow

REFUSE_PERSONAL_GOOGLE_IN_ROOM = "Ask me in your private chat to use your Gmail, Calendar or Tasks."
REFUSE_NO_ELIGIBLE_SPACE = "I can’t use this data server here."
REFUSE_UNVERIFIED_COMPANY_EMAIL = (
    "I couldn’t verify your company Google account. Ask the person who runs Daimon "
    "to check your company email."
)
REFUSE_UNVERIFIED_PRIVATE_CHAT = "I couldn’t verify your private chat. Please try again."
REFUSE_UNVERIFIED_ROUTINE_DESTINATION = (
    "I couldn’t verify where this routine reports, so I couldn’t read company data."
)
REFUSE_UNVERIFIED_STEP_PLACE = (
    "I couldn’t verify where this workflow step works, so I couldn’t use company data."
)
REFUSE_STEP_WRITE = "This workflow step isn’t allowed to make this change. Nothing was changed."
REFUSE_STEP_AUTHOR = (
    "The person who published or last edited this workflow can’t use this room’s data, so its "
    "steps can’t either. Someone who can should publish it."
)
REFUSE_STEP_TOOL = "This workflow step can’t use that tool here."
REFUSE_STEP_ARGUMENTS = "I couldn’t read this change’s arguments. Nothing was changed."
REFUSE_STEP_GUESTS = (
    "Someone outside the team can read this room, so a workflow step can’t change company data "
    "here. Nothing was changed."
)
REFUSE_STEP_RULES = "This agent’s or this room’s rules don’t let a workflow step use that tool."
REFUSE_STEP_SPACE = (
    "The person this workflow runs for has no Space in this room with this data server."
)
REFUSE_STEP_READERS = (
    "I couldn’t confirm that everyone who reads this room may see company data, or that the "
    "person this workflow runs for can read it."
)
REFUSE_STEP_REPEAT = (
    "This step already sent this exact change, and it may have been made, so it isn’t sent "
    "again. Check whether it was made, or say that you couldn’t confirm it."
)
REFUSE_DISCORD_ACCESS_UNAVAILABLE = "I couldn’t check access just now. Please try again shortly."
REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE = "I can’t use personal Google data in this run."


@dataclass(frozen=True, slots=True)
class TurnEvidence:
    turn: caller.SessionTurn
    person: uuid.UUID
    asker_user_id: str | None
    held: str | None
    foreign_home: bool


@dataclass(frozen=True, slots=True)
class RoutineEvidence:
    routine: RoutineFacts
    execution: tuple[uuid.UUID, uuid.UUID]
    platform: str
    owner: uuid.UUID | None
    run_account: uuid.UUID
    origin: TurnOriginRow | None
    execution_active: bool
    #: None when the active execution has no recorded revision to compare.
    unedited: bool | None
    thread_parent: str | None
    held: str | None
    #: The workflow run whose step this is; `routine` then holds the step's facts.
    run_id: uuid.UUID | None = None
    #: A private job's run with its proof (`routine_approval.private_run`).
    private_run: bool = False


@dataclass(frozen=True, slots=True)
class CallerProof:
    caller_kind: Literal["live", "routine", "run"]
    attended: bool
    person: uuid.UUID | None
    call_place: call_place.CallPlace
    place: Literal["private", "space"]
    room_id: str | None
    thread_id: str | None
    own: bool

    def __post_init__(self) -> None:
        if self.caller_kind == "live":
            if self.person is None or not self.attended or self.call_place.entry != "turn":
                raise ValueError("a live caller requires an attended turn with a person")
        elif self.caller_kind in ("routine", "run"):
            if self.attended or self.call_place.entry != self.caller_kind:
                raise ValueError("an unattended caller requires its own unattended place")
        else:
            raise ValueError("unrecognized caller kind")

        if self.place == "private":
            if (
                self.person is None
                or self.room_id is not None
                or self.thread_id is not None
                or not self.own
                or self.call_place.kind != "dm"
            ):
                raise ValueError("a private proof requires the person's own DM")
        elif self.place == "space":
            if (
                not self.room_id
                or self.own
                or self.call_place.kind not in ("channel", "thread")
                or (self.caller_kind != "live" and self.person is not None)
            ):
                raise ValueError("a space proof requires a room and no personal reach")
        else:
            raise ValueError("unrecognized caller place")

        if (self.person, self.room_id, self.thread_id, self.attended) != (
            self.call_place.person,
            self.call_place.room_id,
            self.call_place.thread_id,
            self.call_place.attended,
        ):
            raise ValueError("caller proof disagrees with its place evidence")


@dataclass(frozen=True, slots=True)
class CallerRefused:
    code: str
    message: str
    person: None = field(default=None, init=False)


_NO_SPACE = CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
_UNVERIFIED_DM = CallerRefused("unverified_private_chat", REFUSE_UNVERIFIED_PRIVATE_CHAT)
_UNVERIFIED_ROUTINE = CallerRefused(
    "unverified_routine_destination", REFUSE_UNVERIFIED_ROUTINE_DESTINATION
)
_UNVERIFIED_STEP = CallerRefused("unverified_step_place", REFUSE_UNVERIFIED_STEP_PLACE)
_ROUTINE_REVISION_UNAVAILABLE = CallerRefused(
    "routine_revision_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE
)
_GOOGLE_IN_ROOM = CallerRefused("personal_google_in_room", REFUSE_PERSONAL_GOOGLE_IN_ROOM)
_UNSUPPORTED_GOOGLE = CallerRefused(
    "unsupported_run_personal_google", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE
)
_SHARED_JOB_READ = CallerRefused("unsupported_run_personal_google", SHARED_JOB_HINT)


def shared_dm_read_hint(routine: RoutineFacts | RoutineRow, tool_name: str, *, held: bool) -> bool:
    """A shared owner-DM job can recover a listed personal read by becoming private."""
    return (
        tool_name in PERSONAL_GOOGLE_READS
        and not routine.private
        and routine.destination_kind == "dm"
        and routine.destination_id == routine.created_by_user_id
        and not held
    )


def classify_caller(
    evidence: TurnEvidence | RoutineEvidence | None,
    *,
    tool_name: str,
    now: datetime,
    personal_file: bool = False,
) -> CallerProof | CallerRefused:
    """Place a live Discord turn or routine using only its own execution evidence."""
    personal_google = personal_file or tool_name in PERSONAL_GOOGLE_TOOLS
    if isinstance(evidence, TurnEvidence):
        return _classify_turn(evidence, personal_google=personal_google, now=now)
    if isinstance(evidence, RoutineEvidence):
        # A private job's proven run reads its owner's things, and changes nothing. The routine
        # is checked here as well, so the proof alone never opens them for another job.
        routine = evidence.routine
        reads_own = (
            evidence.private_run
            and routine.private
            and (routine.destination_kind, routine.destination_id)
            == ("dm", routine.created_by_user_id)
            and evidence.held is None
            and tool_name in PERSONAL_GOOGLE_READS
        )
        if personal_google and not reads_own:
            if (
                not evidence.private_run
                and shared_dm_read_hint(routine, tool_name, held=evidence.held is not None)
                and isinstance(_classify_routine(evidence, now=now), CallerProof)
            ):
                return _SHARED_JOB_READ
            return _UNSUPPORTED_GOOGLE
        return _classify_routine(evidence, now=now)
    return _UNSUPPORTED_GOOGLE if personal_google else _NO_SPACE


def _classify_turn(
    evidence: TurnEvidence, *, personal_google: bool, now: datetime
) -> CallerProof | CallerRefused:
    turn = evidence.turn
    origin = turn.origin
    if origin is None or origin.platform != "discord":
        return _UNSUPPORTED_GOOGLE if personal_google else _NO_SPACE

    place = call_place.of_turn(
        origin, person=evidence.person, asker_user_id=evidence.asker_user_id, held=evidence.held
    )
    private = place.kind == "dm"
    if personal_google and (origin.helper_of is not None or origin.human_invocation is not True):
        return _UNSUPPORTED_GOOGLE
    if (
        turn.granted is not True
        or turn.pending is not False
        or not caller.is_live_person_turn(origin, now=now)
        or not origin.attended
        or origin.sender_foreign
        or evidence.foreign_home is not False
        or origin.shared_channel
        or origin.account_id != evidence.person
        or not (evidence.asker_user_id and evidence.asker_user_id.strip())
        or origin.is_setup
    ):
        return _UNVERIFIED_DM if private else _NO_SPACE

    if private:
        if (
            not place.reach
            or not (origin.platform_channel_id and origin.platform_channel_id.strip())
            or origin.platform_channel_id != origin.parent_channel_id
            or place.public_thread
            or place.held is not None
        ):
            return _UNVERIFIED_DM
    else:
        if (
            place.kind != "channel"
            or place.reach
            or not (place.room_id and place.room_id.strip())
            or place.room_id.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX))
            or not origin.thread_id.strip()
            or (place.thread_id is not None and not place.public_thread)
            or (place.held is not None and place.held not in (place.room_id, place.thread_id))
        ):
            return _NO_SPACE
        if personal_google:
            return _GOOGLE_IN_ROOM

    return CallerProof(
        "live",
        place.attended,
        place.person,
        place,
        "private" if private else "space",
        place.room_id,
        place.thread_id,
        own=private,
    )


def _classify_routine(evidence: RoutineEvidence, *, now: datetime) -> CallerProof | CallerRefused:
    routine, origin, step = evidence.routine, evidence.origin, evidence.run_id is not None
    refused = _UNVERIFIED_STEP if step else _UNVERIFIED_ROUTINE
    if (
        evidence.execution[0] != (evidence.run_id or routine.id)
        or evidence.execution_active is not True
        or evidence.platform != "discord"
        or evidence.owner is None
        or evidence.owner != evidence.run_account
        or not (routine.created_by_user_id and routine.created_by_user_id.strip())
    ):
        return refused
    if origin is not None and (
        origin.tenant_id != routine.tenant_id
        or origin.account_id != evidence.run_account
        or origin.platform != evidence.platform
        or origin.helper_of is not None
        or origin.human_invocation is not False
        or origin.attended
        or origin.expires_at <= now
    ):
        return refused

    kind, destination, channel = (
        routine.destination_kind,
        routine.destination_id,
        routine.channel_id,
    )
    nowhere = step and kind is None and destination is None and channel is None
    if nowhere:
        kind = "dm"  # its answer is for the person it runs as
    elif not (destination and destination.strip()):
        return refused
    elif kind == "dm":
        if (
            step
            or origin is None
            or not caller.is_dm_routine_turn(origin, now=now)
            or routine.created_by_user_id != destination
        ):
            return refused
    elif kind == "channel":
        if channel is not None and channel != destination:
            return refused
    elif kind == "thread":
        if (
            not (channel and channel.strip())
            or channel == destination
            or evidence.thread_parent != channel
        ):
            return refused
    else:
        return refused

    if evidence.unedited is not True:
        return _ROUTINE_REVISION_UNAVAILABLE if evidence.unedited is None else refused

    private = kind == "dm"
    place = call_place.of_routine(
        routine,
        platform=evidence.platform,
        owner=evidence.owner if private else None,
        held=evidence.held,
        step=step,
        private_run=evidence.private_run,
    )
    if nowhere:
        place = replace(place, kind="dm")
    if kind == "thread":
        place = replace(place, public_thread=True)
    return CallerProof(
        "run" if step else "routine",
        place.attended,
        place.person,
        place,
        "private" if private else "space",
        place.room_id,
        place.thread_id,
        own=private,
    )
