"""Where a tool call is and whom it is for, as Daimon verified it: one type for every tool.

A tool never reads a room or a person from its arguments. The MCP server builds a
`CallPlace` from the caller's credential and the turn record Daimon wrote for it
(`daimon.adapters.mcp.tools._call_place.call_place`), and every reader by place takes it
from there: the Spaces decision (`daimon.core.place_decision`) and the key home
(`daimon.core.key_home`), which it satisfies as a `KeyAsk`.

It holds only the verified facts: who, on which chat app, which room and thread, whether
the thread is public, whether the credential is held to a room, and whether the place is
the person's own or unknown. A call Daimon cannot place is `unknown`, never a private
place: no person, no room, and no room or key opens for it. Which Spaces it reaches is
not here: `daimon.core.place_decision.decide_operation` decides it. A `CallPlace` is a
value: it grants nothing by being made.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

from daimon.core.rule_views import routine_destination_channel
from daimon.core.spaces import Call, PathKey, ReadCheck
from daimon.core.turn_origin import origin_place

if TYPE_CHECKING:
    from daimon.core.fire.subject import RoutineFacts
    from daimon.core.stores.domain import TurnOriginRow

Entry = Literal["turn", "routine", "run", "handle", "unknown"]
"""How the call came: a chat turn, a routine's run, a workflow run's agent step, a key or
client of its own, or unknown."""

#: Place kinds whose answer only the person reads.
_OWN: Final = frozenset({"dm", "web", "personal"})
#: Where a run with nobody there may use the workspace's data server.
UNATTENDED_ROOMS: Final[frozenset[PathKey]] = frozenset(
    (entry, "discord", kind) for entry in ("routine", "run") for kind in ("channel", "thread")
)


@dataclass(frozen=True, slots=True)
class CallPlace:
    """A verified call's place and person. Satisfies `key_home.KeyAsk`."""

    tenant_id: uuid.UUID
    entry: Entry
    platform: str
    """The chat app the call speaks in (`web` for the web app, `mcp` for a person's own
    client); empty when unknown."""
    kind: str | None
    """The place kind, as `daimon.core.spaces.PATHS` names it: `dm`, `channel`, `group`,
    `thread`, `web`, `bound` or `personal`. None when unknown or a routine has no destination."""
    person: uuid.UUID | None
    """The account the call is for: the verified asker, or a routine's owner."""
    asker_user_id: str | None
    """That person's user id on `platform`, when Daimon knows it."""
    room_id: str | None
    """The room whose things apply: a thread's parent. None in a person's own place."""
    thread_id: str | None = None
    """The thread the call speaks in, when it is not the room itself."""
    public_thread: bool = False
    held: str | None = None
    """The room the caller's credential is held to."""
    reach: bool = False
    """The turn holds own-DM reach (`TurnOriginRow.own_dm_reach`)."""
    attended: bool = False
    """A person started the turn and can answer a card."""
    private_run: bool = False
    """A private job's run with its proof (`routine_approval.private_run`)."""
    private_job: bool = False
    """The routine was private at this verified place, proof or not."""
    routine_id: uuid.UUID | None = None

    @property
    def known(self) -> bool:
        return self.entry != "unknown"

    @property
    def hide_personal(self) -> bool:
        """Others read the answer: anywhere but a person's own place, and when unknown."""
        return not self.known or self.kind not in _OWN

    @property
    def path(self) -> PathKey:
        if not self.known:
            return ("unknown", None, None)
        return (self.entry, self.platform, self.kind)

    @property
    def speaks_in(self) -> str | None:
        """The room or thread the answer shows in."""
        return self.thread_id or self.room_id

    def spaces_call(self, asker_discord: str | None, reads: ReadCheck | None = None) -> Call:
        """The call `daimon.core.spaces.decide` reads, for the person's Discord id."""
        return Call(
            self.path,
            asker_discord,
            channel=self.speaks_in,
            parent=self.room_id if self.thread_id else None,
            public_thread=self.public_thread,
            reads=reads,
            held=self.held,
            reach=self.reach,
            whole=self.attended or self.private_run,
        )

    @classmethod
    def unknown(
        cls, tenant_id: uuid.UUID, platform: str = "", *, held: str | None = None
    ) -> CallPlace:
        """A call Daimon cannot place: it reads as nobody, nowhere. A credential's hold
        stays with it."""
        return cls(tenant_id, "unknown", platform, None, None, None, None, held=held)


def of_turn(
    origin: TurnOriginRow,
    *,
    person: uuid.UUID | None,
    asker_user_id: str | None,
    held: str | None,
) -> CallPlace:
    """The place of a chat turn, from the turn record Daimon wrote for it."""
    web = origin.platform == "web"
    kind = "web" if web else origin_place(origin)
    own = kind in _OWN
    thread = origin.thread_id if origin.thread_id != origin.parent_channel_id else None
    return CallPlace(
        origin.tenant_id,
        "turn",
        origin.platform,
        kind,
        person,
        asker_user_id,
        None if own else origin.parent_channel_id,
        None if own else thread,
        public_thread=origin.public_thread,
        held=held,
        reach=origin.own_dm_reach,
        attended=origin.attended,
    )


def of_routine(
    row: RoutineFacts,
    *,
    platform: str,
    owner: uuid.UUID | None,
    held: str | None = None,
    step: bool = False,
    private_run: bool = False,
) -> CallPlace:
    """The place of a routine's run: where it posts, for its owner. With no destination
    recorded it is a routine in no known place (`spaces.PATHS`). With `step`, `row` is a
    workflow step's facts (`workflows.place.workflow_subject`), at the room it works in. A
    proven `private_run` reads what its owner can read."""
    kind = row.destination_kind
    room = routine_destination_channel(row)
    thread = row.destination_id if kind == "thread" and row.destination_id != room else None
    return CallPlace(
        row.tenant_id,
        "run" if step else "routine",
        platform,
        kind,
        owner,
        row.created_by_user_id,
        room,
        thread,
        held=held,
        reach=private_run,
        private_run=private_run,
        private_job=row.private,
        routine_id=None if step else row.id,
    )


def of_bound_key(
    tenant_id: uuid.UUID, *, platform: str, person: uuid.UUID, room: str, held: str | None
) -> CallPlace:
    """An agent key bound to a room speaks there, for the person who made it."""
    return CallPlace(tenant_id, "handle", platform, "bound", person, None, room, held=held)


def of_personal(tenant_id: uuid.UUID, *, person: uuid.UUID) -> CallPlace:
    """A person's own client, proven to be theirs alone: only they read the answer."""
    return CallPlace(tenant_id, "handle", "mcp", "personal", person, None, None)


__all__ = [
    "UNATTENDED_ROOMS",
    "CallPlace",
    "Entry",
    "of_bound_key",
    "of_personal",
    "of_routine",
    "of_turn",
]
