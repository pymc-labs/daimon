"""Where a tool call is and whom it is for, as Daimon verified it: one type for every tool.

A tool never reads a room or a person from its arguments. The MCP server builds a
`CallPlace` from the caller's credential and the turn record Daimon wrote for it
(`daimon.adapters.mcp.tools._call_place.call_place`), and every tool that reads by place
takes it from there: the history tools, the built-in integrations, the Spaces decision
(`daimon.core.place_audience`) and the key home (`daimon.core.key_home`), which it
satisfies as a `KeyAsk`.

It holds only the verified facts: who, on which chat app, which room and thread, whether
the thread is public, whether the credential is held to a room, and whether the place is
the person's own or unknown. A call Daimon cannot place is `unknown`, never a private
place: no person, no room, and no room or key opens for it. Which Spaces it reaches is
not here: `daimon.core.place_audience.decide_place` returns the Spaces decision for it,
and the Spaces build's `space_access.Place` is built from a `CallPlace` and that decision.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final, Literal

from daimon.core.rule_views import routine_destination_channel
from daimon.core.spaces import Call, PathKey, ReadCheck
from daimon.core.turn_origin import origin_place

if TYPE_CHECKING:
    from daimon.core.fire.subject import RoutineFacts
    from daimon.core.stores.domain import CredentialRequestRow, TurnOriginRow

Entry = Literal["turn", "routine", "run", "handle", "unknown"]
"""How the call came: a chat turn, a routine's run, another unattended run (a watch, a
workflow step, an operator's run), a key or client of its own, or unknown."""

#: Place kinds whose answer only the person reads.
_OWN: Final = frozenset({"dm", "web", "personal"})


@dataclass(frozen=True)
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
    return replace(
        _chat_turn(origin, person=person, public_thread=origin.public_thread, held=held),
        asker_user_id=asker_user_id,
        reach=origin.own_dm_reach,
        attended=origin.attended,
    )


@dataclass(frozen=True)
class TurnIds:
    """Where a chat turn was sent, as it was admitted: what its turn record will hold."""

    tenant_id: uuid.UUID
    platform: str
    parent_channel_id: str
    thread_id: str


def of_admitted(
    ids: TurnIds, *, person: uuid.UUID | None, public_thread: bool, held: str | None
) -> CallPlace:
    """The place of a chat turn before its turn record is written (its session is bound
    first): what `of_turn` reads of that record, by the same rule. Whether the turn holds
    own-DM reach and is attended are left out: neither changes which Spaces it reaches."""
    return _chat_turn(ids, person=person, public_thread=public_thread, held=held)


def _chat_turn(
    ids: TurnIds | TurnOriginRow,
    *,
    person: uuid.UUID | None,
    public_thread: bool,
    held: str | None,
) -> CallPlace:
    kind = "web" if ids.platform == "web" else origin_place(ids)
    own = kind in _OWN
    thread = ids.thread_id if ids.thread_id != ids.parent_channel_id else None
    return CallPlace(
        ids.tenant_id,
        "turn",
        ids.platform,
        kind,
        person,
        None,
        None if own else ids.parent_channel_id,
        None if own else thread,
        public_thread=public_thread,
        held=held,
    )


def of_routine(
    row: RoutineFacts, *, platform: str, owner: uuid.UUID | None, held: str | None = None
) -> CallPlace:
    """The place of a routine's run: where it posts, for its owner. With no destination
    recorded it is a routine in no known place (`spaces.PATHS`)."""
    kind = row.destination_kind
    room = routine_destination_channel(row)
    thread = row.destination_id if kind == "thread" and row.destination_id != room else None
    return CallPlace(
        row.tenant_id,
        "routine",
        platform,
        kind,
        owner,
        row.created_by_user_id,
        room,
        thread,
        held=held,
        routine_id=row.id,
    )


def of_run(
    tenant_id: uuid.UUID,
    *,
    platform: str,
    kind: Literal["dm", "channel", "thread"],
    person: uuid.UUID | None,
    room: str | None,
    thread: str | None = None,
) -> CallPlace:
    """An unattended run that is not a routine's (a watch's poll, a workflow step, an
    operator's run): where it posts, for the person it runs as, if any. A DM is that
    person's own place, with no room."""
    return CallPlace(
        tenant_id, "run", platform, kind, person, None, None if kind == "dm" else room, thread
    )


def of_bound_key(
    tenant_id: uuid.UUID, *, platform: str, person: uuid.UUID, room: str, held: str | None
) -> CallPlace:
    """An agent key bound to a room speaks there, for the person who made it."""
    return CallPlace(tenant_id, "handle", platform, "bound", person, None, room, held=held)


def of_form(row: CredentialRequestRow) -> CallPlace:
    """Where a key form was posted, for the one person it asks (its requester): the place
    of the turn that asked, from the ids the form recorded. A form that recorded none is
    unknown."""
    platform, thread, parent = row.platform, row.origin_thread_id, row.parent_channel_id
    if platform is None or thread is None or parent is None:
        return CallPlace.unknown(row.tenant_id, platform or "")

    @dataclass(frozen=True)
    class _Ids:
        platform: str
        parent_channel_id: str
        thread_id: str

    kind = "web" if platform == "web" else origin_place(_Ids(platform, parent, thread))
    own = kind in _OWN
    return CallPlace(
        row.tenant_id,
        "turn",
        platform,
        kind,
        row.account_id,
        None if platform == "web" else row.requester_platform_user_id,
        None if own else parent,
        None if own or thread == parent else thread,
        attended=True,
    )


def of_personal(tenant_id: uuid.UUID, *, person: uuid.UUID) -> CallPlace:
    """A person's own client, proven to be theirs alone: only they read the answer."""
    return CallPlace(tenant_id, "handle", "mcp", "personal", person, None, None)


__all__ = [
    "CallPlace",
    "Entry",
    "of_bound_key",
    "of_form",
    "of_personal",
    "of_routine",
    "of_run",
    "of_turn",
]
