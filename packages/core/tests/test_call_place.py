"""The verified place of a tool call (`daimon.core.call_place`): what each way a call comes
in builds, that every one has a row in `spaces.PATHS`, and that an unknown place is never a
private one and reaches no key."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core import spaces
from daimon.core.call_place import CallPlace, of_bound_key, of_personal, of_routine, of_turn

TENANT = uuid.uuid4()
ANA = uuid.uuid4()


def _origin(platform: str, parent: str, thread: str, **more: Any) -> Any:
    fields = {"public_thread": False, "own_dm_reach": False, "attended": True, **more}
    return SimpleNamespace(
        tenant_id=TENANT, platform=platform, parent_channel_id=parent, thread_id=thread, **fields
    )


def _routine(kind: str | None, destination: str | None, channel: str | None) -> Any:
    return SimpleNamespace(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        created_by_user_id="u-ana",
        destination_kind=kind,
        destination_id=destination,
        channel_id=channel,
        private=False,
    )


def _turn(origin: Any) -> CallPlace:
    return of_turn(origin, person=ANA, asker_user_id="u-ana", held=None)


PLACES: dict[str, tuple[CallPlace, spaces.PathKey, str | None, str | None, bool]] = {
    # name: (place, path, room, thread, others read)
    "channel": (
        _turn(_origin("discord", "C1", "C1")),
        ("turn", "discord", "channel"),
        "C1",
        None,
        True,
    ),
    "thread": (
        _turn(_origin("discord", "C1", "T1", public_thread=True)),
        ("turn", "discord", "channel"),
        "C1",
        "T1",
        True,
    ),
    "dm": (
        _turn(_origin("discord", "D1", "dm:u-ana")),
        ("turn", "discord", "dm"),
        None,
        None,
        False,
    ),
    "web": (_turn(_origin("web", "w1", "w1")), ("turn", "web", "web"), None, None, False),
    "routine-room": (
        of_routine(_routine("channel", "C1", "C1"), platform="discord", owner=ANA),
        ("routine", "discord", "channel"),
        "C1",
        None,
        True,
    ),
    "routine-thread": (
        of_routine(_routine("thread", "T1", "C1"), platform="discord", owner=ANA),
        ("routine", "discord", "thread"),
        "C1",
        "T1",
        True,
    ),
    "routine-dm": (
        of_routine(_routine("dm", "D1", None), platform="slack", owner=ANA),
        ("routine", "slack", "dm"),
        None,
        None,
        False,
    ),
    "routine-nowhere": (
        of_routine(_routine(None, None, None), platform="discord", owner=None),
        ("routine", "discord", None),
        None,
        None,
        True,
    ),
    "bound-key": (
        of_bound_key(TENANT, platform="discord", person=ANA, room="C1", held=None),
        ("handle", "discord", "bound"),
        "C1",
        None,
        True,
    ),
    "own-client": (
        of_personal(TENANT, person=ANA),
        ("handle", "mcp", "personal"),
        None,
        None,
        False,
    ),
    "unknown": (CallPlace.unknown(TENANT, "discord"), ("unknown", None, None), None, None, True),
}


@pytest.mark.parametrize("name", PLACES)
def test_each_way_in_builds_a_place_spaces_knows(name: str) -> None:
    place, path, room, thread, others = PLACES[name]

    assert (place.path, place.room_id, place.thread_id, place.hide_personal) == (
        path,
        room,
        thread,
        others,
    )
    assert place.path in spaces.PATHS, "every verified place has a row in the decision table"
    call = place.spaces_call("u-ana")
    assert (call.path, call.channel, call.parent) == (
        path,
        thread or room,
        room if thread else None,
    )


def test_an_unknown_place_is_nobody_nowhere() -> None:
    place = CallPlace.unknown(TENANT, "discord")

    assert (place.known, place.person, place.room_id, place.hide_personal) == (
        False,
        None,
        None,
        True,
    )
    assert spaces.PATHS[place.path].kind == "unknown"


@pytest.mark.parametrize(
    ("reach", "attended"), [(True, True), (True, False), (False, True), (False, False)]
)
def test_the_spaces_call_carries_whether_a_person_started_the_turn(
    reach: bool, attended: bool
) -> None:
    """Only a person's attended chat with own-DM reach lifts a limit set by hand."""
    place = _turn(_origin("discord", "D1", "dm:u-ana", own_dm_reach=reach, attended=attended))
    call = place.spaces_call("u-ana")
    assert (call.reach, call.whole) == (reach, attended)
