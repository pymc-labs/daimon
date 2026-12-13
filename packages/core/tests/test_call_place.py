"""The verified place of a tool call (`daimon.core.call_place`): what each way a call comes
in builds, that every one has a row in `spaces.PATHS`, and that an unknown place is never a
private one and reaches no key."""

from __future__ import annotations

import uuid
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import key_home, spaces
from daimon.core.call_place import (
    CallPlace,
    TurnIds,
    of_admitted,
    of_bound_key,
    of_personal,
    of_routine,
    of_run,
    of_turn,
)
from daimon.core.key_home import KeyAsk, NoKey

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
    "run-room": (
        of_run(TENANT, platform="discord", kind="channel", person=ANA, room="C1"),
        ("run", "discord", "channel"),
        "C1",
        None,
        True,
    ),
    "run-thread": (
        of_run(TENANT, platform="discord", kind="thread", person=None, room="C1", thread="T1"),
        ("run", "discord", "thread"),
        "C1",
        "T1",
        True,
    ),
    "run-dm": (
        of_run(TENANT, platform="discord", kind="dm", person=ANA, room="D1"),
        ("run", "discord", "dm"),
        None,
        None,
        False,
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


#: Chat turns as their records hold them: (platform, parent, thread, public thread).
_TURNS = {
    "discord channel": ("discord", "C1", "C1", False),
    "discord thread": ("discord", "C1", "T1", True),
    "discord DM": ("discord", "D1", "dm:u-ana", False),
    "slack DM": ("slack", "D1", "D1", False),
    "slack thread": ("slack", "C1", "1700000000.000100", False),
    "teams group chat": ("teams", "19:g@thread.v2", "19:g@thread.v2", False),
    "teams channel": ("teams", "19:c@thread.tacv2", "19:c@thread.tacv2;messageid=1", False),
    "teams 1:1 chat": ("teams", "a:1", "a:1", False),
    "web": ("web", "w1", "w1", False),
}


@pytest.mark.parametrize("name", _TURNS)
def test_a_turn_is_placed_the_same_before_and_after_its_record_is_written(name: str) -> None:
    """A session is bound before its turn record is written, so its vault's place is read
    from the admission (`of_admitted`); the record's place (`of_turn`), which the calls of
    the turn read keys at, is the same but for two facts no Space depends on."""
    platform, parent, thread, public = _TURNS[name]
    record = of_turn(
        _origin(platform, parent, thread, public_thread=public, own_dm_reach=True),
        person=ANA,
        asker_user_id=None,
        held="C9",
    )
    admitted = of_admitted(
        TurnIds(TENANT, platform, parent, thread), person=ANA, public_thread=public, held="C9"
    )
    assert admitted == replace(record, reach=False, attended=False), name


def test_an_unknown_place_is_nobody_nowhere() -> None:
    place = CallPlace.unknown(TENANT, "discord")

    assert (place.known, place.person, place.room_id, place.hide_personal) == (
        False,
        None,
        None,
        True,
    )
    assert spaces.PATHS[place.path].kind == "unknown"


async def test_an_unknown_place_reaches_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    async def never(*_: object) -> object:
        raise AssertionError("an unknown place asks no key home")

    monkeypatch.setattr(key_home, "key_home", never)
    ask: KeyAsk = CallPlace.unknown(TENANT, "discord")  # a call place is a key ask
    session = cast(Any, None)

    assert await key_home.saved_key(session, ask, "hubspot") == NoKey()
    assert await key_home.saved_integrations(session, ask) == frozenset()
    saved = key_home.SavedKey({}, "shared", "v1")
    assert await key_home.replace_key(session, ask, "hubspot", saved, {}) is False
