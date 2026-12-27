"""Contract suite for `daimon.core.spaces`, the one Spaces decision.

Worlds are built as the facts snapshot the resolver reads. The property test checks `decide`
against an oracle written without the module, on a small profile by default; set
`SPACES_PROPERTY_EXAMPLES` for the full run.
"""

from __future__ import annotations

import ast
import json
import os
import random
import re
import sys
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, fields, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from daimon.core import authz, spaces
from daimon.core.access_policy import (
    ChannelRule,
    LimitedRooms,
    TenantAccessPolicy,
    is_discord_snowflake,
    room_fact_rules,
    with_public_thread_room,
)
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.spaces import (
    PATHS,
    WORKSPACE,
    Audience,
    Call,
    Share,
    decide,
    matched_spaces,
    signed_room_of,
)
from hypothesis import given, settings
from hypothesis import strategies as st

GUILD = "700000000000000001"
VR = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
NOW = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)

TEAM_A, TEAM_B, TEAM_C = "710000000000000001", "710000000000000002", "710000000000000003"
GUEST_A = "710000000000000004"
ACME = "710000000000000011"
GLOBEX = "710000000000000012"
ENG, FIN = "710000000000000021", "710000000000000022"

GENERAL = "720000000000000001"
SMALL = "720000000000000002"
WITH_GUESTS = "720000000000000003"
ACME_ROOM = "720000000000000004"
GLOBEX_ROOM = "720000000000000005"
ALUMNI = "720000000000000006"
EXCLUDED = "720000000000000007"

DM = ("turn", "discord", "dm")
ROOM = ("turn", "discord", "channel")
WEB = ("turn", "web", "web")
MCP = ("handle", "mcp", "personal")
PRIVATE_PATHS = (DM, WEB, MCP)
FIXTURE = Path(__file__).parent / "fixtures" / "spaces_policy.yaml"


@pytest.mark.parametrize(
    ("rooms", "roles", "other_pins", "stored_pins", "expected"),
    [
        ((), [{TEAM_A}], (), {}, True),
        ((), [{TEAM_A}, {GUEST_A}], (), {}, False),
        ((), [{TEAM_A}], (), {GENERAL: "other"}, False),
        ((), [{TEAM_A}], (GENERAL,), {}, False),
        ((), [{TEAM_A}], (), None, True),
        ((), [{TEAM_B}], (), {}, False),
        ((), [{GUEST_A, TEAM_C}], (), {}, False),
        ((), [], (), {}, False),
        ((GENERAL,), [{TEAM_A}, {GUEST_A}], (), {GENERAL: "example"}, True),
        ((GENERAL,), [{GUEST_A}], (), {}, False),
        ((GENERAL,), [{TEAM_A}], (), {GENERAL: "other"}, False),
        ((GENERAL,), [{ACME}], (), {GENERAL: "example"}, False),
        ((SMALL,), [{TEAM_A}], (), {GENERAL: "example"}, False),
        ((GENERAL,), [], (), {GENERAL: "example"}, False),
    ],
)
def test_space_fits(rooms, roles, other_pins, stored_pins, expected):
    spec = spaces.SpaceSpec("example", rooms, (TEAM_A, TEAM_B), (GUEST_A,))
    assert (
        spaces.space_fits(
            spec,
            GENERAL,
            tuple(map(frozenset, roles)),
            frozenset({TEAM_A, TEAM_C}),
            frozenset((*rooms, *other_pins)),
            stored_named_pins=stored_pins,
        )
        is expected
    )


def key(room: str) -> str:
    return f"discord:{GUILD}:{room}"


def world(
    people: Mapping[str, Iterable[str]],
    rooms: Mapping[str, Iterable[str]],
    policy: Mapping[str, Any],
    *,
    fresh: bool = True,
    threads: Mapping[str, tuple[str | None, int]] | None = None,
    hold: str = "off",
    room_facts: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    """A facts snapshot: `rooms` maps a room to the people who view and read it; nobody else
    can. `threads` maps a thread to its parent and Discord channel type."""
    roles = {r for rs in people.values() for r in rs}
    return {
        "now": NOW.isoformat(),
        "state": {
            "complete": True,
            "fresh_until": (
                NOW + (timedelta(hours=1) if fresh else -timedelta(minutes=1))
            ).isoformat(),
        },
        "guild": {"id": GUILD, "owner": "nobody"},
        "roles": {GUILD: VR, **dict.fromkeys(roles, 0)},
        "rooms": [
            *(
                {
                    "id": rid,
                    "type": 0,
                    "parent": None,
                    "overwrites": [[0, GUILD, 0, VR], *[[1, u, VR, 0] for u in readers]],
                }
                for rid, readers in rooms.items()
            ),
            *(
                {"id": tid, "type": kind, "parent": parent, "overwrites": []}
                for tid, (parent, kind) in (threads or {}).items()
            ),
        ],
        "members": [
            {"id": u, "roles": list(rs), "bot": False, "timed_out_until": None}
            for u, rs in people.items()
        ],
        "asker": {"account": "an-account"},
        "audience_hold": hold,
        "room_facts": dict(room_facts or {}),
        "policy": dict(policy),
    }


def compiled(yaml_spaces: Mapping[str, Any], **kw: Any) -> dict[str, Any]:
    return spaces.from_yaml_spaces(yaml_spaces, **kw)


# A workspace with one Space for the whole team and two pinned Spaces. Two hold old
# settings, which open nothing: every case below shows only what the others open.
TEAM_POLICY = compiled(
    {
        "team": {
            "member_roles": [TEAM_A],
            "guest_roles": [GUEST_A],
            "meetings": ["m-team"],
            "drive": {"folders": ["f-team"], "personal_access": True},
            "integrations": ["site_stats"],
            "repos_write": ["101"],
        },
        "acme": {
            "rooms": [ACME_ROOM],
            "member_roles": [ACME],
            "guest_roles": [TEAM_A],
            "meetings": ["m-acme"],
            "repos_read": ["201"],
        },
        "globex": {
            "rooms": [GLOBEX_ROOM],
            "member_roles": [GLOBEX],
            "guest_roles": [TEAM_A],
            "repos_write": ["301"],
        },
    },
    excluded_rooms=[EXCLUDED],
)
PEOPLE = {
    "alice": [TEAM_A],
    "bob": [TEAM_A],
    "ben": [TEAM_A],
    "guest": [GUEST_A],
    "acme_u": [ACME],
    "dual": [ACME, GLOBEX],
    "alumnus": [],
}
ROOMS = {
    GENERAL: ("alice", "bob", "ben"),
    SMALL: ("alice", "bob"),
    WITH_GUESTS: ("alice", "bob", "ben", "guest"),
    ACME_ROOM: ("alice", "acme_u", "dual"),
    GLOBEX_ROOM: ("alice", "dual"),
    ALUMNI: ("alice", "alumnus"),
    EXCLUDED: ("alice", "bob", "ben"),
}
TEAM = world(PEOPLE, ROOMS, TEAM_POLICY)


def ask(facts: Mapping[str, Any], who: str | None, room: str | None = None, **kw: Any) -> Audience:
    return decide(facts, Call(ROOM if room else DM, who, room, **kw))


# ---- The four outcomes -----------------------------------------------------------------------


def test_a_member_in_a_room_of_the_space_without_rooms_gets_that_space_alone() -> None:
    got = ask(TEAM, "alice", GENERAL)
    assert (got.place, got.spaces, got.reason) == ("space", ("team",), spaces.IN_SPACE)
    assert got.shares == (Share("repository:write", "101", "team"),)
    # Chat from rooms every viewer reads whole, never a pinned or an excluded room.
    assert got.chat_rooms == (key(GENERAL), key(WITH_GUESTS))
    assert got.readers == ("alice", "ben", "bob")
    small = ask(TEAM, "alice", SMALL)
    assert set(small.chat_rooms) == {key(GENERAL), key(SMALL), key(WITH_GUESTS)}
    assert matched_spaces(TEAM, Call(ROOM, "alice", GENERAL)) == ("team",)


def test_guests_keep_a_room_open_but_a_guest_alone_never_uses_a_space() -> None:
    assert ask(TEAM, "ben", WITH_GUESTS).spaces == ("team",)
    as_guest = ask(TEAM, "guest", WITH_GUESTS)
    assert (as_guest.spaces, as_guest.shares, as_guest.reason) == ((), (), spaces.GUEST_ONLY)
    assert as_guest.chat_rooms == (key(WITH_GUESTS),)
    for path in PATHS:
        for room in (None, GENERAL, WITH_GUESTS, ACME_ROOM):
            got = decide(TEAM, Call(path, "guest", room))
            assert (got.spaces, got.shares) == ((), ()), (path, room)
    assert spaces.asker_standing(TEAM, "guest").spaces == ()


def test_a_viewer_from_outside_closes_the_room_to_every_space() -> None:
    got = ask(TEAM, "alice", ALUMNI)
    assert (got.place, got.spaces, got.shares, got.reason) == ("outside", (), (), spaces.OUTSIDE)
    assert got.chat_rooms == (key(ALUMNI),)
    assert signed_room_of(decide(TEAM, Call(ROOM, "alice", ALUMNI))) == "contained"


def test_a_pinned_room_uses_its_own_space_and_fails_closed_on_any_other_viewer() -> None:
    got = ask(TEAM, "alice", ACME_ROOM)
    assert (got.spaces, got.place) == (("acme",), "space")
    assert got.shares == (Share("repository", "201", "acme"),)
    assert got.chat_rooms == (key(ACME_ROOM),)
    # A team guest or an outsider who can view the room closes it, and so does a member of
    # another Space who is no guest of this one.
    no_guests = compiled(
        {
            "team": {"member_roles": [TEAM_A]},
            "acme": {"rooms": [ACME_ROOM], "member_roles": [ACME]},
        }
    )
    for intruder, policy in (("guest", TEAM_POLICY), ("alumnus", TEAM_POLICY), ("ben", no_guests)):
        rooms = {**ROOMS, ACME_ROOM: ("acme_u", intruder)}
        leaked = ask(world(PEOPLE, rooms, policy), "acme_u", ACME_ROOM)
        assert (leaked.spaces, leaked.shares, leaked.reason) == ((), (), spaces.OUTSIDE_SPACE)
        assert leaked.chat_rooms == (key(ACME_ROOM),)


def test_a_private_place_uses_every_member_space_without_repositories() -> None:
    dual = ask(TEAM, "dual")
    assert (dual.place, dual.spaces, dual.own) == ("private", ("acme", "globex"), True)
    assert dual.shares == ()
    # The same answer on every private path; pinned rooms stay out of private chat.
    for path in PRIVATE_PATHS:
        assert decide(TEAM, Call(path, "dual")) == dual
        alice = decide(TEAM, Call(path, "alice"))
        assert alice.spaces == ("team",)
        assert all(not s.kind.startswith("repository") for s in alice.shares)
        assert not {key(ACME_ROOM), key(GLOBEX_ROOM), key(EXCLUDED)} & set(alice.chat_rooms)
    assert ask(TEAM, "alumnus").spaces == ()
    standing = spaces.asker_standing(TEAM, "dual")
    assert (standing.spaces, standing.pinned_rooms) == (
        ("acme", "globex"),
        {ACME_ROOM, GLOBEX_ROOM},
    )


def test_disjoint_spaces_without_rooms_stay_apart_and_an_overlap_fails_closed() -> None:
    policy = compiled(
        {
            "eng": {"member_roles": [ENG], "repos_read": ["1"]},
            "finance": {"member_roles": [FIN], "repos_read": ["2"]},
        }
    )
    people = {"eng_u": [ENG], "fin_u": [FIN], "both_u": [ENG, FIN], "plain": []}
    rooms = {
        GENERAL: ("eng_u",),
        SMALL: ("fin_u",),
        WITH_GUESTS: ("both_u",),
        ALUMNI: ("eng_u", "plain"),
    }
    facts = world(people, rooms, policy)
    eng = ask(facts, "eng_u", GENERAL)
    assert (eng.spaces, eng.shares) == (("eng",), (Share("repository", "1", "eng"),))
    assert ask(facts, "fin_u", SMALL).spaces == ("finance",)
    both = ask(facts, "both_u", WITH_GUESTS)
    assert (both.spaces, both.reason) == ((), spaces.AMBIGUOUS)
    assert ask(facts, "eng_u", ALUMNI).spaces == ()
    assert ask(facts, "both_u").spaces == ("eng", "finance")


def test_a_workspace_of_pinned_spaces_only_opens_nothing_outside_their_rooms() -> None:
    policy = compiled(
        {
            "acme": {"rooms": [ACME_ROOM], "member_roles": [ACME]},
            "globex": {"rooms": [GLOBEX_ROOM], "member_roles": [GLOBEX]},
        }
    )
    people = {"acme_u": [ACME], "dual": [ACME, GLOBEX], "plain": []}
    rooms = {ACME_ROOM: ("acme_u", "dual"), GLOBEX_ROOM: ("dual",), GENERAL: ("acme_u", "plain")}
    facts = world(people, rooms, policy)
    assert ask(facts, "acme_u", GENERAL).spaces == ()
    assert ask(facts, "plain").spaces == ()
    assert ask(facts, "plain", GENERAL).spaces == ()
    assert ask(facts, "dual").spaces == ("acme", "globex")
    assert ask(facts, "acme_u", ACME_ROOM).spaces == ("acme",)


def test_a_workspace_with_no_spaces_keeps_its_one_open_space_on_every_path() -> None:
    facts = world({"m": []}, {GENERAL: ("m",)}, compiled({}))
    stale = world({"m": []}, {GENERAL: ("m",)}, {}, fresh=False)
    for f in (facts, stale):
        for path in PATHS:
            got = decide(f, Call(path, "m", GENERAL))
            assert (got.spaces, got.shares) == ((WORKSPACE,), ()), path
    assert ask(facts, "m", GENERAL).chat_rooms == (key(GENERAL),)
    assert spaces.asker_standing(facts, "m").spaces == (WORKSPACE,)
    assert signed_room_of(decide(facts, Call(ROOM, "m", GENERAL))) == "team"
    assert signed_room_of(decide(stale, Call(ROOM, "m", GENERAL))) == "contained"


def test_stale_facts_an_unreadable_policy_and_a_missing_hold_mode_fail_closed() -> None:
    stale = world(PEOPLE, ROOMS, TEAM_POLICY, fresh=False)
    for room in (None, GENERAL, ACME_ROOM):
        got = ask(stale, "alice", room)
        assert (got.spaces, got.shares, got.chat_rooms, got.reason) == ((), (), (), spaces.STALE)
    assert spaces.asker_standing(stale, "alice").spaces == ()
    broken = [
        {**TEAM, "policy": {**TEAM_POLICY, "spaces": {"x": {"bogus": 1}}}},
        {**TEAM, "policy": {**TEAM_POLICY, "invoker_role_ids": ["not-a-role"]}},
        {**TEAM, "policy": None},
        {k: v for k, v in TEAM.items() if k != "audience_hold"},
    ]
    for facts in broken:
        got = ask(facts, "alice", GENERAL)
        assert (got.place, got.spaces, got.reason) == ("unknown", (), spaces.UNREADABLE)
        assert spaces.asker_standing(facts, "alice").spaces == ()


def test_paths_without_room_facts_open_no_space() -> None:
    for path, row in PATHS.items():
        if row.kind in ("outside", "unknown"):
            got = decide(TEAM, Call(path, "alice", GENERAL))
            assert (got.spaces, got.shares, got.chat_rooms) == ((), (), ()), path
    nobody = decide({**TEAM, "asker": {"account": None}}, Call(DM, None))
    assert (nobody.place, nobody.reason) == ("unknown", spaces.NO_PERSON)
    web_only = decide(TEAM, Call(WEB, None))
    assert (web_only.place, web_only.spaces, web_only.reason) == ("private", (), spaces.NO_DISCORD)
    # A routine with no destination recorded gets no Space.
    assert matched_spaces(TEAM, Call(("routine", "discord", None), "alice")) == ()


def test_a_held_call_shows_only_in_the_own_place_of_someone_who_views_the_room() -> None:
    held = decide(TEAM, Call(DM, "bob", None, held=SMALL))
    assert held == ask(TEAM, "bob", SMALL)
    assert decide(TEAM, Call(DM, "ben", None, held=SMALL)).reason == spaces.HELD_ELSEWHERE
    assert decide(TEAM, Call(ROOM, "bob", GENERAL, held=SMALL)).reason == spaces.HELD_ELSEWHERE
    # Facts that are stale or name no such room say nothing of who views it: not known for
    # now, never refused as shown elsewhere.
    stale = world(PEOPLE, ROOMS, TEAM_POLICY, fresh=False)
    for facts, room, reason in (
        (stale, SMALL, spaces.STALE),
        (TEAM, "unseen", spaces.UNKNOWN_ROOM),
    ):
        got = decide(facts, Call(DM, "ben", None, held=room))
        assert (got.place, got.reason) == ("unknown", reason), room


def test_a_space_room_reads_rooms_its_viewers_read_whole_but_never_another_pinned_space() -> None:
    """Chat follows Discord's read rule: a room outside pinned Spaces that every viewer reads
    whole is read, outside viewers and all; a pinned room of another Space never is."""
    rooms = {
        **ROOMS,
        ALUMNI: ("alice", "bob", "ben", "alumnus"),
        ACME_ROOM: ("alice", "bob", "ben", "acme_u"),
    }
    facts = world(PEOPLE, rooms, TEAM_POLICY)
    got = ask(facts, "alice", GENERAL)
    assert (got.spaces, got.reason) == (("team",), spaces.IN_SPACE)
    assert key(ALUMNI) in got.chat_rooms, "an unassigned room every viewer reads whole"
    assert key(ACME_ROOM) not in got.chat_rooms, "a pinned room of another Space"
    assert ask(facts, "alice", ACME_ROOM).chat_rooms == (key(ACME_ROOM),), "fenced both ways"


HOLDS = ("off", "shadow", "on")


@pytest.mark.parametrize("hold", HOLDS)
def test_threads_follow_their_parent_room(hold: str) -> None:
    public, private = "730000000000000001", "730000000000000002"
    facts = world(
        PEOPLE,
        ROOMS,
        TEAM_POLICY,
        threads={public: (SMALL, 11), private: (SMALL, 12)},
        hold=hold,
        room_facts=dict.fromkeys(ROOMS, False),
    )
    in_thread = ask(facts, "alice", public)
    assert (in_thread.spaces, in_thread.readers) == (("team",), ("alice", "bob"))
    unseen = "730000000000000003"
    lacking = decide(facts, Call(ROOM, "alice", unseen, parent=SMALL, public_thread=True))
    assert lacking.spaces == ("team",)
    # The claim is read off that placement: the parent's kind, not an unknown room.
    assert signed_room_of(lacking) == "narrow"
    in_general = Call(ROOM, "alice", unseen, parent=GENERAL, public_thread=True)
    assert signed_room_of(decide(facts, in_general)) == "team"
    assert decide(facts, Call(ROOM, "alice", unseen, parent=SMALL)).reason == spaces.UNKNOWN_ROOM
    assert signed_room_of(decide(facts, Call(ROOM, "alice", private))) == "narrow"


PUB, ANNOUNCED, PRIV = "730000000000000011", "730000000000000012", "730000000000000013"
PUB_EXCLUDED, PUB_ACME = "730000000000000014", "730000000000000015"
ORPHAN, NO_PARENT, UNSEEN = "730000000000000016", "730000000000000017", "730000000000000018"
ARCHIVED = "730000000000000019"
"""An archived public thread under `SMALL` that the current facts do not record."""
THREADS = {
    PUB: (SMALL, 11),
    ANNOUNCED: (GENERAL, 10),
    PRIV: (SMALL, 12),
    PUB_EXCLUDED: (EXCLUDED, 11),
    PUB_ACME: (ACME_ROOM, 11),
    ORPHAN: ("799999999999999999", 11),  # a parent the facts lack
    NO_PARENT: (None, 11),
}


def _reads_but(*refused: str) -> spaces.ReadCheck:
    """An entry point that lets every read through but those of `refused`."""

    def reads(channel_id: str, parent_channel_id: str | None, **_: bool) -> bool:
        return channel_id not in refused

    return reads


def _threads_read(got: Audience) -> set[str]:
    assert not set(got.open_threads) & set(got.closed_threads), "a shut thread is also open"
    assert {key(t) for t in (PRIV, PUB_EXCLUDED, ORPHAN, NO_PARENT)} <= set(got.closed_threads)
    return {k.rpartition(":")[2] for k in got.open_threads}


@pytest.mark.parametrize("hold", HOLDS)
def test_a_thread_is_read_only_as_a_public_thread_under_a_room_read_here(hold: str) -> None:
    """In every hold state a private thread, a thread under a room not read here and a
    thread the facts do not place stay shut, on every path and with every grant: Off and
    Report only add no automatic limit that would shut them otherwise."""
    facts = world(
        PEOPLE,
        ROOMS,
        TEAM_POLICY,
        threads=THREADS,
        hold=hold,
        room_facts=dict.fromkeys(ROOMS, False),
    )
    # A DM, and the private comparison a room makes (the asker's DM with own-DM reach).
    for reach in (False, True):
        assert _threads_read(ask(facts, "alice", reach=reach)) == {PUB, ANNOUNCED}
    # A room reads the public threads of the rooms it reads; SMALL is not one of GENERAL's.
    assert _threads_read(ask(facts, "alice", GENERAL)) == {ANNOUNCED}
    assert _threads_read(ask(facts, "alice", GENERAL, reach=True, reads=_reads_but())) == {
        ANNOUNCED
    }
    assert _threads_read(ask(facts, "alice", ACME_ROOM, reads=_reads_but())) == {PUB_ACME}
    for inside in (SMALL, PUB, PRIV):
        assert _threads_read(ask(facts, "alice", inside)) == {PUB, ANNOUNCED}, inside
    # The call's own thread the facts lack stays shut, though its parent is read here.
    unseen = decide(facts, Call(ROOM, "alice", UNSEEN, parent=SMALL, public_thread=True))
    assert _threads_read(unseen) == {PUB, ANNOUNCED}
    assert key(UNSEEN) in unseen.closed_threads
    # An excluded thread stays shut under a room that is read.
    excluding = {**facts, "policy": {**TEAM_POLICY, "excluded_room_ids": [EXCLUDED, PUB]}}
    assert _threads_read(ask(excluding, "alice", SMALL)) == {ANNOUNCED}
    # An archived public thread under a room read here, excluded by the policy and unknown to
    # the current facts, is in neither list. A receiver reads only the threads `open_threads`
    # lists, so it stays shut there too.
    archived = {**facts, "policy": {**TEAM_POLICY, "excluded_room_ids": [EXCLUDED, ARCHIVED]}}
    got = ask(archived, "alice", SMALL)
    assert _threads_read(got) == {PUB, ANNOUNCED}
    assert key(ARCHIVED) not in got.open_threads + got.closed_threads
    # A thread limited by hand is read only from inside it, and the entry point may refuse one.
    limited = {**facts, "policy": {**TEAM_POLICY, "channel_rules": {PUB: {"readers": "inside"}}}}
    assert _threads_read(ask(limited, "alice", SMALL)) == {ANNOUNCED}
    assert _threads_read(ask(limited, "alice", PUB)) == {PUB, ANNOUNCED}
    assert _threads_read(ask(facts, "alice", SMALL, reads=_reads_but(PUB))) == {ANNOUNCED}


def test_a_thread_under_a_room_the_hold_limits_is_read_only_from_that_room() -> None:
    facts = world(
        PEOPLE,
        ROOMS,
        TEAM_POLICY,
        threads=THREADS,
        hold="on",
        room_facts={**dict.fromkeys(ROOMS, False), SMALL: True},
    )
    assert _threads_read(ask(facts, "alice")) == {ANNOUNCED}
    assert _threads_read(ask(facts, "alice", reach=True)) == {PUB, ANNOUNCED}
    assert _threads_read(ask(facts, "alice", GENERAL)) == {ANNOUNCED}
    assert _threads_read(ask(facts, "alice", PUB)) == {PUB, ANNOUNCED}


def test_a_place_with_nothing_open_lists_no_thread() -> None:
    stale = world(PEOPLE, ROOMS, TEAM_POLICY, fresh=False)
    for got in (
        ask(stale, "alice", GENERAL),
        ask(stale, "alice"),
        ask({**TEAM, "policy": None}, "alice", GENERAL),
        decide(TEAM, Call(("turn", "slack", "channel"), "alice", GENERAL)),
    ):
        assert (got.chat_rooms, got.closed_threads, got.open_threads) == ((), (), ()), got.reason


def test_excluded_rooms_and_the_policy_room_rules_limit_chat() -> None:
    assert key(EXCLUDED) not in ask(TEAM, "alice", GENERAL).chat_rooms
    assert key(EXCLUDED) not in ask(TEAM, "alice", EXCLUDED).chat_rooms
    inside = {**TEAM_POLICY, "channel_rules": {SMALL: {"readers": "inside"}}}
    facts = {**TEAM, "policy": inside}
    assert key(SMALL) not in ask(facts, "alice").chat_rooms
    assert key(SMALL) in ask(facts, "alice", SMALL).chat_rooms
    # The automatic room rule from the room facts while the hold is on. Own-DM reach lifts
    # it for a job and a person's chat alike; a limit set by hand only for the person's chat.
    held = world(PEOPLE, ROOMS, TEAM_POLICY, hold="on", room_facts={GENERAL: False, SMALL: True})
    assert key(SMALL) not in ask(held, "alice").chat_rooms
    assert key(SMALL) in ask(held, "alice", reach=True).chat_rooms
    by_hand = {**held, "policy": inside}
    assert key(SMALL) not in ask(by_hand, "alice", reach=True).chat_rooms, "a job"
    assert key(SMALL) in ask(by_hand, "alice", reach=True, attended=True).chat_rooms
    # A room kept to its own agents reads only its own chat and opens no Space.
    own = {
        **TEAM,
        "policy": {**TEAM_POLICY, "channel_rules": {SMALL: {"readers": "own", "writers": "own"}}},
    }
    kept = ask(own, "alice", SMALL)
    assert (kept.spaces, kept.reason, kept.chat_rooms) == ((), spaces.KEPT_APART, (key(SMALL),))
    # The entry point's own read context is asked too.
    refused = ask(TEAM, "alice", SMALL, reads=lambda c, p, **_: c != GENERAL)
    assert key(GENERAL) not in refused.chat_rooms


def test_a_persons_own_chat_reads_pinned_and_hand_limited_rooms_it_can_open_and_no_other() -> None:
    inside = {**TEAM_POLICY, "channel_rules": {SMALL: {"readers": "inside"}}}
    facts = {**TEAM, "policy": inside}
    chat = ask(facts, "dual", reach=True, attended=True).chat_rooms
    assert {key(ACME_ROOM), key(GLOBEX_ROOM)} <= set(chat), "pinned, and the person can open both"
    assert key(SMALL) not in ask(facts, "ben", reach=True, attended=True).chat_rooms, "cannot open"
    assert key(SMALL) in ask(facts, "alice", reach=True, attended=True).chat_rooms
    # Alice is a guest of both pinned Spaces, not a member: she can open the rooms, so she
    # reads them, and the Space her chat gets is still the team's.
    guest_of_pinned = ask(facts, "alice", reach=True, attended=True)
    assert {key(ACME_ROOM), key(GLOBEX_ROOM)} <= set(guest_of_pinned.chat_rooms)
    assert guest_of_pinned.spaces == ("team",)
    # Nothing new: a job, a call without reach, the comparison a room makes, an excluded room.
    for call in (
        Call(DM, "dual", reach=True),
        Call(DM, "dual", attended=True),
        Call(("routine", "discord", "dm"), "dual", reach=True),
    ):
        assert not {key(ACME_ROOM), key(GLOBEX_ROOM)} & set(decide(facts, call).chat_rooms), call
    assert key(EXCLUDED) not in chat
    # A room kept to its own agents stays shut; the rest of the private chat is unaffected.
    own = {
        **facts,
        "policy": {**TEAM_POLICY, "channel_rules": {SMALL: {"readers": "own", "writers": "own"}}},
    }
    kept = ask(own, "alice", reach=True, attended=True)
    assert kept.place == "private" and key(GENERAL) in kept.chat_rooms
    assert key(SMALL) not in kept.chat_rooms


def test_a_persons_own_chat_reads_the_public_threads_of_a_limited_room_and_never_a_private_one() -> (
    None
):
    inside = {**TEAM_POLICY, "channel_rules": {SMALL: {"readers": "inside"}}}
    facts = world(PEOPLE, ROOMS, inside, threads=THREADS)
    got = ask(facts, "alice", reach=True, attended=True)
    assert key(SMALL) in got.chat_rooms
    assert _threads_read(got) == {PUB, ANNOUNCED, PUB_ACME}, "PRIV, in the same room, stays shut"
    assert key(PRIV) in got.closed_threads
    job = ask(facts, "alice", reach=True)
    assert key(SMALL) not in job.chat_rooms and PUB not in _threads_read(job)


def test_the_room_fact_rule_reads_narrow_rooms_inside_and_unusable_facts_know_none() -> None:
    rules, unknown_narrow, missing, public = room_fact_rules(
        {"1": True, "2": False, "3": True}, usable=True, public_threads={"3": "1"}
    )
    assert rules == {"1": ChannelRule(readers="inside"), "2": ChannelRule()}
    assert (unknown_narrow, missing, public) == (True, False, {"3": "1"})
    assert room_fact_rules({"1": True}, usable=False) == ({}, True, True, {})


def test_signed_room_claims() -> None:
    def claim(who: str | None, room: str | None, facts: Mapping[str, Any] = TEAM) -> str:
        return signed_room_of(decide(facts, Call(ROOM if room else DM, who, room)))

    assert claim("alice", None) == "dm"
    assert claim("alice", GENERAL) == "team"
    assert claim("alice", WITH_GUESTS) == "team"  # guests present
    assert claim("alice", SMALL) == "narrow"  # some members cannot view it
    assert claim("guest", WITH_GUESTS) == "contained"
    assert claim("alice", ACME_ROOM) == "team"
    assert claim("alice", ALUMNI) == "contained"
    assert claim("alice", GENERAL, world(PEOPLE, ROOMS, TEAM_POLICY, fresh=False)) == "contained"
    assert claim("alumnus", None) == "contained"  # a private place with no Space


def test_a_held_call_claims_the_room_it_is_held_to_or_nothing() -> None:
    # Held and allowed: the held room's claim, never the private place's.
    assert signed_room_of(decide(TEAM, Call(DM, "bob", None, held=SMALL))) == "narrow"
    assert signed_room_of(decide(TEAM, Call(DM, "bob", None, held=GENERAL))) == "team"
    assert signed_room_of(decide(TEAM, Call(WEB, "alice", None, held=ACME_ROOM))) == "team"
    # Held and refused, from a DM by someone who cannot view the room, or from another room.
    assert signed_room_of(decide(TEAM, Call(DM, "ben", None, held=SMALL))) == "contained"
    assert signed_room_of(decide(TEAM, Call(ROOM, "bob", GENERAL, held=SMALL))) == "contained"
    assert signed_room_of(decide(TEAM, Call(DM, "alice", None, held=ALUMNI))) == "contained"


# ---- The policy file ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("yaml_spaces", "kw", "message"),
    [
        (
            {
                "a": {"rooms": [ACME_ROOM], "member_roles": [ACME]},
                "b": {"rooms": [ACME_ROOM], "member_roles": [ACME]},
            },
            {},
            "pinned in both",
        ),
        ({"a": {"member_roles": [ACME], "bogus": []}}, {}, "unknown keys"),
        ({"a": {"member_roles": ["ROLE_PLACEHOLDER"]}}, {}, "not a numeric id"),
        ({"a": {"member_roles": [ACME], "rooms": ["general"]}}, {}, "not a numeric id"),
        (
            {"a": {"member_roles": [ACME], "repos_read": ["example-org/missing"]}},
            {},
            "no numeric GitHub",
        ),
        (
            {"a": {"member_roles": [ACME], "repos_read": ["example-org/x"]}},
            {"repo_ids": {"example-org/x": "abc"}},
            "not a repository id",
        ),
        ({"a": {"member_roles": ACME}}, {}, "must be a list"),
        ({"a": {"agent": "x"}}, {}, "names no member_roles"),
        ({"*": {"member_roles": [ACME]}}, {}, "not a usable Space name"),
        (
            {"a": {"rooms": [EXCLUDED], "member_roles": [ACME]}},
            {"excluded_rooms": [EXCLUDED]},
            "also excluded",
        ),
        ({"a": {"member_roles": [True]}}, {}, "not an id or a name"),
    ],
)
def test_the_policy_file_refuses_what_it_cannot_check(
    yaml_spaces: dict[str, Any], kw: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        spaces.from_yaml_spaces(yaml_spaces, **kw)


def test_the_policy_file_refuses_unknown_top_level_keys_and_old_names() -> None:
    with pytest.raises(ValueError, match="unknown top-level keys"):
        spaces.load_yaml_spaces_doc({"spaces": {}, "never_copied_rooms": []})
    for old in ("ask_roles", "reader_roles", "tools", "tools_mcp", "repos"):
        with pytest.raises(ValueError, match="unknown keys"):
            spaces.from_yaml_spaces({"a": {"member_roles": [ACME], old: []}})


_STORED_SERVER_SETTINGS = {
    "records": {
        "v": [
            None,
            False,
            True,
            0,
            -1,
            100000000000000000000,
            "1e20",
            "é",
            "😀",
            "\u0001",
            "\\u0000",
            {},
            [],
        ]
    }
}
_INTEGER_DIGITS = min(sys.get_int_max_str_digits() or 131072, 131072)


@pytest.mark.parametrize(
    ("attachments", "message"),
    [
        ({"records": None}, "['records'] must be a JSON object of finite values"),
        ({"records": []}, "['records'] must be a JSON object of finite values"),
        ({"records": {"v": float("nan")}}, "['records'] must be a JSON object of finite values"),
        (
            {"archive": {"v": float("inf")}, "records": {}},
            "['archive'] must be a JSON object of finite values",
        ),
        (
            {"records": {"v": date(2026, 12, 19)}},
            "['records'] must be a JSON object of finite values",
        ),
        ({"records": {"v": {1: "bad"}}}, "['records'] must be a JSON object of finite values"),
        ({1: {}}, " must use text server names"),
        ({" records ": {}, "records": {}}, " names 'records' twice"),
        ({" ": {}}, " holds an empty entry"),
        ("records", " must be a list or a mapping"),
        pytest.param(
            {"records": {"v": [1.0]}}, "['records'] must use integers for numbers", id="one-float"
        ),
        pytest.param(
            {"records": {"v": [0.25]}}, "['records'] must use integers for numbers", id="fraction"
        ),
        pytest.param(
            {"records": {"v": [0.0]}}, "['records'] must use integers for numbers", id="zero-float"
        ),
        pytest.param(
            {"records": {"v": [-0.0]}},
            "['records'] must use integers for numbers",
            id="negative-zero",
        ),
        pytest.param(
            {"records": {}, "archive": {"v": [1e20]}},
            "['archive'] must use integers for numbers",
            id="unrelated-exponent",
        ),
        pytest.param(
            {"records": {"v": [1e-20]}},
            "['records'] must use integers for numbers",
            id="small-exponent",
        ),
        pytest.param(
            {"records": {"v": ["a\u0000b"]}}, "['records'] must not contain U+0000", id="nul-value"
        ),
        pytest.param(
            {"records": {"v": [{"a\u0000b": "value"}]}},
            "['records'] must not contain U+0000",
            id="nul-key",
        ),
        pytest.param(
            {"records": {"v": ["\ud800"]}},
            "['records'] must be a JSON object of finite values",
            id="unpaired-surrogate",
        ),
        pytest.param(
            {"records": {"v": [10**_INTEGER_DIGITS]}},
            "['records'] contains an integer too large to store",
            id="over-integer-limit",
        ),
    ],
)
def test_invalid_server_attachments_name_the_space_and_problem(
    attachments: object, message: str
) -> None:
    with pytest.raises(ValueError) as err:
        spaces.from_yaml_spaces({"north": {"member_roles": [ACME], "mcp_servers": attachments}})
    assert str(err.value) == "space 'north' mcp_servers" + message


@pytest.mark.parametrize(
    ("attachment_field", "names", "written"),
    [
        ({}, (), []),
        ({"mcp_servers": None}, (), []),
        ({"mcp_servers": []}, (), []),
        ({"mcp_servers": {}}, (), []),
        ({"mcp_servers": ["b", "a", " b "]}, ("b", "a"), ["b", "a"]),
        ({"mcp_servers": (7, " 7 ", "a")}, ("7", "a"), ["7", "a"]),
        ({"mcp_servers": {"b": {}, "a": {}}}, ("b", "a"), ["b", "a"]),
        (
            {"mcp_servers": {" b ": {}, "a": {"enabled": False}}},
            ("b", "a"),
            {"b": {}, "a": {"enabled": False}},
        ),
        ({"mcp_servers": {"a": {"x": None}}}, ("a",), {"a": {"x": None}}),
        pytest.param(
            {"mcp_servers": _STORED_SERVER_SETTINGS},
            ("records",),
            _STORED_SERVER_SETTINGS,
            id="stored-json-types",
        ),
        pytest.param(
            {"mcp_servers": {"records": {"": 10 ** (_INTEGER_DIGITS - 1)}}},
            ("records",),
            {"records": {"": 10 ** (_INTEGER_DIGITS - 1)}},
            id="integer-limit",
        ),
    ],
)
def test_server_attachments_round_trip(
    attachment_field: dict[str, object],
    names: tuple[str, ...],
    written: list[str] | dict[str, Any],
) -> None:
    compiled = spaces.load_yaml_spaces_doc(
        {"spaces": {"north": {"member_roles": [ACME], **attachment_field}}}
    ).policy
    spec = spaces.spaces_of(compiled)["north"]
    assert tuple(spec.server_settings) == spec.mcp_servers == names
    for form in (compiled["spaces"]["north"], spec.to_json()):
        assert json.dumps(form["mcp_servers"]) == json.dumps(written)
        assert "server_settings" not in form


def test_server_blocks_are_independent_of_input_and_serialized_copies() -> None:
    settings = {"records": {"nested": [{"enabled": False, "limit": 0, "folders": [], "tags": {}}]}}
    spec = spaces.spaces_of(
        {"spaces": {"north": {"member_roles": [ACME], "mcp_servers": settings}}}
    )["north"]
    first = spec.to_json()["mcp_servers"]
    settings["records"]["nested"][0]["enabled"] = True
    assert first["records"]["nested"][0]["enabled"] is False
    first["records"]["nested"][0]["limit"] = 9
    assert spec.to_json()["mcp_servers"] == {
        "records": {"nested": [{"enabled": False, "limit": 0, "folders": [], "tags": {}}]}
    }
    invalid = replace(spec, server_settings={"records": {"nested": [1.0]}})
    with pytest.raises(ValueError) as err:
        invalid.to_json()
    assert str(err.value) == "space 'north' mcp_servers['records'] must use integers for numbers"


def test_compiling_resolves_names_and_reading_the_stored_form_back_changes_nothing() -> None:
    policy = spaces.from_yaml_spaces(
        {
            "a": {
                "member_roles": [ACME, ACME],
                "guest_roles": [ACME, TEAM_A],
                "repos_write": ["Example-Org/Demo", 7],
            }
        },
        repo_ids={"example-org/demo": 424242},
    )
    a = policy["spaces"]["a"]
    assert (a["member_roles"], a["guest_roles"], a["repos_write"]) == (
        [ACME],
        [TEAM_A],
        ["424242", "7"],
    )
    again = spaces.from_yaml_spaces(policy["spaces"], excluded_rooms=policy["excluded_room_ids"])
    assert again == policy
    assert spaces.spaces_of(policy)["a"].repos_write == ("424242", "7")
    loose = spaces.from_yaml_spaces(
        {"a": {"member_roles": [ACME], "repos_read": ["example-org/later"]}}, strict_repo_ids=False
    )
    assert loose["spaces"]["a"]["repos_read"] == ["example-org/later"]
    shuffled = dict(reversed(list(policy.items())))
    assert spaces.canonical_policy_sha256(shuffled) == spaces.canonical_policy_sha256(policy)
    assert len(spaces.canonical_policy_sha256(policy)) == 64


def test_a_policy_file_of_the_production_shape_decides_every_kind_of_place() -> None:
    """A synthetic file shaped like a real one: a team Space without rooms holding every
    repository and old settings, and two pinned Spaces whose guests are the team's members."""
    doc = spaces.load_yaml_spaces_doc(yaml.safe_load(FIXTURE.read_text()))
    assert (doc.why, doc.approved_by) == ("Move the workspace onto Spaces", "an-admin")
    found = spaces.spaces_of(doc.policy)
    assert list(found) == ["team", "acme", "globex"]
    team, acme, globex = found["team"], found["acme"], found["globex"]
    assert team.pinned is False
    assert team.carried_settings == {
        "meetings": ["5f0000000000000000000001", "5f0000000000000000000002"],
        "drive": {"personal_access": True},
        "integrations": ["site_stats", "spend"],
    }, "kept as the file holds them, opening nothing (`run` below)"
    assert team.repos_write == (
        "900000001",
        "900000002",
        "900000003",
        "900000004",
        "900000005",
        "900000006",
    )
    assert (acme.rooms, acme.repos_read, acme.repos_write, acme.agent) == (
        (ACME_ROOM,),
        ("900000007",),
        ("900000005",),
        "acme-agent",
    )
    assert globex.mcp_servers == ("globex-hub",)
    assert globex.server_settings == {"globex-hub": {}}
    assert doc.policy["excluded_room_ids"] == [EXCLUDED]

    people = {
        "alice": [TEAM_A],
        "bob": [TEAM_B],
        "ben": [TEAM_C],
        "contractor": [GUEST_A],
        "acme_u": [ACME],
        "dual": [ACME, GLOBEX],
        "alumnus": [],
    }
    rooms = {
        GENERAL: ("alice", "bob", "ben"),
        SMALL: ("alice", "bob"),
        WITH_GUESTS: ("alice", "bob", "ben", "contractor"),
        ACME_ROOM: ("alice", "acme_u"),
        GLOBEX_ROOM: ("alice", "dual"),
        ALUMNI: ("alice", "alumnus"),
    }
    facts = world(people, rooms, doc.policy)

    def run(who: str, room: str | None) -> tuple[tuple[str, ...], frozenset[str], str]:
        call = Call(ROOM if room else DM, who, room)
        got = decide(facts, call)
        return got.spaces, frozenset(s.id for s in got.shares), signed_room_of(got)

    team_repos = frozenset(team.repos_write)
    assert run("alice", None) == (("team",), frozenset(), "dm")
    for room in (GENERAL, WITH_GUESTS):
        assert run("ben", room) == (("team",), team_repos, "team")
    assert run("alice", SMALL)[2] == "narrow"
    assert run("contractor", WITH_GUESTS) == ((), frozenset(), "contained")
    assert run("contractor", None)[0] == ()
    assert run("alice", ACME_ROOM) == (("acme",), frozenset({"900000007", "900000005"}), "team")
    assert run("acme_u", None) == (("acme",), frozenset(), "dm")
    assert run("dual", None)[0] == ("acme", "globex")
    assert run("alice", ALUMNI) == ((), frozenset(), "contained")
    stale = world(people, rooms, doc.policy, fresh=False)
    for room in (GENERAL, ACME_ROOM, None):
        assert matched_spaces(stale, Call(ROOM if room else DM, "alice", room)) == ()


def test_the_resolver_names_no_built_in_audience() -> None:
    """No role, tier or room word is built in: every audience comes from the policy file."""
    tree = ast.parse(Path(spaces.__file__).read_text())
    words: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            words.append(node.id)
        elif isinstance(node, ast.Attribute):
            words.append(node.attr)
        elif isinstance(node, ast.FunctionDef | ast.ClassDef):
            words.append(node.name)
        elif isinstance(node, ast.arg):
            words.append(node.arg)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            words.append(node.value)
    assert not [w for w in words if re.search(r"staff|client", w, re.IGNORECASE)]


# ---- Property: decide against an independent oracle -------------------------------------------

EXAMPLES = int(os.environ.get("SPACES_PROPERTY_EXAMPLES", "25"))
P_TEAM, P_GUEST, P_PROJ, P_LAB = TEAM_A, GUEST_A, ACME, ENG
ROLES_OF = {
    "member": (P_TEAM,),
    "guest": (P_GUEST,),
    "proj": (P_PROJ,),
    "lab": (P_LAB,),
    "both": (P_TEAM, P_LAB),
    "outsider": (),
}
ROOM_IDS = [f"74000000000000000{i}" for i in range(5)]
SLACK_ROOM = ("turn", "slack", "channel")
NO_DESTINATION = ("routine", "discord", None)


@dataclass(frozen=True)
class Gen:
    people: dict[str, str]
    readers: dict[str, tuple[str, ...]]
    configured: bool
    lab: bool
    proj_rooms: tuple[str, ...]
    proj_guests: tuple[str, ...]
    fresh: bool
    call: Call

    @property
    def facts(self) -> dict[str, Any]:
        yaml_spaces: dict[str, Any] = {}
        if self.configured:
            yaml_spaces["core"] = {
                "member_roles": [P_TEAM],
                "guest_roles": [P_GUEST],
                "meetings": ["m-core"],
                "integrations": ["site_stats"],
                "repos_write": ["11"],
            }
            if self.lab:
                yaml_spaces["lab"] = {"member_roles": [P_LAB]}
            if self.proj_rooms:
                yaml_spaces["proj"] = {
                    "rooms": list(self.proj_rooms),
                    "member_roles": [P_PROJ],
                    "guest_roles": list(self.proj_guests),
                    "drive": {"folders": ["f-proj"], "personal_access": True},
                    "repos_read": ["21"],
                }
        people = {u: ROLES_OF[k] for u, k in self.people.items()}
        return world(people, self.readers, compiled(yaml_spaces), fresh=self.fresh)


@st.composite
def generated(draw: st.DrawFn) -> Gen:
    n = draw(st.integers(1, 6))
    people = {f"u{i}": draw(st.sampled_from(sorted(ROLES_OF))) for i in range(n)}
    ids = sorted(people)
    rooms = ROOM_IDS[: draw(st.integers(1, len(ROOM_IDS)))]
    readers = {
        r: tuple(sorted(set(draw(st.lists(st.sampled_from(ids), min_size=1))))) for r in rooms
    }
    path = draw(st.sampled_from([DM, WEB, MCP, ROOM, ROOM, ROOM, SLACK_ROOM, NO_DESTINATION]))
    return Gen(
        people=people,
        readers=readers,
        configured=draw(st.integers(0, 5)) > 0,
        lab=draw(st.booleans()),
        proj_rooms=tuple(draw(st.lists(st.sampled_from(rooms), max_size=2, unique=True))),
        proj_guests=tuple(draw(st.lists(st.sampled_from([P_TEAM, P_GUEST]), unique=True))),
        fresh=draw(st.integers(0, 7)) > 0,
        call=Call(
            path, draw(st.sampled_from(ids)), draw(st.sampled_from(rooms)) if path == ROOM else None
        ),
    )


Expected = tuple[str, tuple[str, ...], tuple[str, ...], tuple[str, ...], tuple[Share, ...]]


def oracle(g: Gen) -> Expected:
    """What `decide` must answer, from the generated world alone."""
    open_all = (WORKSPACE,) if not g.configured else ()

    def roles(u: str | None) -> set[str]:
        return set(ROLES_OF[g.people[u]]) if u in g.people else set()

    specs: list[
        tuple[str, set[str], set[str], tuple[str, ...], tuple[Share, ...], tuple[Share, ...]]
    ] = []
    if g.configured:
        specs.append(
            (
                "core",
                {P_TEAM},
                {P_TEAM, P_GUEST},
                (),
                (),
                (Share("repository:write", "11", "core"),),
            )
        )
        if g.lab:
            specs.append(("lab", {P_LAB}, {P_LAB}, (), (), ()))
        if g.proj_rooms:
            specs.append(
                (
                    "proj",
                    {P_PROJ},
                    {P_PROJ, *g.proj_guests},
                    g.proj_rooms,
                    (),
                    (Share("repository", "21", "proj"),),
                )
            )
    pinned = {r for s in specs for r in s[3]}
    member_roles = {r for s in specs for r in s[1]}
    asker = g.call.asker_discord
    path = g.call.path
    if path in PRIVATE_PATHS:
        if not g.fresh:
            return ("private", open_all, (), (), ())
        chat = tuple(key(r) for r, rd in g.readers.items() if asker in rd and r not in pinned)
        mine = [s for s in specs if roles(asker) & s[1]]
        return (
            "private",
            open_all or tuple(s[0] for s in mine),
            chat,
            (),
            tuple(x for s in mine for x in s[4]),
        )
    if path == SLACK_ROOM:
        return ("outside", open_all, (), (), ())
    if path == NO_DESTINATION or not g.fresh:
        return ("unknown", open_all, (), (), ())
    here = g.call.channel
    assert here is not None
    viewers = set(g.readers[here])
    readers = tuple(sorted(viewers))
    everyone_reads = [r for r, rd in g.readers.items() if asker in rd and viewers <= set(rd)]
    no_space = (
        "outside",
        open_all,
        tuple(key(r) for r in everyone_reads if r == here),
        readers,
        (),
    )

    def all_hold(allowed: set[str]) -> bool:
        return all(roles(u) & allowed for u in viewers)

    proj = next((s for s in specs if here in s[3]), None)
    if proj is not None:
        name, members, allowed, rooms, private_shares, repo_shares = proj
        if not all_hold(allowed) or not roles(asker) & (members | (allowed & member_roles)):
            return no_space
        chat = tuple(key(r) for r in everyone_reads if r in rooms)
        return ("space", (name,), chat, readers, private_shares + repo_shares)
    chat = tuple(key(r) for r in everyone_reads if r not in pinned)
    if not g.configured:
        return ("space", open_all, chat, readers, ())
    matched = [s for s in specs if not s[3] and all_hold(s[2])]
    if len(matched) != 1 or not roles(asker) & matched[0][1]:
        return no_space
    name, _, _, _, private_shares, repo_shares = matched[0]
    return ("space", (name,), chat, readers, private_shares + repo_shares)


def check(decide_fn: Callable[[Mapping[str, Any], Call], Audience], g: Gen) -> None:
    got = decide_fn(g.facts, g.call)
    assert (got.place, got.spaces, got.chat_rooms, got.readers, got.shares) == oracle(g)
    assert matched_spaces(g.facts, g.call) == got.spaces


@settings(max_examples=EXAMPLES, deadline=None, database=None)
@given(g=generated())
def test_decide_matches_the_oracle(g: Gen) -> None:
    check(decide, g)


def _mutants() -> dict[str, Callable[[pytest.MonkeyPatch], None]]:
    def guest_may_use(m: pytest.MonkeyPatch) -> None:
        m.setattr(spaces, "_may_use", lambda pol, f, asker, sp: spaces._holds(f, asker, sp.viewers))

    def no_viewer_check(m: pytest.MonkeyPatch) -> None:
        m.setattr(spaces, "_all_viewers_in", lambda viewers, roles: True)

    def repos_in_private(m: pytest.MonkeyPatch) -> None:
        real = spaces._private

        def opens_repos(facts: spaces.SpacesSnapshot, pol: Any, call: Call) -> Audience:
            got = real(facts, pol, call)
            mine = (s for name in got.spaces for s in spaces._shares(pol.spaces[name]))
            return replace(got, shares=tuple(dict.fromkeys(mine)))

        m.setattr(spaces, "_private", opens_repos)

    def first_of_many(m: pytest.MonkeyPatch) -> None:
        real = spaces._matched_unpinned
        m.setattr(spaces, "_matched_unpinned", lambda pol, viewers: real(pol, viewers)[:1])

    def pinned_rooms_in_chat(m: pytest.MonkeyPatch) -> None:
        m.setattr(spaces._Policy, "pinned_rooms", property(lambda self: frozenset()))

    def stale_counts(m: pytest.MonkeyPatch) -> None:
        m.setattr(spaces, "_usable", lambda facts: True)

    return {
        f.__name__: f
        for f in (
            guest_may_use,
            no_viewer_check,
            repos_in_private,
            first_of_many,
            pinned_rooms_in_chat,
            stale_counts,
        )
    }


@pytest.mark.parametrize("mutant", sorted(_mutants()))
def test_the_oracle_catches_each_broken_rule(mutant: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _mutants()[mutant](monkeypatch)

    @settings(max_examples=300, deadline=None, database=None, derandomize=True)
    @given(g=generated())
    def probe(g: Gen) -> None:
        check(decide, g)

    with pytest.raises(AssertionError):
        probe()


def test_room_answer_builds_limited_rooms_once(monkeypatch: pytest.MonkeyPatch) -> None:
    rooms = {str(1000 + i): ("member",) for i in range(200)}
    facts = world(
        {"member": [TEAM_A]}, rooms, {}, hold="on", room_facts=dict.fromkeys(rooms, False)
    )
    init = LimitedRooms.__init__
    builds = 0

    def counted(self: LimitedRooms, *args: Any, **kwargs: Any) -> None:
        nonlocal builds
        builds += 1
        init(self, *args, **kwargs)

    monkeypatch.setattr(LimitedRooms, "__init__", counted)
    assert len(decide(facts, Call(ROOM, "member", "1000")).chat_rooms) == 200
    assert builds == 1


def _uncached_bits(f: spaces._Facts, person: spaces.DiscordMember, room: str) -> int:
    base = spaces.discord_base_permissions(person, guild_id=f.guild_id, role_permissions=f.roles)
    held = spaces.discord_channel_permissions(
        person, guild_id=f.guild_id, base_permissions=base, overwrites=f.rooms[room]
    )
    return VR if held & spaces.DISCORD_ADMINISTRATOR else held & VR


def _uncached_audience(f: spaces._Facts, room: str) -> spaces._RoomReaders:
    rights = {u: _uncached_bits(f, p, room) for u, p in f.people.items()}
    viewers = frozenset(u for u, bits in rights.items() if bits & spaces._VIEW)
    return spaces._RoomReaders(
        tuple(sorted(viewers)),
        viewers,
        frozenset(f.people[u].role_ids for u in viewers),
        frozenset(u for u, bits in rights.items() if bits == VR),
    )


def _uncached_chat(f: spaces._Facts, asker: str | None, room: str | None) -> tuple[str, ...]:
    person = f.people.get(asker or "")
    if person is None:
        return ()
    viewers = _uncached_audience(f, f.here(room)).viewers if room is not None else ()
    return tuple(
        key(c)
        for c in f.rooms
        if f.meta[c][0] not in spaces._THREADS
        and _uncached_bits(f, person, c) == VR
        and all(_uncached_bits(f, f.people[u], c) == VR for u in viewers)
    )


class _ReferenceLimits:
    """Hand-set readers win. Otherwise a public thread follows its parent, and a
    snowflake with no automatic fact is narrow when the hold says unknown is narrow."""

    def __init__(self, policy: TenantAccessPolicy) -> None:
        self.policy = policy
        hand = {c for c, rule in policy.channel_rules.items() if rule.readers != "any"}
        self.explicit = hand | {
            c for c, rule in policy.automatic_channel_rules.items() if rule.readers != "any"
        }
        self.parents = {c: p for c, p in policy.automatic_public_threads.items() if c not in hand}
        self.listed = self.explicit | {c for c, p in self.parents.items() if p in self.explicit}

    def room(self, channel: str) -> str:
        return self.parents.get(channel, channel)

    def __contains__(self, channel: str) -> bool:
        if channel in self.explicit:
            return True
        if channel in self.parents:
            return self.parents[channel] in self
        return (
            self.policy.automatic_unknown_narrow
            and channel not in self.policy.automatic_channel_rules
            and is_discord_snowflake(channel)
        )

    def __bool__(self) -> bool:
        return bool(self.listed) or self.policy.automatic_unknown_narrow


def _uncached_policy_read(
    policy: TenantAccessPolicy,
    origin: Collection[str],
    channel: str,
    parent: str | None = None,
) -> bool:
    limited = _ReferenceLimits(policy)
    room = limited.room(channel)
    if room == channel and channel in limited:
        return channel in origin
    required = {p for p in (room, parent) if p is not None and p != channel and p in limited}
    return required.issubset(origin)


def _uncached_thread_rule(
    policy: spaces._Policy, channel: str, parent: str | None
) -> TenantAccessPolicy:
    if parent is None:
        return policy.rules
    return with_public_thread_room(policy.rules, channel_id=parent, thread_id=channel)


def _audience_fields(answer: Audience) -> tuple[object, ...]:
    return tuple(getattr(answer, f.name) for f in fields(Audience))


def _draw_room_policy(
    rng: random.Random, public: str, archived: str, *, exclude_general: bool
) -> dict[str, Any]:
    named: dict[str, Any] = {}
    if rng.choice((True, False)):
        named["team"] = {"member_roles": [TEAM_A]}
    if rng.choice((True, False)):
        named["project"] = {
            "rooms": [ACME_ROOM],
            "member_roles": [ACME],
            "guest_roles": rng.choice(([TEAM_A], [])),
        }
    rules = {
        channel: rule
        for channel in (GENERAL, SMALL, ACME_ROOM, public, archived)
        if (
            rule := rng.choice(
                (
                    {},
                    {"readers": "inside"},
                    {"readers": "own", "writers": "own"},
                    {"writers": "none"},
                )
            )
        )
    }
    excluded = [GENERAL] if exclude_general else []
    if rng.choice((True, False)):
        excluded.append(EXCLUDED)
    return {
        **compiled(named, excluded_rooms=excluded),
        "internal_role_ids": rng.choice(([TEAM_A], [TEAM_A, ACME])),
        "channel_rules": rules,
    }


def _fresh_answers(
    facts: Mapping[str, Any], policies: Iterable[Mapping[str, Any]], calls: Iterable[Call]
) -> list[list[tuple[object, ...]]]:
    return [
        [_audience_fields(decide({**facts, "policy": policy}, call)) for call in calls]
        for policy in policies
    ]


def test_room_answers_match_per_person_permission_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    rng = random.Random(971)
    public, private, missing_room, orphan, archived = (
        "730000000000000031",
        "730000000000000032",
        "720000000000000033",
        "730000000000000034",
        "730000000000000035",
    )
    rooms = (GENERAL, SMALL, ACME_ROOM, EXCLUDED)
    for i in range(240):
        people = {
            "a": [TEAM_A],
            "b": [TEAM_A],
            "c": [ACME],
            "d": rng.choice([[], [TEAM_A], [ACME], [TEAM_A, ACME]]),
            "bot": [TEAM_A, ACME],
        }
        threads = {public: (GENERAL, 11), private: (GENERAL, 12), orphan: (missing_room, 11)}
        policies = (
            _draw_room_policy(rng, public, archived, exclude_general=False),
            _draw_room_policy(rng, public, archived, exclude_general=True),
        )
        facts = world(
            people,
            dict.fromkeys(rooms, ()),
            policies[0],
            fresh=i % 13 != 0,
            threads=threads,
            hold=("on", "off", "shadow")[i % 3],
            room_facts={r: rng.choice((True, False)) for r in rooms if i % 7 or r != SMALL},
        )
        del facts["asker"]
        if i % 2:
            facts["public_threads"] = {public: GENERAL}
        facts["guild"]["owner"] = rng.choice(("a", "nobody"))
        facts["members"][-1]["bot"] = True
        if i % 5 == 0:
            facts["members"][1]["timed_out_until"] = facts["state"]["fresh_until"]
        if i % 11 == 0:
            facts["roles"][ACME] = spaces.DISCORD_ADMINISTRATOR
        masks = ((0, 0), (0, VR), (VR, 0), (0, DISCORD_READ_HISTORY))
        for room in facts["rooms"][: len(rooms)]:
            room["overwrites"] = [
                [kind, target, allow, deny]
                for kind, targets in ((0, (GUILD, TEAM_A, ACME)), (1, tuple(people)))
                for target in targets
                for allow, deny in [rng.choice(masks)]
                if allow or deny
            ]
        who = rng.choice(("a", "b", "c", "d"))
        calls = (
            Call(ROOM, who, channel=rng.choice(rooms)),
            Call(ROOM, who, channel=public, parent=GENERAL, public_thread=True),
            Call(ROOM, who, channel=archived, parent=SMALL, public_thread=True),
            Call(ROOM, who, channel=rng.choice((private, missing_room, orphan))),
            Call(ROOM, None, channel=GENERAL),
            Call(DM, who, reach=True),
            Call(DM, None),
        )
        snapshot = spaces.SpacesSnapshot(facts)
        answers = [snapshot.with_policy(policy) for policy in policies]
        actual = [[_audience_fields(answer(call)) for call in calls] for answer in answers]

        assert actual == _fresh_answers(facts, policies, calls), (i, who)
        with monkeypatch.context() as slow:
            slow.setattr(spaces._Facts, "bits", _uncached_bits)
            slow.setattr(spaces._Facts, "audience", _uncached_audience)
            slow.setattr(spaces, "_chat_rooms", _uncached_chat)
            slow.setattr(spaces._Policy, "rules_at", _uncached_thread_rule)
            slow.setattr(TenantAccessPolicy, "limited_rooms", property(_ReferenceLimits))
            slow.setattr(spaces, "readable_from", _uncached_policy_read)
            slow.setattr(authz, "readable_from", _uncached_policy_read)
            assert actual == _fresh_answers(facts, policies, calls), (i, who)


def test_every_place_kind_is_one_the_decision_knows() -> None:
    assert {row.kind for row in PATHS.values()} == {"private", "facts", "outside", "unknown"}


# ---- Old settings: carried, written back, opening nothing -------------------------------------
# What a Spaces file may do with them, through `daimon spaces export-yaml | check | apply`, and
# that the earlier release reads what is stored after each, is in the command line's tests.

#: Old settings as the earlier release stored them, with integrations its own table named.
OLD = {
    "meetings": ["m-sales"],
    "drive": {"folders": ["f-1"], "personal_access": True},
    "integrations": ["site_stats"],
}
#: The same three keys, empty, as the earlier release stored them for a Space without them.
EMPTY_OLD = {"meetings": [], "drive": {"folders": [], "personal_access": False}, "integrations": []}
SAVED_OLD_ROW = {
    "spaces": {
        "alpha": {
            "rooms": [ACME_ROOM],
            "member_roles": [ACME],
            "guest_roles": [TEAM_A],
            **OLD,
            "mcp_servers": ["notes"],
            "repos_read": ["201"],
            "repos_write": [],
            "agent": "scribe",
        },
        "beta": {
            "rooms": [],
            "member_roles": [TEAM_A],
            "guest_roles": [],
            **EMPTY_OLD,
            "mcp_servers": ["notes", "tickets"],
            "repos_read": [],
            "repos_write": ["101"],
            "agent": None,
        },
    },
    "excluded_room_ids": [EXCLUDED],
}


def test_a_saved_row_with_old_settings_reads_and_keeps_each_as_stored_empty_or_not() -> None:
    found = spaces.spaces_of(SAVED_OLD_ROW)
    assert found["alpha"].carried_settings == OLD
    assert found["beta"].carried_settings == EMPTY_OLD, "an empty one is kept: it is there"
    for name, sp in found.items():
        assert sp.to_json() == SAVED_OLD_ROW["spaces"][name], "written back as read"


def _general_only(policy: Mapping[str, Any]) -> dict[str, Any]:
    plain = {
        name: {k: v for k, v in space.items() if k not in spaces.CARRIED_KEYS}
        for name, space in policy["spaces"].items()
    }
    return {**policy, "spaces": plain}


def test_a_saved_row_with_old_settings_opens_exactly_what_its_general_settings_open() -> None:
    """On every path, DMs and routines included, for every person and room: the same
    decision as the same Spaces without their old settings."""
    with_old = world(PEOPLE, ROOMS, SAVED_OLD_ROW)
    without = world(PEOPLE, ROOMS, _general_only(SAVED_OLD_ROW))
    places = [None, *ROOMS]
    for path, who, room in ((p, w, r) for p in PATHS for w in (*PEOPLE, None) for r in places):
        call = Call(path, who, room if PATHS[path].kind != "private" else None)
        assert decide(with_old, call) == decide(without, call), (path, who, room)
    assert decide(with_old, Call(DM, "alice")).place == "private", "a DM is not refused"
    routine = ("routine", "discord", "channel")
    assert decide(with_old, Call(routine, "alice", GENERAL)).spaces == ("beta",)


_DRIVE = {"folders": ["f-1"], "personal_access": False}


@pytest.mark.parametrize(
    ("stored", "filed", "refused"),
    [
        (OLD, OLD, ()),
        (OLD, {"meetings": ["m-sales"]}, ()),
        (OLD, {}, ()),
        (EMPTY_OLD, EMPTY_OLD, ()),
        ({}, {"meetings": ["m-sales"]}, ("meetings",)),
        ({}, {"meetings": []}, ("meetings",)),
        (OLD, {**OLD, "integrations": ["site_stats", "spend"]}, ("integrations",)),
        (OLD, {**OLD, "meetings": ["m-sales", "m-sales"]}, ("meetings",)),
        (OLD, {**OLD, "integrations": []}, ("integrations",)),
        ({"drive": _DRIVE}, {"drive": {"personal_access": False, "folders": ["f-1"]}}, ()),
        ({"drive": EMPTY_OLD["drive"]}, {"drive": {}}, ()),
        ({"drive": {"folders": [], "personal_access": True}}, {"drive": {"personal_access": True}}, ()),
        ({"drive": _DRIVE}, {"drive": {"folders": ["f-1"]}}, ()),
        ({"drive": _DRIVE}, {"drive": {**_DRIVE, "personal_access": None}}, ("drive",)),
        ({"drive": _DRIVE}, {"drive": {**_DRIVE, "shared": []}}, ("drive",)),
        ({"drive": _DRIVE}, {"drive": {**_DRIVE, "bogus": False}}, ("drive",)),
        ({"drive": _DRIVE}, {"drive": {**_DRIVE, "folders": None}}, ("drive",)),
        ({"drive": _DRIVE}, {"drive": None}, ("drive",)),
        ({"drive": EMPTY_OLD["drive"]}, {"drive": None}, ("drive",)),
        (OLD, {"drive": {"folders": ["f-1"], "personal_access": 1}}, ("drive",)),
        ({"drive": _DRIVE}, {"drive": {**_DRIVE, "personal_access": 0}}, ("drive",)),
        ({"meetings": [1]}, {"meetings": ["1"]}, ("meetings",)),
        ({"meetings": ["1"]}, {"meetings": [1]}, ("meetings",)),
        (OLD, {"meetings": "m-sales"}, ("meetings",)),
        ({"integrations": ["a", "b"]}, {"integrations": ["b", "a"]}, ("integrations",)),
        ({"meetings": []}, {"meetings": None}, ("meetings",)),
    ],
    ids=[
        "kept",
        "some-removed",
        "all-removed",
        "empty-kept",
        "added",
        "empty-added",
        "changed",
        "repeated",
        "emptied",
        "key-order",
        "drive-unset-both-ways",
        "no-folders-written-or-not",
        "false-written-or-not",
        "null-for-false",
        "extra-empty-list",
        "extra-false",
        "null-folders",
        "null-drive",
        "null-for-unset-drive",
        "one-for-true",
        "zero-for-false",
        "text-for-number",
        "number-for-text",
        "text-for-list",
        "list-reordered",
        "null-for-empty",
    ],
)  # fmt: skip
def test_a_file_may_keep_or_remove_an_old_setting_never_add_or_change_one(
    stored: Mapping[str, object], filed: Mapping[str, object], refused: tuple[str, ...]
) -> None:
    """Kept means equal in type as well as value, all the way down (`1` is not `true`,
    though Python counts them equal), in any key order. The only other sameness is the one
    the earlier release read: a `drive` without `folders` holds none, and one without
    `personal_access` holds false. Nothing else is filled in or dropped."""
    assert spaces.carried_added_or_changed(stored, filed) == refused


def test_an_old_setting_a_file_keeps_is_written_as_stored() -> None:
    stored = spaces.spaces_of(SAVED_OLD_ROW)
    configured = spaces.spaces_of(
        {
            "spaces": {
                "alpha": {**stored["alpha"].to_json(), "mcp_servers": {"records": {"keep": False}}}
            }
        }
    )["alpha"]
    filed = {
        "alpha": replace(configured, carried_settings={"drive": {"personal_access": True, "folders": ["f-1"]}}),
        "beta": replace(stored["beta"], carried_settings={"drive": {}, "meetings": []}),
        "gamma": replace(stored["beta"], name="gamma", carried_settings={"meetings": ["m-new"]}),
    }  # fmt: skip
    kept = spaces.with_stored_carried(filed, stored)
    assert kept["alpha"].carried_settings == {"drive": OLD["drive"]}
    assert kept["alpha"].to_json()["mcp_servers"] == {"records": {"keep": False}}
    assert kept["beta"].carried_settings == {
        "drive": EMPTY_OLD["drive"],
        "meetings": [],
    }, "the stored spelling, whatever the file wrote"
    assert kept["gamma"] is filed["gamma"], "no stored Space: added, and refused elsewhere"
    assert list(kept) == list(filed)
