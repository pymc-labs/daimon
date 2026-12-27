"""The rule that lets a person's own private chat read a limited room they can open.

One table, decided through `authorize(READ_CHANNEL)` with real policies. Every row but the
first differs from the allowed base case by exactly one clause, so a clause dropped from
`authz.own_read` turns its row into an allow and fails here.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

import pytest
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy, attach_automatic_rules
from daimon.core.authz import Action, OwnDmRead, Place, Request, Subject, authorize, own_read
from daimon.core.turn_hold import TurnHold

ROOM, OTHER, THREAD = "1001", "1002", "1003"
PERSON = Subject(is_admin=False, platform_user_id="U_PERSON")

BY_HAND = TenantAccessPolicy(channel_rules={ROOM: ChannelRule(readers="inside")})
AUTOMATIC = attach_automatic_rules(
    TenantAccessPolicy(), {ROOM: ChannelRule(readers="inside")}, unknown_narrow=False
)
OWN = TenantAccessPolicy(channel_rules={ROOM: ChannelRule(readers="own", writers="own")})
EXCLUDED = TenantAccessPolicy(
    channel_rules={ROOM: ChannelRule(readers="inside")}, excluded_room_ids=(ROOM,)
)
EXCLUDED_PARENT = TenantAccessPolicy(
    channel_rules={OTHER: ChannelRule(readers="inside")}, excluded_room_ids=(OTHER,)
)
AUTOMATIC_EXCLUDED = attach_automatic_rules(
    TenantAccessPolicy(excluded_room_ids=(ROOM,)),
    {ROOM: ChannelRule(readers="inside")},
    unknown_narrow=False,
)
BY_HAND_AND_AUTOMATIC = attach_automatic_rules(
    BY_HAND, {ROOM: ChannelRule(readers="inside")}, unknown_narrow=False
)
OWN_ELSEWHERE = TenantAccessPolicy(
    channel_rules={
        THREAD: ChannelRule(readers="inside"),
        OTHER: ChannelRule(readers="own", writers="own"),
    }
)


@dataclass(frozen=True)
class Row:
    why: str
    allowed: bool
    policy: TenantAccessPolicy = BY_HAND
    place: Place = field(default_factory=lambda: Place(channel_id=ROOM))
    subject: Subject = PERSON
    evidence: OwnDmRead | None = OwnDmRead("discord", frozenset({ROOM}), attended=True)
    hold: TurnHold | None = None


def _seen(*ids: str, platform: str = "discord", attended: bool = True) -> OwnDmRead:
    return OwnDmRead(platform, frozenset(ids), attended)


HELD = TurnHold(platform="discord", channel_id="9999", client=False)

ROWS = [
    # The lift.
    Row("a room limited by hand, opened by the person", True),
    Row("a room the room facts limited", True, policy=AUTOMATIC),
    Row("a limit set by hand and by the facts", True, policy=BY_HAND_AND_AUTOMATIC),
    Row(
        "a thread the person opened, under a room limited by hand",
        True,
        place=Place(channel_id=THREAD, parent_channel_id=ROOM),
        evidence=_seen(THREAD),
    ),
    # One clause each.
    Row("no evidence from the adapter", False, evidence=None),
    Row("nothing was checked", False, evidence=_seen()),
    Row("another room was checked", False, evidence=_seen(OTHER)),
    Row(
        "the parent was checked, not the thread",
        False,
        place=Place(channel_id=THREAD, parent_channel_id=ROOM),
        evidence=_seen(ROOM),
    ),
    Row("Slack has no such check", False, evidence=_seen(ROOM, platform="slack")),
    Row("Teams has no such check", False, evidence=_seen(ROOM, platform="teams")),
    Row("a room kept to its own agents", False, policy=OWN),
    Row(
        "a thread under a room kept to its own agents",
        False,
        policy=OWN,
        place=Place(channel_id=THREAD, parent_channel_id=ROOM),
        evidence=_seen(THREAD),
    ),
    Row(
        "a thread whose room is unknown while some room is kept to its own agents",
        False,
        policy=OWN_ELSEWHERE,
        place=Place(channel_id=THREAD, parent_unresolved=True),
        evidence=_seen(THREAD),
    ),
    Row("an excluded room limited by hand", False, policy=EXCLUDED),
    Row("an excluded room the facts limited: read live today", True, policy=AUTOMATIC_EXCLUDED),
    Row(
        "a job, an excluded room the facts limited: read live today",
        True,
        policy=AUTOMATIC_EXCLUDED,
        evidence=_seen(ROOM, attended=False),
    ),
    Row(
        "a job, an excluded room limited by hand",
        False,
        policy=EXCLUDED,
        evidence=_seen(ROOM, attended=False),
    ),
    Row(
        "a thread under an excluded room",
        False,
        policy=EXCLUDED_PARENT,
        place=Place(channel_id=THREAD, parent_channel_id=OTHER),
        evidence=_seen(THREAD),
    ),
    Row("nobody asks (a bearer)", False, subject=Subject(is_admin=True, platform_user_id=None)),
    Row(
        "an agent key",
        False,
        subject=Subject(is_admin=True, platform_user_id="U_ADM", via_agent_key=True),
    ),
    Row("a client", False, subject=Subject(platform_user_id="U_PERSON", client=True)),
    Row("a held turn", False, hold=HELD),
    # A job keeps the lift of a limit the room facts made, and nothing more.
    Row(
        "a job, a room the facts limited",
        True,
        policy=AUTOMATIC,
        evidence=_seen(ROOM, attended=False),
    ),
    Row("a job, a room limited by hand", False, evidence=_seen(ROOM, attended=False)),
    Row(
        "a job, a room limited by hand and by the facts",
        False,
        policy=BY_HAND_AND_AUTOMATIC,
        evidence=_seen(ROOM, attended=False),
    ),
    Row(
        "a job, a thread under a room limited by hand",
        False,
        place=Place(channel_id=THREAD, parent_channel_id=ROOM),
        evidence=_seen(THREAD, attended=False),
    ),
    Row(
        "a job, a room kept to its own agents",
        False,
        policy=OWN,
        evidence=_seen(ROOM, attended=False),
    ),
]


@pytest.mark.parametrize("row", ROWS, ids=[row.why for row in ROWS])
def test_own_read_decides_each_clause_alone(row: Row) -> None:
    decision = authorize(
        row.policy,
        subject=row.subject,
        action=Action.READ_CHANNEL,
        place=row.place,
        origin_channel_ids=frozenset(),
        hold=row.hold,
        own_dm_read=row.evidence,
    )
    assert bool(decision) is row.allowed, row.why


def test_a_read_from_inside_the_room_needs_no_lift() -> None:
    """The lift is for a turn outside the room: inside it, a limited room reads as before."""
    inside = authorize(
        BY_HAND,
        subject=PERSON,
        action=Action.READ_CHANNEL,
        place=Place(channel_id=ROOM),
        origin_channel_ids=frozenset({ROOM}),
    )
    assert inside


@pytest.mark.parametrize(
    ("subject", "hold"),
    [
        (Subject(platform_user_id="U_PERSON", client=True), None),
        (PERSON, HELD),
    ],
    ids=["a client", "a held turn"],
)
def test_own_read_itself_refuses_a_client_and_a_held_turn(subject: Subject, hold: TurnHold | None):
    """`authorize` refuses both earlier, so the clause is checked on its own as well."""
    base = Request(
        subject=subject,
        action=Action.READ_CHANNEL,
        place=Place(channel_id=ROOM),
        own_dm_read=_seen(ROOM),
        hold=hold,
    )
    assert own_read(BY_HAND, replace(base, subject=PERSON, hold=None))
    assert not own_read(BY_HAND, base)


def test_own_read_places_the_room_itself_and_refuses_an_own_room_called_directly() -> None:
    """A request nobody placed gets its room's rule from the policy, so `own` stays shut."""
    request = Request(
        subject=PERSON,
        action=Action.READ_CHANNEL,
        place=Place(channel_id=ROOM),
        own_dm_read=_seen(ROOM),
    )
    assert own_read(BY_HAND, request)
    assert not own_read(OWN, request)
