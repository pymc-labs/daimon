"""`outside_access`: one rule for what a room outside people read, or an outside asker, takes."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from daimon.core.channel_audience import AudienceMode, ChannelAudience, Standing
from daimon.core.outside_access import (
    KEEP_GITHUB,
    GithubAccess,
    log_github_answer,
    outside_access,
    room_cue,
)


def _facts(*, contained: bool, known: bool = True, narrow: bool = False, mark: bool = False):
    return ChannelAudience(
        contained=contained, known=known, narrow=narrow, source="facts", team_by_mark=mark
    )


ROOMS: dict[str, ChannelAudience | None] = {
    "team": _facts(contained=False),
    "team by mark": _facts(contained=False, mark=True),
    # A private thread of a marked room: its parent's "not contained", not its mark.
    "private thread of a marked room": _facts(contained=False, narrow=True),
    "narrow": _facts(contained=False, narrow=True),
    "contained": _facts(contained=True),
    "unknown": _facts(contained=True, known=False, narrow=True),
    "no room": None,
}

#: (room, person) -> the GitHub answer in mode `on`, and its reason.
EXPECTED: dict[tuple[str, Standing | None], tuple[str, str | None]] = {}
for _room in ROOMS:
    for _person in ("internal", "not_internal", "unknown", None):
        if _room == "contained":
            EXPECTED[_room, _person] = ("withhold", "contained")
        elif _room == "team by mark":
            # Everyone in a team room is team: no internal role needed.
            EXPECTED[_room, _person] = ("keep", None)
        elif _room == "unknown":
            # It may be a team room: nobody's conversation is replaced until the check.
            EXPECTED[_room, _person] = ("unknown", "room_unknown")
        elif _person == "not_internal":
            EXPECTED[_room, _person] = ("withhold", "not_internal")
        elif _person == "unknown":
            EXPECTED[_room, _person] = ("unknown", "standing_unknown")
        else:
            EXPECTED[_room, _person] = ("keep", None)


def _shadow_of(audience: ChannelAudience | None) -> ChannelAudience | None:
    """What a shadow-mode read returns: the registry's open answer, the facts beside it."""
    if audience is None:
        return None
    return ChannelAudience(
        contained=False, known=False, narrow=False, source="none", shadow=audience
    )


@pytest.mark.parametrize(("room", "person"), list(EXPECTED))
def test_mode_room_and_person_give_one_answer(room: str, person: Standing | None) -> None:
    """Persons: internal (by event roles, mirror or a fresh read: `person_standing` folds them
    into `internal`), an admin with no internal role, a bot and anyone not a member are all
    `not_internal`; `unknown` when no source answers. A relay agent's hold is not an input."""
    audience = ROOMS[room]
    answer, reason = EXPECTED[room, person]

    on = outside_access(mode="on", audience=audience, standing=person)
    assert (on.github.answer, on.github.reason, on.github.mode) == (answer, reason, "on")
    assert on.identity_servers_out is (room in ("contained", "unknown"))

    shadow = outside_access(mode="shadow", audience=_shadow_of(audience), standing=person)
    assert (shadow.github.answer, shadow.github.reason) == (answer, reason), (
        "Report only sees what on would do"
    )
    assert not shadow.identity_servers_out, "Report only changes nothing"

    off = outside_access(mode="off", audience=audience, standing=person)
    assert off.github == KEEP_GITHUB and not off.identity_servers_out


@pytest.mark.parametrize(("room", "person"), list(EXPECTED))
def test_the_rooms_approved_agent_keeps_github_whatever_the_room_and_person(
    room: str, person: Standing | None
) -> None:
    """First in the order: before unknown facts, a contained room and the person. Never off
    a room, and never in mode off, where everything keeps it anyway; the signed-identity
    servers still leave a contained room."""
    audience = ROOMS[room]
    on = outside_access(mode="on", audience=audience, standing=person, room_agent=True)
    expected = ("keep", "room_agent") if audience is not None else EXPECTED[room, person]
    assert (on.github.answer, on.github.reason) == expected
    assert on.identity_servers_out is (room in ("contained", "unknown"))
    shadow = outside_access(
        mode="shadow", audience=_shadow_of(audience), standing=person, room_agent=True
    )
    assert (shadow.github.answer, shadow.github.reason) == expected
    off = outside_access(mode="off", audience=audience, standing=person, room_agent=True)
    assert off.github == KEEP_GITHUB


def test_a_failed_shadow_facts_read_is_an_unknown_room_and_a_registry_answer_is_not_facts() -> None:
    failed = ChannelAudience(contained=False, known=False, narrow=False, source="none")
    shadow = outside_access(mode="shadow", audience=failed, standing="internal")
    assert (shadow.github.answer, shadow.github.reason) == ("unknown", "room_unknown")
    registry = ChannelAudience(contained=True, known=True, narrow=False, source="registry")
    on = outside_access(mode="on", audience=registry, standing="internal")
    assert not on.identity_servers_out
    assert on.github.answer == "unknown", "mode on reads only the stored facts"


@pytest.mark.parametrize(
    ("mode", "room", "cue"),
    [
        ("on", "contained", "outside"),
        ("on", "team by mark", "outside_counted_as_team"),
        ("on", "team", None),
        ("on", "private thread of a marked room", None),
        ("on", "unknown", None),
        ("on", "no room", None),
        ("shadow", "contained", None),
        ("off", "contained", None),
    ],
)
def test_the_room_cue_comes_only_from_known_facts_in_mode_on(
    mode: AudienceMode, room: str, cue: str | None
) -> None:
    assert room_cue(mode, ROOMS[room]) == cue


def test_the_log_line_carries_ids_and_a_reason_and_nothing_for_keep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.core.outside_access as module

    lines: list[tuple[str, dict[str, Any]]] = []

    def record(kind: str, **kw: Any) -> None:
        lines.append((kind, kw))

    monkeypatch.setattr(module, "log_shadow", record)
    tenant = uuid.uuid4()
    for access in (
        KEEP_GITHUB,
        GithubAccess("keep", None, "on"),
        GithubAccess("withhold", "not_internal", "shadow"),
        GithubAccess("unknown", "standing_unknown", "on"),
    ):
        log_github_answer(access, tenant_id=tenant, channel_id="C1", agent="internal")
    assert lines == [
        (
            "github_withheld",
            {
                "tenant_id": tenant,
                "channel_id": "C1",
                "agent": "internal",
                "reason": "not_internal",
            },
        ),
        (
            "github_unknown",
            {
                "tenant_id": tenant,
                "channel_id": "C1",
                "agent": "internal",
                "reason": "standing_unknown",
            },
        ),
    ]
