"""Today's functions answer as they did at the base, now that they read the table's lists;
each part of a tool is reachable; and a description that changes moves its revision.

The card sets a workspace adds or skips on top of `confirmed_tools_for_turn` (the lead intake
card, the two approval settings) are lists `test_views.py` proves equal to today's.
"""

import json
from dataclasses import replace

import pytest
from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.described.shape import Described, Part
from daimon.core.described.table import PART_NAMES, TABLE
from daimon.core.extend import OpDecl, ToolDecl
from daimon.core.own_tools import candidate_old_names
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    PROVIDER_MOVE_TOOLS,
    SessionAsks,
    ToolSafetyPolicy,
    chat_session_tools,
)
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.testing.builders import plain_turn_deps
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import async_sessionmaker

from . import frozen_calls as frozen
from .fingerprint import fingerprint
from .frozen_revisions import REVISIONS


def _turn_set(tool_safety: bool, backend: bool, microsoft: bool) -> frozenset[str]:
    deps = plain_turn_deps(
        build_stub_anthropic(),
        async_sessionmaker(),
        tool_safety=ToolSafetyPolicy(enabled=tool_safety),
        channel_backends=backend,
        microsoft_send=microsoft,
    )
    return confirmed_tools_for_turn(deps)


def test_the_card_conditions_reproduce_todays_sets() -> None:
    for (tool_safety, backend, microsoft), tools in frozen.TURN_SETS.items():
        assert _turn_set(tool_safety, backend, microsoft) == tools, (
            tool_safety,
            backend,
            microsoft,
        )
    for tool_safety, tools in frozen.RUNNER_SETS.items():
        assert protected_tools(ToolSafetyPolicy(enabled=tool_safety)) == tools, tool_safety


def test_the_provider_move_tools_are_the_tools_of_that_card_group() -> None:
    moved = {
        name for name, description in TABLE.items() if description.today.card == "provider_move"
    }
    assert moved == PROVIDER_MOVE_TOOLS


def test_old_names_equal_todays_for_every_shape() -> None:
    replacing = {name for name, description in TABLE.items() if description.replaces}
    assert replacing == set(frozen.OLD_NAMES)
    for name, shapes in frozen.OLD_NAMES.items():
        samples = [dict(sample) for sample in TABLE[name].samples]
        assert [arguments for arguments, _ in shapes] == [None, *samples], name
        for arguments, names in shapes:
            assert candidate_old_names(name, arguments) == names, (name, arguments)
    assert candidate_old_names("schedules", {"action": "list"}) == {
        "list_routines",
        "list_timers",
        "list_watches",
    }
    assert candidate_old_names("send_message", {}) == frozenset()


def test_the_session_tools_hash_does_not_move() -> None:
    """A session's tools are hashed as they are written, so the same writing is the same hash."""
    for (tool_safety, backend, microsoft, publishing), written in frozen.SESSION_TOOLS.items():
        got = chat_session_tools(
            ToolSafetyPolicy(enabled=tool_safety),
            frozen.SESSION_TOOLS_IN,
            SessionAsks(
                asks_before_publishing=publishing,
                confirmed_tools=_turn_set(tool_safety, backend, microsoft),
            ),
            trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        )
        assert json.dumps(got) == written, (tool_safety, backend, microsoft, publishing)


def test_every_part_is_picked_by_a_sample() -> None:
    for name in PART_NAMES:
        description = TABLE[name]
        assert description.pick is not None
        picked = {description.pick(sample) for sample in description.samples}
        assert picked == set(PART_NAMES[name]), name
        assert description.pick({}) in PART_NAMES[name], name


def test_a_changed_description_moves_its_revision() -> None:
    """`frozen_revisions.REVISIONS` holds each tool's revision and the hash of its inputs. A
    hash that moved with the revision left as it was fails here: move the revision by one,
    then store the new pair."""
    assert set(REVISIONS) == set(TABLE)
    unmoved = [
        name
        for name, description in TABLE.items()
        if fingerprint(description) != REVISIONS[name][1]
        and description.revision == REVISIONS[name][0]
    ]
    assert unmoved == [], "these descriptions changed: move each revision by one"
    stale = {
        name: (description.revision, fingerprint(description))
        for name, description in TABLE.items()
        if (description.revision, fingerprint(description)) != REVISIONS[name]
    }
    assert stale == {}, "store these pairs in frozen_revisions.REVISIONS"


def _made_up(pick_answer: str) -> Described:
    look = OpDecl("read", "thing_look")
    return Described(
        ToolDecl("thing", "Look at a thing or look at it closely.", look),
        "things",
        parts=(Part("look", look), Part("close", look)),
        pick=lambda args: pick_answer if args.get("close") else "look",
        samples=({}, {"close": True}),
    )


def test_a_changed_picker_moves_its_revision() -> None:
    before, after = _made_up("close"), _made_up("look")
    assert before.parts == after.parts and before.samples == after.samples
    assert fingerprint(before) != fingerprint(after)


@pytest.mark.parametrize(
    "change",
    [
        lambda d: replace(d, rule="owner", owner_feature="thing_approval"),
        lambda d: replace(d, today=replace(d.today, publish=True)),
        lambda d: replace(d, parts=(d.parts[0], replace(d.parts[1], name="closer"))),
        lambda d: replace(d, old_names=lambda _args: frozenset({"old_thing"})),
    ],
)
def test_each_input_of_a_revision_moves_the_hash(change: object) -> None:
    before = _made_up("close")
    assert callable(change)
    after = change(before)
    assert isinstance(after, Described)
    assert fingerprint(after) != fingerprint(before)
