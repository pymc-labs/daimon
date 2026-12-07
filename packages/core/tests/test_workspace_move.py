"""Rewriting stored IDs for a workspace move: what counts as an ID, and in what order agents go."""

from __future__ import annotations

import json

import pytest
from daimon.core.workspace_move import (
    IdMap,
    IdMatcher,
    VersionShape,
    agent_creation_order,
    mapped_tokens,
    plan_version,
    rewrite_text,
    skill_version_id_forms,
)

OLD_AGENT = "agent_016MzruaN19jjMqbk8DbNz9H"
NEW_AGENT = "agent_01NEWzruaN19jjMqbk8DbNz9"
OLD_SKILL = "skill_013q4twGUn8YX5WTfcne3fpP"
NEW_SKILL = "skill_01NEW4twGUn8YX5WTfcne3fp"
OLD_VERSION = "1796271176857421"
NEW_VERSION = "1796390000000001"
ID_MAP = IdMap(
    ids={OLD_AGENT: NEW_AGENT, OLD_SKILL: NEW_SKILL}, versions={OLD_VERSION: NEW_VERSION}
)


def test_rewrite_replaces_ids_and_versions_inside_json() -> None:
    stored = json.dumps(
        {"agent": OLD_AGENT, "skills": [{"skill_id": OLD_SKILL, "version": OLD_VERSION}]}
    )

    rewritten = json.loads(rewrite_text(stored, ID_MAP))

    assert rewritten == {
        "agent": NEW_AGENT,
        "skills": [{"skill_id": NEW_SKILL, "version": NEW_VERSION}],
    }, "every mapped ID and version in a JSON document is rewritten"


def test_rewrite_leaves_unmapped_ids_and_other_numbers_alone() -> None:
    other_agent = "agent_01OTHERuaN19jjMqbk8DbNz9"
    snowflake = "1" + OLD_VERSION + "77"
    slack_ts = OLD_VERSION[:10] + "." + OLD_VERSION[10:]
    stored = f"{other_agent} {snowflake} {slack_ts} x{OLD_AGENT}y"

    assert rewrite_text(stored, ID_MAP) == stored, (
        "an unmapped ID, a longer number, a decimal and an ID glued to letters stay as they are"
    )


def test_rewrite_finds_an_id_right_after_a_json_escape() -> None:
    stored = json.dumps({"text": f"line one\n{OLD_AGENT}"})

    assert json.loads(rewrite_text(stored, ID_MAP)) == {"text": f"line one\n{NEW_AGENT}"}, (
        "an escape's letter before an ID does not hide it"
    )


def test_skill_version_ids_are_mapped_under_both_names() -> None:
    forms = skill_version_id_forms(
        "skill_version_01OLDabcdefghijklmnopqr", "skill_version_01NEWabcdefghijklmnopqr"
    )
    id_map = IdMap(ids=forms)

    assert rewrite_text('{"version": "skver_01OLDabcdefghijklmnopqr"}', id_map) == (
        '{"version": "skver_01NEWabcdefghijklmnopqr"}'
    ), "an agent's pin names the version skver_<id>"
    assert rewrite_text("skill_version_01OLDabcdefghijklmnopqr", id_map) == (
        "skill_version_01NEWabcdefghijklmnopqr"
    ), "the version list names it skill_version_<id>"


def test_rewrite_matches_ids_in_array_literals_and_prose() -> None:
    stored = f"{{{OLD_AGENT},{OLD_SKILL}}} and helper of {OLD_AGENT}."

    assert rewrite_text(stored, ID_MAP) == f"{{{NEW_AGENT},{NEW_SKILL}}} and helper of {NEW_AGENT}."
    assert mapped_tokens(rewrite_text(stored, ID_MAP), ID_MAP) == set(), "nothing mapped is left"


def test_version_shape_is_the_common_prefix_and_length_range_of_mapped_versions() -> None:
    shape = VersionShape.of([OLD_VERSION, NEW_VERSION, OLD_VERSION + "7", "12345"])

    assert shape == VersionShape(prefix="1796", shortest=12, longest=13), (
        "the prefix all versions share and the digits after it; a short number is never a version"
    )
    assert VersionShape.of(["12345"]) is None, "no version can occur: no shape"


def test_matcher_rewrites_a_mapped_version_but_not_one_of_the_same_shape() -> None:
    unmapped = OLD_VERSION[:-1] + "9"
    stored = f"{OLD_VERSION} {unmapped} 2{OLD_VERSION[1:]}"

    assert IdMatcher.of(ID_MAP).rewrite(stored) == f"{NEW_VERSION} {unmapped} 2{OLD_VERSION[1:]}", (
        "only the mapped version changes"
    )


def test_matcher_finds_a_derived_uuid_only_as_a_whole_token() -> None:
    old_uuid = "6f1c2d3e-4b5a-5c6d-8e7f-0a1b2c3d4e5f"
    new_uuid = "0a1b2c3d-4e5f-5a6b-9c7d-8e9f0a1b2c3d"
    stored = f"{old_uuid} a{old_uuid} \\n{old_uuid} {old_uuid}0"

    assert IdMatcher.of(IdMap(ids={old_uuid: new_uuid})).rewrite(stored) == (
        f"{new_uuid} a{old_uuid} \\n{new_uuid} {old_uuid}0"
    ), "a UUID glued to hex digits is left alone; one after a JSON escape is rewritten"


def test_creation_order_puts_referenced_agents_first() -> None:
    order = agent_creation_order(
        {"agent_helper": {"agent_parent"}, "agent_parent": set(), "agent_x": {"agent_gone"}}
    )

    assert order.index("agent_parent") < order.index("agent_helper"), "parent before helper"
    assert set(order) == {"agent_helper", "agent_parent", "agent_x"}, (
        "a reference to an agent outside the copy does not hold an agent back"
    )


def test_creation_order_refuses_a_cycle() -> None:
    with pytest.raises(ValueError, match="cycle"):
        agent_creation_order({"agent_a": {"agent_b"}, "agent_b": {"agent_a"}})


@pytest.mark.parametrize(
    ("current", "target", "changed", "bumps", "final", "exact"),
    [
        (1, 5, True, 3, True, True),
        (3, 5, False, 1, True, True),
        (4, 5, True, 0, True, True),
        (4, 5, False, 0, True, False),
        (5, 5, False, 0, False, True),
        (5, 5, True, 0, True, False),
    ],
)
def test_plan_version_reaches_the_source_version_when_it_can(
    current: int, target: int, changed: bool, bumps: int, final: bool, exact: bool
) -> None:
    plan = plan_version(current=current, target=target, definition_changed=changed)

    assert (plan.bumps, plan.final_update, plan.exact) == (bumps, final, exact), (
        "bumps plus one final update land on the target; a single step needs a real change"
    )
