from __future__ import annotations

import re
from datetime import date

import pytest
from daimon.core.spaces_convert import convert_space


def test_every_present_value_moves_with_a_substantive_setting() -> None:
    space = {
        "rooms": ["room-1"],
        "meetings": ["101"],
        "drive": {"folders": [], "personal_access": False},
        "integrations": [],
    }

    converted = convert_space("north", space, server="records", blocks={})

    assert converted == {
        "rooms": ["room-1"],
        "mcp_servers": {
            "records": {
                "meetings": ["101"],
                "drive": {"folders": [], "personal_access": False},
                "integrations": [],
            },
        },
    }, "defaults beside a substantive setting move with it"
    assert converted["mcp_servers"]["records"]["drive"]["personal_access"] is False, (
        "the moved setting retains its boolean type"
    )


def test_null_drive_moves_beside_substantive_meetings() -> None:
    converted = convert_space(
        "north", {"meetings": ["101"], "drive": None}, server="records", blocks={}
    )

    assert converted == {"mcp_servers": {"records": {"meetings": ["101"], "drive": None}}}, (
        "explicit null moves and absent integrations stay absent"
    )


@pytest.mark.parametrize(
    ("space", "expected"),
    [
        pytest.param({"mcp_servers": None}, {"mcp_servers": []}, id="explicit-null"),
        pytest.param({}, {}, id="absent"),
    ],
)
def test_null_server_list_normalizes_but_absence_stays_absent(
    space: dict[str, object], expected: dict[str, object]
) -> None:
    assert convert_space("north", space, server="records", blocks={}) == expected, (
        "only an explicit attachment key is normalized"
    )


@pytest.mark.parametrize(
    "old_settings",
    [
        pytest.param(
            {
                "meetings": [],
                "drive": {"folders": [], "personal_access": False},
                "integrations": [],
            },
            id="all-defaults",
        ),
        pytest.param({"drive": {}}, id="empty-drive"),
        pytest.param({"drive": {"personal_access": False}}, id="partial-drive"),
        pytest.param({"drive": None}, id="null-drive"),
    ],
)
def test_empty_defaults_do_not_attach_a_receiver(old_settings: dict[str, object]) -> None:
    space = {"mcp_servers": ["archive"], **old_settings}

    converted = convert_space("north", space, server="records", blocks={"archive": {}})

    assert converted == {"mcp_servers": ["archive"]}, (
        "empty old settings are removed and the existing attachment stays a list"
    )


def test_existing_attachment_keeps_its_position() -> None:
    converted = convert_space(
        "north",
        {"mcp_servers": ["records", "archive"], "meetings": ["101"]},
        server="records",
        blocks={"records": {}, "archive": {}},
    )

    assert list(converted["mcp_servers"].items()) == [
        ("records", {"meetings": ["101"]}),
        ("archive", {}),
    ], "converting an attached receiver keeps its place"


def test_new_attachment_is_appended_without_removing_others() -> None:
    converted = convert_space(
        "north",
        {"mcp_servers": ["archive", "catalog"], "integrations": ["item-a"]},
        server="records",
        blocks={"archive": {}, "catalog": {}},
    )

    assert list(converted["mcp_servers"].items()) == [
        ("archive", {}),
        ("catalog", {}),
        ("records", {"integrations": ["item-a"]}),
    ], "a new receiver goes after every existing attachment"


def test_blocks_for_other_servers_are_untouched() -> None:
    blocks = {
        "archive": {"meetings": ["202"], "retention": {"folders": ["folder-1"]}},
        "records": {"scope": "room-1"},
    }

    converted = convert_space(
        "north", {"mcp_servers": blocks, "meetings": ["101"]}, server="records", blocks=blocks
    )

    assert converted == {
        "mcp_servers": {
            "archive": {"meetings": ["202"], "retention": {"folders": ["folder-1"]}},
            "records": {"scope": "room-1", "meetings": ["101"]},
        },
    }, "only the selected receiver gains a setting and its other settings stay in place"


def test_equal_values_pass_in_any_mapping_order() -> None:
    blocks = {"records": {"drive": {"personal_access": False, "folders": ["folder-1"]}}}
    space = {
        "mcp_servers": blocks,
        "drive": {"folders": ["folder-1"], "personal_access": False},
    }

    converted = convert_space("north", space, server="records", blocks=blocks)

    assert "drive" not in converted, "the equal old value is removed"
    assert list(converted["mcp_servers"]["records"]["drive"].items()) == [
        ("personal_access", False),
        ("folders", ["folder-1"]),
    ], "an equal target value keeps its original order"


@pytest.mark.parametrize(
    ("old_drive", "target_drive"),
    [
        pytest.param(
            {"folders": [{"shared": False}]},
            {"folders": [{"shared": 0}]},
            id="nested-boolean-and-number",
        ),
        pytest.param(
            {"folders": ["folder-1", "folder-2"]},
            {"folders": ["folder-2", "folder-1"]},
            id="list-order",
        ),
    ],
)
def test_conflict_compares_nested_types_and_list_order(
    old_drive: dict[str, object], target_drive: dict[str, object]
) -> None:
    blocks = {"records": {"drive": target_drive}}

    with pytest.raises(
        ValueError,
        match=re.escape('Space "north", server "records": drive differs. Nothing was written.'),
    ):
        convert_space(
            "north", {"mcp_servers": blocks, "drive": old_drive}, server="records", blocks=blocks
        )


def test_conflict_is_checked_before_discarding_empty_defaults() -> None:
    blocks = {"records": {"drive": {"folders": [], "personal_access": False}}}

    with pytest.raises(
        ValueError,
        match=re.escape('Space "north", server "records": drive differs. Nothing was written.'),
    ):
        convert_space(
            "north", {"mcp_servers": blocks, "drive": {}}, server="records", blocks=blocks
        )


@pytest.mark.parametrize(
    "invalid_drive",
    [
        pytest.param(date(2026, 12, 19), id="date"),
        pytest.param(float("nan"), id="nan"),
        pytest.param(float("inf"), id="infinity"),
        pytest.param({"folders": [{1: "folder-1"}]}, id="integer-key"),
        pytest.param({"folders": {"folder-1"}}, id="set"),
    ],
)
def test_non_json_yaml_values_are_refused(invalid_drive: object) -> None:
    with pytest.raises(
        ValueError,
        match=re.escape(
            'Space "north", server "records": drive is not valid JSON. Nothing was written.'
        ),
    ):
        convert_space("north", {"drive": invalid_drive}, server="records", blocks={})


def test_conversion_is_idempotent_and_does_not_mutate_input() -> None:
    space = {"rooms": ["room-1"], "mcp_servers": ["archive"], "meetings": ["101"]}
    blocks = {"archive": {"retention": {"folders": ["folder-1"]}}}

    converted = convert_space("north", space, server="records", blocks=blocks)
    converted_blocks = converted["mcp_servers"]
    assert (
        convert_space("north", converted, server="records", blocks=converted_blocks) == converted
    ), "a second conversion changes nothing"

    converted_blocks["archive"]["retention"]["folders"].append("folder-2")
    converted["rooms"].append("room-2")

    assert space == {"rooms": ["room-1"], "mcp_servers": ["archive"], "meetings": ["101"]}, (
        "the input Space does not share mutable data with the result"
    )
    assert blocks == {"archive": {"retention": {"folders": ["folder-1"]}}}, (
        "input attachment blocks do not share mutable data with the result"
    )
