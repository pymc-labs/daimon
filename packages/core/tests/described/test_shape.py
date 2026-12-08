"""A description on its own: what it refuses, and how it reads one call."""

from collections.abc import Mapping
from dataclasses import FrozenInstanceError, fields
from typing import get_args

import pytest
from daimon.core.described.facts import CARD_WHERE, CardGroup, Today
from daimon.core.described.families import Family
from daimon.core.described.shape import Args, Described, DescriptionRefused, Part
from daimon.core.described.table import join
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl

LOOK = OpDecl("read", "look")
ADD = OpDecl("configure", "add", NOT_UNDOABLE, destination="target", opens_access=True)
PARTS = (Part("preview", LOOK), Part("add", ADD, rule="owner"))


def _pick(args: Args) -> str:
    return "add" if args.get("confirm") else "preview"


def _tool(name: str = "add_thing") -> ToolDecl:
    return ToolDecl(name, "Add a thing to the library.", ADD)


def _with_parts(**changes: object) -> Described:
    values: dict[str, object] = {
        "tool": _tool(),
        "family": "things",
        "parts": PARTS,
        "pick": _pick,
        "owner_feature": "thing_approval",
        **changes,
    }
    return Described(**values)  # pyright: ignore[reportArgumentType]


@pytest.mark.parametrize(
    "value", [Today(), PARTS[0], _with_parts()], ids=lambda v: type(v).__name__
)
def test_a_description_cannot_be_changed_once_made(value: Today | Part | Described) -> None:
    for field in fields(value):
        with pytest.raises(FrozenInstanceError):
            setattr(value, field.name, None)


@pytest.mark.parametrize(
    ("changes", "code"),
    [
        ({"pick": None}, "parts_without_pick"),
        ({"parts": ()}, "pick_without_parts"),
        ({"parts": (PARTS[0], PARTS[0])}, "part_named_twice"),
        ({"tool": ToolDecl("add_thing", "Add a thing.", OpDecl("read", "other"))}, "op_not_a_part"),
        ({"owner_feature": None}, "owner_without_feature"),
        (
            {"parts": (), "pick": None, "rule": "owner", "owner_feature": None},
            "owner_without_feature",
        ),
        ({"revision": 0}, "revision_below_one"),
    ],
)
def test_a_description_that_breaks_a_rule_is_refused_when_made(
    changes: dict[str, object], code: str
) -> None:
    with pytest.raises(DescriptionRefused) as refused:
        _with_parts(**changes)
    assert refused.value.code == code


def test_a_call_is_read_through_its_picked_part() -> None:
    tool = _with_parts()
    assert tool.picked({}) == PARTS[0] and tool.picked(None) == PARTS[0]
    assert tool.picked({"confirm": True}) == PARTS[1]
    assert tool.op_for({"confirm": True}) == ADD and tool.op_for({}) == LOOK


def test_a_tool_with_no_parts_is_read_as_its_own_op() -> None:
    plain = Described(_tool(), "things")
    assert plain.picked({"confirm": True}) is None
    assert plain.op_for({"confirm": True}) == ADD


def test_a_pick_that_names_no_part_is_refused_when_the_call_is_read() -> None:
    tool = _with_parts(pick=lambda _args: "remove")
    with pytest.raises(DescriptionRefused) as refused:
        tool.picked({})
    assert refused.value.code == "pick_names_no_part"


def test_only_the_picked_owner_part_with_its_feature_on_is_on_the_owners_rule() -> None:
    tool, on = _with_parts(), frozenset({"thing_approval"})
    assert tool.rule_for({"confirm": True}, on) == "owner"
    assert tool.rule_for({}, on) == "today"
    assert tool.rule_for({"confirm": True}, frozenset()) == "today"
    assert tool.rule_for({"confirm": True}, frozenset({"another"})) == "today"
    assert Described(_tool(), "things").rule_for({}, on) == "today"


def _families(**families: tuple[Described, ...]) -> Mapping[str, Family]:
    return {
        module: Family(frozenset({"add_thing"}), descriptions, done=False)
        for module, descriptions in families.items()
    }


def test_the_table_holds_each_family_description_by_name() -> None:
    plain = Described(_tool(), "things")
    assert dict(join(_families(things=(plain,)))) == {"add_thing": plain}
    assert dict(join(_families(things=()))) == {}


@pytest.mark.parametrize(
    ("families", "code"),
    [
        (_families(things=(Described(_tool("other_thing"), "things"),)), "outside_its_family"),
        (_families(things=(Described(_tool(), "elsewhere"),)), "outside_its_family"),
        (_families(things=(Described(_tool(), "things"),) * 2), "described_twice"),
    ],
)
def test_the_table_refuses_a_description_out_of_place(
    families: Mapping[str, Family], code: str
) -> None:
    with pytest.raises(DescriptionRefused) as refused:
        join(families)
    assert refused.value.code == code


def test_every_card_group_says_where_its_card_is_held() -> None:
    assert set(CARD_WHERE) == set(get_args(CardGroup))
