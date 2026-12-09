"""The add-on loader: what loads, what is refused and why, in any order.

Entry points are made by hand (`importlib.metadata.EntryPoint`) over modules put in
`sys.modules` for the test, so no clash case needs an installed package. The made-up notes
add-on is installed in the `dev` group, so `installed()` finds it.
"""

import sys
from collections.abc import Iterator
from dataclasses import replace
from importlib.metadata import EntryPoint
from types import ModuleType

import pytest
from daimon.core.extend import (
    API_VERSION,
    GROUP,
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
    ReadTool,
    installed,
    load,
)

MODULE = "_addon_loader_cases"


class Search(BaseModel):
    query: str = ""


class _Adapter:
    def __init__(self, binding: Binding) -> None:
        self.binding = binding

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        return []


BASE = FamilyDecl(
    key="base",
    title="base",
    provider="made",
    api_version=API_VERSION,
    tools=(),
    labels=frozenset(),
    make_adapter=_Adapter,
)


def family(key: str, *tools: str, **changes: object) -> FamilyDecl:
    """A family that holds on its own, with `changes` to break it."""
    made = tuple(ReadTool(name, "Finds things.", Search) for name in tools)
    return replace(BASE, key=key, title=key, tools=made, **changes)


def point(name: str, attribute: str | None = None) -> EntryPoint:
    return EntryPoint(name, f"{MODULE}:{attribute or name.upper()}", GROUP)


def hold(module: ModuleType, **found: object) -> None:
    """Put what the hand-made entry points load into the test's module."""
    vars(module).update(found)


@pytest.fixture
def cases(monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """A module the hand-made entry points load from; each test sets what it holds."""
    module = ModuleType(MODULE)
    monkeypatch.setitem(sys.modules, MODULE, module)
    yield module


def test_with_the_made_up_add_on_installed_it_loads_with_no_refusal() -> None:
    loaded = installed()
    assert [f.key for f in loaded.families] == ["notes"]
    assert loaded.refusals == ()
    assert dict(loaded.owners) == {"find_notes": "notes"}
    assert installed() is loaded, "computed once for the process"


@pytest.mark.parametrize("order", [1, -1])
def test_two_add_ons_claiming_one_tool_name_are_both_refused_in_any_order(
    order: int, cases: ModuleType
) -> None:
    hold(cases, NOTES=family("notes", "find_notes"))
    hold(cases, CLASH=family("clash", "find_notes"))
    hold(cases, TAKEOVER=family("takeover", "read_demo_records"))
    hold(cases, OTHER=family("other", "find_other"))
    points = [
        point("notes"),
        point("clash"),
        point("takeover"),
        point("broken", "_nowhere_at_all"),
        EntryPoint("gone", "_addon_module_nowhere:FAMILY", GROUP),
        point("other"),
    ][::order]

    loaded = load({"read_demo_records"}, points)

    assert [f.key for f in loaded.families] == ["other"], "the rest load"
    assert dict(loaded.owners) == {"find_other": "other"}
    assert [(r.source.split(":")[1], r.why) for r in loaded.refusals] == [
        ("broken", "did not import: AttributeError"),
        ("gone", "did not import: ModuleNotFoundError"),
        ("clash", "another add-on claims find_notes"),
        ("notes", "another add-on claims find_notes"),
        ("takeover", "Daimon has read_demo_records"),
    ], "the same refusals in the same order, whatever order the entry points came in"


def test_a_newer_minor_is_refused_and_the_rest_load(cases: ModuleType) -> None:
    hold(
        cases, LATER=family("later", "find_later", api_version=(API_VERSION[0], API_VERSION[1] + 1))
    )
    hold(cases, NOTES=family("notes", "find_notes"))

    loaded = load((), [point("later"), point("notes")])

    assert [f.key for f in loaded.families] == ["notes"]
    newer = f"{API_VERSION[0]}.{API_VERSION[1] + 1}"
    assert [r.why for r in loaded.refusals] == [
        f"interface {newer}; this Daimon has {API_VERSION[0]}.{API_VERSION[1]}"
    ]


@pytest.mark.parametrize("order", [1, -1])
def test_two_families_with_one_key_are_both_refused(order: int, cases: ModuleType) -> None:
    hold(cases, FIRST=family("notes", "find_notes"))
    hold(cases, SECOND=family("notes", "find_more_notes"))
    hold(cases, OTHER=family("other", "find_other"))

    loaded = load((), [point("first"), point("second"), point("other")][::order])

    assert [f.key for f in loaded.families] == ["other"]
    assert {r.source: r.why for r in loaded.refusals} == {
        f"{MODULE}:first": "another add-on has the key notes",
        f"{MODULE}:second": "another add-on has the key notes",
    }


@pytest.mark.parametrize(
    ("held", "why"),
    [
        ("not a family", "not a FamilyDecl"),
        (family("old", "find_old", api_version=(0, 9)), "interface 0.9; this Daimon has 1.0"),
        (family("new", "find_new", api_version=(2, 0)), "interface 2.0; this Daimon has 1.0"),
        (family("up", "find_up", provider="Notes2"), "provider 'Notes2' is not lowercase letters"),
        (family("none"), "no tools"),
        (
            family("bad", "Find-Notes"),
            "tool name 'Find-Notes' is not 3 to 64 lowercase letters, digits and _, "
            "starting with a letter",
        ),
        (family("twice", "find_twice", "find_twice"), "tool find_twice is declared twice"),
    ],
    ids=[
        "not-a-family",
        "older-major",
        "newer-major",
        "provider",
        "no-tools",
        "tool-name",
        "twice",
    ],
)
def test_a_broken_add_on_is_refused_with_its_reason(
    held: object, why: str, cases: ModuleType
) -> None:
    hold(cases, HELD=held)
    loaded = load((), [point("held")])
    assert loaded.families == ()
    assert [(r.source, r.why) for r in loaded.refusals] == [(f"{MODULE}:held", why)]


def test_a_whole_family_is_checked_before_any_of_its_tools_counts(cases: ModuleType) -> None:
    """A refused family's good tool name does not keep a correct family from loading."""
    hold(cases, HALF=family("half", "find_notes", "Bad-Name"))
    hold(cases, NOTES=family("notes", "find_notes"))

    loaded = load((), [point("half"), point("notes")])

    assert [f.key for f in loaded.families] == ["notes"]
