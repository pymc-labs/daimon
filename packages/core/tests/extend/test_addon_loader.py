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

import daimon.core.extend.conformance as conformance
import pytest
from daimon.core.extend import (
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
    api_version=(1, 0),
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
    hold(cases, TAKEOVER=family("takeover", "search_server_history"))
    hold(cases, OTHER=family("other", "find_other"))
    points = [
        point("notes"),
        point("clash"),
        point("takeover"),
        point("broken", "_nowhere_at_all"),
        EntryPoint("gone", "_addon_module_nowhere:FAMILY", GROUP),
        point("other"),
    ][::order]

    loaded = load({"search_server_history"}, points)

    assert [f.key for f in loaded.families] == ["other"], "the rest load"
    assert dict(loaded.owners) == {"find_other": "other"}
    assert [(r.source.split(":")[1], r.why) for r in loaded.refusals] == [
        ("broken", "did not import: AttributeError"),
        ("gone", "did not import: ModuleNotFoundError"),
        ("clash", "another add-on claims find_notes"),
        ("notes", "another add-on claims find_notes"),
        ("takeover", "Daimon has search_server_history"),
    ], "the same refusals in the same order, whatever order the entry points came in"


def test_a_newer_minor_is_refused_and_the_rest_load(cases: ModuleType) -> None:
    """Declared versions are fixed numbers, as an add-on built against 1.0 declares them."""
    hold(cases, LATER=family("later", "find_later", api_version=(1, 1)))
    hold(cases, NOTES=family("notes", "find_notes"))

    loaded = load((), [point("later"), point("notes")])

    assert [f.key for f in loaded.families] == ["notes"]
    assert [r.why for r in loaded.refusals] == ["interface 1.1; this Daimon has 1.0"]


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
        (
            family("flag", "find_flag", api_version=(True, 0)),
            "interface version (True, 0) is not two whole numbers of zero or more",
        ),
        (
            family("minus", "find_minus", api_version=(1, -1)),
            "interface version (1, -1) is not two whole numbers of zero or more",
        ),
    ],
    ids=[
        "not-a-family",
        "older-major",
        "newer-major",
        "provider",
        "no-tools",
        "tool-name",
        "twice",
        "boolean-version",
        "negative-version",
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


class _Boom(str):
    """Text whose `strip` raises, with words that must never reach a refusal."""

    def strip(self, chars: str | None = None) -> str:
        raise RuntimeError("the add-on's private words")


@pytest.mark.parametrize(
    ("changes", "why"),
    [
        ({"tools": ("find_text",)}, "tools is not a tuple of ReadTool"),
        ({"key": 5}, "key is not text"),
        ({"labels": ["deals", ["board"]]}, "labels is not a frozenset of text"),
        ({"title": None}, "title is not text"),
        (
            {"api_version": "1.0"},
            "interface version '1.0' is not two whole numbers of zero or more",
        ),
        ({"title": _Boom("boom")}, "the declaration could not be checked (RuntimeError)"),
    ],
    ids=["tools", "key", "labels", "title", "version", "raises"],
)
def test_a_malformed_declaration_is_refused_and_the_rest_load(
    changes: dict[str, object], why: str, cases: ModuleType
) -> None:
    """A frozen dataclass checks no types, so a declaration may hold anything."""
    hold(cases, BAD=replace(family("bad", "find_bad"), **changes))
    hold(cases, NOTES=family("notes", "find_notes"))

    loaded = load((), [point("bad"), point("notes")])

    assert [f.key for f in loaded.families] == ["notes"]
    assert [(r.source, r.why) for r in loaded.refusals] == [(f"{MODULE}:bad", why)]
    assert "private words" not in why


def test_a_rule_added_to_check_family_is_one_the_loader_refuses_by(
    monkeypatch: pytest.MonkeyPatch, cases: ModuleType
) -> None:
    """The loader has no rule of its own: a new rule in `check_family` needs no second edit."""
    first = conformance.check_family

    def stricter(decl: FamilyDecl) -> list[str]:
        extra = ["a family's key may not start with x"] if decl.key.startswith("x") else []
        return [*first(decl), *extra]

    monkeypatch.setattr(conformance, "check_family", stricter)
    hold(cases, XRAY=family("xray", "find_xray"), NOTES=family("notes", "find_notes"))

    loaded = load((), [point("xray"), point("notes")])

    assert [f.key for f in loaded.families] == ["notes"]
    assert [r.why for r in loaded.refusals] == ["a family's key may not start with x"]
