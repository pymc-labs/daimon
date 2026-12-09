"""The conformance checks, on the made-up notes add-on and on broken declarations and results.

The notes add-on is installed in the `dev` group. Its adapter reads from fixed notes behind
each endpoint, so these tests make no outside call and wait for nothing.
"""

import ast
import re
import uuid
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal, Optional

import daimon.core.extend.conformance as conformance
import daimon_addon_notes as notes
import pytest
from daimon.core.extend import (
    MAX_ITEMS,
    MAX_RESULT_BYTES,
    MAX_TEXT,
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
    TenantId,
)
from daimon.core.extend.conformance import (
    EXAMPLE_LABELS,
    EXAMPLES,
    LabelCase,
    check_family,
    check_items,
)
from pydantic import AnyUrl, Field, HttpUrl, Json, Secret, SecretBytes, SecretStr, create_model

WORKSPACE = TenantId(uuid.UUID(int=1))


def binding(endpoint: str = "notes://demo") -> Binding:
    settings = notes.NotesSettings(endpoint=endpoint)
    return Binding(WORKSPACE, "notes-demo", "notes", settings=settings)


async def find(subject: str | None, query: str = "", endpoint: str = "notes://demo") -> list[Item]:
    adapter = notes.FAMILY.make_adapter(binding(endpoint))
    call = ReadCall(notes.NotesSearch(query=query), subject=subject, in_dm=True)
    return list(await adapter.read("find_notes", call))


def test_the_made_up_family_passes_check_family() -> None:
    assert check_family(notes.FAMILY) == []


@pytest.mark.parametrize("endpoint", sorted(notes.NOTES))
@pytest.mark.parametrize("subject", ["u-alice", "u-bob", None])
async def test_the_made_up_results_pass_check_items(subject: str | None, endpoint: str) -> None:
    assert check_items(notes.FAMILY, await find(subject, endpoint=endpoint)) == []


async def test_a_note_is_owned_by_its_record_never_by_who_asked() -> None:
    alice = await find("u-alice")
    assert [(n.title, n.owner, n.shared) for n in alice] == [
        ("draft plan", "u-alice", None),
        ("deal sheet", None, "deals"),
    ]
    assert [n.title for n in await find(None)] == ["deal sheet"], "unlinked: shared notes only"
    assert [n.title for n in await find("u-bob", "todo")] == ["todo list"]


async def test_the_endpoint_comes_from_the_binding_the_product_chose() -> None:
    first = {n.title for n in await find("u-alice", endpoint="notes://demo")}
    second = {n.title for n in await find("u-alice", endpoint="notes://demo-2")}
    assert first == {"draft plan", "deal sheet"}
    assert second == {"draft budget", "price list"}
    with pytest.raises(notes.NotesUnavailable):
        notes.FAMILY.make_adapter(Binding(WORKSPACE, "notes-demo", "notes"))


def _labelled() -> FamilyDecl:
    return replace(notes.FAMILY, labels=EXAMPLE_LABELS)


def _reads(case: LabelCase) -> bool:
    """What an owner and a label mean, as the cases say: the owner's, or any of its groups'."""
    if case.item.owner is not None:
        return case.item.owner == case.asker
    return bool(case.groups.get(case.item.shared or "", frozenset()) & case.asker_groups)


@pytest.mark.parametrize("case", EXAMPLES, ids=lambda case: case.says)
def test_each_example_holds(case: LabelCase) -> None:
    problems = check_items(_labelled(), [case.item])
    if case.reads is None:
        assert problems, "an item the case drops is refused by check_items"
    else:
        assert problems == []
        assert _reads(case) is case.reads


class Leaky(BaseModel):
    endpoint: str
    token: SecretStr


@pytest.mark.parametrize(
    ("changes", "problem"),
    [
        ({"key": "Notes"}, "family key 'Notes' is not lowercase letters, digits and _"),
        ({"title": " "}, "no title"),
        ({"labels": frozenset({"Deals"})}, "label 'Deals' is not lowercase letters, digits and _"),
        (
            {"settings": Leaky},
            "setting token has a type Daimon does not take; a setting is text, a number, "
            "true or false, a web address, one of a fixed list, or left empty",
        ),
        ({"settings": dict}, "settings is not a Pydantic model"),
        ({"make_adapter": "notes"}, "make_adapter cannot be called"),
        ({"api_version": (1,)}, "interface version (1,) is not two whole numbers of zero or more"),
    ],
)
def test_check_family_reports_each_broken_rule(changes: dict[str, object], problem: str) -> None:
    assert check_family(replace(notes.FAMILY, **changes)) == [problem]


def test_check_family_reports_a_tool_with_no_summary_or_no_model() -> None:
    tool = replace(notes.FAMILY.tools[0], summary="", args=dict)
    assert check_family(replace(notes.FAMILY, tools=(tool,))) == [
        "tool find_notes has no summary",
        "tool find_notes's args is not a Pydantic model",
    ]


def test_check_items_reports_shape_labels_and_bounds() -> None:
    long = Item("n-1", "long", "x" * (MAX_TEXT + 1), owner="u-alice")
    assert check_items(notes.FAMILY, [long, "not an item", Item("", "t", "x", owner="")]) == [  # type: ignore[list-item]
        f"item 0 has a text of {MAX_TEXT + 1} characters; at most {MAX_TEXT}",
        "item 1 is not an Item",
        "item 2 has no reference",
        "item 2 has an empty owner",
    ]
    many = [Item(f"n-{i}", "t", "x", shared="deals") for i in range(MAX_ITEMS + 1)]
    assert check_items(notes.FAMILY, many) == [f"{MAX_ITEMS + 1} items; at most {MAX_ITEMS}"]
    big = [Item(f"n-{i}", "t", "x" * MAX_TEXT, shared="deals") for i in range(17)]
    assert check_items(notes.FAMILY, big)[-1].endswith(f"bytes; at most {MAX_RESULT_BYTES}")


class Vault(BaseModel):
    key: str


@dataclass
class VaultRecord:
    key: SecretStr


type Token = SecretStr


class TrackerSettings(BaseModel):
    """A later add-on's settings: a web address must pass."""

    base_url: HttpUrl


class EveryKind(BaseModel):
    name: str
    count: int = 0
    share: float = 0.5
    on: bool = False
    home: AnyUrl | None = None
    mode: Literal["fast", "slow", 1, True] = "fast"
    maybe_mode: Optional[Literal["a", "b"]] = None  # noqa: UP045 - the old spelling passes too
    maybe_count: int | None = None


@pytest.mark.parametrize("model", [TrackerSettings, EveryKind], ids=["tracker", "every-kind"])
def test_a_flat_settings_model_passes(model: type[BaseModel]) -> None:
    assert check_family(replace(notes.FAMILY, settings=model)) == []


ALIAS = "setting endpoint has an alias; a setting goes by its field name"


def kinds(field: str) -> str:
    return (
        f"setting {field} has a type Daimon does not take; a setting is text, a number, "
        "true or false, a web address, one of a fixed list, or left empty"
    )


@pytest.mark.parametrize(
    ("fields", "problem"),
    [
        ({"endpoint": (str, Field(alias="url"))}, ALIAS),
        ({"endpoint": (str, Field(validation_alias="url"))}, ALIAS),
        ({"endpoint": (str, Field(serialization_alias="url"))}, ALIAS),
        ({"vault": (Vault, ...)}, kinds("vault")),
        ({"vault": (VaultRecord, ...)}, kinds("vault")),
        ({"token": (Token, ...)}, kinds("token")),
        ({"token": (SecretStr, ...)}, kinds("token")),
        ({"token": (SecretBytes | None, None)}, kinds("token")),
        ({"pin": (Secret[int], ...)}, kinds("pin")),
        ({"tags": (list[str], [])}, kinds("tags")),
        ({"limits": (dict[str, int], {})}, kinds("limits")),
        ({"raw": (Json[int], ...)}, kinds("raw")),
        ({"either": (str | int, "")}, kinds("either")),
        ({"pick": (Literal[b"x"], ...)}, kinds("pick")),
    ],
    ids=[
        "alias",
        "validation-alias",
        "serialization-alias",
        "nested-model",
        "dataclass",
        "secret-in-a-type-alias",
        "secret",
        "optional-secret",
        "generic-secret",
        "list",
        "mapping",
        "json",
        "two-kinds",
        "literal-of-bytes",
    ],
)
def test_a_setting_that_is_not_flat_is_refused_by_name(
    fields: dict[str, tuple[object, object]], problem: str
) -> None:
    model = create_model("Settings", **fields)  # pyright: ignore[reportCallIssue, reportArgumentType]
    assert check_family(replace(notes.FAMILY, settings=model)) == [problem]


def test_the_authors_page_lists_the_setting_kinds_the_check_takes() -> None:
    """The page's list of setting types is checked against the one list in code."""
    page = " ".join((Path(__file__).parents[4] / "docs" / "addons.md").read_text().split())
    sentence = re.search(r"A setting's type is ([^.]*)\.", page)
    assert sentence is not None, "the authors section names the setting types"
    listed = set(re.findall(r"`([A-Za-z]+)`", sentence.group(1)))
    allowed = {kind.__name__ for kind in conformance._SETTING_TYPES}  # pyright: ignore[reportPrivateUsage]
    assert listed == allowed | {"Literal", "Optional"}


@pytest.mark.parametrize(
    ("item", "problem"),
    [
        (Item("n-1", "t", "x", owner=5), "item 0 has an owner that is not text"),  # type: ignore[arg-type]
        (Item("n-1", "t", "x", shared=["deals"]), "item 0 has a label that is not text"),  # type: ignore[arg-type]
        (Item("n-1", "t", "x", owner=b"u", shared={}), "item 0 has an owner that is not text"),  # type: ignore[arg-type]
    ],
    ids=["number-owner", "list-label", "bytes-owner-and-dict-label"],
)
def test_an_owner_or_label_that_is_not_text_is_a_problem_never_an_error(
    item: Item, problem: str
) -> None:
    assert problem in check_items(notes.FAMILY, [item])


def test_the_made_up_add_on_declares_the_version_it_was_built_against() -> None:
    """A literal version, never the running Daimon's `API_VERSION`, which always matches."""
    source = Path(notes.__file__).read_text()
    calls = [
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "FamilyDecl"
    ]
    declared = [kw.value for call in calls for kw in call.keywords if kw.arg == "api_version"]
    assert len(declared) == 1
    assert ast.literal_eval(declared[0]) == (1, 0)
    assert "API_VERSION" not in source
