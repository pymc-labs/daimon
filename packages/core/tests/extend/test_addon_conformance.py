"""The conformance checks, on the made-up notes add-on and on broken declarations and results.

The notes add-on is installed in the `dev` group. Its adapter reads from fixed notes behind
each endpoint, so these tests make no outside call and wait for nothing.
"""

import ast
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Annotated, Optional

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
from pydantic import Field, Secret, SecretBytes, SecretStr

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
        ({"settings": Leaky}, "setting token is a secret; a binding holds no secret"),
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
    key: SecretStr


class InUnion(BaseModel):
    token: SecretStr | None = None


class InOptional(BaseModel):
    token: Optional[SecretBytes] = None  # noqa: UP045 - the old spelling must be caught too


class InList(BaseModel):
    tokens: list[SecretStr] = []


class InMapping(BaseModel):
    tokens: dict[str, SecretBytes] = {}


class InAnnotated(BaseModel):
    token: Annotated[SecretStr, Field(min_length=1)]


class Nested(BaseModel):
    vault: Vault | None = None


class Generic(BaseModel):
    pin: Secret[int]


@pytest.mark.parametrize(
    ("model", "field"),
    [
        (InUnion, "token"),
        (InOptional, "token"),
        (InList, "tokens"),
        (InMapping, "tokens"),
        (InAnnotated, "token"),
        (Nested, "vault"),
        (Generic, "pin"),
    ],
    ids=["union", "optional", "list", "mapping", "annotated", "nested-model", "generic-secret"],
)
def test_a_secret_anywhere_in_a_setting_is_refused(model: type[BaseModel], field: str) -> None:
    assert check_family(replace(notes.FAMILY, settings=model)) == [
        f"setting {field} is a secret; a binding holds no secret"
    ]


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
