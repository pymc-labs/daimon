"""Checks an add-on's own tests run against its stand-in, and the meaning of labels as cases.

`check_family` reports every rule a declaration breaks, and the loader refuses a family by
calling it, so the two never disagree. `check_items` reports every way a result breaks its
shape, labels or bounds; the product drops such items before anyone reads them, and refuses a
result of more than `MAX_FETCHED_ITEMS` whole. `shown_count` is how many of the items a
person may read are shown, within `MAX_ITEMS` and `MAX_RESULT_BYTES`. `EXAMPLES`
says what an item's owner and label mean to who reads it, one case each:

- an item with both an owner and a label, or neither, is dropped;
- an item is its owner's: another account's record is not the asker's;
- several groups on a label mean any of them;
- a label that no line of the workspace's file maps is read by nobody.

The product turns labels into readers (`LabelCase.groups` is what the file says), so these
cases are what an add-on's labels promise and what the product's filter keeps.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType, NoneType, UnionType
from typing import Final, Literal, Union, get_args, get_origin

from daimon.core.extend.addons import (
    API_VERSION,
    MAX_FETCHED_ITEMS,
    MAX_ITEMS,
    MAX_REF,
    MAX_RESULT_BYTES,
    MAX_TEXT,
    MAX_TITLE,
    FamilyDecl,
    Item,
    ReadTool,
)
from pydantic import AnyUrl, BaseModel, HttpUrl
from pydantic.fields import FieldInfo

__all__ = [
    "EXAMPLES",
    "EXAMPLE_LABELS",
    "LabelCase",
    "check_family",
    "check_items",
    "shown_count",
]

_KEY = re.compile(r"[a-z][a-z0-9_]{0,63}")
_PROVIDER = re.compile(r"[a-z]+")
_TOOL = re.compile(r"[a-z][a-z0-9_]{2,63}")
_LABEL = re.compile(r"[a-z][a-z0-9_]{0,63}")
#: The one allow-list of a setting's type. A setting may also be a `Literal` of
#: `_LITERAL_TYPES` values, or `Optional` of either. Every other type is refused until it is
#: added here on purpose; `docs/addons.md` lists the same names, and a test holds the two
#: together.
_SETTING_TYPES: Final = (str, int, float, bool, HttpUrl, AnyUrl)
_LITERAL_TYPES: Final = (str, int, float, bool)


def check_family(decl: FamilyDecl) -> list[str]:
    """Every rule the declaration breaks, in a fixed order; empty when it loads.

    The loader refuses a family by this list and no other, so a rule added here is a rule
    the loader refuses by. A family of another interface version gets only that problem: its
    other fields mean what that version says. A frozen dataclass checks no types, so a field
    of the wrong kind is reported before any rule reads it.
    """
    version = _version_problem(decl.api_version)
    if version is not None:
        return [version]
    shape = _shape_problems(decl)
    if shape:
        return shape
    problems: list[str] = []
    if not _KEY.fullmatch(decl.key):
        problems.append(f"family key {decl.key!r} is not lowercase letters, digits and _")
    if not decl.title.strip():
        problems.append("no title")
    if not _PROVIDER.fullmatch(decl.provider):
        problems.append(f"provider {decl.provider!r} is not lowercase letters")
    if not decl.tools:
        problems.append("no tools")
    problems.extend(_tool_problems(decl))
    problems.extend(
        f"label {label!r} is not lowercase letters, digits and _"
        for label in sorted(decl.labels)
        if not _LABEL.fullmatch(label)
    )
    problems.extend(_settings_problems(decl.settings))
    if not callable(decl.make_adapter):
        problems.append("make_adapter cannot be called")
    return problems


def _version_problem(version: object) -> str | None:
    """Why a declared interface version cannot load here, or None."""
    match version:
        case (int() as major, int() as minor) if (
            isinstance(version, tuple)
            and not isinstance(major, bool)
            and not isinstance(minor, bool)
            and major >= 0
            and minor >= 0
        ):
            if major != API_VERSION[0] or minor > API_VERSION[1]:
                return (
                    f"interface {major}.{minor}; this Daimon has {API_VERSION[0]}.{API_VERSION[1]}"
                )
            return None
        case _:
            return f"interface version {version!r} is not two whole numbers of zero or more"


def _shape_problems(decl: FamilyDecl) -> list[str]:
    """Each field the rules read that is not of its declared kind."""
    texts = (("key", decl.key), ("title", decl.title), ("provider", decl.provider))
    problems = [f"{name} is not text" for name, value in texts if not _is(value, str)]
    if not _is(decl.tools, tuple) or not all(_is(tool, ReadTool) for tool in decl.tools):
        problems.append("tools is not a tuple of ReadTool")
    elif not all(_is(tool.name, str) and _is(tool.summary, str) for tool in decl.tools):
        problems.append("a tool's name or summary is not text")
    if not _is(decl.labels, frozenset) or not all(_is(label, str) for label in decl.labels):
        problems.append("labels is not a frozenset of text")
    return problems


def _is(value: object, kind: type) -> bool:
    return isinstance(value, kind)


def _tool_problems(decl: FamilyDecl) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()
    for tool in decl.tools:
        if not _TOOL.fullmatch(tool.name):
            problems.append(
                f"tool name {tool.name!r} is not 3 to 64 lowercase letters, digits and _, "
                "starting with a letter"
            )
        if tool.name in seen:
            problems.append(f"tool {tool.name} is declared twice")
        seen.add(tool.name)
        if not tool.summary.strip():
            problems.append(f"tool {tool.name} has no summary")
        if not _is_model(tool.args):
            problems.append(f"tool {tool.name}'s args is not a Pydantic model")
    return problems


def _settings_problems(settings: object) -> list[str]:
    if settings is None:
        return []
    if not _is_model(settings):
        return ["settings is not a Pydantic model"]
    assert isinstance(settings, type) and issubclass(settings, BaseModel)
    problems: list[str] = []
    for name, spec in settings.model_fields.items():
        if spec.alias or spec.validation_alias or spec.serialization_alias:
            problems.append(f"setting {name} has an alias; a setting goes by its field name")
        elif any(_is_json(part) for part in _metadata(spec)) or not _flat(spec.annotation):
            problems.append(
                f"setting {name} has a type Daimon does not take; a setting is text, a number, "
                "true or false, a web address, one of a fixed list, or left empty"
            )
    return problems


def _flat(annotation: object) -> bool:
    """Whether a setting's type is on the allow-list, or a `Literal` or `Optional` of it."""
    if any(annotation is kind for kind in _SETTING_TYPES):
        return True
    origin: object = get_origin(annotation)
    arguments: tuple[object, ...] = get_args(annotation)
    if origin is Literal:
        return all(type(value) in _LITERAL_TYPES for value in arguments)
    if origin is Union or origin is UnionType:
        kinds = [argument for argument in arguments if argument is not NoneType]
        return len(kinds) == 1 and len(arguments) == 2 and _flat(kinds[0])
    return False


def _metadata(spec: FieldInfo) -> list[object]:
    """What a field's `Annotated` carried; `Json[int]` is an `int` with a `Json` here."""
    return spec.metadata


def _is_json(part: object) -> bool:
    # `Json` is typed as an `Annotated` form, so it is matched by where its marker class lives.
    kind = type(part)
    return kind.__module__ == "pydantic.types" and kind.__qualname__ == "Json"


def _is_model(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, BaseModel)


def check_items(decl: FamilyDecl, items: Sequence[Item]) -> list[str]:
    """Every way a result breaks its shape, labels or bounds; empty when it holds."""
    return _item_problems(decl, items)


def _item_problems(decl: FamilyDecl, items: Sequence[object]) -> list[str]:
    """An adapter's result is not checked when it is made, so an element may not be an Item."""
    problems: list[str] = []
    if len(items) > MAX_FETCHED_ITEMS:
        problems.append(f"{len(items)} items; at most {MAX_FETCHED_ITEMS}")
    for index, item in enumerate(items):
        if not isinstance(item, Item):
            problems.append(f"item {index} is not an Item")
            continue
        problems.extend(f"item {index} {why}" for why in _one_item(decl, item))
    return problems


def shown_count(items: Sequence[Item]) -> int:
    """How many of ``items``, from the first, are shown: at most `MAX_ITEMS`, whose bytes add
    up to at most `MAX_RESULT_BYTES`. The product passes only the items the asker may read."""
    size = 0
    for count, item in enumerate(items[:MAX_ITEMS]):
        size += _bytes(item)
        if size > MAX_RESULT_BYTES:
            return count
    return min(len(items), MAX_ITEMS)


def _one_item(decl: FamilyDecl, item: Item) -> list[str]:
    problems = [
        *_bounded("reference", item.ref, MAX_REF),
        *_bounded("title", item.title, MAX_TITLE),
        *_bounded("text", item.text, MAX_TEXT),
    ]
    if not item.ref:
        problems.append("has no reference")
    owner: object = item.owner
    shared: object = item.shared
    kinds = [
        f"has {what} that is not text"
        for what, value in (("an owner", owner), ("a label", shared))
        if value is not None and not _is(value, str)
    ]
    if kinds:
        return [*problems, *kinds]
    if item.owner is not None and item.shared is not None:
        problems.append("has both an owner and a label")
    elif item.owner is None and item.shared is None:
        problems.append("has neither an owner nor a label")
    elif item.owner is not None and not item.owner:
        problems.append("has an empty owner")
    elif item.owner is not None and any(part.isspace() for part in item.owner):
        problems.append("has an owner with a space in it")
    elif item.shared is not None and item.shared not in decl.labels:
        problems.append(f"has the label {item.shared!r}, which the family does not declare")
    return problems


def _bounded(name: str, value: object, limit: int) -> list[str]:
    """An adapter's item is not validated when it is made, so a field may not even be text."""
    if not isinstance(value, str):
        return [f"has a {name} that is not text"]
    if len(value) > limit:
        return [f"has a {name} of {len(value)} characters; at most {limit}"]
    return []


def _bytes(item: Item) -> int:
    parts: tuple[object, ...] = (item.ref, item.title, item.text, item.owner, item.shared)
    return sum(len(part.encode()) for part in parts if isinstance(part, str))


@dataclass(frozen=True, slots=True)
class LabelCase:
    """One item, who asks, and whether they read it."""

    says: str
    """The rule the case shows, in words."""
    item: Item
    asker: str | None
    """The asker's own account at the tool, or None when they have none linked."""
    asker_groups: frozenset[str]
    """The groups of the workspace's file the asker is in."""
    reads: bool | None
    """True when the asker reads the item, False when they do not, None when it is dropped
    before anyone reads it."""
    groups: Mapping[str, frozenset[str]] = field(
        default_factory=lambda: MappingProxyType({"deals": frozenset({"finance", "legal"})})
    )
    """Each label to the groups the workspace's file names for it."""


#: The labels the cases' family declares.
EXAMPLE_LABELS: Final = frozenset({"deals", "board"})

EXAMPLES: Final[tuple[LabelCase, ...]] = (
    LabelCase(
        "An item with both an owner and a label is dropped.",
        Item("n-1", "plan", "a plan", owner="u-alice", shared="deals"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item with neither an owner nor a label is dropped.",
        Item("n-2", "plan", "a plan"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item with a label the family does not declare is dropped.",
        Item("n-3", "plan", "a plan", shared="secret"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=None,
    ),
    LabelCase(
        "An item is its owner's.",
        Item("n-4", "draft", "alice's draft", owner="u-alice"),
        asker="u-alice",
        asker_groups=frozenset(),
        reads=True,
    ),
    LabelCase(
        "Another account's record is not the asker's, whoever asked for it.",
        Item("n-5", "todo", "bob's todo list", owner="u-bob"),
        asker="u-alice",
        asker_groups=frozenset({"finance"}),
        reads=False,
    ),
    LabelCase(
        "Several groups on a label mean any of them.",
        Item("n-6", "deal sheet", "the deal sheet", shared="deals"),
        asker="u-carol",
        asker_groups=frozenset({"legal"}),
        reads=True,
    ),
    LabelCase(
        "A label is read by no one outside its groups.",
        Item("n-7", "deal sheet", "the deal sheet", shared="deals"),
        asker="u-dan",
        asker_groups=frozenset({"sales"}),
        reads=False,
    ),
    LabelCase(
        "A label that no line of the file maps is read by nobody.",
        Item("n-8", "minutes", "the board's minutes", shared="board"),
        asker="u-alice",
        asker_groups=frozenset({"finance", "legal", "board"}),
        reads=False,
    ),
)
"""The meaning of an item's owner and label, as cases of a family declaring
`EXAMPLE_LABELS`."""
