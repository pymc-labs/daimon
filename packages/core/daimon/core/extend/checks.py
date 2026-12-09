"""The rules of a family's declaration and of an adapter's result, each written once.

The loader refuses a family by `family_problems`, and `conformance.check_family` reports the
same list, so an add-on's own tests and the loader never disagree. `item_problems` is the one
check of a result's shape, labels and bounds behind `conformance.check_items`.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from daimon.core.extend.addons import (
    API_VERSION,
    MAX_ITEMS,
    MAX_REF,
    MAX_RESULT_BYTES,
    MAX_TEXT,
    MAX_TITLE,
    FamilyDecl,
    Item,
)
from pydantic import BaseModel, SecretBytes, SecretStr

_KEY = re.compile(r"[a-z][a-z0-9_]{0,63}")
_PROVIDER = re.compile(r"[a-z]+")
_TOOL = re.compile(r"[a-z][a-z0-9_]{2,63}")
_LABEL = re.compile(r"[a-z][a-z0-9_]{0,63}")
_SECRETS = (SecretStr, SecretBytes)


def version_problem(version: object) -> str | None:
    """Why a declared interface version cannot load here, or None."""
    match version:
        case (int() as major, int() as minor) if isinstance(version, tuple):
            if major != API_VERSION[0] or minor > API_VERSION[1]:
                return (
                    f"interface {major}.{minor}; this Daimon has {API_VERSION[0]}.{API_VERSION[1]}"
                )
            return None
        case _:
            return f"interface version {version!r} is not two whole numbers"


def family_problems(decl: FamilyDecl) -> list[str]:
    """Every rule the declaration breaks, in a fixed order; empty when it holds.

    A family of another interface version gets only that problem: its other fields mean what
    that version says.
    """
    version = version_problem(decl.api_version)
    if version is not None:
        return [version]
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
    return [
        f"setting {name} is a secret; a binding holds no secret"
        for name, spec in settings.model_fields.items()
        if spec.annotation in _SECRETS
    ]


def _is_model(value: object) -> bool:
    return isinstance(value, type) and issubclass(value, BaseModel)


def item_problems(decl: FamilyDecl, items: Sequence[object]) -> list[str]:
    """Every way a result breaks its shape, labels or bounds; empty when it holds."""
    problems: list[str] = []
    if len(items) > MAX_ITEMS:
        problems.append(f"{len(items)} items; at most {MAX_ITEMS}")
    size = 0
    for index, item in enumerate(items):
        if not isinstance(item, Item):
            problems.append(f"item {index} is not an Item")
            continue
        problems.extend(f"item {index} {why}" for why in _one_item(decl, item))
        size += _bytes(item)
    if size > MAX_RESULT_BYTES:
        problems.append(f"{size} bytes; at most {MAX_RESULT_BYTES}")
    return problems


def _one_item(decl: FamilyDecl, item: Item) -> list[str]:
    problems = [
        *_bounded("reference", item.ref, MAX_REF),
        *_bounded("title", item.title, MAX_TITLE),
        *_bounded("text", item.text, MAX_TEXT),
    ]
    if not item.ref:
        problems.append("has no reference")
    if item.owner is not None and item.shared is not None:
        problems.append("has both an owner and a label")
    elif item.owner is None and item.shared is None:
        problems.append("has neither an owner nor a label")
    elif item.owner is not None and not item.owner:
        problems.append("has an empty owner")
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
