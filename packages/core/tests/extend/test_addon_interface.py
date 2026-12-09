"""The add-on interface is pinned to its version.

A private add-on is built against one `API_VERSION`. Its public names, their fields with
their types and defaults, the signatures of its functions and its limits are pinned here for
that version, so a change to any of them with no version change fails. A change bumps
`API_VERSION` (a new minor for an addition an older add-on still loads with, a new major
otherwise) and adds the new version's pin below; the old pin stays, as the record of what
add-ons built against it saw.
"""

from __future__ import annotations

import dataclasses
import inspect
from collections.abc import Callable

import daimon.core.extend as extend
import daimon.core.extend.conformance as conformance
import daimon.core.extend.decl as decl_module
import daimon.core.ids
import pydantic
import pytest

Shape = dict[str, str]

PINS: dict[tuple[int, int], Shape] = {
    (1, 0): {
        "API_VERSION": "(1, 0)",
        "CALL_SECONDS": "10.0",
        "GROUP": "'daimon.addons'",
        "MAX_ITEMS": "50",
        "MAX_REF": "200",
        "MAX_RESULT_BYTES": "65536",
        "MAX_TEXT": "4000",
        "MAX_TITLE": "200",
        "Adapter": "protocol; read(self, tool: 'str', call: 'ReadCall') -> 'Sequence[Item]'",
        "BaseModel": "pydantic.main.BaseModel",
        "Binding": "frozen; tenant_id: TenantId; connection: str; provider: str; "
        "namespace: str = ''; settings: BaseModel | None = None",
        "FamilyDecl": "frozen; key: str; title: str; provider: str; "
        "api_version: tuple[int, int]; tools: tuple[ReadTool, ...]; labels: frozenset[str]; "
        "make_adapter: Callable[[Binding], Adapter]; settings: type[BaseModel] | None = None",
        "Item": "frozen; ref: str; title: str; text: str; owner: str | None = None; "
        "shared: str | None = None",
        "Loaded": "frozen; families: tuple[FamilyDecl, ...] = (); "
        "refusals: tuple[Refusal, ...] = (); owners: Mapping[str, str] = <factory>",
        "ReadCall": "frozen; args: BaseModel; subject: str | None; in_dm: bool",
        "ReadTool": "frozen; name: str; summary: str; args: type[BaseModel]",
        "Refusal": "frozen; source: str; why: str",
        "TenantId": "daimon.core.ids.TenantId",
        "installed": "() -> 'Loaded'",
        "load": "(reserved: 'Iterable[str]', found: 'Sequence[EntryPoint] | None' = None) "
        "-> 'Loaded'",
        "conformance.EXAMPLES": "tuple of 8 LabelCase",
        "conformance.EXAMPLE_LABELS": "frozenset({'board', 'deals'})",
        "conformance.LabelCase": "frozen; says: str; item: Item; asker: str | None; "
        "asker_groups: frozenset[str]; reads: bool | None; "
        "groups: Mapping[str, frozenset[str]] = <factory>",
        "conformance.check_family": "(decl: 'FamilyDecl') -> 'list[str]'",
        "conformance.check_items": "(decl: 'FamilyDecl', items: 'Sequence[Item]') -> 'list[str]'",
    },
}

#: The re-exports, by where they come from.
REEXPORTS = {"BaseModel": pydantic.BaseModel, "TenantId": daimon.core.ids.TenantId}


def _describe(value: object) -> str:
    if value is pydantic.BaseModel or value is daimon.core.ids.TenantId:
        return f"{getattr(value, '__module__', '')}.{getattr(value, '__name__', '')}"
    if isinstance(value, type) and dataclasses.is_dataclass(value):
        return _dataclass(value)
    if isinstance(value, type) and getattr(value, "_is_protocol", False):
        return _protocol(value)
    if callable(value):
        return str(inspect.signature(value))
    if isinstance(value, tuple) and value and dataclasses.is_dataclass(value[0]):
        return f"tuple of {len(value)} {type(value[0]).__name__}"
    if isinstance(value, frozenset):
        return f"frozenset({sorted(value)!r})".replace("[", "{").replace("]", "}")
    return repr(value)


def _dataclass(cls: type) -> str:
    params = vars(cls)["__dataclass_params__"]
    parts = ["frozen" if params.frozen else "mutable"]
    for field in dataclasses.fields(cls):
        part = f"{field.name}: {field.type}"
        if field.default is not dataclasses.MISSING:
            part += f" = {field.default!r}"
        elif field.default_factory is not dataclasses.MISSING:
            part += " = <factory>"
        parts.append(part)
    return "; ".join(parts)


def _protocol(cls: type) -> str:
    methods = (
        f"{name}{inspect.signature(member)}"
        for name, member in vars(cls).items()
        if inspect.isfunction(member) and not name.startswith("_")
    )
    return "; ".join(("protocol", *methods))


def _addon_names() -> set[str]:
    """The package's public names that are not Daimon's own tools' declaration."""
    decl = {n for n in extend.__all__ if getattr(decl_module, n, None) is getattr(extend, n)}
    return set(extend.__all__) - decl


def shape() -> Shape:
    found = {name: _describe(getattr(extend, name)) for name in _addon_names()}
    found |= {f"conformance.{n}": _describe(getattr(conformance, n)) for n in conformance.__all__}
    return found


def test_the_interface_is_what_its_version_pins() -> None:
    version = extend.API_VERSION
    assert version in PINS, (
        f"API_VERSION {version} has no pin: add PINS[{version}] = the shape it now has"
    )
    assert shape() == PINS[version], (
        f"the add-on interface changed with no version change: bump API_VERSION from "
        f"{version} and pin the new shape under it"
    )


def test_every_public_name_is_the_tools_declaration_or_the_pinned_interface() -> None:
    pinned = {name for name in PINS[max(PINS)] if not name.startswith("conformance.")}
    assert _addon_names() == pinned


@pytest.mark.parametrize("name", sorted(REEXPORTS))
def test_the_package_re_exports_what_an_add_on_needs_from_elsewhere(name: str) -> None:
    assert getattr(extend, name) is REEXPORTS[name]
    assert name in extend.__all__


@pytest.mark.parametrize(
    "loaded",
    [extend.Loaded(), extend.Loaded(owners={"find_notes": "notes"})],
    ids=["default", "given-a-dict"],
)
def test_the_tools_a_loaded_result_owns_cannot_be_changed(loaded: extend.Loaded) -> None:
    with pytest.raises(TypeError):
        loaded.owners["find_other"] = "other"  # type: ignore[index]


@pytest.mark.parametrize(
    "make",
    [
        lambda: extend.Item("r", "t", "x", owner="u"),
        lambda: extend.Refusal("dist:name", "why"),
        lambda: extend.Loaded(),
    ],
    ids=["Item", "Refusal", "Loaded"],
)
def test_the_interface_values_cannot_be_changed_once_made(make: Callable[[], object]) -> None:
    value = make()
    assert dataclasses.is_dataclass(value)
    for field in dataclasses.fields(value):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(value, field.name, None)
