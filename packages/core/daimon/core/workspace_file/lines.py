"""The file's lines: YAML read into Pydantic models, every line checked, none ignored.

The file holds only what nothing else in Daimon holds: groups of people, and who reads each
add-on's shared results. A line that another setting already holds is refused naming the
command that sets it, and a line not built yet is refused as not supported, so the file
never seems to say something Daimon does not do.
"""

from __future__ import annotations

from collections.abc import Hashable, Mapping
from typing import Annotated, Protocol

import yaml
from daimon.core.ids import InvalidId, PlatformKey
from daimon.core.workspace_file.model import Refused
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    InstanceOf,
    JsonValue,
    TypeAdapter,
    ValidationError,
)
from pydantic_core import ErrorDetails

#: Lines main already has a setting for: one source for each rule.
MOVED: Mapping[str, str] = {
    "staff": "Set staff roles with `daimon tenants access-policy set --internal-role`.",
    "team_rooms": "Mark team rooms with `daimon channels team-room set`.",
    "sealed_rooms": "Set a room's readers with `daimon channels rule set`.",
}
#: Lines of the file's full design that are not built yet.
NOT_YET = ("closed_rooms", "sources", "shared_accounts", "domains")
_GROUP_NOT_YET = ("roles",)
_FAMILY_NOT_YET = ("users",)


def _workspace(value: object) -> PlatformKey:
    if not isinstance(value, str):
        raise ValueError("write the workspace as <platform>:<external id>")
    return PlatformKey.parse(value, kind="workspace")


class _Line(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class GroupLine(_Line):
    """One group: the people in it, each a username or a platform id."""

    people: tuple[str, ...] = ()


class ReaderLine(_Line):
    """Who reads one label of an add-on's shared results, and why."""

    groups: tuple[str, ...]
    why: str


class FamilyLine(_Line):
    """One add-on's tools (a family): the operator's connection for this workspace, its
    namespace, and the groups that read each label of its shared results."""

    key: str
    connection: str
    namespace: str = ""
    readers: Mapping[str, ReaderLine] = Field(default_factory=dict[str, ReaderLine])


class FileLines(_Line):
    """A workspace's file as written."""

    workspace: Annotated[PlatformKey, BeforeValidator(_workspace)]
    parent: Annotated[int | None, Field(strict=True, gt=0)] = None
    revision: Annotated[int | None, Field(strict=True, gt=0)] = None
    groups: Mapping[str, GroupLine] = Field(default_factory=dict[str, GroupLine])
    tool_families: tuple[FamilyLine, ...] = ()


_RAW: TypeAdapter[JsonValue] = TypeAdapter(JsonValue)
_PAIRS: TypeAdapter[list[tuple[yaml.Node, yaml.Node]]] = TypeAdapter(
    list[tuple[InstanceOf[yaml.Node], InstanceOf[yaml.Node]]]
)


class _WrittenTwice(yaml.MarkedYAMLError):
    """A key written a second time in one mapping, at its second line."""

    def __init__(self, key: str, mark: yaml.Mark | None) -> None:
        super().__init__(problem=f"{key} is written twice", problem_mark=mark)
        self.key = key


class _Node(Protocol):
    """What the duplicate check reads of a YAML node; PyYAML types both as `Any`."""

    @property
    def value(self) -> object: ...
    @property
    def start_mark(self) -> object: ...


def _text(node: _Node) -> str | None:
    return node.value if isinstance(node.value, str) else None


def _mark(node: _Node) -> yaml.Mark | None:
    return node.start_mark if isinstance(node.start_mark, yaml.Mark) else None


def _pairs(node: _Node) -> list[tuple[yaml.Node, yaml.Node]]:
    return _PAIRS.validate_python(node.value)


class _UniqueKeys(yaml.SafeLoader):
    """The safe loader, refusing a key written twice in one mapping at any level: PyYAML
    would keep the last one and drop the first without a word."""

    def construct_mapping(
        self, node: yaml.MappingNode, deep: bool = False
    ) -> dict[Hashable, object]:
        seen: set[str] = set()
        for key, _ in _pairs(node):
            name = _text(key)
            if name is None:
                continue
            if name in seen:
                raise _WrittenTwice(name, _mark(key))
            seen.add(name)
        return super().construct_mapping(node, deep)


def _load(text: str) -> JsonValue:
    """The file's YAML as plain values; raises `yaml.YAMLError`, or `ValidationError` for a
    value that is not JSON."""
    return _RAW.validate_python(yaml.load(text, Loader=_UniqueKeys))


def _yaml_sentence(exc: yaml.YAMLError) -> str:
    """One sentence on why the text is not the file's YAML, naming its line."""
    mark = exc.problem_mark if isinstance(exc, yaml.MarkedYAMLError) else None
    where = "The file" if mark is None else f"Line {mark.line + 1}"
    if isinstance(exc, _WrittenTwice):
        return f"{where} writes {exc.key} a second time in one mapping."
    problem = exc.problem if isinstance(exc, yaml.MarkedYAMLError) else None
    said = " ".join((problem or "it cannot be read").split()).rstrip(".")
    return f"{where} is not valid YAML: {said}."


def _set_aside(raw: Mapping[str, JsonValue]) -> tuple[dict[str, JsonValue], list[str]]:
    """The file without the lines it does not hold, so the models report only what else is
    wrong, and a sentence for each line set aside: moved lines, then lines not built yet,
    then the unbuilt lines inside a group or a family."""
    moved = [f"{line}: {MOVED[line]}" for line in raw if line in MOVED]
    not_yet = [f"{line} is not supported yet." for line in raw if line in NOT_YET]
    inner: list[str] = []

    def without(where: str, value: JsonValue, unbuilt: tuple[str, ...]) -> JsonValue:
        if not isinstance(value, dict):
            return value
        inner.extend(f"{where}.{line} is not supported yet." for line in value if line in unbuilt)
        return {line: v for line, v in value.items() if line not in unbuilt}

    kept = {line: v for line, v in raw.items() if line not in MOVED and line not in NOT_YET}
    groups = kept.get("groups")
    if isinstance(groups, dict):
        kept["groups"] = {
            name: without(f"groups.{name}", group, _GROUP_NOT_YET) for name, group in groups.items()
        }
    families = kept.get("tool_families")
    if isinstance(families, list):
        kept["tool_families"] = [
            without(f"tool_families.{_family_name(family, at)}", family, _FAMILY_NOT_YET)
            for at, family in enumerate(families)
        ]
    return kept, moved + not_yet + inner


def _family_name(family: JsonValue, at: int) -> str:
    """How a refusal names a family: its key, or its place in the list when it has none."""
    key = family.get("key") if isinstance(family, dict) else None
    return key if isinstance(key, str) else str(at)


def _sentence(error: ErrorDetails) -> str:
    where = ".".join(str(part) for part in error["loc"]) or "the file"
    if error["type"] == "extra_forbidden":
        return f"{where} is not a line this file knows."
    if error["type"] == "missing":
        return f"{where} is missing."
    return f"{where}: {error['msg'].removeprefix('Value error, ')}."


def _checked(lines: FileLines) -> list[str]:
    """What the models cannot see: names that must be unique, set or defined."""
    said: list[str] = []
    for name, group in lines.groups.items():
        if not name.strip():
            said.append("A group needs a name.")
        said += [
            f"groups.{name} has an empty name in people." for p in group.people if not p.strip()
        ]
    seen: set[str] = set()
    for family in lines.tool_families:
        if not family.key or ":" in family.key:
            said.append(f"tool_families: {family.key!r} is not a family key (no ':', not empty).")
        if family.key in seen:
            said.append(f"tool_families names {family.key} twice.")
        seen.add(family.key)
        if not family.connection.strip():
            said.append(f"tool_families.{family.key} needs a connection.")
        for label, reader in family.readers.items():
            said += [
                f"{label} in {family.key} is read by {group}, a group this file does not define."
                for group in reader.groups
                if group not in lines.groups
            ]
    return said


def read_lines(text: str) -> FileLines | Refused:
    """The file `text` writes, or every sentence on what is wrong with it."""
    try:
        raw = _load(text)
    except yaml.YAMLError as exc:
        return Refused((_yaml_sentence(exc),))
    except ValidationError:
        return Refused(("The file holds a value that is not text, a number, a list or a mapping.",))
    if not isinstance(raw, dict):
        return Refused(("The file is a mapping of lines, starting with `workspace:`.",))
    kept, said = _set_aside(raw)
    try:
        lines = FileLines.model_validate(kept)
    except ValidationError as exc:
        return Refused((*said, *(_sentence(error) for error in exc.errors())))
    said += _checked(lines)
    return Refused(tuple(said)) if said else lines


def workspace_of(text: str) -> PlatformKey | None:
    """The workspace a file names, when it names one that parses; for a command that says
    whether anything reads the file even when the file is refused."""
    try:
        raw = _load(text)
    except (yaml.YAMLError, ValidationError):
        return None
    line = raw.get("workspace") if isinstance(raw, dict) else None
    try:
        return PlatformKey.parse(line, kind="workspace") if isinstance(line, str) else None
    except InvalidId:
        return None


def canonical(lines: FileLines) -> dict[str, JsonValue]:
    """The file as plain values in one order: what a revision stores as its body and what the
    digest reads. Names stay as written; they are display text."""
    return {
        "workspace": lines.workspace.key(),
        "parent": lines.parent,
        "revision": lines.revision,
        "groups": {
            name: {"people": list(lines.groups[name].people)} for name in sorted(lines.groups)
        },
        "tool_families": [
            {
                "key": family.key,
                "connection": family.connection,
                "namespace": family.namespace,
                "readers": {
                    label: {
                        "groups": list(family.readers[label].groups),
                        "why": family.readers[label].why,
                    }
                    for label in sorted(family.readers)
                },
            }
            for family in sorted(lines.tool_families, key=lambda f: f.key)
        ],
    }
