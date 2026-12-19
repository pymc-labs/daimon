"""Read and validate the source system's account-link export.

    {"identities": [{"person": "<person id>", "provider": "discord", "workspace": "",
                     "subject": "<the id at the provider>"}]}

`workspace` is the chat server's id, or empty for an id that holds on every server.

A file's content is never printed back. A message about a bad entry names it by its
position (`identities[3]: subject`). Output identifies chat users by numeric id when
available and other entries by row position.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

from daimon.adapters.cli.commands.cutover.names import tool_name

NUMBER: Final = re.compile(r"[1-9][0-9]{0,19}")
"""A numeric id as one writes it: no sign, no leading zero, no space."""


def numeric(value: str) -> bool:
    return NUMBER.fullmatch(value) is not None


class ExportError(ValueError):
    """The export is not as its importer describes; the message names the bad entry by its
    position, never by its content."""


def read(path: Path) -> object:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ExportError(f"{path}: cannot read the export: {type(exc).__name__}") from exc


def rows(doc: object, key: str) -> list[Mapping[str, object]]:
    if not isinstance(doc, dict):
        raise ExportError("give a JSON object.")
    found = cast(dict[str, object], doc).get(key)
    if not isinstance(found, list):
        raise ExportError(f"{key}: give a JSON list.")
    for i, row in enumerate(cast(list[object], found)):
        if not isinstance(row, dict):
            raise ExportError(f"{key}[{i}]: give a JSON object.")
    return cast(list[Mapping[str, object]], found)


def ident(entry: str, row: Mapping[str, object], key: str, *, empty: bool = False) -> str:
    """An identifier that is compared, never printed: a string of at most 200 characters
    with no space or control character, or empty when `empty`."""
    value = row.get(key)
    if empty and value == "":
        return ""
    if (
        not isinstance(value, str)
        or not 0 < len(value) <= 200
        or not value.isprintable()
        or (any(c.isspace() for c in value))
    ):
        raise ExportError(f"{entry}: {key}: not an identifier.")
    return value


def kind(entry: str, row: Mapping[str, object], key: str) -> str:
    """A provider's or a link kind's name: printed, so it must have a tool name's shape."""
    value = row.get(key)
    if not tool_name(value) or "-" in cast(str, value):
        raise ExportError(f"{entry}: {key}: not a provider name.")
    return cast(str, value)


@dataclass(frozen=True)
class Identity:
    person: str
    provider: str
    workspace: str
    subject: str
    position: int = 0

    def shown(self) -> str:
        """How output names it: the chat user's number, else the row's position."""
        return self.subject if numeric(self.subject) else f"identities[{self.position}]"


def identities(doc: object) -> list[Identity]:
    """The export's identities, checked strictly; identical rows once."""
    out: dict[tuple[str, str, str, str], Identity] = {}
    for i, row in enumerate(rows(doc, "identities")):
        entry = f"identities[{i}]"
        key = (
            ident(entry, row, "person"),
            kind(entry, row, "provider"),
            ident(entry, row, "workspace", empty=True),
            ident(entry, row, "subject"),
        )
        out.setdefault(key, Identity(*key, position=i))
    return list(out.values())
