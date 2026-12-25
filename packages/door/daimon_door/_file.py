"""What a server tells Daimon about one file, beside its answer and never inside it."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, cast

from daimon_door._document import FILE_ID
from daimon_door._json import JsonValue

FILE_KEY: Final = "daimon/file"
_KINDS: Final = ("document", "spreadsheet", "presentation")


@dataclass(frozen=True, slots=True)
class FileFacts:
    """One file as its owner's service named it. `owner` is null where the service names none."""

    id: str
    kind: Literal["document", "spreadsheet", "presentation"]
    title: str
    can_edit: bool
    owner: str | None = None

    def __post_init__(self) -> None:
        if type(self.id) is not str or FILE_ID.fullmatch(self.id) is None:
            raise ValueError("a file's id is not one")
        if type(self.kind) is not str or self.kind not in _KINDS:
            raise ValueError("a file's kind is not known")
        if type(self.title) is not str or len(self.title) > 1_000:
            raise ValueError("a file's title is not a short string")
        if self.owner is not None and (type(self.owner) is not str or len(self.owner) > 320):
            raise ValueError("a file's owner is not a short string or null")
        if type(self.can_edit) is not bool:
            raise ValueError("can_edit is not true or false")

    def meta(self) -> dict[str, JsonValue]:
        """The member of a result's `_meta`."""
        return {
            FILE_KEY: {
                "v": 1,
                "id": self.id,
                "kind": self.kind,
                "title": self.title,
                "can_edit": self.can_edit,
                "owner": self.owner,
            }
        }


def read_file_facts(meta: object) -> FileFacts | None:
    """The file a result's `_meta` names; None when it names none, or not exactly this shape."""
    found = cast("Mapping[str, object]", meta).get(FILE_KEY) if isinstance(meta, Mapping) else None
    if not isinstance(found, dict):
        return None
    fields = cast("dict[str, object]", found)
    if fields.keys() != {"v", "id", "kind", "title", "can_edit", "owner"}:
        return None
    if type(fields["v"]) is not int or fields["v"] != 1:
        return None
    try:
        return FileFacts(
            cast("str", fields["id"]),
            cast("Literal['document', 'spreadsheet', 'presentation']", fields["kind"]),
            cast("str", fields["title"]),
            cast("bool", fields["can_edit"]),
            cast("str | None", fields["owner"]),
        )
    except ValueError:
        return None
