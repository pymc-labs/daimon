"""A page's shared data: JSON documents in named collections, Firestore-shaped.

Collections starting with `_` are Daimon's own and a page cannot reach them. Tools read
and delete `_events` but never write it; `_notes/<account id>` holds review links the shell
shows that one account, which that account's own tools write but never read; the rest
(`_feed`) are private collections, read and written by those who manage the page.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Mapping, Sequence
from typing import Annotated, Final, Literal
from urllib.parse import urlsplit

from daimon.core.artifact_pages.model import ArtifactError, has_json_nul
from daimon.core.config import ArtifactPagesSettings
from daimon.core.stores.domain import ArtifactUsage, CollectionRule
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    ValidationError,
    field_validator,
)

_COLLECTION: Final = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_DOC_ID: Final = re.compile(r"[A-Za-z0-9_.:-]{1,128}\Z")
_FIELD: Final = re.compile(r"[A-Za-z0-9_]{1,64}\Z")
SERVER_PREFIX: Final = "_"
EVENTS_COLLECTION: Final = "_events"
NOTES_COLLECTION: Final = "_notes"
MAX_RULES: Final = 50
MAX_BATCH: Final = 500
MAX_NOTE_ITEMS: Final = 500
ANYONE: Final = CollectionRule()


class DocumentWrite(BaseModel):
    """`set` replaces or creates; `merge` replaces top-level fields of what is there;
    `update` merges into a document that must exist."""

    model_config = ConfigDict(frozen=True)

    mode: Literal["set", "merge", "update"] = "set"
    data: dict[str, JsonValue]


class BatchWrite(BaseModel):
    """One write of `artifact_db_write(writes=[...])`; `data` None deletes."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    collection: str
    doc_id: str
    data: dict[str, JsonValue] | None = None
    mode: Literal["set", "merge", "update"] = "set"


_Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]


class NoteItem(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    text: _Text
    url: Annotated[str, StringConstraints(max_length=2000)]

    @field_validator("url")
    @classmethod
    def _https(cls, url: str) -> str:
        if urlsplit(url).scheme != "https" or not urlsplit(url).netloc:
            raise ValueError("a note's links are https")
        return url


class Note(BaseModel):
    """`_notes/<account id>`: links for that account, shown by the shell above the page."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
    items: list[NoteItem] = Field(max_length=MAX_NOTE_ITEMS)


def check_note(doc_id: str, data: Mapping[str, JsonValue], *, writer: uuid.UUID | None) -> Note:
    """A note's id is its reader's account id, and only that account writes it; its links
    are https."""
    if doc_id != str(writer):
        raise ArtifactError("forbidden", "A note is written for your own account only.")
    try:
        uuid.UUID(doc_id)
        note = Note.model_validate(data)
    except (ValueError, ValidationError) as exc:
        raise ArtifactError(
            "invalid",
            f"A note is _notes/<account id> = {{title, items: [{{text, url}}]}}: at most "
            f"{MAX_NOTE_ITEMS} items, each linking to an https address.",
        ) from exc
    return note


class ListQuery(BaseModel):
    """One collection, ordered by one top-level field (documents without it last), else
    by creation time if `by_creation`, else by id; at most `limit`. `after` is the last
    id of the previous page, for id order only. `created_by` keeps only that account's."""

    model_config = ConfigDict(frozen=True)

    collection: str
    order_by: str | None = None
    descending: bool = False
    by_creation: bool = False
    limit: int
    after: str | None = None
    created_by: uuid.UUID | None = None


def check_collection(name: str) -> str:
    if _COLLECTION.match(name) is None:
        raise ArtifactError("invalid", f"Invalid collection {name!r}: 1-64 of A-Z a-z 0-9 _ -.")
    return name


def check_doc_id(doc_id: str) -> str:
    if _DOC_ID.match(doc_id) is None:
        raise ArtifactError(
            "invalid", f"Invalid document id {doc_id!r}: 1-128 of A-Z a-z 0-9 _ . : -."
        )
    return doc_id


def check_page_collection(name: str) -> str:
    """What a page's own code may read: none of Daimon's collections."""
    if check_collection(name).startswith(SERVER_PREFIX):
        raise ArtifactError(
            "forbidden", f"{name} is Daimon's; a page's collections cannot start with _."
        )
    return name


def check_writable_collection(name: str, *, private: bool = False) -> str:
    """What anyone but the server may write: none of Daimon's collections, except the
    private ones and `_notes` when `private` (a manager's tools)."""
    if check_collection(name).startswith(SERVER_PREFIX) and (
        not private or name == EVENTS_COLLECTION
    ):
        raise ArtifactError("forbidden", f"{name} is written by Daimon only.")
    return name


def check_tool_read(name: str, *, manager: bool) -> str:
    """What tools may read: `_events` and the page's own collections for anyone they act
    for; private collections only for a manager; `_notes` never (only its reader sees it)."""
    private = check_collection(name).startswith(SERVER_PREFIX) and name != EVENTS_COLLECTION
    if name == NOTES_COLLECTION or (private and not manager):
        raise ArtifactError("forbidden", f"{name} is not readable here.")
    return name


def check_batch(writes: Sequence[BatchWrite]) -> None:
    if not 1 <= len(writes) <= MAX_BATCH:
        raise ArtifactError("invalid", f"A batch is 1-{MAX_BATCH} writes.")


def apply_write(
    write: DocumentWrite, existing: dict[str, JsonValue] | None
) -> dict[str, JsonValue]:
    """The document after the write, as Firestore does it."""
    if write.mode == "set":
        return write.data
    if existing is None and write.mode == "update":
        raise ArtifactError("not_found", "No such document to update; use set to create it.")
    return {**(existing or {}), **write.data}


def measure(data: JsonValue, limit: int) -> int:
    """A document's stored size; refuses one over `limit` bytes or holding a NUL."""
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    if has_json_nul(text):
        raise ArtifactError("invalid", "Documents cannot hold the NUL character (\\u0000).")
    size = len(text.encode())
    if size > limit:
        raise ArtifactError("too_large", f"The document is {size:,} bytes; the limit is {limit:,}.")
    return size


def check_capacity(
    usage: ArtifactUsage,
    *,
    new_size: int,
    replaced_size: int | None,
    scale: int,
    limits: ArtifactPagesSettings,
) -> None:
    """`replaced_size` is the stored size of the document being overwritten, if any."""
    documents = usage.documents + (1 if replaced_size is None else 0)
    size = usage.bytes - (replaced_size or 0) + new_size
    most, most_bytes = limits.documents * scale, limits.data_bytes * scale
    if documents > most:
        raise ArtifactError(
            "too_large", f"The page holds at most {most:,} documents; delete some first."
        )
    if size > most_bytes:
        raise ArtifactError(
            "too_large", f"The page's data would be {size:,} bytes; the limit is {most_bytes:,}."
        )


def build_list_query(
    collection: str,
    *,
    order_by: str | None = None,
    descending: bool = False,
    limit: int | None = None,
    after: str | None = None,
    by_creation: bool = False,
    limits: ArtifactPagesSettings,
) -> ListQuery:
    if order_by is not None and _FIELD.match(order_by) is None:
        raise ArtifactError("invalid", f"orderBy takes one top-level field name, not {order_by!r}.")
    most = limits.list_documents
    size = most if limit is None else limit
    if not 1 <= size <= most:
        raise ArtifactError("invalid", f"limit must be 1-{most}.")
    if after is not None and (order_by is not None or by_creation):
        raise ArtifactError("invalid", "A cursor pages through id order only.")
    return ListQuery(
        collection=check_collection(collection),
        order_by=order_by,
        descending=descending,
        by_creation=by_creation,
        limit=size,
        after=None if after is None else check_doc_id(after),
    )


def check_list_size(size: int, limits: ArtifactPagesSettings) -> None:
    """Bounds one list reply, which every `onSnapshot` refetches on each change."""
    if size > limits.list_bytes:
        raise ArtifactError(
            "too_large",
            f"This list is {size:,} bytes; the limit is {limits.list_bytes:,}. "
            "Use a smaller limit.",
        )


def check_rules(rules: Mapping[str, CollectionRule]) -> None:
    if len(rules) > MAX_RULES:
        raise ArtifactError("invalid", f"At most {MAX_RULES} collection rules per page.")
    for name in rules:
        check_page_collection(name)


def rule_of(rules: Mapping[str, CollectionRule], collection: str) -> CollectionRule:
    return rules.get(collection, ANYONE)


def may_read(rule: CollectionRule, created_by: uuid.UUID | None, viewer: uuid.UUID | None) -> bool:
    """Whether a viewer may read a document; an anonymous one has none of their own."""
    return rule.read == "all" or (viewer is not None and created_by == viewer)


def check_write(
    rule: CollectionRule, *, exists: bool, created_by: uuid.UUID | None, viewer: uuid.UUID | None
) -> None:
    """A viewer's set, add or delete under the collection's rule; refused as `not_allowed`."""
    if rule.write == "all":
        return
    if rule.write == "none":
        raise ArtifactError("not_allowed", "This collection is read-only for viewers.")
    if viewer is None or (exists and created_by != viewer):
        raise ArtifactError("not_allowed", "Viewers can change only their own documents here.")
