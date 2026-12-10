"""A made-up notes tool, added to Daimon as an add-on with one read tool, `find_notes`.

It holds no credential and calls nothing outside the process: each endpoint names a fixed
set of notes kept here. It imports nothing of Daimon's but `daimon.core.extend`.

Whose a note is comes from the note's own record, never from who asked: a personal note
names its owner's account, and the shared deal sheet carries the label `deals`. The adapter
returns the asker's own notes and the shared ones, and reads its endpoint only from the
binding the product chose for the workspace.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping

from daimon.core.extend import (
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
    ReadTool,
)
from pydantic import ConfigDict, Field

#: The notes behind each endpoint. Both hold the same accounts and labels, with different
#: words, so two workspaces bound to different endpoints read different data.
NOTES: Mapping[str, tuple[Item, ...]] = {
    "notes://demo": (
        Item("n-1", "draft plan", "Alice's draft plan for the quarter.", owner="u-alice"),
        Item("n-2", "todo list", "Bob's todo list for the week.", owner="u-bob"),
        Item("n-3", "deal sheet", "The deal sheet the finance team keeps.", shared="deals"),
    ),
    "notes://demo-2": (
        Item("m-1", "draft budget", "Alice's draft budget.", owner="u-alice"),
        Item("m-2", "reading list", "Bob's reading list.", owner="u-bob"),
        Item("m-3", "price list", "The price list the finance team keeps.", shared="deals"),
    ),
}


class NotesSearch(BaseModel):
    """The arguments of `find_notes`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    query: str = Field(
        default="",
        max_length=200,
        description="Words to look for in a note's title or text. Empty finds every note.",
    )


class NotesSettings(BaseModel):
    """What an operator gives one binding of the notes tool."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    endpoint: str = Field(description="Which made-up notes service to read, such as notes://demo.")
    delay_seconds: float = Field(
        default=0.0, ge=0.0, le=30.0, description="How long each read waits, to show a slow tool."
    )


class NotesUnavailable(LookupError):
    """The endpoint names no notes service."""


class NotesAdapter:
    """Reads the notes behind the binding's endpoint."""

    def __init__(self, binding: Binding) -> None:
        if not isinstance(binding.settings, NotesSettings):
            raise NotesUnavailable("the notes tool has no endpoint for this workspace")
        self._settings = binding.settings

    async def read(self, tool: str, call: ReadCall) -> list[Item]:
        if tool != "find_notes" or not isinstance(call.args, NotesSearch):
            raise LookupError(f"the notes tool has no tool {tool!r}")
        notes = NOTES.get(self._settings.endpoint)
        if notes is None:
            raise NotesUnavailable(f"no notes service at {self._settings.endpoint!r}")
        if self._settings.delay_seconds:
            await asyncio.sleep(self._settings.delay_seconds)
        words = call.args.query.casefold()
        mine = {call.subject} if call.subject is not None else set[str]()
        return [
            note
            for note in notes
            if (note.shared is not None or note.owner in mine)
            and (words in note.title.casefold() or words in note.text.casefold())
        ]


FAMILY = FamilyDecl(
    key="notes",
    title="notes",
    provider="notes",
    api_version=(1, 0),  # the interface version this add-on was built against
    tools=(ReadTool("find_notes", "Find the notes the person asking may read.", NotesSearch),),
    labels=frozenset({"deals"}),
    make_adapter=NotesAdapter,
    settings=NotesSettings,
)
