"""One line that says exactly what a change to company data does, for a person's own app.

Built from the receiver's reviewed card words and the stored arguments, never from the agent's
words, in the card's own order. A value stands in plain brackets and a bracket inside it is
escaped, so no value can pass for another field. What the line shortens or counts it says so, and
`details` then holds every value whole. When it still does not fit, the change is refused.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Final, cast

from daimon.core.config import DoorCard
from daimon.core.door_write_face import CardValue, Unshowable, card_values

LINE_CHARS: Final = 400
WHOLE_CHARS: Final = 4_000
MAX_ENTRIES: Final = 50
_VALUE_CHARS: Final = 80
_CUT_CHARS: Final = 40
_PINNED_OLD: Final = ("was.title", "was.start", "was.description")


@dataclass(frozen=True, slots=True)
class ChangeWords:
    change: str
    details: str | None


class NotShowable(Exception):
    """Why this change can't be confirmed from an app, in plain words."""


def _escaped(text: str) -> str:
    return text.replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]")


def _whole(value: CardValue) -> str:
    """Only text stands in brackets, so [none] is the word and none is no value."""
    _, label, shown, text = value
    if text:
        shown = f"[{_escaped(shown)}]" if shown else "none"
    return f"{label}: {shown}"


def _short(value: CardValue) -> str:
    _, label, shown, _ = value
    if len(shown) <= _VALUE_CHARS and "\n" not in shown and "\t" not in shown:
        return _whole(value)
    start = _escaped(shown[:_CUT_CHARS]).replace("\n", r"\n").replace("\t", r"\t")
    return f"{label}: {len(shown):,} characters, starts [{start}...], all in details"


def _lists(arguments: object) -> dict[str, int]:
    """How many entries each list holds, by its path."""
    found: dict[str, int] = {}

    def visit(value: object, path: str) -> None:
        if isinstance(value, dict):
            for key, inner in cast("dict[str, object]", value).items():
                visit(inner, f"{path}.{key}" if path else key)
        elif isinstance(value, list):
            entries = cast("list[object]", value)
            found[path] = max(found.get(path, 0), len(entries))
            for inner in entries:
                visit(inner, f"{path}[]")

    visit(arguments, "")
    return found


def _parts(
    card: DoorCard,
    values: list[CardValue],
    given: frozenset[str],
    counts: dict[str, int],
    step: int,
) -> list[str]:
    """Step 0 says all; 1 counts the lists; 2 also leaves out old values nobody changes."""
    labels = dict(card.fields)
    said: list[str] = []
    counted: set[str] = set()
    left_out = False
    for value in values:
        path = value[0]
        root = path.partition("[]")[0]
        old = root.startswith("was.") and root.removeprefix("was.") not in given
        if step > 1 and old and root not in _PINNED_OLD:
            left_out = True
            continue
        if step and counts.get(root):
            if root not in counted:
                counted.add(root)
                count = counts[root]
                label = labels[path].replace("{n}", "1" if count == 1 else f"1 to {count}")
                entries = "1 entry" if count == 1 else f"{count} entries"
                said.append(f"{label}: {entries}, all in details")
            continue
        said.append(_short(value))
    return [*said, "Other old values are in details"] if left_out else said


def change_words(
    card: DoorCard, ordered: str, *, permanent: bool, workspace: str | None = None, before: str = ""
) -> ChangeWords:
    try:
        values = card_values(card, ordered)
    except Unshowable as error:
        raise NotShowable(str(error.reason)) from None
    arguments = json.loads(ordered)
    counts = _lists(arguments)
    if max(counts.values(), default=0) > MAX_ENTRIES:
        raise NotShowable(f"Split this into changes of {MAX_ENTRIES} or fewer.")
    head = [f"{before}{card.question.removesuffix('?')}"]
    if permanent and "can't be undone" not in card.question:
        head.append("This can't be undone")
    if card.app_note:
        head.append(card.app_note.removesuffix("."))
    place = None if workspace is None else ("", "Workspace", workspace, True)
    if place is not None:
        head.append(_short(place))
    whole = [_whole(value) for value in values]
    for step in range(3):
        said = _parts(card, values, frozenset(arguments), counts, step)
        line = ". ".join([*head, *said]) + "."
        if len(line) <= LINE_CHARS:
            break
    else:
        raise NotShowable("This is too long to confirm here. Split it, or ask in a Daimon chat.")
    named = [] if place is None or _short(place) == _whole(place) else [_whole(place)]
    if said == whole and not named:
        return ChangeWords(line, None)
    details = "\n".join([*named, *whole])
    if len(line) + len(details) > WHOLE_CHARS:
        raise NotShowable("This is too long to confirm here. Split it, or ask in a Daimon chat.")
    return ChangeWords(line, details)
