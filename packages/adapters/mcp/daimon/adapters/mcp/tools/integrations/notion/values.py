"""A Notion row's values as a person reads them, and back.

A value reads as Notion shows it: text as its words, a choice by its name, several choices
as a list of names, a checkbox as Yes or No, a date as `YYYY-MM-DD`, a number as written.
`read_as` also says whether that reading is exactly what Notion has, so a change can compare
the value now with Notion's own and send back only what a card showed. Text with formatting,
a link or a mention isn't: replacing it would lose them, so it can be changed only in Notion
itself. `stored` turns a value a card shows into the value Notion takes, and refuses one
Notion wouldn't keep exactly as shown.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any, Final, cast

from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.adapters.mcp.tools.integrations.notion.api import faithful, objects, one
from daimon.core.card_text import hidden_characters
from fastmcp.exceptions import ToolError
from pydantic import JsonValue

CHANGEABLE: Final = frozenset(
    {"title", "rich_text", "number", "select", "multi_select", "status", "checkbox", "date",
     "url", "email", "phone_number"}
)  # fmt: skip
"""The kinds of column a change may set; the rest are Notion's to set (a formula, a
rollup, a time it keeps), or name people, pages or files a card can't show by name."""
TEXTS: Final = frozenset({"title", "rich_text"})
PLAIN: Final = frozenset({"url", "email", "phone_number"})
NUMBERS: Final = frozenset({"number"})
"""Number formats a card shows as Notion does: a plain number, with no currency, percent
or separators."""
TEXT_MOST: Final = 2000
"""The most characters Notion keeps in one piece of text."""
YES, NO = "Yes", "No"
NUMBER: Final = re.compile(r"-?(?:0|[1-9][0-9]{0,14})(?:\.[0-9]{0,7}[1-9])?")
DATE: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_PLAIN_LOOK: Final = {
    "bold": False, "italic": False, "strikethrough": False, "underline": False, "code": False,
    "color": "default",
}  # fmt: skip
KINDS: Final[Mapping[str, str]] = {
    "people": "people", "relation": "linked pages", "files": "files", "formula": "formula",
    "rollup": "rollup", "created_time": "created time", "created_by": "created by",
    "last_edited_time": "last edited time", "last_edited_by": "last edited by",
    "unique_id": "ID", "button": "button", "verification": "verification", "place": "place",
}  # fmt: skip
"""A person's word for each kind of column a change can't set."""

type Shown = str | list[str]


def _texts(value: object) -> tuple[str, bool]:
    """Rich text's words, and whether they are all there is: plain text with no formatting,
    link or mention."""
    parts = objects(value)
    words = "".join(str(p.get("plain_text", "")) for p in parts)
    bare = all(
        p.get("type") == "text"
        and one(p.get("text")).get("link") is None
        and p.get("href") is None
        and {**_PLAIN_LOOK, **one(p.get("annotations"))} == _PLAIN_LOOK
        for p in parts
    )
    return words, bare


def number_text(value: object) -> str | None:
    """A number as a card writes it: `str` of an int, the shortest decimal of a float with
    no exponent; None for a number a card can't write so."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if isinstance(value, float) and value.is_integer() and abs(value) < 1e15:
        value = int(value)
    text = str(value)
    return text if NUMBER.fullmatch(text) else None


def options(column: Mapping[str, Any]) -> list[str]:
    """A choice column's option names, as Notion lists them."""
    kind = str(column.get("type", ""))
    return [str(o.get("name", "")) for o in objects(one(column.get(kind)).get("options"))]


def _one_option(column: Mapping[str, Any], name: str) -> bool:
    """`name` is one option's of `column`, and a card shows it exactly."""
    return faithful(name) and options(column).count(name) == 1


def read_as(column: Mapping[str, Any], prop: Mapping[str, Any]) -> tuple[Shown, bool]:
    """A row's value in `column` as a person reads it, and whether that is exactly what
    Notion has, so a change may compare and replace it."""
    kind = str(column.get("type", ""))
    raw = prop.get(kind)
    if kind in TEXTS:
        words, bare = _texts(raw)
        return words, bare and "\n" not in words and not hidden_characters(words)
    if kind == "number":
        if raw is None:
            return "", True
        shown = number_text(raw)
        return (shown, True) if shown is not None else (str(raw), False)
    if kind in ("select", "status"):
        name = one(raw).get("name")
        if raw is None or name is None:
            return "", True
        return str(name), _one_option(column, str(name))
    if kind == "multi_select":
        names = [str(o.get("name", "")) for o in objects(raw)]
        return names, all(_one_option(column, n) for n in names)
    if kind == "checkbox":
        return (YES if raw is True else NO), isinstance(raw, bool)
    if kind == "date":
        if raw is None:
            return "", True
        when = one(raw)
        start, end = str(when.get("start") or ""), when.get("end")
        exact = bool(DATE.fullmatch(start)) and end is None and when.get("time_zone") is None
        return (start if end is None else f"{start} to {end}"), exact
    if kind in PLAIN:
        return ("" if raw is None else str(raw)), raw is None or isinstance(raw, str)
    return _readable(kind, raw), False


def _readable(kind: str, raw: object) -> str:
    """A value a change can't set, to read: people by name, a count of linked pages, a
    formula's or rollup's result, a time as Notion gives it."""
    if kind == "people":
        return ", ".join(str(p.get("name") or "someone") for p in objects(raw))
    if kind == "relation":
        n = len(objects(raw))
        return f"{n} linked page{'s' if n != 1 else ''}"
    if kind == "files":
        return ", ".join(str(f.get("name", "")) for f in objects(raw))
    if kind in ("formula", "rollup"):
        found = one(raw)
        inner: object = found.get(str(found.get("type", "")))
        if isinstance(inner, dict):  # a date's result
            inner = one(cast(object, inner)).get("start")
        return "" if inner is None or isinstance(inner, list) else str(inner)
    if kind == "unique_id":
        found = one(raw)
        return "-".join(str(p) for p in (found.get("prefix"), found.get("number")) if p)
    if kind in ("created_by", "last_edited_by"):
        return str(one(raw).get("name") or "")
    return "" if raw is None or isinstance(raw, dict | list) else str(raw)


def cell(shown: Shown) -> JsonValue:
    return list[JsonValue](shown) if isinstance(shown, list) else shown


def cannot_change(name: str, column: Mapping[str, Any], names: Sequence[str]) -> str | None:
    """Why `column` (named `name`, among the table's `names`) can't be changed here, in the
    person's words; None when it can."""
    kind = str(column.get("type", ""))
    shown = _vendor.plain(name, (), 200)
    if not faithful(name):
        return (
            f"Notion's name for the column \"{shown}\" has spacing or characters a card can't "
            "show, so Daimon can't change it. Renaming it in Notion fixes this."
        )
    if sum(1 for n in names if " ".join(n.split()).casefold() == name.casefold()) > 1:
        return (
            f'The table has more than one column that reads "{shown}", so Daimon can\'t '
            "change it. Renaming one of them in Notion fixes this."
        )
    if kind not in CHANGEABLE:
        word = KINDS.get(kind, "special")
        return (
            f"{shown} is a {word} column, which Daimon can't change. It can be changed in Notion."
        )
    if kind == "number" and one(column.get("number")).get("format", "number") not in NUMBERS:
        return (
            f"Notion shows {shown} in a number format a card can't show, so Daimon can't "
            "change it. It can be changed in Notion."
        )
    if kind in ("select", "multi_select", "status") and any(
        not _one_option(column, o) for o in options(column)
    ):
        return (
            f"Two of {shown}'s choices read alike, or one has characters a card can't show, so "
            "Daimon can't change it. Renaming the choice in Notion fixes this."
        )
    return None


def _refuse(person: str, agent: str | None = None) -> ToolError:
    return ToolError(_host.refusal(f"{person} Nothing was done.", agent=agent))


def _option(name: str, column: Mapping[str, Any], label: str) -> dict[str, JsonValue]:
    if not _one_option(column, name):
        some = ", ".join(options(column)[:50])
        raise _refuse(
            f'"{name}" isn\'t one of the choices for {label}.',
            agent=f"use one of these exactly: {some}.",
        )
    return {"name": name}


def stored(label: str, column: Mapping[str, Any], new: Shown) -> JsonValue:
    """The value Notion takes for `new`, a value as a card shows it, in `column`."""
    kind = str(column.get("type", ""))
    if isinstance(new, list):
        if kind != "multi_select":
            raise _refuse(f"{label} takes one value, not a list.")
        if len(set(new)) != len(new):
            raise _refuse(f"The new value of {label} names a choice twice.")
        return [cast(JsonValue, _option(n, column, label)) for n in new]
    if kind == "multi_select":
        raise _refuse(f"{label} takes a list of choices.", agent="pass new as a list of names.")
    if kind in TEXTS:
        if len(new) > TEXT_MOST:
            raise _refuse(f"Notion keeps at most {TEXT_MOST} characters in {label}.")
        text: dict[str, JsonValue] = {"type": "text", "text": {"content": new}}
        return [cast(JsonValue, text)] if new else []
    if kind == "number":
        if new == "":
            return None
        if not NUMBER.fullmatch(new):
            raise _refuse(
                f'"{new}" isn\'t a number Daimon can set in {label}.',
                agent="write it with digits, an optional minus and a point, as 12 or -3.5.",
            )
        number = float(new) if "." in new else int(new)
        # Sent as JSON writes it: a number whose JSON isn't the text the card showed (more
        # digits than a float keeps, as 999999999999999.99, or a very small one JSON writes
        # with an exponent) is never sent.
        if json.dumps(number) != new:
            raise _refuse(
                f"Notion would get a different number than {new}, so Daimon can't set it in "
                f"{label}. It can be set in Notion."
            )
        return number
    if kind in ("select", "status"):
        if new == "":
            if kind == "status":
                raise _refuse(f"{label} can't be left blank.")
            return None
        return _option(new, column, label)
    if kind == "checkbox":
        if new not in (YES, NO):
            raise _refuse(f"{label} is a checkbox: Yes or No.")
        return new == YES
    if kind == "date":
        if new == "":
            return None
        try:
            ok = bool(DATE.fullmatch(new)) and dt.date.fromisoformat(new).isoformat() == new
        except ValueError:
            ok = False
        if not ok:
            raise _refuse(f'"{new}" isn\'t a date as YYYY-MM-DD.')
        return {"start": new}
    if kind in PLAIN:
        if len(new) > TEXT_MOST:
            raise _refuse(f"Notion keeps at most {TEXT_MOST} characters in {label}.")
        return new or None
    raise _refuse(f"{label} can't be changed here.")


def property_value(column: Mapping[str, Any], value: JsonValue) -> dict[str, JsonValue]:
    """`value` as a change sends it for `column`: under its kind."""
    return {str(column.get("type", "")): value}


__all__ = [
    "CHANGEABLE",
    "NO",
    "YES",
    "cannot_change",
    "cell",
    "number_text",
    "options",
    "property_value",
    "read_as",
    "stored",
]
