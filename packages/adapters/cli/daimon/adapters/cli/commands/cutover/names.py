"""The table of old tool names the rewording step works from, read from the operator's file.

The code holds no names. Which tool servers go away, which tools are renamed and which have
no successor are facts of one deployment, so they come from a JSON file (`load_table`):

    {
      "servers": {"old-tools": "what to use instead of the server's tools"},
      "renames": {"acme_send": "acme_post", "read": "acme_fetch"},
      "gone": {"acme_purge": "what to use instead", "lookup": "what to use instead"},
      "after_server": ["lookup", "read"]
    }

- `servers`: the tool servers that go away, each with what to use instead. A server's name
  on its own is an old name too.
- `renames`: a pure rename, old name to new. The step applies it in place.
- `gone`: a name with no successor, with what to use instead. It is listed for a person.
- `after_server`: names from `renames` or `gone` that count only after a server's name,
  because on their own they are ordinary words or another tool's name. A name without `_`
  or `-` is an ordinary word: the file must list it here, or it is refused.

What counts as a tool reference: the whole name, standing on its own, or after a server's
name as `old-tools/acme_send`, `old-tools.acme_send`, `old-tools:acme_send`,
`old-tools__acme_send` or `mcp__old-tools__acme_send`. A server-prefixed rename becomes the
new name alone, since the server goes away. A name inside a web address, or qualified by
anything other than a server's name (`other.acme_send`, `my-acme_send`, `acme_send.v2`),
is someone else's and stays as it is.

A replacement may not hold an old name or a server's name, so a second run changes nothing.
Every key must be present, and nothing else may be. A bad entry fails with a message that
names it. A run records the table it was planned with (`Table.document`), so carrying a run
on or undoing it never reads the file again.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.\-]*")
KEYS: Final = ("servers", "renames", "gone", "after_server")

_BEFORE: Final = r"(?<![\w./:@#?=&%~+\-])"
"""Not part of a longer name, a qualified name or a web address."""
_AFTER: Final = r"(?![\w\-]|[./:@]\w)"
"""Not followed by more of a name (`acme_send.v2`, `acme_send-x`)."""
_SEPARATOR: Final = r"(?:/|\.|:|__)"
_URL: Final = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*://[^\s<>\"'`]*")


def ordinary(name: str) -> bool:
    """A name that is also a plain word (`read`): it counts only after a server's name."""
    return re.search(r"[_-]", name) is None


@dataclass(frozen=True)
class Name:
    """What an old name becomes: a new name (a pure rename, applied), or None with what a
    person uses instead."""

    new: str | None
    say: str = ""


@dataclass(frozen=True)
class Hit:
    """An old name in a place: its new name when the step applies it, else what to say."""

    place: str
    old: str
    new: str | None
    say: str = ""


def _alternatives(names: Iterable[str]) -> str:
    ordered = sorted(set(names), key=len, reverse=True)
    return "|".join(map(re.escape, ordered)) if ordered else "(?!)"


class Table:
    """Old names and what they become; the module's note says where they come from and
    what counts as a reference to one."""

    def __init__(
        self,
        *,
        servers: Mapping[str, str],
        renames: Mapping[str, str],
        gone: Mapping[str, str],
        after_server: frozenset[str] = frozenset(),
    ) -> None:
        self.servers = dict(servers)
        self.renames = dict(renames)
        self.gone = dict(gone)
        self.after_server = frozenset(after_server)
        self._tools: dict[str, Name] = {
            **{old: Name(new) for old, new in self.renames.items()},
            **{old: Name(None, say) for old, say in self.gone.items()},
        }
        alone = {n for n in self._tools if n not in self.after_server and not ordinary(n)}
        servers_alt, tools_alt = _alternatives(self.servers), _alternatives(self._tools)
        self._pattern = re.compile(
            _BEFORE
            + "(?:"
            + rf"(?:mcp__)?(?P<server>{servers_alt}){_SEPARATOR}(?P<tool>{tools_alt}){_AFTER}"
            + rf"|(?:mcp__)?(?P<mention>{servers_alt})(?![A-Za-z0-9\-]|_(?!_))"
            + rf"|(?P<alone>{_alternatives(alone)}){_AFTER}"
            + ")"
        )

    def document(self) -> dict[str, object]:
        """The table as its file holds it: what a run records."""
        return {
            "servers": dict(sorted(self.servers.items())),
            "renames": dict(sorted(self.renames.items())),
            "gone": dict(sorted(self.gone.items())),
            "after_server": sorted(self.after_server),
        }

    def _references(self, text: str) -> list[tuple[re.Match[str], Hit]]:
        urls = [m.span() for m in _URL.finditer(text)]
        found: list[tuple[re.Match[str], Hit]] = []
        for m in self._pattern.finditer(text):
            if any(start <= m.start() < end for start, end in urls):
                continue
            if m.group("mention") is not None:
                hit = Hit("", m.group(0), None, self.servers[m.group("mention")])
            else:
                name = self._tools[m.group("tool") or m.group("alone")]
                hit = Hit("", m.group(0), name.new, name.say)
            found.append((m, hit))
        return found

    def reword(self, text: str) -> str:
        """The text with every pure rename applied; nothing else changes."""
        parts: list[str] = []
        at = 0
        for m, hit in self._references(text):
            if hit.new is not None:
                parts += [text[at : m.start()], hit.new]
                at = m.end()
        return "".join([*parts, text[at:]])

    def hits(self, place: str, text: str) -> list[Hit]:
        """Each old name in the text, once. A server's own tool counts as one name with the
        server's (`old-tools/lookup`), not two."""
        found = [Hit(place, h.old, h.new, h.say) for _, h in self._references(text)]
        return list(dict.fromkeys(found))


class NamesFileError(ValueError):
    """The names file is not as this module describes; the message names the bad entry."""


def _texts(key: str, value: object, *, values_are_names: bool = False) -> dict[str, str]:
    if not isinstance(value, dict):
        raise NamesFileError(f"{key}: give a JSON object of old name to text.")
    out: dict[str, str] = {}
    for name, text in cast(dict[object, object], value).items():
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            raise NamesFileError(f"{key}: {name!r} is not a tool or server name.")
        if not isinstance(text, str) or not text.strip():
            raise NamesFileError(f"{key}: {name}: give a non-empty text.")
        if values_are_names and not _NAME.fullmatch(text):
            raise NamesFileError(f"{key}: {name}: {text!r} is not a tool name.")
        out[name] = text.strip()
    return out


def parse_table(doc: object) -> Table:
    """The table in a names document (the file's JSON, or what a run recorded), checked
    strictly."""
    if not isinstance(doc, dict):
        raise NamesFileError(f"give a JSON object with the keys {', '.join(KEYS)}.")
    fields = cast(dict[object, object], doc)
    for key in fields:
        if key not in KEYS:
            raise NamesFileError(f"{key}: not a key of the names file ({', '.join(KEYS)}).")
    for key in KEYS:
        if key not in fields:
            raise NamesFileError(f"{key}: missing.")
    servers = _texts("servers", fields["servers"])
    renames = _texts("renames", fields["renames"], values_are_names=True)
    gone = _texts("gone", fields["gone"])
    seen: dict[str, str] = {}
    for key, names in (("servers", servers), ("renames", renames), ("gone", gone)):
        for name in names:
            if name in seen:
                raise NamesFileError(f"{key}: {name}: also in {seen[name]}; list it once.")
            seen[name] = key
    after = fields["after_server"]
    if not isinstance(after, list):
        raise NamesFileError("after_server: give a JSON list of names from renames or gone.")
    for name in cast(list[object], after):
        if not isinstance(name, str) or (name not in renames and name not in gone):
            raise NamesFileError(f"after_server: {name!r} is not a name in renames or gone.")
    after_server = frozenset(cast(list[str], after))
    for key, names in (("renames", renames), ("gone", gone)):
        for name in names:
            if ordinary(name) and name not in after_server:
                raise NamesFileError(
                    f"{key}: {name}: an ordinary word; list it in after_server, so it counts "
                    "only after a server's name."
                )
    if after_server and not servers:
        name = sorted(after_server)[0]
        raise NamesFileError(f"after_server: {name}: name the server it follows in servers.")
    # A replacement must not be read as an old name again, or a second run changes it again.
    held = [*servers, *(n for n in seen if n not in after_server and n not in servers)]
    for old, new in renames.items():
        if new in seen:
            raise NamesFileError(f"renames: {old}: {new} is itself an old name.")
        for name in sorted(held, key=len, reverse=True):
            if name in new:
                raise NamesFileError(
                    f"renames: {old}: {new} holds the old name {name}, so a second run would "
                    "change it again."
                )
    return Table(servers=servers, renames=renames, gone=gone, after_server=after_server)


def load_table(path: Path) -> Table:
    """The table in the operator's names file, checked strictly."""
    try:
        raw: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise NamesFileError(f"{path}: cannot read the names file: {exc}") from exc
    try:
        return parse_table(raw)
    except NamesFileError as exc:
        raise NamesFileError(f"{path}: {exc}") from exc
