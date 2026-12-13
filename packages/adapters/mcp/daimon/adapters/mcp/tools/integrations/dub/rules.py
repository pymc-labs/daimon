"""Campaign rules for Dub links, saved with Dub's key as a JSON list in `rules`.

The steps are fixed code; a rule supplies only the values. A rule applies to a link for
its campaign and to a link to its destination: such a link must name the campaign, use
the destination exactly, come from one of the rule's sources with that source's medium,
and carry `utm_content` as `<type>-<slug>` and the rule's tag for the source. Nothing is
added to a link: its card shows everything Dub is sent.

`saved` reads the value: absent or blank is no rules. Anything else that can't be read, of
any type, refuses every link (`Unreadable`); it is never read as no rules. A link's refusal
(`Refused`) is in a person's words; an unreadable value's reason is for the admin who fixes
it.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, cast
from urllib.parse import urlsplit

SLUG: Final = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
FIELDS: Final = frozenset(
    {"campaign", "url", "sources", "content_types", "term_values", "term_sources"}
)


UNREADABLE: Final = (
    "Dub's saved link rules can't be read, so no link was made. Ask an admin to fix "
    "Dub's link rules."
)


class Refused(ValueError):
    """A link a rule refuses, with what to change, in a person's words."""


class Unreadable(ValueError):
    """The saved `rules` value can't be read: what is wrong, for the admin who fixes it."""


@dataclass(frozen=True)
class Rule:
    campaign: str
    url: str
    sources: dict[str, tuple[str, str]]
    """Each source to its (medium, tag)."""
    content_types: tuple[str, ...]
    term_values: tuple[str, ...]
    term_sources: frozenset[str]


@dataclass(frozen=True)
class Link:
    """What a new link would carry, as the rules read it."""

    url: str
    campaign: str | None
    source: str | None
    medium: str | None
    content: str | None
    term: str | None
    tags: list[str] | None


def _place(url: str) -> tuple[str | None, str] | None:
    """Host and path without a trailing slash; scheme, port, query and fragment don't count."""
    try:
        parts = urlsplit(url)
        return parts.hostname, parts.path.rstrip("/")
    except ValueError:
        return None


def _strings(value: object, name: str, i: int) -> list[str]:
    items = cast(list[object], value) if isinstance(value, list) else None
    if items is None or not all(isinstance(x, str) and x for x in items):
        raise Unreadable(f"rule {i}: {name} must be a list of words, none of them blank")
    return cast(list[str], items)


def _sources(value: object, i: int) -> dict[str, tuple[str, str]]:
    shape = f"rule {i}: each of its sources needs a medium and a tag, and nothing else"
    if not isinstance(value, dict) or not value:
        raise Unreadable(shape)
    found: dict[str, tuple[str, str]] = {}
    for source, entry in cast(dict[object, object], value).items():
        if not isinstance(source, str) or not source or not isinstance(entry, dict):
            raise Unreadable(shape)
        fields = cast(dict[object, object], entry)
        medium, tag = fields.get("medium"), fields.get("tag")
        if set(fields) != {"medium", "tag"} or not isinstance(medium, str) or not medium:
            raise Unreadable(shape)
        if not isinstance(tag, str) or not tag:
            raise Unreadable(shape)
        found[source] = (medium, tag)
    return found


def saved(values: Mapping[str, object]) -> list[Rule]:
    """The rules saved with the key: none when `rules` is absent or blank text."""
    if "rules" not in values:
        return []
    text = values["rules"]
    if not isinstance(text, str):
        raise Unreadable("the rules are saved as something other than text")
    return parse(text)


def parse(text: str) -> list[Rule]:
    """The saved `rules` text: blank is no rules, anything malformed is `Unreadable`."""
    if not text.strip():
        return []
    try:
        raw: object = json.loads(text)
    except ValueError:
        raise Unreadable("the rules are not a list of rules") from None
    if not isinstance(raw, list):
        raise Unreadable("the rules are not a list of rules")
    rules: list[Rule] = []
    places: set[tuple[str | None, str]] = set()
    for i, entry in enumerate(cast(list[object], raw), 1):
        if not isinstance(entry, dict) or frozenset(cast(dict[str, object], entry)) != FIELDS:
            names = ", ".join(sorted(FIELDS))
            raise Unreadable(f"rule {i} must have exactly these parts: {names}")
        r = cast(dict[str, object], entry)
        campaign, url = r["campaign"], r["url"]
        if not isinstance(campaign, str) or not campaign:
            raise Unreadable(f"rule {i} has no campaign")
        if not isinstance(url, str) or not url:
            raise Unreadable(f"rule {i} has no destination")
        place = _place(url)
        if not place or not place[0] or urlsplit(url).scheme not in ("http", "https"):
            raise Unreadable(f"rule {i}: its destination must be a web address")
        sources = _sources(r["sources"], i)
        types = _strings(r["content_types"], "content_types", i)
        if not types or any("-" in t for t in types):
            raise Unreadable(f"rule {i}: its content types must be listed, with no hyphens")
        values = _strings(r["term_values"], "term_values", i)
        term_sources = _strings(r["term_sources"], "term_sources", i)
        if unknown := set(term_sources) - set(sources):
            names = ", ".join(sorted(unknown))
            raise Unreadable(f"rule {i}: its term sources name sources it doesn't have: {names}")
        if term_sources and not values:
            raise Unreadable(f"rule {i}: its term sources need term values")
        if campaign in {x.campaign for x in rules} or place in places:
            raise Unreadable(f"rule {i}: another rule has the same campaign or destination")
        places.add(place)
        rules.append(
            Rule(campaign, url, sources, tuple(types), tuple(values), frozenset(term_sources))
        )
    return rules


def _either(values: tuple[str, ...]) -> str:
    *head, last = values
    if not head:
        return last
    comma = "," if len(head) > 1 else ""
    return f"{', '.join(head)}{comma} or {last}"


def apply(rules: list[Rule], link: Link) -> None:
    """`Refused`, with what to change, when a rule refuses `link`."""
    for r in rules:
        if link.campaign != r.campaign and _place(link.url) != _place(r.url):
            continue
        if link.campaign != r.campaign:
            raise Refused(f"Links to {r.url} must have the UTM campaign {r.campaign}.")
        if link.url != r.url:
            raise Refused(
                f"Links for the {r.campaign} campaign must go to {r.url} exactly, with "
                "nothing added."
            )
        if link.source not in r.sources:
            sources = _either(tuple(r.sources))
            raise Refused(
                f"Links for the {r.campaign} campaign must have the UTM source {sources}."
            )
        medium, tag = r.sources[link.source]
        if link.medium != medium:
            raise Refused(f"Links from {link.source} must have the UTM medium {medium}.")
        kind, _, slug = (link.content or "").partition("-")
        if kind not in r.content_types or not SLUG.fullmatch(slug):
            raise Refused(
                "The UTM content must be a type and a name joined by a hyphen, in lowercase, "
                f"such as {r.content_types[0]}-spring-launch. The type is "
                f"{_either(r.content_types)}."
            )
        if link.term is not None:
            if link.source not in r.term_sources:
                raise Refused(f"Links from {link.source} have no UTM term, so leave it out.")
            if link.term not in r.term_values:
                raise Refused(f"The UTM term must be {_either(r.term_values)}, or left out.")
        if tag not in (link.tags or []):
            raise Refused(f"Links from {link.source} must have the tag {tag}.")
        return
