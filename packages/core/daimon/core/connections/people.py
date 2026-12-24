"""How a person is named on each chat platform, for the one table sharing and lists read.

A tool takes a person by the id their platform gives them and writes one back the way that
platform shows a person. A platform that shows a name and not a mention writes none here: the
list says "One person" until it has a name to give.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True, slots=True)
class PersonIds:
    """What an id looks like and how a person is written."""

    pattern: re.Pattern[str]
    #: How to ask for an id, ending the sentence "Name a person by their ...".
    ask: str
    write: Callable[[str], str | None]


def _mention(user_id: str) -> str | None:
    return f"<@{user_id}>"


PEOPLE: Mapping[str, PersonIds] = MappingProxyType(
    {
        "discord": PersonIds(re.compile(r"[0-9]{1,20}"), "Discord user id, digits only", _mention),
        "slack": PersonIds(
            re.compile(r"[UW][A-Z0-9]{2,20}"), "Slack member id, such as U0123ABCD", _mention
        ),
        "teams": PersonIds(
            re.compile(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
            ),
            "Teams user id",
            lambda _: None,
        ),
    }
)

#: Whether a platform's Spaces have members, so a Space can be an audience there.
SPACE_MEMBERS: frozenset[str] = frozenset({"discord"})


#: What a share for a Space is told where Spaces have no members.
NO_SPACE_MEMBERS = "Spaces have no members here, so share with a person or with everyone."


def is_id(platform: str, user_id: str) -> bool:
    return PEOPLE[platform].pattern.fullmatch(user_id) is not None


def written(platform: str, user_id: str | None) -> str | None:
    """The person as `platform` shows them, or None when it has no way to without a name."""
    return None if user_id is None else PEOPLE[platform].write(user_id)
