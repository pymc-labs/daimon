"""How a person is named on each chat platform, for the one table sharing and lists read.

A tool takes a person by the id their platform gives them and writes one back as a mention.
Nobody on Teams sees anyone's id, so there a person is taken by the name Teams shows or their
work email address, matched against everyone Teams lists (`named`), and written back by name.
`person_of` is the other way round: the one person an account of the workspace is.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

import structlog
from daimon.core.connections.model import Person, Refused
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.platform_names import get_user_names
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class PersonIds:
    """What an id looks like, and whether people go by name there."""

    pattern: re.Pattern[str]
    #: What to give, ending the sentence "Name a person by their ...".
    ask: str
    by_name: bool = False


@dataclass(frozen=True, slots=True)
class Listed:
    """Someone the platform lists: what it shows them as, and the addresses that are theirs."""

    user_id: str
    name: str | None = None
    emails: tuple[str, ...] = ()


PEOPLE: Mapping[str, PersonIds] = MappingProxyType(
    {
        "discord": PersonIds(re.compile(r"[0-9]{1,20}"), "Discord user id, digits only"),
        "slack": PersonIds(re.compile(r"[UW][A-Z0-9]{2,20}"), "Slack member id, such as U0123ABCD"),
        "teams": PersonIds(
            re.compile(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
            ),
            "full name as Teams shows it, or their work email address",
            by_name=True,
        ),
    }
)

#: Whether a platform's Spaces have members, so a Space can be an audience there.
SPACE_MEMBERS: frozenset[str] = frozenset({"discord"})


#: What a share for a Space is told where Spaces have no members.
NO_SPACE_MEMBERS = "Spaces have no members here, so share with a person or with everyone."

#: A person whose name is not known, or is not this reader's to see.
ONE_PERSON: Final = "One person"


def audience_words(audience: str, *, space: str | None = None, person: str | None = None) -> str:
    """Who a share is for, in a few words: `space` is the Space's name and `person` the one
    person's, each as the reader may see it."""
    match audience:
        case "everyone":
            return "Everyone"
        case "space":
            return space or "A Space"
        case _:
            return person or ONE_PERSON


def is_id(platform: str, user_id: str) -> bool:
    return PEOPLE[platform].pattern.fullmatch(user_id) is not None


def with_asker(said: Iterable[str], user_id: str) -> tuple[str, ...]:
    """The people named, where "me" is the person asking."""
    return tuple(user_id if who.strip().casefold() == "me" else who for who in said)


def can_name(platform: str, said: str) -> bool:
    """Whether `said` is a way to name a person there. A name may still be nobody's."""
    return is_id(platform, said) or (PEOPLE[platform].by_name and bool(said.strip()))


def named(platform: str, said: str, listed: Iterable[Listed]) -> Listed | Refused:
    """The one person `said` names, by their whole name or an email address of theirs. Two
    people with one name are asked about, never guessed."""
    wanted = " ".join(said.split()).removeprefix("@").casefold()
    found = {
        person.user_id: person
        for person in listed
        if wanted
        in (" ".join((person.name or "").split()).casefold(), *map(str.casefold, person.emails))
    }
    if len(found) > 1:
        return Refused(
            f"{len(found)} people here are called {said}, so nothing was done. Ask which one is "
            "meant, and name them by their work email address."
        )
    if not found:
        return Refused(
            f"Nobody here is called {said}, so nothing was done. "
            f"Check their {PEOPLE[platform].ask}."
        )
    return next(iter(found.values()))


async def shown(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, user_ids: Collection[str | None]
) -> dict[str, str]:
    """Each person as `platform` shows them: a mention, or their name where people go by name.
    Someone whose name is not known is left out."""
    ids = {user_id for user_id in user_ids if user_id is not None}
    if not PEOPLE[platform].by_name:
        return {user_id: f"<@{user_id}>" for user_id in ids}
    names = await get_user_names(session, tenant_id=tenant_id, platform=platform, user_ids=ids)
    return {user_id: name.label for user_id, name in names.items() if name.label}


async def person_of(
    session: AsyncSession, tenant_id: uuid.UUID, account_id: uuid.UUID | None
) -> Person | None:
    """The person the account is, None unless they are the workspace's own. An account with two
    identities on the workspace's platform names no one person, so it is nobody."""
    if account_id is None:
        return None
    try:
        found = await get_account_with_tenant(session, account_id=account_id)
    except MultipleResultsFound:
        log.warning("connection.person_matched_twice", account_id=str(account_id))
        return None
    if (
        found is None
        or found.tenant_id != tenant_id
        or found.platform_user_id is None
        or found.foreign_home_id is not None
    ):
        return None
    return Person(
        found.tenant_id,
        found.account_id,
        found.platform,
        found.platform_user_id,
        found.external_id,
    )
