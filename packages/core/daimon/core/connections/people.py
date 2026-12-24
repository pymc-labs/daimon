"""How a person is named on each chat platform, for the one table sharing and lists read.

A tool takes a person by the id their platform gives them and writes one back the way that
platform shows a person. A platform that shows a name and not a mention writes none here: the
list says "One person" until it has a name to give. `person_of` is the other way round: the one
person an account of the workspace is.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

import structlog
from daimon.core.connections.model import Person
from daimon.core.stores.accounts import get_account_with_tenant
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)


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
        log.warning("connections.person_ambiguous", account_id=str(account_id))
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
