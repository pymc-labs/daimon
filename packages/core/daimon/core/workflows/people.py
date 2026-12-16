"""People a spec names: an account id, or a user id on a chat platform (`discord:<id>`,
`slack:<id>`, `teams:<id>`) that names the account linked to it in this tenant. Approvers,
`also` and `mention` all resolve through `resolve`, so a roster of chat ids works anywhere."""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from typing import Final, get_args

from daimon.core.stores import identity
from daimon.core.stores.domain import ChatPlatform
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

CHAT_PLATFORMS: Final = frozenset(get_args(ChatPlatform))


def _uuid(value: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(value)
    except ValueError:
        return None


def chat_user(value: str) -> tuple[str, str] | None:
    """`discord:123` (or `person:discord:123`) as `(platform, user id)`; None otherwise."""
    platform, sep, user = value.removeprefix("person:").partition(":")
    ok = sep and platform in CHAT_PLATFORMS and user and not any(c.isspace() for c in user)
    return (platform, user) if ok else None


def names_person(value: str) -> bool:
    """An account id or a chat user id, with or without `person:`."""
    return _uuid(value.removeprefix("person:")) is not None or chat_user(value) is not None


async def resolve(
    session: AsyncSession, tenant_id: uuid.UUID, values: Iterable[str]
) -> dict[str, uuid.UUID]:
    """The account each value names, keyed by the value as given. An account id is taken as
    it is; a chat user id with no account linked here, or any other word, is left out."""
    found: dict[str, uuid.UUID] = {}
    wanted: dict[str, tuple[str, str]] = {}
    for value in values:
        if (account := _uuid(value.removeprefix("person:"))) is not None:
            found[value] = account
        elif (user := chat_user(value)) is not None:
            wanted[value] = user
    if wanted:
        rows = await identity.list_principals_by_external_ids(
            session, tenant_id=tenant_id, external_ids={u for _, u in wanted.values()}
        )
        linked = {(r.platform, r.external_id): r.account_id for r in rows}
        found |= {v: linked[u] for v, u in wanted.items() if u in linked}
    return found


def unlinked(value: str) -> str:
    return f"`{value}` has no linked Daimon account"


def dropped_warning(dropped: Iterable[str]) -> dict[str, JsonValue] | None:
    """The `step.warning` data for the people a step named who were left out, or None."""
    why = list(dict.fromkeys(dropped))
    return {"warning": "people_dropped", "message": f"Left out: {'; '.join(why)}."} if why else None
