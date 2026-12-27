"""Who pressed a button on a connection card in chat: the one place that says."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from daimon.core.connections.model import Actor, Person
from daimon.core.stores.identity import get_or_create_platform_principal
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True, slots=True)
class Presser:
    """What the chat platform says of who pressed: their chat id, the workspace they are in on
    the platform and whether it calls them an admin there, read at the press."""

    tenant_id: uuid.UUID
    platform: str
    user_id: str
    workspace_id: str | None
    admin: bool


async def actor_of(sessions: async_sessionmaker[AsyncSession], who: Actor | Presser) -> Actor:
    """The person who pressed in the workspace of the card. They act as an admin only where they
    are at home: a guest of another workspace never does, whatever the platform says."""
    if isinstance(who, Actor):
        return who
    async with sessions.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=who.tenant_id, platform=who.platform, external_id=who.user_id
        )
    person = Person(
        who.tenant_id, principal.account_id, who.platform, who.user_id, who.workspace_id
    )
    return Actor(person, who.admin and principal.foreign_home_id is None)
