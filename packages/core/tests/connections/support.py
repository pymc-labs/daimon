"""Builders the connection rule tests share."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core._models import Space
from daimon.core.connections.model import Reach
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    ShareRow,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)


def connection(**fields: object) -> ConnectionRow:
    return ConnectionRow.model_validate(
        {
            "id": uuid.uuid4(),
            "tenant_id": uuid.uuid4(),
            "key": "docs",
            "name": "Docs",
            "url": "https://docs.example.com/mcp",
            "sign_in": "none",
            "signed_server": None,
            "key_ciphertext": None,
            "paused": False,
            "added_by": None,
            "created_at": NOW,
        }
        | fields
    )


def reach(*, needs_yes: bool = False, **fields: object) -> Reach:
    return Reach(connection(**fields), needs_yes=needs_yes)


def share(audience: Audience, space: uuid.UUID | None = None) -> ShareRow:
    return ShareRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), connection_id=uuid.uuid4(), agent_id=None,
        audience=audience, person_id=None, space_id=space, requested_by=None, created_at=NOW,
    )  # fmt: skip


async def named_space(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, label: str
) -> uuid.UUID:
    """A named Space of the workspace, as the access policy makes them."""
    async with sessions.begin() as session:
        space = Space(id=uuid.uuid4(), tenant_id=tenant_id, kind="space", label=label)
        session.add(space)
    return space.id


async def rooms_on(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, value: str = "on"
) -> None:
    """Rooms with outside people is on: Discord can then say which channels people from outside
    read, which opening a connection needs."""
    async with sessions.begin() as session:
        await set_feature_value(
            session, target=FeatureTarget("workspace"), key="audience_hold", value=value,
            set_by=None, surface="cli", tenant_id=tenant_id,
        )  # fmt: skip
