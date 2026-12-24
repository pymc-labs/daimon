"""Builders the connection rule tests share."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core._models import Space
from daimon.core.connections.model import Reach
from daimon.core.stores.connections import Audience, Changes, ConnectionRow, ShareRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)


def connection(
    *,
    changes: Changes = "reads",
    paused: bool = False,
    skills: str = "review",
    added_by: uuid.UUID | None = None,
) -> ConnectionRow:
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
            "changes": changes,
            "skills": skills,
            "paused": paused,
            "added_by": added_by,
            "created_at": NOW,
        }
    )


def reach(*, tester: bool = False, **fields: object) -> Reach:
    return Reach(connection(**fields), tester=tester)  # type: ignore[arg-type]


def share(audience: Audience, space: uuid.UUID | None = None) -> ShareRow:
    """An approved share."""
    return ShareRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), connection_id=uuid.uuid4(), agent_id=None,
        audience=audience, person_id=None, space_id=space, state="approved", requested_by=None,
        decided_by=None, decided_at=None, created_at=NOW,
    )  # fmt: skip


async def named_space(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, label: str
) -> uuid.UUID:
    """A named Space of the workspace, as the access policy makes them."""
    async with sessions.begin() as session:
        space = Space(id=uuid.uuid4(), tenant_id=tenant_id, kind="space", label=label)
        session.add(space)
    return space.id
