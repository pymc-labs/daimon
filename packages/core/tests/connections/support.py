"""Builders the connection rule tests share."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core.connections.model import Reach
from daimon.core.stores.connections import Changes, ConnectionRow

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
