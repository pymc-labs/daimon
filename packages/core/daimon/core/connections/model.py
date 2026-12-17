"""The types the connection rules share."""

from __future__ import annotations

import uuid
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Person:
    """One signed-in person in one workspace: who a connection rule is decided for."""

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform: str
    platform_user_id: str
    workspace_id: str | None = None


__all__ = ["Person"]
