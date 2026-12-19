"""Registration identity and exact receiver addresses."""

from __future__ import annotations

import json
from dataclasses import dataclass

from daimon.core.config import DoorServer
from daimon.core.mcp_identity import relay_url
from daimon_door import digest
from pydantic import HttpUrl


@dataclass(frozen=True)
class DoorRegistration:
    name: str
    digest: str
    local_url: str
    upstream_url: str

    @classmethod
    def from_declaration(
        cls, door: DoorServer, public_url: HttpUrl | None
    ) -> DoorRegistration | None:
        if public_url is None:
            return None
        suffixes = (public_url.query, public_url.fragment, public_url.username, public_url.password)
        if any(part is not None for part in suffixes):
            return None
        return cls(
            door.name, registration_digest(door), relay_url(str(public_url), door.name), door.url
        )


def registration_digest(door: DoorServer) -> str:
    """Identify the registration independently of unordered set order."""
    fields = door.model_dump(mode="json")
    for key in ("agents", "workspaces"):
        fields[key] = sorted(fields[key])
    fields["door"]["cannot_undo"] = sorted(door.door.cannot_undo)
    return digest(json.dumps(fields, sort_keys=True, separators=(",", ":")))
