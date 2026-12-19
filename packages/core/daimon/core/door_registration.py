"""Registration identity and exact receiver addresses."""

from __future__ import annotations

import json
from dataclasses import dataclass

from daimon.core.config import DoorServer, Settings
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import same_receiver_endpoint
from daimon.core.tool_safety import DAIMON_SERVER_NAME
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
    """Bind read authority while preserving the original default registration."""
    fields = door.model_dump(mode="json")
    for key in ("agents", "workspaces"):
        fields[key] = sorted(fields[key])
    declared = fields["door"]
    declared["cannot_undo"] = sorted(door.door.cannot_undo)

    # Erasure is separate from reads. The two read permissions enter
    # only when enabled, so old declarations keep their exact bytes.
    del declared["erasure"]
    for key in ("personal_claims", "private_answers"):
        if declared[key] is False:
            del declared[key]

    return digest(json.dumps(fields, sort_keys=True, separators=(",", ":")))


def eligible_door_registrations(settings: Settings) -> tuple[DoorRegistration, ...]:
    doors = settings.mcp_identity.doors
    root = settings.mcp.public_url
    if not doors or root is None:
        return ()
    registrations = [
        (door, registration)
        for door in doors
        if (registration := DoorRegistration.from_declaration(door, root)) is not None
    ]
    if not registrations:
        return ()
    ordinary = [str(root)]
    for server in settings.mcp_identity.ordinary_servers:
        ordinary.extend((relay_url(str(root), server.name), server.url))
    ordinary.extend(
        entry.server
        for entry in settings.watches.pollable_tools
        if entry.server != DAIMON_SERVER_NAME
    )
    ordinary.extend(url for client in settings.mcp_oauth.clients for url in client.mcp_servers)
    eligible: list[DoorRegistration] = []
    for declaration, registration in registrations:
        local, upstream = registration.local_url, registration.upstream_url
        other_addresses = [
            address
            for _, other in registrations
            if other != registration
            for address in (other.local_url, other.upstream_url)
        ]
        if (
            same_receiver_endpoint(local, upstream) is False
            and all(
                same_receiver_endpoint(address, other) is False
                for address in (local, upstream)
                for other in (*ordinary, *other_addresses)
            )
            and declaration.agents
        ):
            eligible.append(registration)
    return tuple(eligible)
