"""Registration identity and exact receiver addresses."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import httpx
from daimon.core.config import DoorServer, Settings, SignedIdentityServer
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import same_receiver_endpoint, valid_door_url
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon_door import digest
from pydantic import HttpUrl

if TYPE_CHECKING:
    from daimon.core.stores.erasure_work import ErasureWorkRow

type ErasureRoute = tuple[str, str, str, str]
type RegistrationFailure = Literal["registration_missing", "registration_conflict"]

_ERASURE_PATH = "/daimon/v1/erasure"


def _usable_public_root(root: HttpUrl) -> bool:
    return all(part is None for part in (root.query, root.fragment, root.username, root.password))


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
        if public_url is None or not _usable_public_root(public_url):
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


def _ordinary_addresses(
    settings: Settings, ordinary: tuple[SignedIdentityServer, ...]
) -> tuple[str, ...]:
    root = settings.mcp.public_url
    return (
        *((str(root),) if root is not None else ()),
        *(server.url for server in ordinary),
        *(
            entry.server
            for entry in settings.watches.pollable_tools
            if entry.server != DAIMON_SERVER_NAME
        ),
        *(url for client in settings.mcp_oauth.clients for url in client.mcp_servers),
    )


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
    servers = settings.mcp_identity.ordinary_servers
    ordinary = (
        *_ordinary_addresses(settings, servers),
        *(relay_url(str(root), server.name) for server in servers),
    )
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


def _erasure_origin(url: str) -> str:
    try:
        if not valid_door_url(url):
            raise ValueError
        parsed = httpx.URL(url)
        hostname = parsed.raw_host.decode("ascii").lower().rstrip(".")
        port = 443 if parsed.port is None else parsed.port
        if not hostname or "%" in hostname or not 1 <= port <= 65535:
            raise ValueError
        authority = f"[{hostname}]" if ":" in hostname else hostname
        origin = f"https://{authority}:{port}"
        round_trip = httpx.URL(origin)
        if round_trip.raw_host != hostname.encode("ascii") or (round_trip.port or 443) != port:
            raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise ValueError("Invalid erasure receiver origin.") from None
    return origin


def erasure_receivers(
    doors: tuple[DoorServer, ...], *, workspaces: frozenset[str]
) -> tuple[ErasureRoute, ...]:
    selected = (
        (door, workspace)
        for door in doors
        if (
            (workspace := next(iter(door.workspaces or ()), None)) is not None
            and door.door.erasure is True
            and workspace in workspaces
        )
    )
    routes: dict[ErasureRoute, None] = {}
    for door, workspace in selected:
        if door.issuer != door.issuer.strip():
            raise ValueError("Invalid erasure identity.")
        routes[workspace, door.name, door.issuer, _erasure_origin(door.url)] = None
    return tuple(routes)


def erasure_destination(
    settings: Settings, *, work: ErasureWorkRow
) -> tuple[DoorServer, str] | RegistrationFailure:
    try:
        doors = settings.mcp_identity.doors
        ordinary = settings.mcp_identity.ordinary_servers
        candidates = [door for door in doors if door.name == work.server]
        if len(candidates) > 1:
            return "registration_conflict"
        if not candidates:
            return "registration_missing"
        (door,) = candidates
        (workspace,) = tuple(door.workspaces or ())
        origin = _erasure_origin(door.url)
        if (
            door.door.erasure is not True
            or workspace != work.workspace
            or door.issuer != work.issuer
            or origin != work.origin
        ):
            return "registration_missing"

        target = origin + _ERASURE_PATH
        root = settings.mcp.public_url
        if root is not None and not _usable_public_root(root):
            return "registration_conflict"
        addresses = list(_ordinary_addresses(settings, ordinary))
        for other in doors:
            addresses.append(other.url)
            if other is door:
                continue
            addresses.append(_erasure_origin(other.url) + _ERASURE_PATH)
        if any(same_receiver_endpoint(target, other) is not False for other in addresses):
            return "registration_conflict"
    except Exception:
        # A registry failure leaves no evidence authorizing this destination.
        return "registration_conflict"
    return door, target
