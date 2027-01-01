"""Registration identity and exact receiver addresses.

**Goes with the next release.** Until connections, a session had a data server attached at
`for_session`'s address. None gets one now, and one from before drops it at its next update. Until
then these answer it, and nothing else needs them:

- the address: `connector_relay`'s route for a data server and `verify_receiver_token`
  (`ConnectorRelay.answer` stays, a call by connection goes through it), and in `door_relay`
  `at_its_level`, `list_for_session` and every branch for a credential without `connection`, with
  `door_selection.listed_session_tools`, `door_hosted.listed_hosted_reads` and
  `connections.calls.refusal(attached=)`;
- its cards: `slot` of `turn.run.decide_generated`, and `attached_pause` and `door_posture` of
  `turn.approvals`;
- its checks: `door_comparison.installed_door_registration`, `door_selection.door_pair` and what
  asks them when a call did not come by connection (`door_decision`, `door_routine`, `door_issue`,
  `door_hosted`);
- its record and credential: the `declared_receivers`, `receiver_vault_id`, `receiver_only` and
  `door_mount` of a `SessionSnapshot`, and the receiver slots of `mcp_vault`. First make a session
  that still records `declared_receivers` update, or its next turn calls an address that is gone;
- the setting `agents` of a data server, in `registration_digest` too, once
  `connections.move.keep_data_servers` has kept the server for those agents.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit

import httpx
from daimon.core.config import (
    DoorServer,
    McpIdentitySettings,
    Settings,
    SignedIdentityServer,
    SignedServerName,
)
from daimon.core.connector_relay import relay_url as connector_url
from daimon.core.mcp_identity import relay_url
from daimon.core.mcp_server_url import same_receiver_endpoint, valid_door_url
from daimon.core.signed_contents import is_canonical_id
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon_door import digest
from pydantic import AnyHttpUrl, HttpUrl, TypeAdapter, ValidationError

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

    def for_session(self, public_url: str) -> DoorRegistration:
        return replace(self, local_url=connector_url(public_url, self.name))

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
    """Bind read authority while preserving the original default registration. `agents` decides
    nothing now, and stays in these bytes so an update closes no approval in flight."""
    fields = door.model_dump(mode="json")
    for key in ("agents", "workspaces"):
        fields[key] = sorted(fields[key])
    declared = fields["door"]
    declared["cannot_undo"] = sorted(door.door.cannot_undo)

    # Erasure is separate from reads. The two read permissions enter
    # only when enabled, so old declarations keep their exact bytes.
    del declared["erasure"]
    # Titles are words on a progress card: a reworded one must not close approvals in flight.
    declared.pop("titles", None)
    # Ordinary calls never use these, so a new or changed one closes none of their approvals.
    declared.pop("step_tools", None)
    for key in ("personal_claims", "private_answers"):
        if declared[key] is False:
            del declared[key]

    return digest(json.dumps(fields, sort_keys=True, separators=(",", ":")))


def door_declaration_digests(identity: McpIdentitySettings) -> list[dict[str, str]]:
    """Return each declared receiver's digest for startup logs."""
    return [
        {"name": door.name, "digest": registration_digest(door)}
        for door in sorted(identity.doors, key=lambda door: door.name)
    ]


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
    for _, registration in registrations:
        local, upstream = registration.local_url, registration.upstream_url
        other_addresses = [
            address
            for _, other in registrations
            if other != registration
            for address in (other.local_url, other.upstream_url)
        ]
        if same_receiver_endpoint(local, upstream) is False and all(
            same_receiver_endpoint(address, other) is False
            for address in (local, upstream)
            for other in (*ordinary, *other_addresses)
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


@dataclass(frozen=True, slots=True)
class PersonalRegistration:
    registration: DoorRegistration
    platform: Literal["discord"]
    workspace_id: str
    key_url: str
    hub_url: str | None


_HTTP_URL = TypeAdapter(AnyHttpUrl)
_SIGNED_SERVER_NAME: TypeAdapter[str] = TypeAdapter(SignedServerName)


def personal_root(value: object) -> str:
    if not isinstance(value, str) or any(
        character.isspace()
        or ord(character) < 32
        or 127 <= ord(character) <= 159
        or character in "\\%?#"
        for character in value
    ):
        raise ValueError("invalid personal resource")
    try:
        root = value.rstrip("/")
        parsed = urlsplit(root)
        _HTTP_URL.validate_python(root)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.netloc.endswith(":")
            or parsed.port == 0
            or any(segment in ("", ".", "..") for segment in parsed.path.split("/")[1:])
        ):
            raise ValueError
    except ValueError:
        raise ValueError("invalid personal resource") from None
    return root


def _personal_workspace(door: DoorServer) -> str | None:
    if (
        door.door.personal_claims is not True
        or door.channel_scoped is not False
        or not any(kind == "read" for _, kind in door.door.tools)
        or door.workspaces is None
        or len(door.workspaces) != 1
    ):
        return None
    (workspace,) = door.workspaces
    platform, _, workspace_id = workspace.partition(":")
    if platform != "discord" or not is_canonical_id(workspace_id):
        return None
    try:
        _SIGNED_SERVER_NAME.validate_python(door.name, strict=True)
    except ValidationError:
        return None
    return workspace_id


def _personal_addresses(candidate: PersonalRegistration) -> tuple[str, ...]:
    if candidate.hub_url is None:
        return (candidate.key_url,)
    return candidate.key_url, candidate.hub_url


def takes_personal_reads(settings: Settings, *, workspace_id: str | None) -> bool:
    """Whether a person of this workspace may read company data as themselves from an app."""
    return any(t.workspace_id == workspace_id for t in personal_registrations(settings))


def personal_registrations(
    settings: Settings,
) -> tuple[PersonalRegistration, ...]:
    eligible = set(eligible_door_registrations(settings))
    public_url = settings.mcp.public_url
    if not eligible or public_url is None:
        return ()
    try:
        application_root = personal_root(settings.mcp.app_root_url)
    except ValueError:
        return ()

    hub = settings.hub
    configured_hub_root = (
        str(hub.public_url).rstrip("/") if hub.public_url is not None else application_root
    )
    hub_root = None
    if hub.discord_configured:
        try:
            hub_root = personal_root(configured_hub_root)
        except ValueError:
            hub_root = None

    declarations = [
        (door, registration)
        for door in settings.mcp_identity.doors
        if (registration := DoorRegistration.from_declaration(door, public_url)) is not None
    ]
    candidates: list[PersonalRegistration] = []
    for door, registration in declarations:
        if registration not in eligible or (workspace_id := _personal_workspace(door)) is None:
            continue
        path = f"/discord/mcp-identity/{workspace_id}/{registration.name}"
        candidates.append(
            PersonalRegistration(
                registration=registration,
                platform="discord",
                workspace_id=workspace_id,
                key_url=f"{application_root}/personal{path}",
                hub_url=None if hub_root is None else hub_root + path,
            )
        )

    ordinary = settings.mcp_identity.ordinary_servers
    fixed_addresses = (
        *_ordinary_addresses(settings, ordinary),
        *(relay_url(str(public_url), server.name) for server in ordinary),
        *(address for _, item in declarations for address in (item.local_url, item.upstream_url)),
        *((f"{configured_hub_root}/discord/mcp",) if hub.discord_configured else ()),
        *((f"{configured_hub_root}/slack/mcp",) if hub.slack_configured else ()),
    )
    addresses = [
        (candidate, address)
        for candidate in candidates
        for address in _personal_addresses(candidate)
    ]
    unavailable: set[PersonalRegistration] = set()
    for index, (candidate, address) in enumerate(addresses):
        if any(same_receiver_endpoint(address, fixed) is not False for fixed in fixed_addresses):
            unavailable.add(candidate)
        for other, other_address in addresses[index + 1 :]:
            if same_receiver_endpoint(address, other_address) is not False:
                unavailable.update((candidate, other))

    return tuple(
        sorted(
            (item for item in candidates if item not in unavailable),
            key=lambda item: (item.platform, item.workspace_id, item.registration.name),
        )
    )


def personal_registration(
    settings: Settings,
    *,
    platform: str,
    workspace_id: str,
    server: str,
) -> PersonalRegistration | None:
    matches = [
        item
        for item in personal_registrations(settings)
        if (item.platform, item.workspace_id, item.registration.name)
        == (platform, workspace_id, server)
    ]
    return matches[0] if len(matches) == 1 else None
