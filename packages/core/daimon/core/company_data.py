"""Format company-data connections supplied by an authorized caller."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from daimon.core.config import SignedServerName
from daimon.core.signed_contents import is_canonical_id
from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError, field_validator

_SERVER_NAME: TypeAdapter[str] = TypeAdapter(SignedServerName)
_EMPTY = "You have no company-data connections available."
_ACCESS_UNREADABLE = "Daimon can’t check your access right now. Try again later."
_PARTIAL = "Some connections couldn’t be checked. Try again later."


@dataclass(frozen=True, slots=True)
class CompanyConnection:
    platform: Literal["discord"]
    workspace_id: str
    workspace_name: str
    server: str
    entrance: Literal["key", "hub"]
    address: str
    reads: tuple[str, ...]

    def __post_init__(self) -> None:
        if (
            self.platform != "discord"
            or self.entrance not in ("key", "hub")
            or not is_canonical_id(self.workspace_id)
        ):
            raise ValueError("invalid company-data connection")
        try:
            _SERVER_NAME.validate_python(self.server, strict=True)
        except ValidationError:
            raise ValueError("invalid company-data connection") from None


class CompanyCheck(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    workspace_id: str
    server: SignedServerName

    @field_validator("workspace_id")
    @classmethod
    def _workspace(cls, value: str) -> str:
        if not is_canonical_id(value):
            raise ValueError("invalid workspace ID")
        return value


def _ordered_connections_with_reads(
    connections: Sequence[CompanyConnection],
) -> list[CompanyConnection]:
    by_identity: dict[tuple[str, str, str, str], CompanyConnection] = {}
    for connection in connections:
        identity = (
            connection.platform,
            connection.workspace_id,
            connection.server,
            connection.entrance,
        )
        if by_identity.setdefault(identity, connection) != connection:
            raise ValueError("conflicting company-data connection")
    return sorted(
        (connection for connection in by_identity.values() if connection.reads),
        key=lambda connection: (
            connection.platform,
            connection.workspace_id,
            connection.server,
            connection.entrance == "hub",
        ),
    )


def _workspace_name(connection: CompanyConnection) -> str:
    return connection.workspace_name or f"Server {connection.workspace_id}"


def _connection_block(connection: CompanyConnection) -> str:
    return (
        f"{_workspace_name(connection)} ({connection.platform}:{connection.workspace_id})\n"
        f"{connection.server}\n"
        f"Available tools: {', '.join(connection.reads)}\n"
        f"Connection: {connection.address}"
    )


def company_listing(
    connections: Sequence[CompanyConnection],
    *,
    incomplete: bool,
) -> str:
    blocks = [
        _connection_block(connection) for connection in _ordered_connections_with_reads(connections)
    ]
    if not blocks:
        return _ACCESS_UNREADABLE if incomplete else _EMPTY
    if incomplete:
        blocks.append(_PARTIAL)
    return "\n\n".join(blocks)


def company_checked(
    connection: CompanyConnection,
) -> str:
    if not connection.reads:
        return "This company-data connection isn’t available to you."
    return (
        f"Connected to {connection.server} in {_workspace_name(connection)}. "
        f"You can use {', '.join(connection.reads)}."
    )


def company_instructions(
    connections: Sequence[CompanyConnection],
) -> str:
    visible = _ordered_connections_with_reads(connections)
    if not visible:
        return _EMPTY
    parts = [
        "Connect as yourself to search company data you’re allowed to see.",
        *(_connection_block(connection) for connection in visible),
        "Use `list_company_data` to see your connections and `check_company_data` to check one.\n"
        "To change company data, ask in a Daimon chat where you can approve it.",
    ]
    entrances = {connection.entrance for connection in visible}
    if "key" in entrances:
        parts.append(
            "Create a company-data key in Profile. It expires after 30 days. Keep it private."
        )
    if "hub" in entrances:
        parts.append("When your coding tool asks, sign in with the account you use on this server.")
    return "\n\n".join(parts)
