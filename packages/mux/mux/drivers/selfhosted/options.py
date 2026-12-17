"""Per-turn options the host sets on the self-hosted driver."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from mux.drivers.selfhosted import wire

# A `NativePart` in this namespace carries one file (`media_type`, `filename`,
# `data_base64`) for the harness to save for the agent.
FILE_NAMESPACE = "selfhosted.file"


@dataclass(frozen=True, slots=True)
class RepositoryCheckout:
    """A repository the harness clones for the turn; the token is never shown."""

    url: str
    path: str
    ref: str | None = None
    token: str | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class TurnOptions:
    """What the host asks of each turn beyond the message; the defaults add nothing.

    `keys_file` (dotenv text) and the repository tokens are secrets: they stay out
    of every repr, log line and error.
    """

    routing: str | None = None
    web_search: bool = False
    read_only: bool = False
    keys_file: str | None = field(default=None, repr=False)
    repositories: tuple[RepositoryCheckout, ...] = ()
    workers: wire.Workers | None = None
    max_cost_usd: Decimal | None = None
