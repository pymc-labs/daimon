"""Per-turn options the host sets on the self-hosted driver."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal

from mux.contracts.ids import ResourceRef
from mux.contracts.profile import Effort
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

    effort: Effort | None = None
    web_search: bool = False
    read_only: bool = False
    #: Asked as each request is built: whether this turn may run built-ins (None: yes).
    builtins: Callable[[], bool] | None = None
    keys_file: str | None = field(default=None, repr=False)
    repositories: tuple[RepositoryCheckout, ...] = ()
    #: Sent after the agent's own instructions, for this turn only.
    extra_instructions: str = ""
    workers: wire.Workers | None = None
    max_cost_usd: Decimal | None = None
    command_s: float | None = None
    #: The only hosts that may run the model; the turn is refused where that can't be held.
    hosts: wire.HostRule | None = None


@dataclass(frozen=True, slots=True)
class ModelAbilities:
    """What the admitted model can take; a turn sends nothing beyond it.

    The defaults allow everything: a driver given no abilities leaves the choice to the host.
    `web_search` means the model searches and the search has a known price; `input` holds the
    model's input kinds (`image`, `video`, ...).
    """

    effort: bool = True
    web_search: bool = True
    input: frozenset[str] = frozenset({"text", "image", "file", "audio", "video"})


# The abilities frozen for one turn: the session and the turn id name the admission.
Abilities = Callable[[ResourceRef, str], Awaitable[ModelAbilities]]
