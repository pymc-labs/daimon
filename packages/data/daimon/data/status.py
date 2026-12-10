"""A source's status: where it stands, and the lines each part of the copy adds below that.

`state_of` is the one place the order of the states lives: retired, purging or purged (an
operator stopped it, over all else); Demo chat off; not started (no work row); stopped (Discord
refused the bot's credential, refused the bot the whole server, or it can read no room); the
first copy; waiting (on Discord: a parent's listing held for a reason, or a mark whose read
Discord refused; or on an operator: days held for review); catching up (anything else owed);
up to date (nothing owed). No run's result is read. Being published is
not a state: `readable` sits beside it, so a source not yet readable still says what it owes.

A status is a head line and the lines of each `Part`, one part per concern, each in a slot of
`SLOTS`. `read` runs the parts in the caller's transaction, scoped to the source's workspace;
a part reads counts and its own rows, makes no request and writes nothing. A source an
operator stopped prints its head alone. Below the head come the problems (a person must act),
then what waits (on Discord or on time), then notes, each group in slot order. A part that
raises becomes one problem line, `<slot>.part_failed.<part>` (the part's class), and the
other parts still print. The parts a deployment reads are `daimon.data.status_parts.PARTS`: a
new kind of line is a new `Part` in its owner's module and one entry there.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, Protocol

import structlog
from daimon.core.config import Settings
from daimon.core.data_store.failures import log_failure
from daimon.core.ids import SourceId, TenantId
from daimon.data.copy import CredentialStop, Debts, deletion_on
from daimon.data.store import Publication
from sqlalchemy.ext.asyncio import AsyncConnection

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

type Closed = Literal["retired", "purging", "purged"]
"""A source an operator stopped: nobody reads it and it does not copy."""
type SourceState = Literal[
    Closed, "off", "not_started", "stopped", "first_copy", "waiting", "catching_up", "up_to_date"
]
"""Where a source stands, the first that holds in this order."""

CLOSED: Final[tuple[Closed, ...]] = ("retired", "purging", "purged")

type Severity = Literal["problem", "waiting", "note"]
"""A person must act; Discord or time must act; for information."""
type Slot = Literal[
    "permissions",
    "head",
    "progress",
    "hidden",
    "refused",
    "credential",
    "review",
    "erasure",
    "place",
    "worker",
    "scrub",
    "search",
    "embedding",
]
"""Where a part's lines go: whether anybody can read for want of room permissions, the head
part, then one slot per concern."""

SLOTS: Final[tuple[Slot, ...]] = (
    "permissions",
    "head",
    "progress",
    "hidden",
    "refused",
    "credential",
    "review",
    "erasure",
    "place",
    "worker",
    "scrub",
    "search",
    "embedding",
)
SEVERITIES: Final[tuple[Severity, ...]] = ("problem", "waiting", "note")
#: The key of the head part's line that is the report's first line.
HEAD: Final = "head.state"
#: The line in place of a part that raised; the log has the error.
PART_FAILED: Final = "Part of this status could not be read ({slot}). The log says why."


def state_of(
    publication: Publication, off: bool, owed: Debts, *, credential_stopped: bool = False
) -> SourceState:
    """The first state that holds, in the one fixed order. Held days make a source wait only
    while they may be deleted (`deletion_on`); kept, they are a line under the state."""
    if publication in CLOSED:
        return publication
    if off:
        return "off"
    if owed.first_copy is None:
        return "not_started"
    if credential_stopped or owed.stop_line() is not None:
        return "stopped"
    if owed.first_copy:
        return "first_copy"
    if owed.held() or (owed.in_review and deletion_on()):
        return "waiting"
    if not owed.none():
        return "catching_up"
    return "up_to_date"


@dataclass(frozen=True, slots=True)
class Line:
    """One line below the head: `key` is "<slot>.<what>", unique in a report; `text` is one
    plain sentence or two, with no indent."""

    key: str
    severity: Severity
    text: str


@dataclass(frozen=True, slots=True)
class Context:
    """What every part is given: the caller's transaction, scoped to the source's workspace,
    the source, what it owes (read once for all parts), the bot credential's stop (read once
    for every source), and the schedule's clock (`now`, the database's when None)."""

    conn: AsyncConnection
    settings: Settings
    tenant: TenantId
    source: SourceId
    guild: str
    publication: Publication
    off: bool
    """Demo chat is off in the workspace."""
    owed: Debts
    now: datetime | None = None
    credential: CredentialStop | None = None
    """The deployment's bot credential, stopped: Discord refused it."""

    def state(self) -> SourceState:
        stopped = self.credential is not None
        return state_of(self.publication, self.off, self.owed, credential_stopped=stopped)


class Part(Protocol):
    """The lines one concern adds to a source's status: none while it is healthy."""

    @property
    def slot(self) -> Slot: ...

    async def lines(self, at: Context) -> Sequence[Line]: ...


@dataclass(frozen=True, slots=True)
class StatusReport:
    """A source's status: its state, whether people can read it, its head line and the lines
    below, in the order they print."""

    source: SourceId
    guild: str
    state: SourceState
    readable: bool
    head: str
    lines: tuple[Line, ...]

    def render(self) -> list[str]:
        """The head, then each line indented by two spaces."""
        return [self.head, *(f"  {line.text}" for line in self.lines)]


async def read(at: Context, parts: Sequence[Part]) -> StatusReport:
    """The source's report from `parts`, each in a savepoint of `at.conn`, so one that raises
    leaves the transaction usable for the rest."""
    state = at.state()
    closed = state in CLOSED
    if closed:  # the head line alone: what it owes or why it waited no longer applies
        parts = [p for p in parts if p.slot == "head"]
    got = [line for part in parts for line in await _lines(part, at)]
    head = next((line.text for line in got if line.key == HEAD), None)
    rest = [] if closed else [line for line in got if line.key != HEAD]
    rest.sort(key=lambda line: SEVERITIES.index(line.severity))  # stable: slot order stays
    return StatusReport(
        source=at.source,
        guild=at.guild,
        state=state,
        readable=at.publication == "published",
        head=f"Server {at.guild}:" if head is None else head,
        lines=tuple(rest),
    )


async def _lines(part: Part, at: Context) -> Sequence[Line]:
    try:
        async with at.conn.begin_nested():
            return await part.lines(at)
    except Exception as err:
        name = type(part).__name__
        log_failure(log, "data.status.part_failed", err, slot=part.slot, part=name)
        key = f"{part.slot}.part_failed.{name}"
        return (Line(key, "problem", PART_FAILED.format(slot=part.slot)),)
