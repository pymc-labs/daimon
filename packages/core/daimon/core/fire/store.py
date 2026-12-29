"""Where a fire records what happened: the one storage seam the fire core sees."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any, Final, Literal, Protocol

from daimon.core.config import Settings
from daimon.core.routine_owner_notice import RoutineProblem
from daimon.core.routine_sandbox import RoutineSandbox
from daimon.core.turn.termination import TerminationReason
from sqlalchemy.ext.asyncio import AsyncSession

#: How a fire ended. `unstarted`: a shutdown stopped it before its agent received anything.
FireStatus = Literal["ok", "failed", "skipped", "unreadable", "unstarted"]
#: The ends that give the claimed slot back, so the next tick, or the restarted scheduler,
#: runs it: a feature read that failed, and a fire stopped before it reached its agent.
SLOT_GIVEN_BACK: Final[frozenset[FireStatus]] = frozenset({"unreadable", "unstarted"})
#: What a refusal is fenced on: the whole claim, the destination with the private
#: revision, or the private revision alone.
Fence = Literal["claim", "destination", "private"]


@dataclass(frozen=True)
class FireResult:
    """A fire's result: its reply, the files and hold it is delivered with, and how."""

    tail: str
    payload: str | None = None
    hold: dict[str, Any] | None = None
    delivery: Literal["pending", "skipped"] | None = None
    note: str | None = None
    producing_agent_id: str | None = None
    #: What the run said kept it from its task (`report_routine_problem`), if anything.
    problem: RoutineProblem | None = None


class FireGuardStore(Protocol):
    """What the fire guard (`fire`) records through, fenced on what fired."""

    def execution(self, lifetime_s: float) -> AbstractAsyncContextManager[None]:
        """The execution grant the turn runs under."""
        ...

    async def fail(
        self, session: AsyncSession, *, error: str, reason: TerminationReason | None
    ) -> bool | None:
        """Return whether the room was told, or None if an existing outcome won."""
        ...

    def tell_owner(self, reason: str | None, *, channel_told: bool | None) -> None:
        """Offer a notice for a recorded failure. A rejected write tells nobody."""
        ...


class FireStore(FireGuardStore, Protocol):
    """Every write a fire's turn makes (`fire_turn`), each fenced on what fired."""

    async def refuse(
        self,
        session: AsyncSession,
        reason: str,
        *,
        error: str | None = None,
        fault: bool = False,
        tell: bool = True,
        fence: Fence = "claim",
    ) -> None:
        """Record a fire refused before it ran, as an issue; `tell` False tells nobody."""
        ...

    async def pause_for_lapsed_role(self, session: AsyncSession, *, error: str) -> bool:
        """Pause for an owner who lost a role the agent needs; whether this call paused it."""
        ...

    async def lapsed_role_card(self, server: str | None) -> tuple[str, str]:
        """The card DMed to the owner after a lapsed-role pause, naming `server` if known."""
        ...

    async def heal_agent_id(self, agent_id: str) -> bool:
        """Record the agent id the fire resolved; False when an edit raced the fire."""
        ...

    async def sandbox(self, settings: Settings, *, platform: str) -> RoutineSandbox | None:
        """The built-in sandbox the fire runs with, if an admin opted it in."""
        ...

    async def finish(self, result: FireResult) -> None:
        """Record the result and queue its delivery, on a fresh session."""
        ...
