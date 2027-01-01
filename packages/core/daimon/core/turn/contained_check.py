"""What a contained run's check holds, and what the turn's preparation asks of it."""

from __future__ import annotations

from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol

from daimon.core.contained_run import ContainedGrant, RunIdentity
from mux.drivers.gemini import BASE_AGENT, DispatchCheck
from mux.errors import ContainmentRefused


@dataclass(frozen=True)
class VerifiedGrant:
    """A grant and the agent verified with it. One value: whoever compares a request with it
    can see that neither changed meanwhile, because a change is another object."""

    grant: ContainedGrant
    agent: str = BASE_AGENT


@dataclass
class ContainedHold:
    """The one verified grant of a preparation.

    Empty until the last check of the counterpart and its source has passed, and again
    whenever that restarts."""

    run: RunIdentity
    verified: VerifiedGrant | None = None
    # What the server listed to the run's credential: the grant without the tools a live rule
    # closes. It belongs to the credential, as `signed_from` does.
    listed: frozenset[str] | None = None
    # The verified grant the credential in use was signed from; None while none is in use. Once
    # it is not `verified` any more, that credential is withdrawn before another is given.
    signed_from: VerifiedGrant | None = None

    def clear(self) -> None:
        self.verified = None

    def current(self) -> VerifiedGrant:
        if self.verified is None:
            raise ContainmentRefused(str(self.run.id), f"{self.run.kind}: no verified grant")
        return self.verified


class ContainedCheck(DispatchCheck, Protocol):
    """The provider driver's check of one contained run, as its preparation uses it."""

    def verified(self, grant: ContainedGrant, agent: str) -> None:
        """Take the grant and its agent, once nothing about them is left to verify."""
        ...

    def granted(self) -> ContainedGrant:
        """The grant the session is made from; refuses while none is verified."""
        ...

    def replacing(self, session_id: str | None) -> AbstractContextManager[None]:
        """Announce, for one create inside the block, that the session it makes takes over from
        this one of the same run."""
        ...

    async def owns(self, session_id: str | None) -> bool:
        """Whether this is a registered session of the run."""
        ...
