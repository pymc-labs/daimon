"""What a contained run may send to the provider, compared with its grant as it leaves.

A refusal names ids, the run's kind and a fixed reason: never a tool, a header or a body.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Literal

from daimon.core.contained_run import (
    ContainedGrant,
    authority,
)
from daimon.core.stores import contained_sessions
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.mutation_gate import unattended_gate
from mux.contracts.resources import EnvironmentSpec, NetworkPolicy
from mux.drivers.gemini import (
    DispatchFacts,
    dispatch_facts,
)
from mux.errors import ContainmentRefused
from sqlalchemy import text

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from pydantic import JsonValue
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_ENVIRONMENT: dict[str, JsonValue] = {"sources": [], "network": "disabled"}
"""`contained_environment` as the driver sends it."""

_SHORT_WAIT = text("SET LOCAL lock_timeout = '100ms'")
"""As long as the driver's record store waits. The driver holds its account's record while it
asks for a session, and a deletion that holds the account waits for that record: the database
cannot see that circle, so the session is refused and the deletion goes on."""


def contained_environment(name: str) -> EnvironmentSpec:
    """A contained run's sandbox: no sources, with the network setting disabled. What the run
    may use is held by its tools, not by this."""
    return EnvironmentSpec(name=name, network=NetworkPolicy(mode="none"))


class ContainedDispatch:
    """The provider transport's check for one contained run (`ContainedCheck`).

    A watch report is refused, as one whose authority ended: that asks for the chat session the
    report is delivered in, which this check gets with the watch's own change."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        settings: Settings | None,
        *,
        hold: ContainedHold,
    ) -> None:
        self._sessionmaker, self._settings = sessionmaker, settings
        self.hold, self._run = hold, hold.run
        self._replaces: str | None = None

    def verified(self, grant: ContainedGrant, agent: str) -> None:
        self.hold.verified = VerifiedGrant(grant, agent)

    def granted(self) -> ContainedGrant:
        return self.hold.current().grant

    @contextmanager
    def replacing(self, session_id: str | None) -> Iterator[None]:
        """A create that is repeated registers no session, and one may fail before it does: the
        announcement ends with the block either way."""
        if self._replaces is not None:
            raise RuntimeError("a replacement is already announced")
        self._replaces = session_id
        try:
            yield
        finally:
            self._replaces = None

    async def owns(self, session_id: str | None) -> bool:
        if session_id is None:
            return False
        async with self._sessionmaker() as db:
            return await contained_sessions.get(db, self._run, session_id=session_id) is not None

    async def session(self, session_id: str) -> None:
        """Called inside the driver's own transaction, and the only one of these that opens a
        connection there. A self-hosted environment is asked there too: it has no session yet,
        so it is refused before one is opened."""
        replaces, self._replaces = self._replaces, None
        with self._checking(session_id):
            async with self._sessionmaker.begin() as db:
                await db.execute(_SHORT_WAIT)
                registered = await contained_sessions.register(
                    db, self._run, session_id=session_id, replaces=replaces
                )
            if not registered:
                raise self._refused(session_id, "the run has another session")

    async def environment(self, config: Mapping[str, JsonValue]) -> None:
        with self._checking(str(self._run.id)):
            facts = await self._live()
            if config != _ENVIRONMENT:
                raise self._refused(facts.session_id, "environment")

    async def upload(self, environment_id: str, path: str, archive: bytes) -> None:
        raise self._refused(environment_id, "upload")

    async def request(self, final: Mapping[str, JsonValue]) -> None:
        """Every request, until it is compared with the grant."""
        raise self._refused(str(self._run.id), "request")

    async def made(
        self, kind: Literal["interaction", "environment"], provider_id: str, key_digest: str
    ) -> None:
        """Nothing is kept yet; so a create outside any session (no facts) passes too."""

    def _refused(self, resource_id: str, reason: str) -> ContainmentRefused:
        return ContainmentRefused(resource_id, f"{self._run.kind}: {reason}")

    @contextmanager
    def _checking(self, resource_id: str) -> Iterator[None]:
        """A check that cannot finish refuses: the driver would otherwise read any other
        error as a send whose outcome is unknown. The error's own words stay out of what is
        raised, and so out of a traceback or a report of it."""
        try:
            yield
        except ContainmentRefused:
            raise
        except Exception as error:
            raise self._refused(resource_id, f"check failed ({type(error).__name__})") from None

    async def _live(self) -> DispatchFacts:
        """The run may still act, in a session of its own. Its authority, which can end at any
        time, is read last."""
        facts = dispatch_facts.get()
        if facts is None:
            raise self._refused(str(self._run.id), "no session")
        if not await self.owns(facts.session_id):
            raise self._refused(facts.session_id, "not a session of the run")
        if (gate := unattended_gate.get()) is not None:
            await gate()
        async with self._sessionmaker() as db:
            live = await authority(db, self._settings, self._run)
        if not live:
            raise self._refused(facts.session_id, "the run's authority ended")
        return facts
