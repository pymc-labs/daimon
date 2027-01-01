"""What a contained run may send to the provider, compared with its grant as it leaves.

A refusal names ids, the run's kind and a fixed reason: never a tool, a header or a body.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from dataclasses import fields
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

import structlog
from daimon.core.contained_run import (
    ContainedClaim,
    ContainedGrant,
    KindRules,
    authority,
    contained_tool_policy,
    kind_rules,
    prove_checked,
)
from daimon.core.stores import contained_sessions
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.errors import AdmissionDenied, DmSourceSealedError
from daimon.core.turn.mutation_gate import SharedGate, initial_send_check, unattended_gate
from mux.contracts.resources import EnvironmentSpec, NetworkPolicy
from mux.drivers.gemini import (
    NO_TOOLS_TOOL,
    DispatchFacts,
    dispatch_facts,
    native_server_name,
)
from mux.errors import ContainmentRefused
from sqlalchemy import text

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from mux.state.lease import Slot
    from pydantic import JsonValue
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)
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


def _rules_of(kind: str, narrower: KindRules | None) -> KindRules:
    """What the kind's own rules allow, less what `narrower` does not; nothing where it has none."""
    own = kind_rules(kind)
    both = (own, own if narrower is None else narrower)
    return KindRules(
        **{
            flag.name: all(rules is not None and getattr(rules, flag.name) for rules in both)
            for flag in fields(KindRules)
        }
    )


class ContainedDispatch:
    """The provider transport's check for one contained run (`ContainedCheck`).

    Only a kind whose rules say so is sent at all (`KindRules.dispatched`): a watch report is not,
    until its own change gives this check the chat session the report is delivered in. The
    rules are those of the run's own kind; `rules` can only take from them."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        hold: ContainedHold,
        secret: bytes,
        owner_gate: SharedGate,
        slot: Slot,
        rules: KindRules | None = None,
    ) -> None:
        self._sessionmaker, self._settings, self._secret = sessionmaker, settings, secret
        self.owner_gate, self._slot = owner_gate, slot
        self._rules, self.hold, self._run = _rules_of(hold.run.kind, rules), hold, hold.run
        self._replaces: str | None = None
        # Inside a block of `replacing`, also once its announcement was used.
        self._announcing = False

    def verified(self, grant: ContainedGrant, agent: str) -> None:
        self.hold.verified = VerifiedGrant(grant, agent)

    def granted(self) -> ContainedGrant:
        return self.hold.current().grant

    @contextmanager
    def replacing(self, session_id: str | None) -> Iterator[None]:
        """A create that is repeated registers no session, and one may fail before it does: the
        announcement ends with the block either way."""
        if self._announcing:
            raise RuntimeError("a replacement is already announced")
        self._announcing, self._replaces = True, session_id
        try:
            yield
        finally:
            self._announcing, self._replaces = False, None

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
                # A refusal undoes what the registration wrote.
                if not await contained_sessions.register(
                    db, self._run, session_id=session_id, replaces=replaces
                ):
                    raise self._refused(session_id, "the run has another session")

    async def environment(self, config: Mapping[str, JsonValue]) -> None:
        with self._checking(str(self._run.id)):
            facts = self._facts()
            if config != _ENVIRONMENT:
                raise self._refused(facts.session_id, "environment")
            async with self._deciding(facts, sending=False):
                pass

    async def upload(self, environment_id: str, path: str, archive: bytes) -> None:
        raise self._refused(environment_id, "upload")

    async def request(self, final: Mapping[str, JsonValue]) -> None:
        with self._checking(str(self._run.id)):
            facts, held, listed = self._facts(), self.hold.current(), self.hold.listed
            surface = self._tools(facts, held.grant, listed, final.get("tools"))
            if final.get("agent") != held.agent:
                raise self._refused(facts.session_id, "agent")
            if facts.environment_id is None or final.get("environment") != facts.environment_id:
                raise self._refused(facts.session_id, "environment")
            previous = final.get("previous_interaction_id")
            if previous is not None and (
                not self._rules.continued or previous != facts.previous_interaction_id
            ):
                raise self._refused(facts.session_id, "continuation")
            # All the turn asked just before it gave its message to the driver, asked again: the
            # driver waits in between, and may offer one message twice. It opens its own short
            # connections, so it comes before the transaction that holds the locks, and its
            # answer is as old as the wait for them (`_deciding`).
            if (admitted := initial_send_check.get()) is not None:
                try:
                    await admitted()
                except (AdmissionDenied, DmSourceSealedError) as error:
                    # The two whose fixed reason the owner is told, so the turn ends with them
                    # (`run_turn`). What they came from stays out, as any other error does.
                    error.__cause__ = error.__context__ = None
                    raise self._refused(
                        facts.session_id, f"check failed ({type(error).__name__})"
                    ) from error
            async with self._deciding(facts, sending=True, proves=held.grant) as db:
                if not await contained_sessions.note_request(
                    db,
                    self._run,
                    session_id=facts.session_id,
                    surface=surface,
                    at=datetime.now(UTC),
                    once=not self._rules.continued,
                ):
                    raise self._refused(facts.session_id, "the run already sent its request")
                # What was compared above is what the run is still held to.
                if self.hold.verified is not held or self.hold.listed is not listed:
                    raise self._refused(facts.session_id, "the grant changed")
                # Here, so that a log that fails undoes the note as any refusal does.
                log.info(
                    "contained.request_passed",
                    session_id=facts.session_id,
                    kind=self._run.kind,
                    tools=sum(len(tools) for _, tools in surface),
                    surface=hashlib.sha256(
                        json.dumps(surface, separators=(",", ":")).encode()
                    ).hexdigest(),
                )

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
        raised, and so out of a traceback or a report of it. A kind that is not sent here is
        refused before anything is asked."""
        if not self._rules.dispatched:
            raise self._refused(resource_id, "this kind is not sent here yet")
        try:
            yield
        except ContainmentRefused:
            raise
        except Exception as error:
            raise self._refused(resource_id, f"check failed ({type(error).__name__})") from None

    def _facts(self) -> DispatchFacts:
        """The session the driver sends for."""
        facts = dispatch_facts.get()
        if facts is None:
            raise self._refused(str(self._run.id), "no session")
        return facts

    @asynccontextmanager
    async def _deciding(
        self, facts: DispatchFacts, *, sending: bool, proves: ContainedGrant | None = None
    ) -> AsyncIterator[AsyncSession]:
        """Every question whose answer can change while a request waits, and the only place for
        one. The body runs in the transaction that holds the locks; a refusal undoes it.

        Every lock comes first, in the order of `contained_sessions`, then that of the record
        in which a request with exactly the grant `proves` its run, and every decision after
        the last of them: nothing waits between an answer and the commit. No lock holds a role
        rule, a routine or the execution of a run that proves nothing, so what decides is the
        last reading of each: of the rule at the end of the owner's gate, then of the
        authority. A change committed after its reading counts as made after the request.

        A gate may ask the platform about the owner and remembers the answer, so the gates are
        asked once before any lock: that answer is then at hand under them. Where it runs out
        in between, one lookup runs under the locks, and a deletion or a release of the
        conversation waits for it; only the answer of the turn's own gate can be older than
        that lookup. All of it reads on one connection at a time: a send has no room for
        another.

        What the turn itself asks before a send (`initial_send_check`) is read before the locks.
        A source room that is sealed while the send waits for one counts as sealed after the
        request, as between that question and any other send. The delivery asks again."""
        async with self._sessionmaker() as db:
            await self._gates(db, facts, sending=sending)
        async with self._sessionmaker.begin() as db:
            if not await contained_sessions.hold(db, self._run):
                raise self._refused(facts.session_id, "not a session of the run")
            # The environment of a new session is made before the run is bound to it.
            current = not sending or await contained_sessions.is_current(
                db, self._run, self._slot, session_id=facts.session_id
            )
            # Written before the answers, since it may wait for the record, and undone by a refusal.
            proven = proves is None or await prove_checked(db, self._settings, self._run, proves)
            # Every lock is held. Nothing from here to the commit waits for another transaction.
            if await contained_sessions.get(db, self._run, session_id=facts.session_id) is None:
                raise self._refused(facts.session_id, "not a session of the run")
            if not current:
                raise self._refused(facts.session_id, "the run goes on in another session")
            await self._gates(db, facts, sending=sending)
            # No kind that is served reads it; for a watch it is the wrong one (see the class).
            session_id = facts.session_id if sending else None
            if not await authority(db, self._settings, self._run, session_id=session_id):
                raise self._refused(facts.session_id, "the run's authority ended")
            if not proven:
                try:
                    # The turn ends with this reason, which is no word about its owner's access.
                    raise AdmissionDenied(reason="private_job_unconfirmed")
                except AdmissionDenied as reason:
                    raise self._refused(facts.session_id, "the run could not be proven") from reason
            yield db

    async def _gates(self, db: AsyncSession, facts: DispatchFacts, *, sending: bool) -> None:
        """The turn's own gate passes, and then the run's owner may still use the agent: the
        owner's gate reads the role rule again after its lookup, so it comes last."""
        gate = unattended_gate.get()
        if gate is None:
            # The runner installs the turn's gate after preparation, which makes the environment.
            if sending:
                raise self._refused(facts.session_id, "no gate")
        elif isinstance(gate, SharedGate):
            await gate.check(db)
        else:
            raise self._refused(facts.session_id, "the turn's gate needs its own connection")
        await self.owner_gate.check(db)

    def _tools(
        self,
        facts: DispatchFacts,
        grant: ContainedGrant,
        listed: frozenset[str] | None,
        tools: JsonValue,
    ) -> list[tuple[str, list[str]]]:
        """What of the grant the run can use now, when `tools` is exactly the grant; the
        stand-in when it is empty."""
        policy = contained_tool_policy(grant)
        if not policy:
            if not self._rules.stand_in or tools != [NO_TOOLS_TOOL]:
                raise self._refused(facts.session_id, "tools")
            return []
        addresses = {DAIMON_SERVER_NAME: grant.own_url, **dict(grant.servers)}
        expected = {native_server_name(name): (addresses[name], policy[name]) for name in policy}
        entries = tools if isinstance(tools, list) else []
        if len(entries) != len(policy) or len(expected) != len(policy):
            raise self._refused(facts.session_id, "tools")
        surface: list[tuple[str, list[str]]] = []
        for entry in entries:
            name = entry.get("name") if isinstance(entry, dict) else None
            granted = expected.pop(name, None) if isinstance(name, str) else None
            if not isinstance(entry, dict) or not isinstance(name, str) or granted is None:
                raise self._refused(facts.session_id, "tools")
            url, allowed = granted
            headers = entry.get("headers")
            if (
                set(entry) != {"type", "name", "url", "allowed_tools", "headers"}
                or entry["type"] != "mcp_server"
                or entry["url"] != url
                or _allowed(entry["allowed_tools"]) != allowed
            ):
                raise self._refused(facts.session_id, "tools")
            if not self._bears(headers, grant):
                raise self._refused(facts.session_id, "credential")
            if name == native_server_name(DAIMON_SERVER_NAME):
                if listed is None:
                    raise self._refused(facts.session_id, "credential")
                allowed = [tool for tool in allowed if tool in listed]
            surface.append((name, allowed))
        return sorted(surface)

    def _bears(self, headers: JsonValue, grant: ContainedGrant) -> bool:
        from daimon.core.mcp_auth import signed_contained_claim

        if not isinstance(headers, dict) or set(headers) != {"Authorization"}:
            return False
        value = headers["Authorization"]
        return (
            isinstance(value, str)
            and value.startswith("Bearer ")
            and signed_contained_claim(value.removeprefix("Bearer "), self._secret)
            == ContainedClaim.of(grant, self._run)
        )


def _allowed(value: JsonValue) -> list[str] | None:
    """The tool names of a server entry's one automatic allowlist, sorted."""
    if not isinstance(value, list) or len(value) != 1:
        return None
    (entry,) = value
    if not isinstance(entry, dict) or set(entry) != {"mode", "tools"} or entry["mode"] != "auto":
        return None
    tools = entry["tools"]
    if not isinstance(tools, list):
        return None
    names = [tool for tool in tools if isinstance(tool, str)]
    return sorted(names) if len(names) == len(tools) else None
