"""Prepare, confirm and check a change to company data from a person's own app."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncGenerator, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Final, Protocol, cast

import structlog
from daimon.adapters.mcp.door_send import approved_body
from daimon.adapters.mcp.door_transport import DoorRequest
from daimon.adapters.mcp.door_write_protocol import classify_write_response_with_effect
from daimon.adapters.mcp.door_write_transport import (
    SendGuard,
    WriteSuppressed,
    WriteUnconfirmed,
    exchange_guarded,
)
from daimon.adapters.mcp.personal_decision import (
    AgentChatDriver,
    Entrance,
    HubPerson,
    PersonalDecision,
    PersonalRefused,
    Step,
)
from daimon.adapters.mcp.personal_relay import note_refused, refusal_answer
from daimon.core.company_data_calls import note
from daimon.core.company_data_line import NotShowable, change_words
from daimon.core.config import DoorServer, Settings
from daimon.core.door_arguments import ExactArguments, prepare_arguments, validate_argument_text
from daimon.core.door_registration import (
    PersonalRegistration,
    personal_registrations,
    registration_digest,
)
from daimon.core.door_write_face import Unshowable, shown_string
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores import company_data_changes as store
from daimon.core.stores.company_data_changes import Change, Kind, Result
from daimon.core.stores.tenants import list_tenants_by_platform
from daimon.core.stores.workspace_members import list_member_tenant_ids, list_synced
from daimon.core.stores.write_proofs import Success, WriteResolution
from daimon_door import CardWrite, JsonValue, strict_json
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

CONFIRM_TOOLS: Final[dict[Kind, str]] = {
    "everyday": "confirm_change",
    "sensitive": "confirm_sensitive_change",
    "file": "allow_document_edits",
}
NOTHING: Final = "Nothing changed."
OFF: Final = f"{NOTHING} Changes from your own app are switched off. Ask in a Daimon chat."
CHAT: Final = f"{NOTHING} This change can only be made in a Daimon chat."
TOOL_DENIED: Final = f"{NOTHING} This person can't use this tool here."
BAD_TEAM: Final = f"{NOTHING} Name the team exactly: it is missing, blank or has spaces around it."
EXPIRED: Final = f"{NOTHING} This request expired. Ask the Daimon to prepare the change again."
RUNNING: Final = "This is being done now. Use check_change with this request to see how it ended."
UNKNOWN: Final = "I don't know if this happened. Check it before asking again."


NOT_FOUND: Final = (
    f"{NOTHING} I don't know this request. Ask the Daimon to prepare the change again."
)
DIFFERENT: Final = (
    f"{NOTHING} This isn't the exact change Daimon prepared. Send every value exactly as given."
)
READ_S: Final = 125.0
"""The receiver stops a call after 120 seconds and says so. Wait for that answer."""
_FOR_AGENT: Final = "For you, not to pass on:"


class ChangeRefused(Exception):
    """Plain words for why nothing changed."""


class _Decide(Protocol):
    async def __call__(
        self,
        *,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
        approved: CardWrite | None = None,
        step: Step | None = None,
    ) -> PersonalDecision: ...


class WriteExchange(Protocol):
    def __call__(
        self,
        *,
        server: DoorServer,
        token: str,
        protocol: str,
        body: bytes,
        dispatch_deadline: float,
        request_deadline: float,
        consume: Callable[[], bool],
        guard: SendGuard,
        io_seconds: float,
    ) -> Coroutine[Any, Any, tuple[int, str, bool, bytes]]: ...


def outcome(change: Change) -> str:
    """What became of a change, in the same words now and later."""
    match change.state:
        case "waiting":
            return f"Waiting for the person's confirmation: {change.change}"
        case "expired":
            return EXPIRED
        case "running":
            return RUNNING
        case "changed":
            return change.result or "Done."
        case "unchanged":
            return "\n".join(filter(None, ("It was already so.", change.result)))
        case "needs_input" | "refused" | "not_sent":
            return "\n".join(filter(None, (NOTHING, change.result)))
        case "partial":
            return "\n".join(filter(None, ("Only part of this was done.", change.result)))
        case "unknown":
            return "\n".join(filter(None, (UNKNOWN, change.result)))


def _before(earlier: Change | None) -> str:
    if earlier is None:
        return ""
    at = f"{(earlier.dispatch_started_at or earlier.created_at).astimezone(UTC):%H:%M} UTC"
    if earlier.state == "unknown":
        return f"Daimon tried this at {at} and doesn't know if it worked. "
    if earlier.state == "partial":
        return f"Part of this was already done at {at}. "
    return f"You already did this at {at}. " if earlier.state == "changed" else ""


@dataclass(frozen=True, slots=True)
class Ended:
    """How one send ended: for the person, and the tool's own words."""

    state: Result
    result: str | None = None
    data: str | None = None


def _ended(card_done: str, status: int, media: str, session: bool, payload: bytes) -> Ended:
    """Only the receiver says what its tool did. Without that a success is unknown."""
    (resolution, answer), effect = classify_write_response_with_effect(
        request_id=1,
        status_code=status,
        content_type=media,
        mcp_session_id_present=session,
        body=payload,
    )
    if isinstance(resolution, Success):
        said = _for_person(resolution.receipt_text)
        if effect == "changed":
            return Ended("changed", card_done, said)
        return Ended(effect or "unknown", said)
    said = _for_person(answer if isinstance(answer, str) else None)
    if effect == "partial":
        # Part of it is certain, whatever became of the rest.
        return Ended("partial", said)
    if resolution is WriteResolution.LOST or effect == "changed":
        return Ended("unknown", said)
    return Ended("needs_input" if effect == "needs_input" else "refused", said)


def _for_person(said: str | None) -> str | None:
    """The receiver's words without the part it means for an agent alone."""
    return None if said is None else said.partition(_FOR_AGENT)[0].strip() or None


def plain(text: str | None) -> str:
    return "" if text is None else text.replace("\r\n", "\n").replace("\r", "\n").strip()


class ChangeDesk:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: Settings,
        signer: IdentitySigner,
        decide: _Decide,
        exchange: WriteExchange = exchange_guarded,
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._signer = signer
        self._decide = decide
        self._write_exchange = exchange
        self._running: set[asyncio.Task[None]] = set()

    async def enabled(self) -> bool:
        async with self._sessions() as db:
            return (await store.read_switch(db)).enabled

    async def prepare(
        self,
        *,
        driver: AgentChatDriver,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        retry_of: str | None,
    ) -> Change:
        """The stored change: a new one that waits, or an earlier one that already answers."""
        if not await self.enabled():
            raise ChangeRefused(OFF)
        server = target.registration.name
        try:
            exact = prepare_arguments(server, tool, arguments)
        except (ArithmeticError, LookupError, RecursionError, TypeError, ValueError):
            raise ChangeRefused(f"{NOTHING} These values can't be shown exactly.") from None
        change_id = uuid.uuid4()
        workspace = await self.workspace(driver)
        kept: list[Change] = []

        async def keep(db: AsyncSession, decision: PersonalDecision) -> None:
            if not (await store.read_switch(db)).enabled:
                raise ChangeRefused(OFF)
            door = decision.server.door
            card, kind = door.cards.get(tool), door.from_apps.get(tool)
            if card is None or (kind != "everyday" and kind != "sensitive"):
                note("refused", "change_needs_chat")
                raise ChangeRefused(CHAT)
            team = arguments.get("team")
            if "team" in dict(card.fields) and not (
                isinstance(team, str) and team and team == team.strip()
            ):
                raise ChangeRefused(BAD_TEAM)
            change = store.Prepared(
                id=change_id,
                tenant_id=driver.tenant_id,
                account_id=driver.account_id,
                platform_user_id=driver.platform_user_id,
                agent_id=driver.agent_id,
                conversation=driver.grant,
                server=server,
                registration=registration_digest(decision.server),
                tool=tool,
                kind=kind,
                arguments=exact.ordered,
                match_hash=exact.match_hash,
                change="",
                details=None,
            )
            earlier = await store.earlier_same(db, change, exact)
            if earlier is not None and (
                earlier.state in ("waiting", "running")
                or (earlier.state in ("unknown", "partial") and retry_of != earlier.code)
            ):
                kept.append(earlier)
                return
            if earlier is not None:
                waiting = await store.waiting_in(
                    db, conversation=driver.grant, account_id=driver.account_id
                )
                for row in waiting:
                    if (
                        row.tenant_id == change.tenant_id
                        and row.agent_id == change.agent_id
                        and row.platform_user_id == change.platform_user_id
                        and row.server == server
                        and row.tool == tool
                        and row.match_hash == exact.match_hash
                        and exact.matches(
                            prepare_arguments(row.server, row.tool, row.arguments.encode())
                        )
                    ):
                        kept.append(row)
                        return
            try:
                words = change_words(
                    card,
                    exact.ordered,
                    permanent=tool in door.cannot_undo,
                    workspace=workspace,
                    before=_before(earlier),
                )
                kept.append(
                    await store.store(
                        db, replace(change, change=words.change, details=words.details)
                    )
                )
            except NotShowable as refused:
                raise ChangeRefused(f"{NOTHING} {refused}") from None
            except store.SwitchedOff:
                raise ChangeRefused(OFF) from None
            except store.TooMany:
                raise ChangeRefused(
                    f"{NOTHING} {store.MAX_WAITING} changes already wait for this person. They "
                    "confirm those, or let them expire."
                ) from None

        await self._admit(driver, token, target, tool, arguments, change_id, exact, keep)
        return kept[0]

    async def workspace(self, driver: AgentChatDriver) -> str | None:
        """The workspace's name, when this person has more than one."""
        tenants = {
            t.id: t for t in await list_tenants_by_platform(self._sessions, platform="discord")
        }
        tenant = tenants.get(driver.tenant_id)
        if tenant is None:
            raise ChangeRefused(f"{NOTHING} {refusal_answer('membership')[1]}")
        async with self._sessions() as db:
            mine = await list_member_tenant_ids(
                db, platform_user_id=driver.platform_user_id, tenant_ids=tenants.keys()
            )
            if len(mine | {driver.tenant_id}) < 2:
                return None
            names = await list_synced(db, tenant_ids=[driver.tenant_id])
        fallback = f"Server {tenant.external_id}"
        name = names.get(driver.tenant_id, "")
        try:
            validate_argument_text(name)
            return shown_string(name) or fallback
        except (ValueError, Unshowable):
            return fallback

    async def _admit(
        self,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        change_id: uuid.UUID,
        exact: ExactArguments,
        step: Step | None = None,
    ) -> PersonalDecision:
        body: dict[str, JsonValue] = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        }
        try:
            return await self._decide(
                entrance=entrance,
                token=token,
                target=target,
                admitted=DoorRequest(body, PROTOCOL_VERSION),
                approved=CardWrite(str(change_id), exact.op),
                step=step,
            )
        except PersonalRefused as refused:
            note_refused(refused)
            if refused.reason == "tool":
                raise ChangeRefused(TOOL_DENIED) from None
            raise ChangeRefused(f"{NOTHING} {refusal_answer(refused.reason)[1]}") from None

    async def waiting(self, *, conversation: str, account_id: uuid.UUID) -> list[Change]:
        async with self._sessions() as db:
            return await store.waiting_in(db, conversation=conversation, account_id=account_id)

    async def find(
        self, code: str, *, platform_user_id: str, accounts: Sequence[uuid.UUID]
    ) -> Change | None:
        async with self._sessions() as db:
            return await store.find(
                db,
                code=code.strip().upper(),
                platform_user_id=platform_user_id,
                accounts=accounts,
            )

    async def confirm(
        self,
        *,
        kind: Kind,
        change: str,
        code: str,
        details: str | None,
        platform_user_id: str,
        accounts: Sequence[uuid.UUID],
        token: str,
        expires_at: datetime,
        wait_left: Callable[[], float],
    ) -> Change:
        """Send the stored change once, if this is exactly it. The answer is its state, after at
        most `wait_left` seconds."""
        row = await self.find(code, platform_user_id=platform_user_id, accounts=accounts)
        if row is None:
            raise ChangeRefused(NOT_FOUND)
        if row.state == "expired" and not await self.enabled():
            raise ChangeRefused(OFF)
        if row.state != "waiting":
            return row
        if row.kind != kind:
            right = CONFIRM_TOOLS.get(row.kind)
            if right is None:
                raise ChangeRefused(CHAT)
            raise ChangeRefused(f"{NOTHING} This change needs {right}.")
        if plain(change) != plain(row.change) or plain(details) != plain(row.details):
            raise ChangeRefused(DIFFERENT)
        try:
            async with self._sessions.begin() as db:
                claim = await store.claim(db, row)
        except store.SwitchedOff:
            raise ChangeRefused(OFF) from None
        except store.TooMany:
            raise ChangeRefused(
                f"{NOTHING} You confirmed {store.PER_HOUR[kind]} changes of this kind in the "
                "last hour. Try again later."
            ) from None
        if claim is not None:
            task = asyncio.create_task(self._send(row, claim, token, expires_at))
            self._running.add(task)
            task.add_done_callback(self._finished)
            # The task goes on when the app disconnects or this wait ends.
            await asyncio.wait({task}, timeout=wait_left())
        row = await self.find(code, platform_user_id=platform_user_id, accounts=accounts)
        if row is None:
            raise ChangeRefused(NOT_FOUND)
        return row

    def _finished(self, task: asyncio.Task[None]) -> None:
        self._running.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            # The stored times determine what happened. Log only the failure type.
            log.warning("company_data.change_failed", error_type=type(error).__name__)

    async def _send(self, row: Change, claim: uuid.UUID, token: str, expires_at: datetime) -> None:
        try:
            ended = await self._exchange(row, claim, token, expires_at)
        except ChangeRefused as refused:
            ended = Ended("not_sent", str(refused).removeprefix(NOTHING).strip())
        except WriteSuppressed:
            ended = Ended("not_sent")
        except WriteUnconfirmed:
            ended = Ended("unknown")
        async with self._sessions.begin() as db:
            await store.settle(db, row.id, claim, ended.state, result=ended.result, data=ended.data)

    async def _exchange(
        self, row: Change, claim: uuid.UUID, token: str, expires_at: datetime
    ) -> Ended:
        targets = {t.registration.name: t for t in personal_registrations(self._settings)}
        target = targets.get(row.server)
        if target is None:
            raise ChangeRefused(refusal_answer("connection")[1])
        exact = prepare_arguments(row.server, row.tool, row.arguments.encode())
        arguments = cast("dict[str, JsonValue]", strict_json(row.arguments))
        person = HubPerson(
            row.tenant_id, row.account_id, row.platform_user_id, row.agent_id, expires_at
        )
        first = await self._admit(person, token, target, row.tool, arguments, row.id, exact)
        server = first.server
        card = server.door.cards.get(row.tool)
        if (
            registration_digest(server) != row.registration
            or card is None
            or server.door.from_apps.get(row.tool) != row.kind
        ):
            raise ChangeRefused("The connection changed. Ask the Daimon to prepare it again.")
        document = first.document
        assert document is not None and server.workspaces is not None
        (workspace,) = server.workspaces
        signed, audience, _ = self._signer.approved_write_token(
            server, workspace, datetime.now(UTC), document
        )
        assert audience is not None
        sent = False
        stopped: list[ChangeRefused] = []

        def consume() -> bool:
            nonlocal sent
            mine, sent = not sent, True
            return mine

        async def start(db: AsyncSession, last: PersonalDecision) -> None:
            # Everything is decided again under the erasure, tenant and person locks, and this
            # mark commits with that decision.
            if last.document != document or last.server != server:
                raise ChangeRefused("Your access changed. Ask the Daimon to prepare it again.")
            try:
                started = await store.start_dispatch(db, row.id, claim)
            except store.SwitchedOff:
                raise ChangeRefused(OFF) from None
            if not started:
                raise ChangeRefused(EXPIRED)

        @asynccontextmanager
        async def guard(_deadline: float) -> AsyncGenerator[None]:
            try:
                await self._admit(person, token, target, row.tool, arguments, row.id, exact, start)
            except ChangeRefused as refused:
                stopped.append(refused)
                raise
            yield

        try:
            answer = await self._write_exchange(
                server=server,
                token=signed,
                protocol=PROTOCOL_VERSION,
                body=approved_body(1, row.tool, exact.ordered, audience),
                dispatch_deadline=first.deadline,
                request_deadline=asyncio.get_running_loop().time() + READ_S,
                consume=consume,
                guard=guard,
                io_seconds=READ_S,
            )
        except WriteSuppressed:
            if stopped:
                raise stopped[0] from None
            raise
        return _ended(card.done, *answer)
