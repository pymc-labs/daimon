"""Edits to one Google file a person opened from their own app.

The agent asks (`prepare_file_access`), or the app itself by using a file that is not open. The
person's app says yes at the hub (`allow_document_edits`), and for 30 minutes that Daimon
conversation, or that person's apps, read the file's outline and edit it. Every edit goes through
`decide_personal` and is recorded in the same transaction.
"""

from __future__ import annotations

import asyncio
import json
import math
import uuid
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Protocol, cast

import httpx
import structlog
from daimon.adapters.mcp.company_data_changes import (
    CONFIRM_TOOLS,
    EXPIRED,
    NOT_FOUND,
    NOTHING,
    OFF,
    ChangeDesk,
    ChangeRefused,
)
from daimon.adapters.mcp.door_relay import EDITS_UNAVAILABLE
from daimon.adapters.mcp.door_transport import BufferedDoorReply, DoorRequest
from daimon.adapters.mcp.personal_decision import (
    AgentChatDriver,
    Entrance,
    FileUse,
    HubPerson,
    PersonalDecision,
    PersonalRefused,
    Step,
)
from daimon.adapters.mcp.personal_relay import exchange_personal, note_refused, refusal_answer
from daimon.core.company_data_calls import note, open_call
from daimon.core.config import DoorServer, Settings
from daimon.core.door_arguments import edit_words, prepare_edit_arguments
from daimon.core.door_registration import (
    PersonalRegistration,
    personal_registrations,
    registration_digest,
)
from daimon.core.door_routine import EDIT_REFUSED
from daimon.core.door_selection import door_declaration
from daimon.core.mcp_identity import IdentitySigner
from daimon.core.mcp_rpc import PROTOCOL_VERSION
from daimon.core.stores import company_data_changes as changes
from daimon.core.stores import file_grants as store
from daimon.core.stores.accounts import key_share_lock_account
from daimon.core.stores.company_data_changes import Change
from daimon.core.stores.file_grants import Conversation, Permission
from daimon_door import (
    FILE_KEY,
    FileFacts,
    FileGrantWrite,
    JsonValue,
    digest,
    read_file_facts,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

MAX_OPEN = 5
TOO_MANY_OPEN = (
    f"{NOTHING} {MAX_OPEN} files are open already. Stop editing, or wait until one closes."
)
NOT_OPEN = (
    "approval_required: the person hasn't allowed this file in this conversation. Call "
    "prepare_file_access first."
)
OWN_APP = "own app"
"""In place of an agent's setup, for a file open to the person's own apps."""
VIEW_ONLY = "You can open this file but not change it. Ask its owner for edit access."
_NAMES = {"document": "Google Doc", "spreadsheet": "Google Sheet", "presentation": "Google Slides"}


class _Decide(Protocol):
    async def __call__(
        self,
        *,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        admitted: DoorRequest,
        approved: FileGrantWrite | None = None,
        step: Step | None = None,
        file_use: FileUse | None = None,
    ) -> PersonalDecision: ...


def _call(tool: str, arguments: dict[str, JsonValue]) -> DoorRequest:
    params: dict[str, JsonValue] = {"name": tool, "arguments": arguments}
    body: dict[str, JsonValue] = {"jsonrpc": "2.0", "id": 1, "method": "tools/call"}
    return DoorRequest({**body, "params": params}, PROTOCOL_VERSION)


def _said(reply: BufferedDoorReply) -> tuple[bool, str] | None:
    result = None if reply.answer is None else reply.answer.get("result")
    if not isinstance(result, dict):
        return None
    blocks = cast("list[dict[str, JsonValue]]", result["content"])
    words = "\n".join(str(block["text"]) for block in blocks if block["type"] == "text")
    return result.get("isError") is True, words


async def _number(db: AsyncSession) -> int | None:
    """The switch's number, held until this transaction ends; None while it is off."""
    switch = await changes.read_switch(db)
    return switch.generation if switch.enabled else None


class NotOpen(ChangeRefused):
    """The file is not open here, or not any more."""


class _Closed(Exception):
    def __init__(self, why: store.Closed) -> None:
        super().__init__(why)
        self.why: store.Closed = why


class FileDesk:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: Settings,
        signer: IdentitySigner,
        decide: _Decide,
        changes: ChangeDesk,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._signer = signer
        self._decide = decide
        self._changes = changes
        self._transport = transport

    def works_on_a_file(self, target: PersonalRegistration, tool: str) -> bool:
        found = door_declaration(self._settings, target.registration)
        return found is not None and found.door.from_apps.get(tool) == "file"

    def _declared(self, target: PersonalRegistration) -> DoorServer:
        found = door_declaration(self._settings, target.registration)
        if found is None:
            raise ChangeRefused(refusal_answer("connection")[1])
        return found

    @staticmethod
    def _where(driver: Entrance, target: PersonalRegistration) -> Conversation:
        return Conversation(
            driver.tenant_id,
            driver.account_id,
            driver.platform_user_id,
            driver.grant if isinstance(driver, AgentChatDriver) else None,
            driver.agent_id,
            target.registration.name,
            "app",
        )

    async def prepare(
        self,
        *,
        driver: Entrance,
        token: str,
        target: PersonalRegistration,
        file: str,
        agent: str | None,
        setup: str,
    ) -> Change:
        """Ask the server what this file is, then keep one request to open it. `agent` is None
        for the person's own app."""
        server, where = self._declared(target), self._where(driver, target)
        tool = next((t for t, use in server.door.from_apps.items() if use == "facts"), None)
        async with self._sessions() as db:
            switch = await changes.read_switch(db)
        if not switch.enabled:
            raise ChangeRefused(OFF)
        if tool is None:
            raise ChangeRefused(f"{NOTHING} Files can't be opened from apps here.")
        if (call := open_call()) is not None:
            call.tool = tool  # Daimon picks the tool that tells what the file is.
        decision = await self._admit(driver, token, target, tool, {"file": file}, "facts")
        reply = await exchange_personal(decision, signer=self._signer, transport=self._transport)
        said, facts = _said(reply), reply.file
        if said is None or said[0] or facts is None:
            raise ChangeRefused(said[1] if said and said[0] else "I can't open that file now.")
        if facts.id != file:
            raise ChangeRefused("I can’t confirm which file the company-data server found.")
        if not facts.can_edit:
            raise ChangeRefused(VIEW_ONLY)
        kept = {"facts": facts.meta()[FILE_KEY], "setup": setup}
        prepared = changes.Prepared(
            id=uuid.uuid4(),
            tenant_id=driver.tenant_id,
            account_id=driver.account_id,
            platform_user_id=driver.platform_user_id,
            agent_id=driver.agent_id,
            conversation=where.id,
            server=target.registration.name,
            registration=registration_digest(server),
            tool=tool,
            kind="file",
            arguments=json.dumps(kept, ensure_ascii=False),
            match_hash=digest(facts.id),
            change=_line(facts, await self._changes.workspace(driver), agent),
            details=None,
        )
        try:
            async with self._sessions.begin() as db:
                await key_share_lock_account(db, account_id=driver.account_id)
                if (await changes.read_switch(db)).generation != switch.generation:
                    raise ChangeRefused(OFF)
                await changes.drop_waiting(
                    db,
                    accounts=[driver.account_id],
                    platform_user_id=driver.platform_user_id,
                    kind="file",
                    same=prepared,
                )
                return await changes.store(db, prepared)
        except changes.SwitchedOff:
            raise ChangeRefused(OFF) from None
        except changes.TooMany:
            raise ChangeRefused(f"{NOTHING} Too many requests already wait for you.") from None

    async def allow(
        self,
        *,
        change: str,
        code: str,
        platform_user_id: str,
        accounts: Sequence[uuid.UUID],
        token: str,
        expires_at: datetime,
    ) -> Change:
        """The person's app said yes to exactly this line. The answer is the request's state."""
        row = await self._changes.find(code, platform_user_id=platform_user_id, accounts=accounts)
        if row is None:
            raise ChangeRefused(NOT_FOUND)
        if row.kind != "file":
            raise ChangeRefused(f"{NOTHING} This change needs {CONFIRM_TOOLS[row.kind]}.")
        if row.state == "expired" and not await self._changes.enabled():
            raise ChangeRefused(OFF)
        if row.change and change != row.change:
            raise ChangeRefused(f"{NOTHING} This isn't the exact line Daimon prepared.")
        if row.state != "waiting":
            return await self.told(row)
        targets = {t.registration.name: t for t in personal_registrations(self._settings)}
        target = targets.get(row.server)
        if target is None or registration_digest(self._declared(target)) != row.registration:
            raise ChangeRefused(f"{NOTHING} The connection changed. Ask the Daimon again.")
        facts, setup = _facts(row), json.loads(row.arguments)["setup"]
        try:
            async with self._sessions.begin() as db:
                claim = await changes.claim(db, row)
        except changes.SwitchedOff:
            raise ChangeRefused(OFF) from None
        except changes.TooMany:
            raise ChangeRefused(f"{NOTHING} You opened many files. Try again later.") from None
        if claim is not None:
            await self._open(row, claim, target, facts, setup, token, expires_at)
        found = await self._changes.find(code, platform_user_id=platform_user_id, accounts=accounts)
        if found is None:
            raise ChangeRefused(NOT_FOUND)
        return await self.told(found)

    async def told(self, row: Change) -> Change:
        """The request as it is now: once a file was opened, what is left of the permission."""
        if row.kind != "file" or row.state != "changed":
            return row
        if not row.arguments:
            return replace(row, result="The permission to edit this file is over.")
        facts = _facts(row)
        assert row.dispatch_started_at is not None
        async with self._sessions() as db:
            left = await store.left(
                db,
                _conversation(row),
                facts.id,
                since=row.dispatch_started_at,
                generation=await _number(db),
            )
        if left is None:
            return replace(row, result=f"The permission to edit {_quoted(facts.title)} is over.")
        minutes, edits = math.ceil(left[0].total_seconds() / 60), left[1]
        return replace(
            row,
            result=f"Daimon can edit {_quoted(facts.title)} for {minutes} more "
            f"minute{'' if minutes == 1 else 's'}, up to {edits} more "
            f"edit{'' if edits == 1 else 's'}.",
        )

    async def _open(
        self,
        row: Change,
        claim: uuid.UUID,
        target: PersonalRegistration,
        facts: FileFacts,
        setup: str,
        token: str,
        expires_at: datetime,
    ) -> None:
        """The yes, the permission and the last check of who asks are one transaction."""
        person = HubPerson(
            row.tenant_id, row.account_id, row.platform_user_id, row.agent_id, expires_at
        )

        async def step(db: AsyncSession, _decision: PersonalDecision) -> None:
            switch = await changes.read_switch(db)
            # The limit counts every workspace, so one yes of this person at a time.
            await changes.hold_person(db, row.platform_user_id)
            try:
                started = await changes.start_dispatch(db, row.id, claim)
            except changes.SwitchedOff:
                raise ChangeRefused(OFF) from None
            if not started:
                raise ChangeRefused(EXPIRED)
            number = switch.generation
            await store.open_from_app(db, _conversation(row), facts, setup=setup, generation=number)
            opened = await store.open_from_apps(db, user=row.platform_user_id, generation=number)
            if opened > MAX_OPEN:
                raise ChangeRefused(TOO_MANY_OPEN)
            if not await changes.settle(db, row.id, claim, "changed"):
                raise ChangeRefused(EXPIRED)

        try:
            await self._admit(person, token, target, row.tool, {"file": facts.id}, "facts", step)
        except ChangeRefused as refused:
            why = str(refused).removeprefix(NOTHING).strip()
            async with self._sessions.begin() as db:
                await changes.settle(db, row.id, claim, "not_sent", result=why)

    async def stop(self, *, platform_user_id: str, accounts: Sequence[uuid.UUID]) -> str:
        """End everything this person opened from apps, and every request that still waits."""
        async with self._sessions.begin() as db:
            titles = await store.stop_app(db, accounts=accounts, user=platform_user_id)
            waiting = await changes.drop_waiting(
                db, accounts=accounts, platform_user_id=platform_user_id, kind="file"
            )
        said = [f"Stopped editing {_quoted(title)}." for title in titles]
        if waiting:
            said.append("Requests to open a file no longer wait.")
        return "\n".join(said) or "No file was open."

    async def use(
        self,
        *,
        person: HubPerson,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
    ) -> str | Change:
        """Use a file from the person's own app: the answer, or the request to open it first."""
        kind = dict(self._declared(target).door.tools).get(tool)
        send = self.read if kind == "read" else self.edit
        file = arguments.get("file")
        if not isinstance(file, str):
            raise ChangeRefused(f"{NOTHING} Pass the file's id as `file`.")
        try:
            return await send(
                driver=person,
                token=token,
                target=target,
                tool=tool,
                arguments=arguments,
                setup=OWN_APP,
            )
        except NotOpen:
            return await self.prepare(
                driver=person, token=token, target=target, file=file, agent=None, setup=OWN_APP
            )

    async def read(
        self,
        *,
        driver: Entrance,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        setup: str,
    ) -> str:
        """Read the outline of a file that is open here. Only Daimon enforces this permission."""
        where, file = self._where(driver, target), arguments.get("file")
        if not isinstance(file, str):
            note("refused", "file_not_open")
            raise ChangeRefused(NOT_OPEN)

        async def step(db: AsyncSession, _decision: PersonalDecision) -> None:
            found = await store.usable(
                db, where, tool=tool, file=file, setup=setup, generation=await _number(db)
            )
            if not isinstance(found, Permission):
                raise _Closed(found)
            _note_sitting(found.id)

        try:
            decision = await self._admit(driver, token, target, tool, arguments, "file", step)
        except _Closed as closed:
            raise await self._ended(where, closed.why) from None
        reply = await exchange_personal(decision, signer=self._signer, transport=self._transport)
        return _words(_said(reply))

    async def edit(
        self,
        *,
        driver: Entrance,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        setup: str,
    ) -> str:
        where = self._where(driver, target)
        try:
            raw = json.dumps(
                arguments, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode()
            exact = prepare_edit_arguments(where.server, tool, raw)
        except (ValueError, RecursionError) as wrong:
            note("refused", "invalid")
            raise ChangeRefused(edit_words(wrong)) from None
        async with self._sessions.begin() as db:
            found = await store.usable(
                db, where, tool=tool, file=exact.file, setup=setup, generation=await _number(db)
            )
        if not isinstance(found, Permission):
            raise await self._ended(where, found)
        _note_sitting(found.id)
        recorded: list[store.Attempt] = []

        async def step(db: AsyncSession, _decision: PersonalDecision) -> None:
            begun = await store.begin_attempt(
                db,
                where,
                tool=tool,
                file=exact.file,
                setup=setup,
                generation=await _number(db),
                expected=found.id,
            )
            if isinstance(begun, str):
                raise _Closed(begun)
            recorded.append(begun)

        # The end is the database's time. The signer refuses more than 30 minutes by its own clock.
        signing_at = datetime.now(UTC)
        until = int(min(found.until, signing_at + store.LASTS).timestamp())
        operation = FileGrantWrite(str(found.id), exact.op, exact.file, until)
        sent, reply = False, None

        def leaving() -> None:
            nonlocal sent
            sent = True

        try:
            decision = await self._admit(
                driver, token, target, tool, arguments, "file", step, operation
            )
            reply = await exchange_personal(
                decision,
                signer=self._signer,
                transport=self._transport,
                edit=exact.ordered,
                signing_at=signing_at,
                on_write_exchange=leaving,
            )
        except _Closed as closed:
            raise await self._ended(where, closed.why) from None
        finally:
            if recorded:
                try:
                    await asyncio.shield(self._settle(recorded[0], reply, sent))
                except Exception as error:
                    # The sweep settles the open attempt as uncertain.
                    log.warning("file_access.edit_not_settled", error_type=type(error).__name__)
        assert reply is not None
        said = _said(reply)
        if said is None and sent and reply.edit == "uncertain":
            raise ChangeRefused("I can't tell whether that edit was made. Check the file.")
        if said is None:
            raise ChangeRefused(EDITS_UNAVAILABLE)
        return _words(said)

    async def _settle(
        self, attempt: store.Attempt, reply: BufferedDoorReply | None, sent: bool
    ) -> None:
        state = "failed" if not sent else (reply.edit if reply else None) or "uncertain"
        async with self._sessions.begin() as db:
            await store.settle(db, attempt, state)

    async def _ended(self, where: Conversation, why: store.Closed) -> ChangeRefused:
        """Why the file is not open, in the same words for a read and an edit."""
        note("refused", "file_not_open")
        if why == "changed":
            await self._gone(where, "agent_changed")
        return NotOpen(NOT_OPEN if why == "none" else EDIT_REFUSED[why])

    async def agent_gone(self, driver: Entrance, target: PersonalRegistration) -> None:
        await self._gone(self._where(driver, target), "agent_gone")

    async def _gone(self, where: Conversation, reason: store.End) -> None:
        async with self._sessions.begin() as db:
            await store.end_conversation(db, where, reason)

    async def _admit(
        self,
        entrance: Entrance,
        token: str,
        target: PersonalRegistration,
        tool: str,
        arguments: dict[str, JsonValue],
        use: FileUse,
        step: Step | None = None,
        approved: FileGrantWrite | None = None,
    ) -> PersonalDecision:
        await self._changes.check(entrance, target, tool)
        try:
            return await self._decide(
                entrance=entrance,
                token=token,
                target=target,
                admitted=_call(tool, arguments),
                approved=approved,
                step=step,
                file_use=use,
            )
        except PersonalRefused as refused:
            note_refused(refused)
            if refused.reason in ("connection", "membership") and isinstance(
                entrance, AgentChatDriver
            ):
                # The agent or the person may no longer be here (an archived agent reads as either).
                # Putting them back must not bring the permission back.
                await self._gone(self._where(entrance, target), "agent_gone")
            if refused.reason == "tool":
                raise ChangeRefused(f"{NOTHING} You can't use this tool here.") from None
            raise ChangeRefused(f"{NOTHING} {refusal_answer(refused.reason)[1]}") from None


def _note_sitting(permission: uuid.UUID) -> None:
    if (call := open_call()) is not None:
        call.sitting_id = permission


def _words(said: tuple[bool, str] | None) -> str:
    if said is None:
        raise ChangeRefused("The company-data server couldn’t answer. Try again later.")
    if said[0]:
        raise ChangeRefused(said[1])
    return said[1]


def _facts(row: Change) -> FileFacts:
    facts = read_file_facts({FILE_KEY: json.loads(row.arguments)["facts"]})
    assert facts is not None
    return facts


def _conversation(row: Change) -> Conversation:
    return Conversation(
        row.tenant_id,
        row.account_id,
        row.platform_user_id,
        row.conversation,
        row.agent_id,
        row.server,
        "app",
    )


def _quoted(name: str) -> str:
    """Someone else's text in one pair of quotes: one line, no hidden characters, at most 80."""
    clean = " ".join("".join(c for c in name if c.isprintable() or c.isspace()).split())
    clean = clean.replace('"', "'")
    return f'"{clean[:79] + "…" if len(clean) > 80 else clean or "Untitled file"}"'


def _line(facts: FileFacts, workspace: str | None, agent: str | None) -> str:
    where = {"document": "document", "spreadsheet": "spreadsheets", "presentation": "presentation"}
    place = "" if workspace is None else f"Server: {_quoted(workspace)}. "
    place += "" if agent is None else f"Agent: {_quoted(agent)}. "
    owner = f"Owner: {_quoted(facts.owner)}. " if facts.owner else ""
    source = "your own apps" if agent is None else "this Daimon conversation"
    return (
        f"Let Daimon read the outline of and edit the {_NAMES[facts.kind]} {_quoted(facts.title)}. "
        f"{place}{owner}"
        f"Link: docs.google.com/{where[facts.kind]}/d/{facts.id}. From {source}, "
        "30 minutes, up to 100 edits. You won't be asked about each one."
    )
