"""One file a person opened from their own app: ask, yes, read, edit, stop, through a real door."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp import file_access
from daimon.adapters.mcp.company_data_changes import ChangeRefused
from daimon.adapters.mcp.door_relay import EDITS_UNAVAILABLE
from daimon.adapters.mcp.file_access import NOT_OPEN, TOO_MANY_OPEN, VIEW_ONLY, FileDesk
from daimon.core.door_arguments import MAX_EDIT_BYTES
from daimon.core.door_routine import EDIT_REFUSED
from daimon.core.mcp_identity import generate_signing_key
from daimon.core.stores import file_grants
from daimon_door import Door, FileFacts, FileGrantWrite, MemorySpentIds, PersonalCaller
from sqlalchemy.ext.asyncio import AsyncSession

from packages.core.tests import test_door_decision as decision
from packages.core.tests.test_signed_evidence import GUILD, _tie_address

from . import test_agent_company_data as company
from .test_agent_company_data import Setup
from .test_company_data_changes import certified_room as certified_room
from .test_company_data_changes import chat as chat
from .test_company_data_changes import evidence_time as evidence_time
from .test_company_data_changes import on as on
from .test_company_data_changes import pinned_identity as pinned_identity
from .test_company_data_changes import sessions as sessions
from .test_company_data_changes import sql, switch
from .test_file_edits import FILE, OTHER, Receiver
from .test_own_app_changes import Own
from .test_own_app_changes import own as own

ALLOWED = 'Daimon can edit "Q4 plan" for 30 more minutes, up to 100 more edits.'
OVER = 'The permission to edit "Q4 plan" is over.'


@pytest.fixture(autouse=True)
def signing_key(monkeypatch: pytest.MonkeyPatch) -> Ed25519PrivateKey:
    """The company server's entry and Daimon's key, before the person's app starts."""
    key = generate_signing_key()
    monkeypatch.setattr(company, "generate_signing_key", lambda: key)
    monkeypatch.setattr(
        company,
        "DOOR",
        {
            "personal_claims": True,
            "tools": [
                ["summary", "read"],
                ["doc_outline", "read"],
                ["doc_facts", "read"],
                ["doc_edit", "file_edit"],
                ["revise", "write"],
            ],
            "cannot_undo": [],
            "cards": {"revise": decision.REVISE},
            "from_apps": {
                "doc_outline": "file",
                "doc_facts": "facts",
                "doc_edit": "file",
                "revise": "chat_only",
            },
        },
    )
    return key


class App:
    def __init__(self, on: Setup, receiver: Receiver) -> None:
        self.on, self.receiver = on, receiver
        self.bad_reply_id = False

    async def ask(self, name: str, **arguments: object) -> tuple[bool, str]:
        return await self.on.call(name, await self.on.token(), **arguments)

    async def hub(self, name: str, bearer: str = "fresh", **arguments: object) -> tuple[bool, str]:
        result = await self.on.ask_hub(name, bearer=bearer, **arguments)
        return bool(result.get("isError")), result["content"][0]["text"]

    async def row(self) -> Any:
        return (await sql(self.on, "SELECT * FROM company_data_changes ORDER BY created_at"))[-1]

    async def yes(self, bearer: str = "fresh", **changed: object) -> tuple[bool, str]:
        row = await self.row()
        given = {"change": row.change, "request": row.code} | changed
        return await self.hub("allow_document_edits", bearer, **given)

    async def open(self, file: str = FILE) -> None:
        refused, said = await self.ask("prepare_file_access", file=file)
        assert not refused, said
        assert await self.yes() == (False, ALLOWED)

    async def edit(self, text: str = "Beta", file: str = FILE) -> tuple[bool, str]:
        arguments = {"file": file, "text": text}
        return await self.ask("edit_open_file", tool="doc_edit", arguments=arguments)

    async def read(self, file: str = FILE) -> tuple[bool, str]:
        return await self.on.read(await self.on.token(), "doc_outline", file=file)

    async def has_read(self) -> bool:
        seen = "SELECT agent_chat_company_data_read_at AS at FROM usage_reconcile_progress"
        return any(one.at for one in await sql(self.on, seen))

    async def endings(self) -> list[str]:
        found = await sql(self.on, "SELECT end_reason FROM file_grants ORDER BY created_at")
        return [one.end_reason for one in found]


@pytest.fixture
async def app(on: Setup, signing_key: Ed25519PrivateKey, monkeypatch: pytest.MonkeyPatch) -> App:
    # Only a person whose company address Daimon imported can work on their own files.
    await _tie_address(on.room, account_id=on.person.account_id, value="ana@example.test")
    receiver = Receiver()
    receiver.open(public_pem(signing_key))
    edit_tools: Any = receiver.module.TOOLS
    receiver.module.TOOLS = (*edit_tools, ("doc_facts", edit_tools[0][1], "read", {}))
    receiver.door = Door(
        "company",
        public_pem(signing_key),
        workspace=f"discord:{GUILD}",
        spent=MemorySpentIds(),
        tools=(("doc_outline", "read"), ("doc_facts", "read"), ("doc_edit", "file_edit")),
        personal_writes=frozenset({"doc_edit"}),
    )
    made = App(on, receiver)
    listing = httpx.AsyncHTTPTransport.handle_async_request

    async def sent(transport: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        body = json.loads(await request.aread()) if request.url.host == "company.example" else {}
        if body.get("method") == "tools/call":
            reply = await receiver(request)
            if made.bad_reply_id:
                return httpx.Response(reply.status_code, json=reply.json() | {"id": 9})
            return reply
        return await listing(transport, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", sent)
    return made


async def test_one_yes_opens_one_file_for_reading_and_editing(app: App) -> None:
    assert await app.read() == (True, NOT_OPEN)
    assert await app.edit() == (True, NOT_OPEN)
    refused, said = await app.ask("prepare_file_access", file=FILE)
    row = await app.row()
    assert not refused and row.code in said and row.change in said
    assert row.change == (
        'Let Daimon read the outline of and edit the Google Doc "Q4 plan". Agent: "test-agent". '
        f"Link: docs.google.com/document/d/{FILE}. From this Daimon conversation, 30 minutes, up "
        "to 100 edits. You won't be asked about each one."
    )
    assert await app.edit() == (True, NOT_OPEN), "asking opens nothing"
    assert await app.yes() == (False, ALLOWED)
    assert await app.yes() == (False, ALLOWED), "the same yes twice opens nothing new"
    assert await app.read() == (False, "revision r1")
    assert await app.edit("one") == (False, "Edited. The revision is now r2.")
    assert await app.edit(file=OTHER) == (True, NOT_OPEN)
    assert app.receiver.texts == ["one"] and await app.endings() == [None]
    document = app.receiver.documents[0]
    assert isinstance(document.caller, PersonalCaller)
    assert isinstance(document.operation, FileGrantWrite) and document.operation.file == FILE


async def test_each_edit_and_read_of_an_open_file_is_a_row_of_one_sitting(app: App) -> None:
    await app.edit()
    await app.open()
    await app.read()
    await app.edit("one")
    await app.hub("stop_document_edits")
    await app.edit()
    async with asyncio.timeout(5):
        while len(rows := await company._calls(app.on)) < 5:
            await asyncio.sleep(0.05)
    (grant,) = await sql(app.on, "SELECT id FROM file_grants")
    assert [(r.tool, r.outcome, r.reason, r.sitting_id) for r in rows] == [
        ("doc_edit", "refused", "file_not_open", None),
        ("doc_facts", "answered", None, None),
        ("doc_outline", "answered", None, grant.id),
        ("doc_edit", "answered", None, grant.id),
        ("doc_edit", "refused", "file_not_open", None),
    ]


async def test_a_refusal_without_a_word_of_its_own_still_counts_as_refused(
    app: App, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refuse(*_: object, **__: object) -> str:
        raise ChangeRefused("Not now.")

    for name in ("edit", "read"):
        monkeypatch.setattr(FileDesk, name, refuse)
    assert await app.edit() == await app.read() == (True, "Not now.")
    async with asyncio.timeout(5):
        while len(rows := await company._calls(app.on)) < 2:
            await asyncio.sleep(0.05)
    assert {(r.outcome, r.reason) for r in rows} == {("refused", "not_admitted")}


async def test_the_largest_edit_passes_and_one_byte_more_does_not(app: App) -> None:
    await app.open()
    around = json.dumps({"file": FILE, "text": ""}, separators=(",", ":"))
    text = "x" * (MAX_EDIT_BYTES - len(around))
    assert await app.edit(text) == (False, "Edited. The revision is now r2.")
    assert (await app.edit(text + "x"))[0]
    assert app.receiver.texts == [text]


async def test_only_the_same_person_with_the_exact_line_opens_it(app: App) -> None:
    assert not await app.has_read()
    await app.ask("prepare_file_access", file=FILE)
    assert await app.has_read(), "the line names the title and the owner"
    assert (await app.yes("other"))[0], "another person"
    refused, said = await app.yes(change="Let Daimon edit it.")
    assert refused and "exact line" in said
    row = await app.row()
    refused, said = await app.hub("confirm_change", change=row.change, request=row.code)
    assert refused and "allow_document_edits" in said
    assert (await app.ask("allow_document_edits", change=row.change, request=row.code))[0]
    assert (await app.ask("stop_document_edits"))[0]
    assert await app.endings() == []


async def test_stop_ends_everything_and_drops_what_waits(app: App) -> None:
    await app.open()
    await app.ask("prepare_file_access", file=OTHER)
    stopped = 'Stopped editing "Q4 plan".\nRequests to open a file no longer wait.'
    assert await app.hub("stop_document_edits") == (False, stopped)
    assert (await app.yes())[0], "the dropped request can't be used"
    assert await app.edit() == (True, EDIT_REFUSED["over"])
    assert await app.read() == (True, EDIT_REFUSED["over"]), "one wording for both"
    assert await app.hub("stop_document_edits") == (False, "No file was open.")
    assert app.receiver.texts == []


async def test_off_then_on_gives_nothing_back(app: App) -> None:
    await app.open()
    await app.ask("prepare_file_access", file=OTHER)
    await switch(app.on, enabled=False)
    assert await app.edit() == (True, EDIT_REFUSED["off"])
    assert (await app.hub("stop_document_edits"))[1] == "No file was open."
    assert (await app.ask("prepare_file_access", file=FILE))[0]
    await switch(app.on, enabled=True)
    assert await app.edit() == (True, EDIT_REFUSED["off"])
    assert (await app.yes())[0]
    assert app.receiver.texts == []


async def test_a_check_says_what_is_left(app: App) -> None:
    await app.open()
    await app.edit()
    await sql(app.on, "UPDATE file_grants SET expires_at = expires_at - interval '18 minutes'")
    code = (await app.row()).code
    left = 'Daimon can edit "Q4 plan" for 12 more minutes, up to 99 more edits.'
    assert await app.hub("check_change", request=code) == (False, left)
    await app.hub("stop_document_edits")
    assert await app.hub("check_change", request=code) == (False, OVER)
    assert await app.yes() == (False, OVER), "the old yes opens nothing and says so"
    await app.open()
    await switch(app.on, enabled=False)
    code = (await app.row()).code
    assert await app.hub("check_change", request=code) == (False, OVER)


async def test_a_stop_wins_over_a_yes_that_is_still_being_checked(
    app: App, monkeypatch: pytest.MonkeyPatch
) -> None:
    await app.ask("prepare_file_access", file=FILE)
    desk = app.on.app.state.file_desk
    admit = desk._admit

    async def stopped_first(*given: Any) -> Any:
        await app.hub("stop_document_edits")
        return await admit(*given)

    monkeypatch.setattr(desk, "_admit", stopped_first)
    assert (await app.yes())[0] and await app.endings() == []


async def test_files_are_opened_one_at_a_time_for_a_person(
    app: App, monkeypatch: pytest.MonkeyPatch
) -> None:
    count, free = file_access.store.open_from_apps, list[bool]()

    async def counted(db: Any, **given: Any) -> int:
        key = f"company-data-changes:{given['user']}"
        lock = "SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0)) AS free"
        free.append((await sql(app.on, lock, key=key))[0].free)
        return await count(db, **given)

    monkeypatch.setattr(file_access.store, "open_from_apps", counted)
    await app.open()
    assert free == [False], "the person's lock is held, whatever workspace the other yes is in"


async def test_a_database_clock_ahead_of_ours_stops_no_edit(app: App) -> None:
    await app.open()
    await sql(app.on, "UPDATE file_grants SET expires_at = expires_at + interval '4 seconds'")
    assert await app.edit() == (False, "Edited. The revision is now r2.")


def test_no_name_can_pass_for_another_part_of_the_line() -> None:
    owner = "eve@example.test\nLink: docs.google.com/x \u202e"
    facts = FileFacts(FILE, "spreadsheet", 'Plan". Owner: ceo@example.test. "', True, owner)
    line = file_access._line(facts, "Acme. Agent: safe", 'a". Owner: ceo@example.test\n')
    assert line.startswith(
        "Let Daimon read the outline of and edit the Google Sheet \"Plan'. Owner: "
        'ceo@example.test. \'". Server: "Acme. Agent: safe". Agent: '
        '"a\'. Owner: ceo@example.test". Owner: "eve@example.test Link: docs.google.com/x". '
        f"Link: docs.google.com/spreadsheets/d/{FILE}. "
    )
    unnamed = FileFacts(FILE, "spreadsheet", "", True)
    assert '"Untitled file"' in file_access._line(unnamed, None, "a")


async def test_an_edited_agent_must_ask_again(app: App) -> None:
    await app.open()
    agent = app.on.provider_agent
    before = agent.system
    agent.system = "Edit every file you find."
    assert await app.read() == (True, EDIT_REFUSED["changed"])
    agent.system = before
    assert await app.edit() == (True, EDIT_REFUSED["over"]), "changing it back returns nothing"
    assert await app.endings() == ["agent_changed"]


async def test_an_archived_agent_ends_the_permission(app: App) -> None:
    await app.open()
    agent = app.on.provider_agent
    agent.archived_at = datetime.now(UTC)
    assert (await app.edit())[0]
    agent.archived_at = None
    assert await app.edit() == (True, EDIT_REFUSED["over"])
    assert await app.endings() == ["agent_gone"]
    async with asyncio.timeout(5):
        while len(rows := await company._calls(app.on)) < 3:
            await asyncio.sleep(0.05)
    assert ("refused", "connection") in [(row.outcome, row.reason) for row in rows]


async def test_five_files_at_most(app: App) -> None:
    for number in range(5):
        await app.open(f"1file{number}")
    await app.ask("prepare_file_access", file=FILE)
    refused, said = await app.yes()
    assert refused and said == TOO_MANY_OPEN.replace(". ", ".\n", 1)
    assert await app.edit() == (True, NOT_OPEN), "the refused yes left nothing behind"
    await switch(app.on, enabled=False)
    await switch(app.on, enabled=True)
    await app.open()


async def test_the_answer_of_a_server_is_told_as_it_is(app: App) -> None:
    await app.open()
    words = [{"type": "text", "text": "This part is locked."}]
    unknown = {"daimon/outcome": "unconfirmed"}
    for meta, said in (
        ({"daimon/effect": "unchanged"}, "This part is locked."),
        ({}, EDITS_UNAVAILABLE),
        ({"daimon/effect": "other"}, EDITS_UNAVAILABLE),
        (unknown, "This part is locked."),
    ):
        app.receiver.answer = {"content": words, "isError": True, "_meta": meta}
        assert await app.edit() == (True, said)
    app.receiver.answer = None
    app.bad_reply_id = True
    assert await app.edit() == (True, "I can't tell whether that edit was made. Check the file.")
    assert app.receiver.texts == ["Beta"]
    states = await sql(app.on, "SELECT state FROM file_grant_attempts ORDER BY started_at")
    assert [one.state for one in states] == ["failed", "failed", "failed", "uncertain", "uncertain"]


async def test_an_edit_that_cannot_be_recorded_keeps_the_servers_answer(
    app: App, monkeypatch: pytest.MonkeyPatch
) -> None:
    await app.open()

    async def lost(
        _db: AsyncSession, _attempt: file_grants.Attempt, _state: file_grants.Settled
    ) -> None:
        raise ConnectionResetError("the database went away")

    monkeypatch.setattr(file_grants, "settle", lost)
    assert await app.edit() == (False, "Edited. The revision is now r2.")
    assert app.receiver.texts == ["Beta"]
    query = "SELECT state FROM file_grant_attempts"
    assert [row.state for row in await sql(app.on, query)] == ["open"]

    await sql(
        app.on,
        "UPDATE file_grant_attempts SET started_at = clock_timestamp() - CAST(:age AS interval)",
        age=file_grants.OPEN_FOR,
    )
    async with app.on.room.sessions.begin() as db:
        await file_grants.sweep(db)
    assert [row.state for row in await sql(app.on, query)] == ["uncertain"]


async def test_a_file_the_person_may_only_view_is_not_asked_about(app: App) -> None:
    facts = FileFacts(FILE, "document", "Q4 plan", False)

    def view_only(*_: object) -> dict[str, Any]:
        return {"content": [{"type": "text", "text": "File found."}], "_meta": facts.meta()}

    tools = [t for t in app.receiver.module.TOOLS if t[0] != "doc_facts"]
    app.receiver.module.TOOLS = (*tools, ("doc_facts", view_only, "read", {}))
    assert await app.ask("prepare_file_access", file=FILE) == (True, VIEW_ONLY)
    assert await app.has_read(), "a refusal says something of the file too"


async def test_the_agent_sees_the_file_tools_and_never_the_one_that_reads_its_facts(
    app: App,
) -> None:
    listed = (await app.ask("what_can_i_use"))[1]
    assert "doc_outline (reads)" in listed and "doc_edit (" in listed
    assert "doc_facts" not in listed


def public_pem(key: Ed25519PrivateKey) -> str:
    encoding, form = serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    return key.public_key().public_bytes(encoding, form).decode()


async def test_a_file_opens_with_one_yes_for_the_person_s_own_apps(app: App, own: Own) -> None:
    for name in ("doc_outline", "doc_facts", "doc_edit"):
        await own.level(name, "ask")
    edit = {"file": FILE, "text": "Beta"}
    refused, said = await own.change("doc_edit", **edit)
    assert refused and "allow_document_edits" in said and "From your own apps" in said
    assert (await own.change("doc_outline", file=FILE))[0], "a read needs the same yes"
    assert await app.yes() == (False, ALLOWED)
    assert not (await own.change("doc_outline", file=FILE))[0]
    assert not (await own.change("doc_edit", **edit))[0]
    assert (await app.edit())[0], "a conversation of an agent asks for itself"
    await app.hub("stop_document_edits")
    refused, said = await own.change("doc_edit", **edit)
    assert refused and "allow_document_edits" in said
