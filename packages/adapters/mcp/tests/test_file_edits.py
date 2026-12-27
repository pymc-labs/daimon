"""One file a person allowed from their private chat: the relay, the signer and a real door."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from daimon.adapters.mcp import door_relay
from daimon.core import door_routine
from daimon.core.config import DoorServer, Settings
from daimon.core.door_routine import EDIT_REFUSED
from daimon.core.mcp_identity import (
    IdentitySigner,
    ReservedAudience,
    SignedEdit,
    generate_signing_key,
)
from daimon.core.stores import file_grants as grants
from daimon.core.stores.file_grants import Conversation
from daimon.core.stores.mux_state import database_clock
from daimon_door import (
    CardWrite,
    Document,
    FileFacts,
    FileGrantWrite,
    LiveCaller,
    MemorySpentIds,
    Person,
    PersonalCaller,
    Placed,
    digest,
    write_result,
)
from sqlalchemy import text

from packages.core.tests import test_door_decision as decision
from packages.core.tests.conftest import origin_clock as origin_clock
from packages.core.tests.test_door_decision import read_setup as read_setup
from packages.core.tests.test_signed_evidence import (
    ASKER,
    GUILD,
    _tie_address,
)
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from .test_door_relay import Entry

FILE, OTHER = "1AbCdEf", "2XyZ"
OLD_WORDS = "Try again in a chat with Daimon."
DOOR = {
    "tools": [
        ["read", "read"],
        ["summary", "read"],
        ["doc_outline", "read"],
        ["doc_facts", "read"],
        ["doc_edit", "file_edit"],
        ["revise", "write"],
    ],
    "cards": {"revise": decision.REVISE},
    "from_apps": {
        "doc_outline": "file",
        "doc_facts": "facts",
        "doc_edit": "file",
        "revise": "chat_only",
    },
    "personal_claims": True,
}


class Receiver:
    """The example server from the docs, with one outline and one edit tool."""

    def __init__(self) -> None:
        path = Path(__file__).parents[4] / "docs/examples/signed_server.py"
        spec = importlib.util.spec_from_file_location("signed_server_edits", path)
        assert spec and spec.loader
        self.module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.module)
        self.texts: list[str] = []
        self.documents: list[Document] = []
        self.answer: dict[str, Any] | None = None
        self.rpc_error: dict[str, Any] | None = None
        self.before_send: Any = None
        self.clock = time.time

    def open(self, pem: str) -> None:
        def outline(document: object, arguments: dict[str, Any]) -> dict[str, Any]:
            facts = FileFacts(arguments["file"], "document", "Q4 plan", True)
            return {"content": [{"type": "text", "text": "revision r1"}], "_meta": facts.meta()}

        def edit(document: Document, arguments: dict[str, Any]) -> dict[str, Any]:
            self.documents.append(document)
            if self.answer is not None:
                return self.answer
            self.texts.append(arguments["text"])
            return write_result("Edited. The revision is now r2.", effect="changed")

        module: Any = self.module
        module.NAME, module.WORKSPACE = "tools", f"discord:{GUILD}"
        module.TOOLS = (("doc_outline", outline, "read", {}), ("doc_edit", edit, "file_edit", {}))
        self.door = module.make_door(
            pem, MemorySpentIds(), issuer="example", clock=lambda: self.clock()
        )

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.before_send is not None:
            await self.before_send()
        body = await request.aread()
        if self.rpc_error is not None:
            return httpx.Response(
                200, json={"jsonrpc": "2.0", "id": json.loads(body)["id"], "error": self.rpc_error}
            )
        status, answer = await self.module.respond(
            self.door, request.headers["authorization"], body
        )
        return httpx.Response(status, json=answer)


class Chat:
    def __init__(self, setup: Any, receiver: Receiver, signer: IdentitySigner) -> None:
        self.setup, self.receiver, self.signer = setup, receiver, signer
        request = setup.request
        self.entry = Entry(
            request["settings"],
            signer,
            discord=request["discord"],
            provider=request["client"],
            sessions=setup.sessions,
            credential=setup.issued.credential,
        )

    @property
    def where(self) -> Conversation:
        c = self.setup.issued.credential
        thread = self.setup.origin.thread_id
        return Conversation(c.tenant_id, c.account_id, ASKER, thread, c.agent_id, "tools", "chat")

    async def call(
        self, tool: str, *, utc_now: Callable[[], datetime] | None = None, **arguments: Any
    ) -> tuple[bool, str]:
        if tool != "doc_facts":  # refused before the provider is asked
            self.setup.queue()
        params = {"name": tool, "arguments": arguments}
        body = {"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": params}
        clock = {} if utc_now is None else {"utc_now": utc_now}
        response = await self.entry.request(body, **clock)
        assert "daimon/" not in response.text, "the agent is never shown a hidden field"
        result = response.json()["result"]
        return bool(result.get("isError")), result["content"][0]["text"]

    async def edit(self, text: str = "Beta", file: str = FILE) -> tuple[bool, str]:
        return await self.call("doc_edit", file=file, text=text)

    async def press(self) -> grants.Permission:
        """The person's yes on the card, which a later change posts."""
        async with self.setup.sessions.begin() as db:
            facts = await grants.fresh_offer(db, self.where, FILE)
            assert facts is not None, "the outline left what the server said of the file"
            asked = await grants.ask(
                db,
                self.where,
                facts,
                tool="doc_edit",
                workspace_id=GUILD,
                channel_id="77",
                asked_by="bot-1",
                wait=timedelta(minutes=10),
            )
            assert asked is not None
            allowed = await grants.allow(
                db, asked, account_id=self.where.account_id, asked_by="bot-1", opened_by=ASKER
            )
            assert allowed is not None
            return allowed

    async def attempts(self) -> list[str]:
        async with self.setup.sessions.begin() as db:
            rows = text("SELECT state FROM file_grant_attempts ORDER BY started_at")
            return list(await db.scalars(rows))


@pytest.fixture(autouse=True)
def file_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    class WithFiles:
        """The chat fixture's settings, with the file tools in its server's entry."""

        @staticmethod
        def model_validate(raw: dict[str, Any]) -> Settings:
            raw["mcp_identity"]["servers"][0]["door"] = DOOR
            return Settings.model_validate(raw)

    monkeypatch.setattr(decision, "Settings", WithFiles)


@pytest.fixture
async def chat(
    read_setup: Any, private_admission_budget: None, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Chat]:
    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    save = grants.save_offer

    async def saved_now(db: Any, where: Any, facts: Any, asked_at: datetime) -> bool:
        # The fixture's clock stands still; the store's is the database's own.
        return await save(db, where, facts, await database_clock(db))

    monkeypatch.setattr(door_relay, "save_offer", saved_now)
    await decision._open_north(setup, {"integrations": ["google"]})
    await _tie_address(setup.room, account_id=setup.room.caller.person, value="ana@example.test")
    (configs,) = [tool["configs"] for tool in setup.effective["agent"]["tools"]]
    configs += [
        {"name": name, "enabled": True, "permission_policy": {"type": "always_ask"}}
        for name in ("doc_outline", "doc_edit")
    ]
    key = generate_signing_key()
    receiver = Receiver()
    receiver.open(
        key.public_key()
        .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        .decode()
    )
    original = httpx.AsyncHTTPTransport.handle_async_request

    async def sent(transport: httpx.AsyncHTTPTransport, outgoing: httpx.Request) -> httpx.Response:
        if outgoing.url.host == "receiver.example":
            return await receiver(outgoing)
        return await original(transport, outgoing)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", sent)
    doors = setup.request["settings"].mcp_identity.doors
    yield Chat(setup, receiver, IdentitySigner(key, door_names=frozenset({"tools"}), doors=doors))


private = pytest.mark.parametrize("read_setup", ["private"], indirect=True)


@private
async def test_the_private_admission_budget_outlasts_a_held_database_step(
    read_setup: Any, chat: Chat
) -> None:
    from daimon.core.stores.discord_admission_kv import COLLECTION, DiscordAdmissionStore
    from daimon.testing.hang_limit import hang_limit
    from daimon.testing.stopped_clock import stopped_clock

    from packages.core.tests.conftest import wait_for_pg_blocker

    sessions = read_setup.sessions
    tenant_id = read_setup.room.tenant_id
    async with DiscordAdmissionStore(sessions).lock(tenant_id):
        pass
    work = None
    try:
        async with sessions.begin() as holder:
            row = await holder.execute(
                text(
                    "SELECT key FROM hub_oauth_kv WHERE collection=:collection AND key=:key FOR UPDATE"
                ),
                {"collection": COLLECTION, "key": str(tenant_id)},
            )
            assert row.scalar_one() == str(tenant_id)
            blocker = await holder.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(blocker, int)
            work = asyncio.create_task(chat.call("doc_outline", file=FILE))
            await wait_for_pg_blocker(
                sessions, blocker=blocker, work=work, boundary="private read admission step"
            )
            with stopped_clock() as clock:
                await clock.advance(3.5)
        async with hang_limit("private read after admission unlock"):
            result = await work
        assert result == (False, "revision r1")
    finally:
        if work is not None and not work.done():
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)


@private
async def test_the_private_admission_budget_outlasts_a_held_send_reservation(
    read_setup: Any, chat: Chat
) -> None:
    from daimon.core.stores.discord_admission_kv import COLLECTION, DiscordAdmissionStore
    from daimon.testing.hang_limit import hang_limit
    from daimon.testing.stopped_clock import stopped_clock

    from packages.core.tests.conftest import wait_for_pg_blocker

    sessions = read_setup.sessions
    tenant_id = read_setup.room.tenant_id
    scan_started, resume_scan = asyncio.Event(), asyncio.Event()

    async def before(request: httpx.Request) -> None:
        if request.url.path == "/api/v10/users/@me":
            scan_started.set()
            await resume_scan.wait()

    read_setup.discord.before = before
    async with DiscordAdmissionStore(sessions).lock(tenant_id) as (row, _):
        row.clear_snapshot()
    work = asyncio.create_task(chat.call("doc_outline", file=FILE))
    try:
        async with hang_limit("private read to start its Discord scan"):
            await scan_started.wait()
        async with sessions.begin() as holder:
            row = await holder.execute(
                text(
                    "SELECT key FROM hub_oauth_kv WHERE collection=:collection AND key=:key FOR UPDATE"
                ),
                {"collection": COLLECTION, "key": str(tenant_id)},
            )
            assert row.scalar_one() == str(tenant_id)
            blocker = await holder.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(blocker, int)
            resume_scan.set()
            await wait_for_pg_blocker(
                sessions, blocker=blocker, work=work, boundary="private read send reservation"
            )
            with stopped_clock() as clock:
                await clock.advance(3.5)
        async with hang_limit("private read after send reservation unlock"):
            result = await work
        assert result == (False, "revision r1")
    finally:
        resume_scan.set()
        if not work.done():
            work.cancel()
        await asyncio.gather(work, return_exceptions=True)


@private
async def test_one_yes_covers_one_file_from_this_chat(read_setup: Any, chat: Chat) -> None:
    assert await chat.edit() == (True, EDIT_REFUSED["none"]), "nothing is edited before a yes"
    assert await chat.call("doc_outline", file=FILE) == (False, "revision r1")
    assert await chat.edit() == (True, EDIT_REFUSED["none"]), "reading a file allows nothing"
    allowed = await chat.press()
    for words in ("one", "two"):
        assert await chat.edit(words) == (False, "Edited. The revision is now r2.")
        assert chat.entry.last.sitting_id == allowed.id
        assert chat.entry.ended[-1] == ("answered", None)
    assert await chat.edit(file=OTHER) == (True, EDIT_REFUSED["none"])
    assert chat.entry.ended[-1][0] == "refused" and chat.entry.last.sitting_id is None
    assert (await chat.call("doc_facts", file=FILE))[0], "an agent can't call the facts tool"
    assert chat.receiver.texts == ["one", "two"]
    operation = chat.receiver.documents[0].operation
    assert isinstance(operation, FileGrantWrite)
    assert (operation.id, operation.file) == (str(allowed.id), FILE)
    assert operation.until == int(allowed.until.timestamp())
    assert await chat.attempts() == ["confirmed", "confirmed"]

    async with read_setup.sessions.begin() as db:
        await db.execute(text("UPDATE file_grants SET expires_at = now()"))
    assert await chat.edit() == (True, EDIT_REFUSED["over"])
    assert len(chat.receiver.texts) == 2


@private
async def test_a_database_clock_that_runs_ahead_stops_no_edit(read_setup: Any, chat: Chat) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()
    async with read_setup.sessions.begin() as db:
        await db.execute(
            text("UPDATE file_grants SET expires_at = expires_at + interval '3 seconds'")
        )
    assert await chat.edit() == (False, "Edited. The revision is now r2.")
    operation = chat.receiver.documents[0].operation
    assert isinstance(operation, FileGrantWrite)
    assert operation.until <= datetime.now(UTC).timestamp() + 1800


@private
async def test_the_edit_expiry_and_token_use_one_relay_clock(read_setup: Any, chat: Chat) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()
    now = datetime.now(UTC) - timedelta(minutes=1)
    chat.receiver.clock = now.timestamp
    readings = iter([now])
    assert await chat.call("doc_edit", file=FILE, text="Beta", utc_now=lambda: next(readings)) == (
        False,
        "Edited. The revision is now r2.",
    )
    operation = chat.receiver.documents[0].operation
    assert isinstance(operation, FileGrantWrite)
    assert operation.until == int(now.timestamp()) + 1800
    assert await chat.attempts() == ["confirmed"]


@private
async def test_an_edit_that_cannot_be_recorded_keeps_the_servers_answer(
    read_setup: Any, chat: Chat, monkeypatch: pytest.MonkeyPatch
) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()

    async def lost(*_: Any) -> None:
        raise ConnectionResetError("the database went away")

    monkeypatch.setattr(door_relay, "settle", lost)
    assert await chat.edit() == (False, "Edited. The revision is now r2.")
    assert await chat.attempts() == ["open"], "the sweep ends it as uncertain"


@private
@pytest.mark.parametrize(
    ("answer", "state", "words"),
    [
        (
            write_result("That revision is old.", outcome="failed", effect="unchanged"),
            "failed",
            "That revision is old.",
        ),
        (
            write_result("No answer from Google.", outcome="unconfirmed"),
            "uncertain",
            "No answer from Google.",
        ),
        (
            {"isError": True, "content": [{"type": "text", "text": OLD_WORDS}]},
            "failed",
            door_relay.EDITS_UNAVAILABLE,
        ),
        (
            {
                "isError": True,
                "content": [{"type": "text", "text": OLD_WORDS}],
                "_meta": {"daimon/outcome": "other", "daimon/effect": "other"},
            },
            "failed",
            door_relay.EDITS_UNAVAILABLE,
        ),
        (
            {"content": "not a list"},
            "uncertain",
            "I can't tell whether that edit was made. Check the file.",
        ),
    ],
    ids=["refused", "unconfirmed", "refused-at-the-servers-door", "unknown-marks", "broken-result"],
)
async def test_every_recorded_edit_is_settled_from_the_answer(
    read_setup: Any, chat: Chat, answer: dict[str, Any], state: str, words: str
) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()
    chat.receiver.answer = answer
    assert await chat.edit() == (True, words)
    assert await chat.attempts() == [state]
    assert chat.entry.ended[-1] == {
        "uncertain": ("unknown", "answer_lost"),
        "failed": ("tool_error", None),
    }.get(state if words != door_relay.EDITS_UNAVAILABLE else "", ("failed", "edits_unavailable"))
    async with read_setup.sessions.begin() as db:
        kept = await grants.fresh_offer(db, chat.where, FILE)
    assert (kept is None) is (state == "failed"), "a refusal makes what was said of the file stale"


@private
async def test_a_blank_rpc_refusal_leaves_the_edit_uncertain(read_setup: Any, chat: Chat) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()
    chat.receiver.rpc_error = {"code": -32602, "message": "   "}
    assert await chat.edit() == (True, "I can't tell whether that edit was made. Check the file.")
    assert await chat.attempts() == ["uncertain"]
    async with read_setup.sessions.begin() as db:
        assert await grants.fresh_offer(db, chat.where, FILE) is not None


@private
async def test_an_answer_without_correlation_leaves_the_edit_uncertain(
    read_setup: Any, chat: Chat
) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()
    signer = chat.signer

    class WithoutCorrelation:
        door_names = signer.door_names

        def door_token(self, *args: Any, **kwargs: Any) -> tuple[str, str | None, str]:
            token, audience, _ = signer.door_token(*args, **kwargs)
            return token, audience, ""

    chat.entry.signer = WithoutCorrelation()
    assert await chat.edit() == (True, "I can't tell whether that edit was made. Check the file.")
    assert chat.receiver.texts == ["Beta"]
    assert await chat.attempts() == ["uncertain"]


@private
async def test_a_caller_that_leaves_and_a_server_that_is_down(read_setup: Any, chat: Chat) -> None:
    await chat.call("doc_outline", file=FILE)
    await chat.press()

    async def down() -> None:
        raise httpx.ConnectError("down")

    chat.receiver.before_send = down
    assert await chat.edit() == (
        True,
        "I can't tell whether that edit was made. Check the file.",
    )
    waiting = asyncio.Event()

    async def held() -> None:
        waiting.set()
        await asyncio.Event().wait()

    chat.receiver.before_send = held
    task = asyncio.create_task(chat.edit())
    await waiting.wait()
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert await chat.attempts() == ["uncertain", "uncertain"], "no attempt stays open"


@private
@pytest.mark.parametrize(
    ("arguments", "words"),
    [
        ({"file": FILE, "text": "x" * 131_072}, "too large"),
        ({"file": FILE, "text": "a\u202eb"}, "exactly as written"),
        ({"file": FILE, "text": "a\U000e0041b"}, "exactly as written"),
        ({"file": "https://docs.example/d/1AbC"}, "file id"),
    ],
    ids=["too-large", "reordered", "hidden", "link"],
)
async def test_an_edit_that_cannot_be_sent_as_written_is_refused_first(
    read_setup: Any, chat: Chat, arguments: dict[str, Any], words: str
) -> None:
    failed, text = await chat.call("doc_edit", **arguments)
    assert failed and re.search(words, text)
    assert await chat.attempts() == [] and not chat.receiver.documents


@pytest.fixture
def server() -> DoorServer:
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp_identity": {
                "servers": [
                    {
                        "name": "tools",
                        "audience": "tools",
                        "issuer": "example",
                        "url": "https://receiver.example/mcp",
                        "agents": ["reader"],
                        "workspaces": [f"discord:{GUILD}"],
                        "channel_scoped": False,
                        "door": DOOR,
                    }
                ]
            },
        }
    ).mcp_identity.doors[0]


@pytest.mark.parametrize("caller", ["live", "personal"])
@pytest.mark.parametrize("origin", ["chat", "app"])
@pytest.mark.parametrize(
    "wrong", [None, "tool", "arguments", "file", "email", "over", "too-long", "card"]
)
def test_the_signer_keeps_the_two_ways_apart(
    server: DoorServer, caller: str, origin: Any, wrong: str | None
) -> None:
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"tools"}), doors=(server,)
    )
    now = datetime.now(UTC)
    arguments = json.dumps({"file": OTHER if wrong == "file" else FILE, "text": "x"})
    op = digest(f"tools\ndoc_edit\n{arguments}")
    until = int(now.timestamp()) + {"over": -1, "too-long": 1802}.get(wrong or "", 60)
    person = Person(
        str(uuid.uuid4()),
        *((None, None) if wrong == "email" else ("ana@example.test", "imported")),
    )
    document = Document(
        "tools",
        (LiveCaller if caller == "live" else PersonalCaller)(person),
        CardWrite("card-1", op) if wrong == "card" else FileGrantWrite("grant-1", op, FILE, until),
        Placed("private", None, None, 1),
    )
    edit = SignedEdit(
        "revise" if wrong == "tool" else "doc_edit",
        "{}" if wrong == "arguments" else arguments,
        origin,
    )
    right = wrong is None and (caller == "live") is (origin == "chat")
    if right:
        assert signer.door_token(server, f"discord:{GUILD}", now, document, edit=edit)[1]
    else:
        with pytest.raises(ReservedAudience):
            signer.door_token(server, f"discord:{GUILD}", now, document, edit=edit)


@pytest.mark.parametrize(
    "arguments",
    [
        "{",
        "[]",
        "null",
        "1",
        '{"file":"OTHER","file":"1AbCdEf"}',
        '{"file":"1AbCdEf","text":"\ud800"}',
    ],
    ids=["malformed", "array", "null", "number", "duplicate-file", "unpaired-surrogate"],
)
def test_the_signer_refuses_invalid_argument_text(server: DoorServer, arguments: str) -> None:
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"tools"}), doors=(server,)
    )
    now = datetime.now(UTC)
    op = digest(f"tools\ndoc_edit\n{arguments}") if "\ud800" not in arguments else digest("")
    document = Document(
        "tools",
        LiveCaller(Person(str(uuid.uuid4()), "ana@example.test", "imported")),
        FileGrantWrite("grant-1", op, FILE, int(now.timestamp()) + 60),
        Placed("private", None, None, 1),
    )
    with pytest.raises(ReservedAudience):
        signer.door_token(
            server,
            f"discord:{GUILD}",
            now,
            document,
            edit=SignedEdit("doc_edit", arguments, "chat"),
        )


def test_the_signer_refuses_an_unknown_edit_origin(server: DoorServer) -> None:
    signer = IdentitySigner(
        generate_signing_key(), door_names=frozenset({"tools"}), doors=(server,)
    )
    now = datetime.now(UTC)
    arguments = json.dumps({"file": FILE})
    op = digest(f"tools\ndoc_edit\n{arguments}")
    document = Document(
        "tools",
        PersonalCaller(Person(str(uuid.uuid4()), "ana@example.test", "imported")),
        FileGrantWrite("grant-1", op, FILE, int(now.timestamp()) + 60),
        Placed("private", None, None, 1),
    )
    origin: Any = "unknown"
    with pytest.raises(ReservedAudience):
        signer.door_token(
            server,
            f"discord:{GUILD}",
            now,
            document,
            edit=SignedEdit("doc_edit", arguments, origin),
        )
