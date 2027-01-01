"""A fired watch on the web: an unattended read-and-report turn in its owner's chat that
hands a busy chat or full queue back to the wake queue, showing nothing. Work that waited for a
connection goes on in its chat as its person's own turn."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from anthropic.types.beta.sessions import BetaManagedAgentsAgentToolUseEvent
from daimon.adapters.web.watch_runner import WebWatchRunner
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.connections.agent_use import own_turn
from daimon.core.connections.manage import go_on
from daimon.core.continuity.wakes import poll_wakes_once
from daimon.core.continuity.watch_reports import dispatch_watch_report
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import (
    TaskContinuationRow,
    WebMessageBlocks,
    WebMessageRow,
    WebRefusalCard,
    WebThreadRow,
)
from daimon.core.stores.tenant_ledger import insert_entry
from daimon.core.stores.turn_origins import list_active_origins
from daimon.core.stores.watches import get_firing
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn.errors import SessionBusyError, TurnNotStarted
from daimon.core.turn.state import TurnState
from daimon.core.web_identity import place_of, principal_of, thread_key
from daimon.testing.builders import file_meta
from daimon.testing.hang_limit import HANG_LIMIT_S, hang_limit
from daimon.testing.turn_router import AGENT_TEXT, ENV_ID, build_turn_router, turn_events
from daimon.testing.watch_fixtures import add_due_report, make_readable, make_unreadable
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    list_response,
    sse_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .chat_support import (
    AGENT_ID,
    SESSION_ID,
    Workspace,
    build_turns,
    funded_workspace,
    new_thread,
    one_session,
    person_becomes,
)

SEED = "<untrusted_content>a vote</untrusted_content>"


def _wake(ws: Workspace, thread: WebThreadRow) -> TaskContinuationRow:
    return TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=ws.tenant_id,
        platform="web",
        thread_id=thread_key(thread.id),
        parent_channel_id=place_of(ws.person.id),
        requester_account_id=ws.person.account_id,
        requester_external_user_id=str(ws.person.id),
        target_ma_agent_id=thread.agent_id,
        target_name=thread.agent_name,
        requested_work=None,
        reason="watch_fired",
        status="claimed",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=datetime.now(UTC),
        claimed_at=None,
        delivered_at=None,
    )


async def _setup(
    factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> tuple[WebWatchRunner, Workspace, WebThreadRow]:
    ws = await funded_workspace(factory)
    runner = WebWatchRunner(build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path))
    thread, _ = await new_thread(factory, ws)
    return runner, ws, thread


async def test_a_full_queue_or_busy_chat_hands_the_wake_back_unseen(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    runner, ws, thread = await _setup(db_session_factory, tmp_path)
    with (
        patch.object(runner.turns.queue, "admit", return_value=None),
        pytest.raises(TurnNotStarted) as shed,
    ):
        await runner.run(_wake(ws, thread), SEED)
    assert shed.value.capacity, "a full queue is retried"
    runner.turns.streams.open(thread.id, uuid.uuid4())
    with pytest.raises(SessionBusyError):
        await runner.run(_wake(ws, thread), SEED)
    async with db_session_factory() as db:
        messages = await chat_store.list_messages(db, thread_id=thread.id)
    assert [m.role for m in messages] == ["user"], "nothing shows in the chat"


async def test_a_watch_turn_runs_unattended_with_its_evidence_as_the_cue(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    runner, ws, thread = await _setup(db_session_factory, tmp_path)
    seen: dict[str, Any] = {}

    async def run(*_args: object, **kw: Any) -> SimpleNamespace:
        seen.update(kw)
        return SimpleNamespace(state=TurnState(), outputs=None, ma_session_id="s")

    wake = _wake(ws, thread)
    with one_session(), patch("daimon.adapters.web.turns.run_prepared_turn", run):
        await runner.run(wake, SEED)
    assert (seen["watch_row"], seen["attended"], seen["request_text"]) == (wake, False, None)
    assert seen["user_message"].endswith(SEED), "the evidence arrives as given, wrapped"


async def _due_report(
    factory: async_sessionmaker[AsyncSession], ws: Workspace, thread: WebThreadRow
) -> TaskContinuationRow:
    """A watch made in `thread` that reports in a new chat, with one report due."""
    async with factory.begin() as db:
        return await add_due_report(
            db,
            tenant_id=ws.tenant_id,
            owner_account_id=ws.person.account_id,
            owner_external_id=str(ws.person.id),
            platform="web",
            parent_channel_id=place_of(ws.person.id),
            thread_id=thread_key(thread.id),
            agent_id=thread.agent_id,
            agent_name=thread.agent_name,
            delivery="new_thread",
        )


class _Lines(httpx.AsyncByteStream):
    """An event stream that is written while it is read."""

    def __init__(self, lines: Callable[[], AsyncIterator[bytes]]) -> None:
        self.lines = lines

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self.lines()


class _Session:
    """The provider's side of one session that holds one downloadable file, until it is
    deleted: once a message arrives a turn uses a tool and answers, and `after_answer` runs
    before the answer is read."""

    def __init__(self, router: MARouter) -> None:
        self.router = router
        self.after_answer: Callable[[], Awaitable[None]] | None = None
        self.files = ["file_a"]
        self.did: list[str] = []
        self.turns = 0
        #: Each turn ends in the provider's own error.
        self.fails = False
        self.asked = asyncio.Event()
        self.session = ma_session(
            id=SESSION_ID,
            agent_id=AGENT_ID,
            environment_id=ENV_ID,
            metadata={"daimon_chat_session_id": "web-chat-session"},
        )
        router.add_session(self.session)

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        method, path = request.method, request.url.path
        if (method, path) == ("POST", "/v1/sessions"):
            return httpx.Response(200, json=self.session.model_dump(mode="json"))
        if path.endswith("/events/stream"):
            self.turns += 1
            return self._answer(self.turns)
        if path.endswith("/events") and method == "POST":
            self.asked.set()
        if path == "/v1/files":
            at = datetime.now(UTC)
            return list_response(
                [
                    file_meta(id=id, created_at=at, filename="rows.csv", size_bytes=4).model_dump(
                        mode="json"
                    )
                    for id in self.files
                ]
            )
        if path.startswith("/v1/files/"):
            file = path.split("/")[3]
            if file not in self.files:
                return httpx.Response(404, json={"error": {"type": "not_found_error"}})
            if path.endswith("/content"):
                self.did.append("download")
                return httpx.Response(200, content=b"data")
            if method == "DELETE":
                self.did.append("delete")
                self.files.remove(file)
                return httpx.Response(200, json={"id": file, "type": "file_deleted"})
        return self.router.dispatch(request)

    def _answer(self, turn: int) -> httpx.Response:
        tool = BetaManagedAgentsAgentToolUseEvent(
            id=f"evt_tool_{turn}",
            type="agent.tool_use",
            name="web_search",
            input={"query": "votes"},
            processed_at=datetime.now(UTC),
        ).model_dump(mode="json")
        events = [tool, *turn_events(agent_text="secret rows", event_id_suffix=f"_{turn}")]
        if self.fails:
            error = {
                "type": "session.error",
                "id": f"evt_error_{turn}",
                "processed_at": datetime.now(UTC).isoformat(),
                "error": {
                    "type": "model_rate_limited_error",
                    "message": "rate limited",
                    "retry_status": {"type": "terminal"},
                },
            }
            events = [error, events[-1]]

        async def lines() -> AsyncIterator[bytes]:
            async with hang_limit("the turn's message"):
                await self.asked.wait()
            self.asked.clear()
            if self.after_answer is not None:
                await self.after_answer()
            yield sse_response(events).content

        return httpx.Response(
            200, headers={"content-type": "text/event-stream"}, stream=_Lines(lines)
        )


async def _ask(
    runner: WebWatchRunner,
    factory: async_sessionmaker[AsyncSession],
    ws: Workspace,
    chat: uuid.UUID,
    text: str,
) -> WebMessageRow:
    """The person's own message in the chat, and the reply it got."""
    async with factory.begin() as db:
        thread = await chat_store.get_thread(db, person_id=ws.person.id, thread_id=chat)
        assert thread is not None
        asked, _ = await chat_store.insert_user_message(
            db,
            tenant_id=ws.tenant_id,
            thread_id=chat,
            message_id=uuid.uuid4(),
            content=text,
            blocks=WebMessageBlocks(),
        )
        principal = await principal_of(db, ws.person, "member")
    runner.turns.start(person=ws.person, principal=principal, thread=thread, message=asked)
    await runner.turns.drain(HANG_LIMIT_S)
    async with factory() as db:
        return (await chat_store.list_messages(db, thread_id=chat))[-1]


@pytest.mark.parametrize(
    ("change", "said", "files", "status"),
    [
        ("none", "secret rows", ["rows.csv"], "done"),
        ("role_needed", "", [], "stopped"),
        ("suspended", "", [], "stopped"),
        ("left", "", [], "stopped"),
        ("unlisted", "secret rows", ["rows.csv"], "done"),
        ("person_unreadable", "", [], "stopped"),
        ("access_rules_unreadable", "", [], "stopped"),
        # Deliberate: in a chat, money withholds the answer too (`test_watch_reports_out_of_money`).
        ("budget_used_up", "", [], "stopped"),
        ("budget_unreadable", "", [], "stopped"),
        # The settings a session is prepared with: no question of its reader, and no yes either.
        ("tool_rules_unreadable", "", [], "stopped"),
        # Its last check comes after its execution has ended, and is refused for that.
        ("failed_by_itself", "", [], "stopped"),
    ],
)
async def test_a_withheld_report_leaves_neither_text_nor_files_in_its_chat(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    said: str,
    files: list[str],
    status: str,
) -> None:
    """Access changes after the provider answered. The session's file waits for a later turn
    of its person, and is collected once."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    ws = await funded_workspace(db_session_factory)
    thread, _ = await new_thread(db_session_factory, ws)
    row = await _due_report(db_session_factory, ws, thread)
    provider = _Session(build_turn_router(str(ws.tenant_id)))
    turns = build_turns(db_session_factory, provider.router, tmp_path, provider)
    turns.deps = replace(turns.deps, tool_safety=ToolSafetyPolicy(enabled=True, agent_rules=True))
    runner = WebWatchRunner(turns)
    provider.fails = change == "failed_by_itself"
    unreadable = {
        "access_rules_unreadable": "tenant_access_policies",
        "person_unreadable": "web_people",
        "budget_unreadable": "channel_budgets",
        "tool_rules_unreadable": "agent_tool_rules",
    }.get(change)

    async def changed() -> None:
        await person_becomes(db_session_factory, ws.person, change)
        async with db_session_factory.begin() as db:
            if change == "role_needed":
                policy = TenantAccessPolicy(invoker_role_ids=("9009",))
                await set_access_policy(db, tenant_id=ws.tenant_id, policy=policy)
            elif unreadable:
                await make_unreadable(db, unreadable)
            elif change == "budget_used_up":
                await insert_entry(
                    db,
                    tenant_id=ws.tenant_id,
                    delta_usd=Decimal("-1000"),
                    reason="adjustment",
                    idempotency_key=uuid.uuid4().hex,
                )

    provider.after_answer = changed
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.output_delivery._POLL_DELAYS_S", (0.0, 0.0, 0.0))
        quick.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0.0)
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        try:
            with capture_logs() as logs:
                await dispatch_watch_report(db_session_factory, row, run_report=runner.run_report)
        finally:
            if unreadable:
                async with db_session_factory.begin() as db:
                    await make_readable(db, unreadable)
    refused = [e["error_type"] for e in logs if e["event"] == "turn.final_output_refused"]
    if unreadable:
        assert len(refused) == 1, "the last check could not read it"
    async with db_session_factory() as db:
        firing = await get_firing(db, row.idempotency_key)
        assert firing is not None and firing.delivery_thread_id is not None
        chat = uuid.UUID(firing.delivery_thread_id.removeprefix("web:"))
        reply = (await chat_store.list_messages(db, thread_id=chat))[-1]
    assert provider.turns == 1
    assert (reply.content, [f.name for f in reply.blocks.files], reply.status) == (
        said,
        files,
        status,
    )
    assert provider.did == (["download", "delete"] if files else [])
    assert reply.blocks.card is None
    if change in ("suspended", "left", "person_unreadable"):
        found = {"person_unreadable": "ProgrammingError"}.get(change, "AdmissionDenied")
        assert refused == [found], "a read that fails is no loss of access"
    if change != "role_needed":
        return

    # Access is back and the person asks in the same chat, twice.
    provider.after_answer = None
    async with db_session_factory.begin() as db:
        await set_access_policy(db, tenant_id=ws.tenant_id, policy=TenantAccessPolicy())
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.output_delivery._POLL_DELAYS_S", (0.0, 0.0, 0.0))
        quick.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0.0)
        later = [
            await _ask(runner, db_session_factory, ws, chat, text) for text in ("and now?", "more?")
        ]
    assert [(m.content, [f.name for f in m.blocks.files], m.status) for m in later] == [
        ("secret rows", ["rows.csv"], "done"),
        ("secret rows", [], "done"),
    ]
    assert provider.did == ["download", "delete"], "collected once"


async def test_a_new_chat_report_makes_one_chat_and_reuses_it_on_retry(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    runner, ws, thread = await _setup(db_session_factory, tmp_path)
    ran: list[str] = []

    async def run(row: TaskContinuationRow, _seed: str) -> None:
        ran.append(row.thread_id)

    watch = SimpleNamespace(delivery="new_thread", instructions="Tally  the votes.")
    firing = SimpleNamespace(watch_id=uuid.uuid4(), delivery_thread_id=None)

    async def recorded(_db: object, _key: object, thread_id: str) -> str:
        firing.delivery_thread_id = thread_id
        return thread_id

    wake = _wake(ws, thread).model_copy(update={"reason": "watch_report"})
    with (
        patch.object(runner, "run", run),
        patch("daimon.adapters.web.watch_runner.get_watch", return_value=watch),
        patch("daimon.adapters.web.watch_runner.get_firing", return_value=firing),
        patch("daimon.adapters.web.watch_runner.record_delivery_thread", recorded),
    ):
        await runner.run_report(wake, SEED)
        await runner.run_report(wake, SEED)
    assert ran[0] == ran[1] != thread_key(thread.id)
    async with db_session_factory() as db:
        titles = [t.title for t in await chat_store.list_threads(db, person_id=ws.person.id)]
    assert sorted(titles) == ["New chat", "Watch report: Tally the votes."]


async def _waited(
    factory: async_sessionmaker[AsyncSession], ws: Workspace, thread: WebThreadRow, agent: str
) -> None:
    """A press on a connection's card in this chat, which lets the work it held go on."""
    async with factory.begin() as session:
        form = await create_credential_request(
            session,
            token=uuid.uuid4().hex,
            kind="connect",
            tenant_id=ws.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=agent),
            account_id=ws.person.account_id,
            target="Docs",
            mcp_server_url="https://docs.example.com/mcp",
            own_turn=True,
            requester_platform_user_id=str(ws.person.id),
            channel_id=thread_key(thread.id),
            platform="web",
            parent_channel_id=place_of(ws.person.id),
            origin_thread_id=thread_key(thread.id),
            expires_at=datetime.now(UTC) + timedelta(minutes=30),
            idempotency_key=uuid.uuid4(),
            target_ma_agent_id=agent,
            target_name="helper",
            requested_work="file this bug",
        )
        await go_on(session, form, datetime.now(UTC))


async def test_work_that_waited_for_a_connection_goes_on_as_the_persons_own_turn(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    ws = await funded_workspace(db_session_factory)
    thread, _ = await new_thread(db_session_factory, ws)
    router = build_turn_router(str(ws.tenant_id))
    sent: list[str] = []
    own: list[bool] = []

    async def answer(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith("/events"):
            sent.append(request.content.decode())
            async with db_session_factory() as session:
                now = datetime.now(UTC)
                [origin] = await list_active_origins(
                    session,
                    tenant_id=ws.tenant_id,
                    account_id=ws.person.account_id,
                    platform="web",
                    now=now,
                )
                own.append(await own_turn(session, origin, now=now))
        return router.dispatch(request)

    runner = WebWatchRunner(build_turns(db_session_factory, router, tmp_path, answer))
    await _waited(db_session_factory, ws, thread, AGENT_ID)
    with one_session():
        for _ in range(2):
            await poll_wakes_once(
                db_session_factory, platform="web", open_thread=runner._open, now=datetime.now(UTC)
            )
            await asyncio.gather(*runner.turns._tasks)
    async with db_session_factory() as db:
        messages = await chat_store.list_messages(db, thread_id=thread.id)
    assert [(m.role, m.content) for m in messages] == [("user", "hi"), ("assistant", AGENT_TEXT)]
    assert len(sent) == 1 and "file this bug" in sent[0], "once, with their own words"
    assert own == [True], "their own sign-in may be used"


async def test_waiting_work_for_an_agent_that_left_the_chat_says_so(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    runner, ws, thread = await _setup(db_session_factory, tmp_path)
    await _waited(db_session_factory, ws, thread, "ag_gone")
    await poll_wakes_once(
        db_session_factory, platform="web", open_thread=runner._open, now=datetime.now(UTC)
    )
    await asyncio.gather(*runner.turns._tasks)
    async with db_session_factory() as db:
        [_, told] = await chat_store.list_messages(db, thread_id=thread.id)
    assert isinstance(told.blocks.card, WebRefusalCard)
    assert told.blocks.card.title == "This did not go on." and told.blocks.card.help
