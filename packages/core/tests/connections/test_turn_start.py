"""What a message carries of the connections the agent can use, end to end: the line that names
them, and what a named one answers to it. Only the provider's and the connection's HTTP are
fake."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.core.call_place import CallPlace
from daimon.core.config import McpContextSettings
from daimon.core.connections.agent_use import ASK_THEM, AgentTurn, AgentUse, agent_use
from daimon.core.connections.model import Person
from daimon.core.connections.named_context import NamedContext
from daimon.core.connections.review import tool_notes
from daimon.core.connections.turn_line import (
    MORE_OF_THEIR_OWN,
    agent_chat_line,
    connections_line,
    line_of,
    routine_line,
)
from daimon.core.stores import connections as store
from daimon.core.stores.domain import Role
from daimon.core.stores.routines import create_routine, get_routine
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.core.turn.outcomes import TurnObservation
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.state import ToolUseBlock
from daimon.core.turn.status_lines import tool_label
from daimon.core.turn_origin import turn_origin
from daimon.testing.builders import admit_chat, plain_turn_deps, set_routine_private
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.shared_connections import FakeServer, SharedConnection, share_connection, tool
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.turn_fakes import run_prepared
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    combine_handlers,
    make_fake_memory_store_handler,
)
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .test_agent_use import DM, ROOM

AGENT = "ag_asker"
LINE = "You have docs: use_tool, or make_change for one that asks first."
CONTEXT = tool("context", reads=True, prompt="string", session="string")


class Chat:
    """One Discord thread in a workspace where everyone has `docs`."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], home: Path) -> None:
        self.sessions, self.home = sessions, home
        self.settings = make_settings()
        self.server = FakeServer([CONTEXT], answer="Acme renews in May.")
        self.docs: SharedConnection
        self.tenant: Any
        self.writer: Any

    async def start(self) -> Chat:
        async with self.sessions.begin() as db:
            self.tenant = await make_tenant(db, platform="discord")
            self.writer = writer = await make_account(db, tenant=self.tenant)
            await make_platform_principal(
                db, tenant=self.tenant, account=writer, platform="discord", external_id="writer"
            )
            await make_tenant_config(
                db, tenant=self.tenant, agent_name="daimon", environment_name="default"
            )
            await make_ledger_entry(db, tenant=self.tenant, delta_usd=Decimal(10))
        self.docs = await share_connection(
            self.sessions, self.settings,
            tenant_id=self.tenant.id, server=self.server,
        )  # fmt: skip
        agent = ma_agent(id=AGENT, name="daimon", tenant_id=self.tenant.id)
        env = ma_environment(id="env_1", name="default", tenant_id=self.tenant.id)
        body = agent.model_dump(mode="json")
        ma = FakeMAState(agents={AGENT: body}, agent_versions={AGENT: {agent.version: body}})
        self.sent: list[dict[str, Any]] = []
        router = build_turn_router(
            str(self.tenant.id), agent_id=AGENT, env_id=env.id, usage_event_id=None,
            fresh_event_ids=True, sent_event_bodies=self.sent,
            router=resolved_agent_env_router(agent, env),
        )  # fmt: skip
        other = combine_handlers(
            make_fake_sessions_handler(FakeSessionsState(ma=ma)),
            make_fake_memory_store_handler(),
            router.dispatch,
        )

        def transport(request: httpx.Request) -> httpx.Response:
            return (router.dispatch if "/events" in request.url.path else other)(request)

        self.deps = plain_turn_deps(
            build_async_anthropic(
                api_key="offline", base_url="https://anthropic.invalid",
                transport=httpx.MockTransport(transport),
            ),
            self.sessions, defaults_root=self.home, settings=self.settings,
            named_context=NamedContext(self.docs.deps, McpContextSettings(), b"k"),
            turn_context=_no_servers,
        )  # fmt: skip
        return self

    def turn(self, place: CallPlace = DM, **more: Any) -> AgentTurn:
        """A turn of the writer's in `place`, or one with nobody known."""
        person = more.pop("person", self.writer.id)
        place = replace(place, tenant_id=self.tenant.id, person=person)
        who = person and Person(self.tenant.id, person, "discord", "writer")
        return AgentTurn(place, AGENT, who, **more)

    async def message(self, text: str = "When does acme renew?") -> str:
        """What the provider is sent for a person's message."""
        now = datetime.now(UTC)
        where = {"platform": "discord", "external_user_id": "writer"}
        admission = await admit_chat(
            self.deps,
            self.tenant,
            **where,
            channel_id="channel",
            thread_id="thread",
            now=now,
        )
        prepared = await bind_session(
            self.deps, admission, **where, tenant_id=self.tenant.id, thread_id="thread",
            session_account_id=admission.account_id, reuse_existing=True,
        )  # fmt: skip
        async with turn_origin(
            self.sessions, tenant_id=self.tenant.id, account_id=admission.account_id,
            platform="discord", parent_channel_id="channel", thread_id="thread",
            responder_ma_agent_id=AGENT, responder_name="daimon", role=Role.USER,
            sender_foreign=False, shared_channel=False, platform_channel_id="channel",
        ):  # fmt: skip
            done = await run_prepared(
                self.deps, prepared, **where, tenant_id=self.tenant.id, thread_id="thread",
                user_message=text, request_text=text, operation_key=str(now),
            )  # fmt: skip
        assert done.state.error is None, done.state.error
        [event] = self.sent[-1]["events"]
        return "".join(block["text"] for block in event["content"])


async def _no_servers(**_: object) -> str:
    raise AssertionError("the agent's definition has no server to ask")


@pytest.fixture
async def chat(committing_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path) -> Chat:
    return await Chat(committing_sessionmaker, tmp_path).start()


async def test_a_message_names_the_connections_that_run_here(chat: Chat) -> None:
    sent = await chat.message()
    assert sent.index(LINE) < sent.index("When does acme renew?"), sent
    assert not chat.server.calls, "no message is sent to a server everyone has"


async def test_a_message_follows_what_changed_since_the_last(chat: Chat) -> None:
    """A pause and a share that ends count from the next message of a running session."""
    assert LINE in await chat.message(), "the session runs with it"
    await chat.docs.pause()
    assert "<connections>" not in await chat.message(), "paused"
    ids = {"tenant_id": chat.docs.conn.tenant_id, "connection_id": chat.docs.conn.id}
    async with chat.sessions.begin() as session:
        await store.set_paused(session, **ids, paused=False, by=chat.writer.id)
    assert LINE in await chat.message()
    async with chat.sessions.begin() as session:
        for share in await store.list_shares(session, tenant_id=chat.tenant.id):
            await store.drop_share(session, tenant_id=chat.tenant.id, share_id=share.id)
    assert "<connections>" not in await chat.message(), "nobody shares it with them now"


async def test_connections_that_cannot_be_read_cost_the_message_that_line_alone(
    chat: Chat,
) -> None:
    """Whom the turn is for is read while the message is made. The reply goes out without it."""

    def down(_c: object, _cu: object, statement: str, *_: object) -> None:
        if "platform_principals.foreign_home_id" in statement and "tenants.platform" in statement:
            raise RuntimeError("down")

    engine = chat.sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", down)
    try:
        with capture_logs() as logs:
            sent = await chat.message()
    finally:
        event.remove(engine, "before_cursor_execute", down)
    assert "<connections>" not in sent and "When does acme renew?" in sent
    assert "connection.line_read_failed" in [entry["event"] for entry in logs]


async def test_a_named_connection_answers_a_message(chat: Chat) -> None:
    ask = NamedContext(chat.docs.deps, McpContextSettings(), b"k")

    async def told(turn: AgentTurn, *names: uuid.UUID) -> str:
        return await ask(
            turn, ToolSafetyPolicy(enabled=True), connections=names, thread_scope="t",
            prompt="When does acme renew?",
        )  # fmt: skip

    docs, turn = chat.docs.conn.id, chat.turn()
    assert await told(turn) == "" and not chat.server.calls, "only what the caller names is asked"
    assert "Acme renews in May." in await told(turn, docs)
    [(name, arguments)] = chat.server.calls
    assert name == "context" and arguments["prompt"] == "When does acme renew?", arguments
    assert len(arguments["session"]) == 32, "an id only this Daimon can derive"
    assert await chat.docs.records() == [("docs/context", "ran")], "recorded as any use is"

    chat.server.calls.clear()
    assert await told(chat.turn(person=None), docs) == "", "with nobody known nothing is asked"
    await chat.docs.reword()
    assert "Acme renews in May." in await told(turn, docs), "a new wording changes nothing"
    chat.server.calls.clear()
    await chat.docs.pause()
    assert await told(turn, docs) == "" and not chat.server.calls, "paused"


async def test_the_line_says_only_what_works_here(chat: Chat) -> None:
    async def line(place: CallPlace, **more: Any) -> str:
        return await connections_line(chat.sessions, chat.settings, chat.turn(place), **more)

    run = replace(DM, entry="routine", attended=False)
    assert "You have docs: use_tool.\n" in await line(run), "nobody is there to say yes"
    assert await line(run, only={"other"}) == "", "a step's tool list leaves it out"
    assert await line(replace(DM, held="100")) == "", "people from outside read it"
    nobody = chat.turn(run, person=None)
    assert await connections_line(chat.sessions, chat.settings, nobody) == "", "for nobody"


async def test_the_line_says_what_waits_for_their_yes(chat: Chat) -> None:
    """Without it, an agent asked for one by name says there is none."""
    async with chat.sessions.begin() as session:
        theirs = await store.create_connection(
            session, tenant_id=chat.tenant.id, key="notes", name="Notes", sign_in="none",
            url="https://notes.example.com/mcp", signed_server=None, added_by=chat.docs.admin,
        )  # fmt: skip
        await store.add_share(
            session, tenant_id=chat.tenant.id, connection_id=theirs.id, audience="person",
            person_id=chat.writer.id, requested_by=chat.docs.admin,
        )  # fmt: skip

    async def line(place: CallPlace) -> str:
        turn = chat.turn(place, asks=True, own=True)
        return await connections_line(chat.sessions, chat.settings, turn)

    waits = f"These wait for their yes: notes. {ASK_THEM}"
    assert f"{LINE}\n{waits}\n</connections>" in await line(DM)
    here = await line(ROOM)
    assert "notes" not in here, "others read it"
    assert MORE_OF_THEIR_OWN in here, "but it says there is more, and that what_can_i_use lists it"
    assert MORE_OF_THEIR_OWN not in await line(DM), "in private it is named"


async def test_the_line_says_where_the_rest_is(chat: Chat) -> None:
    use = await agent_use(chat.sessions, chat.settings, chat.turn(), now=datetime.now(UTC))
    assert isinstance(use, AgentUse)
    many = replace(use, usable=use.usable * 10)
    assert "docs and 2 more that what_can_i_use lists: use_tool" in line_of(many, attended=True)


async def test_a_connections_tool_runs_under_its_title(chat: Chat) -> None:
    conn = chat.docs.conn
    async with chat.sessions.begin() as session:
        for name, title in (("find", "Find a book"), ("lend", "Lend a book")):
            named = tool(name, reads=True) | {"title": title}
            await store.note_tools(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=tool_notes([named])
            )
    used = [
        ToolUseBlock(
            kind="tool_use", id=name, type="agent.mcp_tool_use", name="use_tool",
            input={"connection": "Docs", "tool": name}, mcp_server_name=DAIMON_SERVER_NAME,
            status="pending",
        )
        for name in ("find", "lend")
    ]  # fmt: skip
    observed = TurnObservation(chat.sessions, chat.tenant.id, "discord")
    with observed.activate():
        await connections_line(chat.sessions, chat.settings, chat.turn())
        assert [tool_label(call)[0] for call in used] == ["Find a book", "Lend a book"]


async def test_a_routines_run_is_told_what_it_may_use(chat: Chat) -> None:
    async with chat.sessions.begin() as session:
        row = await create_routine(
            session, tenant_id=chat.tenant.id, created_by_user_id="writer", agent_id=AGENT,
            agent_name="daimon", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="go",
            destination_kind="channel", destination_id="100",
        )  # fmt: skip
    where: dict[str, Any] = {"platform": "discord", "agent_id": AGENT}
    assert "You have docs: use_tool.\n" in await routine_line(
        chat.sessions, chat.settings, row, **where
    )
    held = await routine_line(chat.sessions, chat.settings, row, **where, held="100")
    assert held == "", "people from outside read its result"
    async with chat.sessions.begin() as session:
        await set_routine_private(session, row.id)
        await session.execute(
            text(
                "UPDATE routines SET destination_kind = 'dm', destination_id = created_by_user_id WHERE id = :id"
            ),
            {"id": row.id},
        )
    async with chat.sessions() as session:
        private_row = await get_routine(session, row.id, tenant_id=chat.tenant.id)
    assert private_row is not None and private_row.private
    assert await routine_line(chat.sessions, chat.settings, private_row, **where) == "", (
        "a direct caller cannot name an unattached connection in a private job"
    )


@pytest.mark.parametrize("room", [None, "channel"])
async def test_an_agent_chat_is_told_what_it_may_use(chat: Chat, room: str | None) -> None:
    line = await agent_chat_line(
        chat.sessions, chat.settings, tenant_id=chat.tenant.id, person=chat.writer.id, agent_id=AGENT,
        platform="discord", room=room,
    )  # fmt: skip
    assert "You have docs: use_tool.\n" in line, line
