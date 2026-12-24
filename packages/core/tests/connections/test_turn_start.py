"""What a message carries of the connections given to the agent, end to end: the line that names
them, and their answers to it. Only the provider's and the connection's HTTP are fake."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.core.config import McpContextSettings
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.given_context import GivenContext
from daimon.core.connections.turn_line import agent_chat_line, connections_line, routine_line
from daimon.core.stores import connections as store
from daimon.core.stores.domain import Role
from daimon.core.stores.routines import create_routine
from daimon.core.turn.prepare import bind_session
from daimon.core.turn_origin import turn_origin
from daimon.testing.builders import admit_chat, plain_turn_deps
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.given_connections import FakeServer, GivenConnection, give_connection, tool
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.turn_fakes import run_prepared
from daimon.testing.turn_router import build_turn_router
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    combine_handlers,
    make_fake_memory_store_handler,
)
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_agent_use import DM

AGENT = "ag_asker"
LINE = "You have docs: use_tool to read, make_change to change."
CONTEXT = tool("context", reads=True, prompt="string", session="string")


class Chat:
    """One Discord thread with an agent that was given `docs`."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], home: Path) -> None:
        self.sessions, self.home = sessions, home
        self.settings = make_settings()
        self.server = FakeServer([CONTEXT], answer="Acme renews in May.")
        self.given: GivenConnection
        self.tenant: Any

    async def start(self) -> Chat:
        async with self.sessions.begin() as db:
            self.tenant = await make_tenant(db, platform="discord")
            writer = await make_account(db, tenant=self.tenant)
            await make_platform_principal(
                db, tenant=self.tenant, account=writer, platform="discord", external_id="writer"
            )
            await make_tenant_config(
                db, tenant=self.tenant, agent_name="daimon", environment_name="default"
            )
            await make_ledger_entry(db, tenant=self.tenant, delta_usd=Decimal(10))
        self.given = await give_connection(
            self.sessions, self.settings,
            tenant_id=self.tenant.id, agent_id=AGENT, server=self.server,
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
            given_context=GivenContext(self.given.deps, McpContextSettings(), b"k"),
            turn_context=_no_servers,
        )  # fmt: skip
        return self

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


async def test_a_message_names_given_connections_and_carries_what_they_know(chat: Chat) -> None:
    sent = await chat.message()
    assert LINE in sent and "Acme renews in May." in sent, sent
    assert sent.index(LINE) < sent.index("Acme renews") < sent.index("When does acme renew?")
    [(name, arguments)] = chat.server.calls
    assert name == "context" and arguments["prompt"] == "When does acme renew?", arguments
    assert len(arguments["session"]) == 32, "an id only this Daimon can derive"
    assert await chat.given.records() == [("docs/context", "ran")], "recorded as any use is"


async def test_a_message_follows_what_changed_since_the_last(chat: Chat) -> None:
    """A tool that waits for review again, a pause and a connection taken away all count from
    the next message of a running session."""
    assert LINE in await chat.message(), "the session runs with it"
    chat.server.calls.clear()
    await chat.given.reword()
    sent = await chat.message()
    assert LINE in sent and not chat.server.calls, "named, but its context tool waits for review"
    await chat.given.approve()
    await chat.given.pause()
    sent = await chat.message()
    assert "<connections>" not in sent and not chat.server.calls, "paused: neither"
    conn = chat.given.conn
    async with chat.sessions.begin() as session:
        await store.set_paused(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, paused=False
        )
        await store.ungive_agent(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, agent_id=AGENT
        )
    sent = await chat.message()
    assert "<connections>" not in sent and not chat.server.calls, "taken away: neither"


async def test_the_line_says_only_what_works_here(chat: Chat) -> None:
    async def line(place: Any, **more: Any) -> str:
        turn = AgentTurn(replace(place, tenant_id=chat.tenant.id), AGENT)
        return await connections_line(chat.sessions, chat.settings, turn, **more)

    nobody = replace(DM, entry="routine", attended=False)
    assert "You have docs: use_tool to read.\n" in await line(nobody), "nobody approves a change"
    assert await line(nobody, only={"other"}) == "", "a step's tool list leaves it out"
    assert await line(replace(DM, held="100")) == "", "people from outside read it"


async def test_a_routines_run_is_told_what_it_may_read(chat: Chat) -> None:
    async with chat.sessions.begin() as session:
        row = await create_routine(
            session, tenant_id=chat.tenant.id, created_by_user_id="writer", agent_id=AGENT,
            agent_name="daimon", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="go",
        )  # fmt: skip
    where: dict[str, Any] = {"platform": "discord", "agent_id": AGENT}
    assert "You have docs: use_tool to read.\n" in await routine_line(
        chat.sessions, chat.settings, row, **where
    )
    held = await routine_line(chat.sessions, chat.settings, row, **where, held="100")
    assert held == "", "people from outside read its result"


@pytest.mark.parametrize("room", [None, "channel"])
async def test_an_agent_chat_is_told_what_it_may_read(chat: Chat, room: str | None) -> None:
    by = chat.given.conn.added_by
    assert by is not None
    line = await agent_chat_line(
        chat.sessions, chat.settings, tenant_id=chat.tenant.id, person=by, agent_id=AGENT,
        platform="discord", room=room, by_key=True,
    )  # fmt: skip
    assert "You have docs: use_tool to read.\n" in line, line
