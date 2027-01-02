"""One workspace with recording Slack processes over a real database.

Slack and the agent service are stand-ins at their HTTP boundary; the app, its queue, the pass,
the turn and its card are real, and so are the rows, the locks and the commits. A test holds or
refuses a Slack call (`Wire`), holds an answer (`Agents`), breaks a commit by the statement in
it (`Faults`), and compares whole rows: `(handled, ending, shown, mine)`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from itertools import count
from typing import Any

import aiohttp
import httpx
import pytest
from aioresponses import CallbackResult
from aioresponses import aioresponses as AioResponsesMock
from cryptography.fernet import Fernet
from daimon.adapters.slack import app as app_module
from daimon.adapters.slack import boot_sweep
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.interactions import resolve_web_client
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpSettings, WorkflowsSettings
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.process_owner import OwnerHeartbeat
from daimon.core.stores import workflows
from daimon.core.stores.domain import ContinuationReason
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.task_continuations import record_continuation
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import provision_workspace
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.message_processes import new_owner_key, register_process
from daimon.testing.slack_notices import shown_text
from daimon.testing.turn_router import turn_events
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    combine_handlers,
    make_fake_memory_store_handler,
    sse_response,
)
from slack_sdk.socket_mode.request import SocketModeRequest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from . import conftest as slack_stand_in
from .harness import make_orchestrate_app

TEAM, CHANNEL, BOT = "T_RECORD", "C_RECORD", "U_BOT"
TENANT = derive_tenant_uuid(platform="slack", workspace_id=TEAM)
ALICE, BOB = "U_ALICE", "U_BOB"

#: (handled, ending, whether it was shown, whether this process owns it)
type Row = tuple[bool, str | None, bool, bool]

_seconds = count(1)


def new_ts() -> str:
    """A message's timestamp; each one is new and later than the last."""
    return f"9000{next(_seconds):06d}.000001"


def mention(
    words: str = "hello", *, user: str | None = ALICE, thread: str | None = None, **fields: Any
) -> dict[str, Any]:
    ts = new_ts()
    found: dict[str, Any] = {
        "type": "app_mention",
        "ts": ts,
        "event_ts": ts,
        "channel": CHANNEL,
        "text": f"<@{BOT}> {words}",
    }
    if user is not None:
        found["user"] = user
    if thread is not None:
        found["thread_ts"] = thread
    return {**found, **fields}


def press(thread: str, *, user: str = ALICE) -> dict[str, Any]:
    """The event that a press of the Hand over button starts."""
    return mention(
        "go on", user=user, thread=thread, _handover_agent_id="ag_daimon", _reaction_ts="1.1"
    )


async def until(check: Callable[[], object]) -> None:
    """Wait until something that needs no wait to ask is so."""

    async def holds() -> bool:
        return bool(check())

    assert await eventually(holds), "it never came to that"


def refusal(error: str = "is_archived") -> dict[str, Any]:
    """Slack's definite no."""
    return {"ok": False, "error": error}


@dataclass
class Call:
    method: str
    args: dict[str, Any]

    @property
    def text(self) -> str:
        return shown_text(self.args)


#: Answers one call: a payload, a whole response, None for the ordinary one, or it raises.
type Answer = Callable[[Call], Awaitable[dict[str, Any] | CallbackResult | None]]


class Wire:
    """Slack's Web API: what was asked of it, in order."""

    def __init__(self, mock: AioResponsesMock) -> None:
        self.calls: list[Call] = []
        #: Posts get a time of today and are found again in their thread, as the start-up's
        #: look for cards needs it.
        self.remembers = False
        self._kept: dict[str, dict[str, Any]] = {}
        self.scripts: list[tuple[str, Answer, bool]] = []
        every = re.compile(r"https://slack\.com/api/.*")
        mock.post(every, callback=self._answer, repeat=True)  # pyright: ignore[reportUnknownMemberType]
        mock.get(every, callback=self._answer, repeat=True)  # pyright: ignore[reportUnknownMemberType]

    def on(self, method: str, answer: Answer, *, always: bool = False) -> None:
        """Script the next call of `method`, or all of them."""
        self.scripts.append((method, answer, always))

    def refuse(self, method: str, error: str = "is_archived", *, always: bool = False) -> None:
        async def no(_: Call) -> dict[str, Any]:
            return refusal(error)

        self.on(method, no, always=always)

    def fail(self, method: str, *, always: bool = False) -> None:
        """No answer: Slack may have done it or not."""

        async def gone(_: Call) -> None:
            raise aiohttp.ServerDisconnectedError

        self.on(method, gone, always=always)

    def hold(self, method: str) -> tuple[asyncio.Event, asyncio.Event]:
        """Hold the next call of `method`: (it was made, let it go on)."""
        reached, release = asyncio.Event(), asyncio.Event()

        async def wait(_: Call) -> None:
            reached.set()
            await release.wait()

        self.on(method, wait)
        return reached, release

    def status(self, method: str, status: int, *, headers: dict[str, str] | None = None) -> None:
        """The next call of `method` gets this HTTP status and no payload of Slack's."""

        async def answers(_: Call) -> CallbackResult:
            body = {"ok": False, "error": "ratelimited" if status == 429 else "internal_error"}
            return CallbackResult(status=status, payload=body, headers=headers, reason="No")

        self.on(method, answers)

    def of(self, method: str) -> list[Call]:
        return [call for call in self.calls if call.method == method]

    def posts(self, *, thread: str | None = None) -> list[str]:
        """What was posted, cards included, for everybody to see."""
        return [
            call.text
            for call in self.of("chat.postMessage")
            if thread is None or call.args.get("thread_ts") == thread
        ]

    def notices(self, *, thread: str | None = None) -> list[str]:
        """The posts that are notices: a card and an answer have no attachment."""
        return [
            call.text
            for call in self.of("chat.postMessage")
            if call.args.get("attachments")
            and (thread is None or call.args.get("thread_ts") == thread)
        ]

    def reactions(self, event_: dict[str, Any]) -> set[str]:
        """What is on a message now, besides the tick of an answered one."""
        there: set[str] = set()
        for call in self.calls:
            if call.args.get("timestamp") == event_["ts"]:
                if call.method == "reactions.add":
                    there.add(call.args["name"])
                elif call.method == "reactions.remove":
                    there.discard(call.args["name"])
        return there - {"white_check_mark"}

    async def _answer(self, url: Any, **kwargs: Any) -> CallbackResult:
        sent: dict[str, Any] = dict(url.query)
        for part in ("params", "data", "json"):
            sent.update(kwargs.get(part) or {})
        call = Call(url.path.removeprefix("/api/"), sent)
        self.calls.append(call)
        for rule in self.scripts:
            if rule[0] == call.method:
                if not rule[2]:
                    self.scripts.remove(rule)
                answer = await rule[1](call)
                if isinstance(answer, CallbackResult):
                    return answer
                if answer is not None:
                    return CallbackResult(payload=answer)
                break
        return CallbackResult(payload=self._ordinary(call))

    def _ordinary(self, call: Call) -> dict[str, Any]:
        match call.method:
            case "auth.test":
                return {"ok": True, "user_id": BOT}
            case "chat.postMessage" | "chat.update" | "chat.postEphemeral":
                ts = call.args.get("ts") or (f"{time.time():.6f}" if self.remembers else new_ts())
                if self.remembers and call.method != "chat.postEphemeral":
                    self._kept[ts] = {"ts": ts, "blocks": call.args.get("blocks") or []}
                if call.method == "chat.postEphemeral":  # As the shared simulator answers it.
                    return {"ok": True, "message_ts": ts}
                return {"ok": True, "ts": ts, "channel": call.args["channel"]}
            case "users.info":
                person = {"id": call.args["user"], "name": "tester", "team_id": TEAM}
                flags = ("deleted", "is_bot", "is_admin", "is_owner", "is_primary_owner")
                return {"ok": True, "user": {**person, **dict.fromkeys(flags, False)}}
            case "conversations.info":
                return {"ok": True, "channel": {"id": CHANNEL, "is_ext_shared": False}}
            case "conversations.replies" | "conversations.history":
                return {"ok": True, "messages": list(self._kept.values()), "has_more": False}
            case _:
                return {"ok": True}


class Agents:
    """The agent service: each turn answers `answer`, once `may_answer` says so."""

    def __init__(self) -> None:
        self.asked: list[str] = []
        self.may_answer = asyncio.Event()
        self.may_answer.set()
        #: Called when a turn opens its stream, which comes right before its message is sent.
        self.on_open: Callable[[], Awaitable[None]] | None = None
        self._state = FakeSessionsState(FakeMAState())
        agent = ma_agent(id="ag_daimon", name="daimon", tenant_id=TENANT)
        place = ma_environment(id="env_default", name="default", tenant_id=TENANT)
        self._state.ma.agents[agent.id] = agent.model_dump(mode="json")
        roster = MARouter()
        roster.add_agent_list(agent)
        roster.add_environment_list(place)
        roster.add_agent(agent)
        roster.add_environment(place)
        gone = ma_agent(id="ag_gone", name="helper", tenant_id=TENANT)
        roster.add_agent(gone.model_copy(update={"archived_at": datetime.now(UTC)}))
        self._rest = combine_handlers(
            make_fake_sessions_handler(self._state),
            make_fake_memory_store_handler(),
            roster.dispatch,
        )
        self._submitted = asyncio.Condition()

    async def dispatch(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path.endswith("/events"):
            async with self._submitted:
                self.asked.append(json.dumps(json.loads(request.content)))
                self._submitted.notify_all()
        if request.method == "GET" and path.endswith("/events/stream"):
            if self.on_open is not None:
                await self.on_open()
            stream = _Answers(self, path.split("/")[-3])
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=stream)
        return self._rest(request)

    async def turn(self, session_id: str) -> bytes:
        events = self._state.events.setdefault(session_id, [])
        number = sum(getattr(one, "type", None) == "session.status_idle" for one in events) + 1
        async with self._submitted:
            await self._submitted.wait_for(lambda: len(self.asked) >= number)
        await self.may_answer.wait()
        answer = turn_events(agent_text="the answer", event_id_suffix=f"_{number}")
        events.extend(answer)  # pyright: ignore[reportArgumentType]
        return sse_response(answer).content


class _Answers(httpx.AsyncByteStream):
    def __init__(self, agents: Agents, session_id: str) -> None:
        self._agents, self._session_id = agents, session_id

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield await self._agents.turn(self._session_id)


class Faults:
    """Breaks transactions by a statement they ran."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine.sync_engine
        self._rules: list[tuple[str, bool]] = []
        self._statements: list[str] = []
        self.away = False
        event.listen(self._engine, "before_cursor_execute", self._ran)
        event.listen(self._engine, "commit", self._commits)

    def fail_commit(self, statement: str, *, landed: bool = False) -> None:
        """The next commit of a transaction that ran `statement` raises; `landed`: the
        database has written it all the same, and only the answer was lost."""
        self._rules.append((statement, landed))

    def fail_statement(self, statement: str) -> None:
        """The next statement that contains this one raises."""
        self._statements.append(statement)

    @property
    def pending(self) -> int:
        """Faults that were not met."""
        return len(self._rules) + len(self._statements)

    def close(self) -> None:
        event.remove(self._engine, "before_cursor_execute", self._ran)
        event.remove(self._engine, "commit", self._commits)

    def _ran(self, conn: Any, _c: Any, statement: str, *_: Any) -> None:
        if self.away:
            raise _gone()
        for part in self._statements:
            if part in statement:
                self._statements.remove(part)
                raise _gone()
        conn.info.setdefault("ran", []).append(statement)

    def _commits(self, conn: Any) -> None:
        ran = conn.info.pop("ran", [])
        for rule in self._rules:
            if any(rule[0] in statement for statement in ran):
                self._rules.remove(rule)
                if rule[1]:
                    conn.connection.commit()
                else:
                    conn.connection.rollback()
                raise _gone()


def _gone() -> OperationalError:
    return OperationalError("injected", {}, ConnectionError("the database is away"))


@dataclass
class Process:
    """One Slack process of the workspace."""

    app: SlackApp
    room: Room
    tasks: list[asyncio.Task[None]] = field(default_factory=list[asyncio.Task[None]])

    @property
    def me(self) -> int:
        return self.app.runtime.owner_key

    @property
    def heartbeat(self) -> OwnerHeartbeat:
        return self.app.runtime.heartbeat

    @property
    def messages(self) -> Any:
        return self.app._messages  # pyright: ignore[reportPrivateUsage]

    async def hear(self, event_: dict[str, Any], *, by_name: bool = False) -> None:
        """Handle an event to its end."""
        await self.hears(event_, by_name=by_name)

    def hears(self, event_: dict[str, Any], *, by_name: bool = False) -> asyncio.Task[None]:
        """Handle an event in a task of its own, as the listener does: a stop may cancel it."""
        task = asyncio.create_task(
            self.app._handle_app_mention(event_, team_id=TEAM, by_name=by_name)  # pyright: ignore[reportPrivateUsage]
        )
        self.app._mention_tasks.add(task)  # pyright: ignore[reportPrivateUsage]
        task.add_done_callback(self.app._mention_tasks.discard)  # pyright: ignore[reportPrivateUsage]
        self.tasks.append(task)
        return task

    async def delivers(self, event_: dict[str, Any]) -> None:
        """Slack's socket delivers an event; the listener decides what it is."""
        socket: Any = Socket()
        payload = {"team_id": TEAM, "event": event_}
        request = SocketModeRequest(type="events_api", envelope_id=event_["ts"], payload=payload)
        await self.app.on_request(socket, request)

    async def starts_up(self) -> None:
        """Both steps of a start, to their end: the recovery of turns and their cards, and a
        round of the pass."""
        with pytest.MonkeyPatch.context() as limits:
            limits.setattr(boot_sweep, "_CARD_RECOVERY_RETRY_DELAY_SECONDS", 0.0)
            async with hang_limit("the start"):
                await self.app.start_orphan_recovery()
                if (cards := self.app._card_recovery_task) is not None:  # pyright: ignore[reportPrivateUsage]
                    await cards
        await self.round()

    def holds(self, event_: dict[str, Any]) -> bool:
        return self.messages.held.held((TEAM, event_["channel"], event_["event_ts"]))

    async def row(self, event_: dict[str, Any]) -> Row | None:
        found = await self.room.one(
            "SELECT handled, ending, shown_at IS NOT NULL, coalesce(owner_key = :me, false)"
            " FROM slack_event_dedup WHERE event_ts = :ts AND channel = :channel",
            me=self.me,
            ts=event_["event_ts"],
            channel=event_["channel"],
        )
        return None if found is None else (found[0], found[1], found[2], found[3])

    async def round(self) -> None:
        await self.messages.message_pass.run_once()

    async def idle(self) -> None:
        """Wait for everything it still does in the background."""

        async def quiet() -> bool:
            queue = self.messages.queue
            leaving = queue._shared.leavings if queue is not None else ()
            work = [*self.app._bg_tasks, *leaving, *self.messages.message_pass._joined]  # pyright: ignore[reportPrivateUsage]
            return not work

        assert await eventually(quiet), "the process still works in the background"

    async def runs_work(self, thread: str) -> None:
        """Run what waits for a thread, as the poller does."""
        client = await resolve_web_client(self.app.runtime, team_id=TEAM)
        assert client is not None
        account = await self.room.sql(
            "SELECT min(requester_account_id::text) FROM task_continuations"
        )
        await self.app.dispatch_continuations_in_thread(
            web_client=client,
            tenant_id=TENANT,
            channel=CHANNEL,
            thread_id=thread,
            account_id=uuid.UUID(account),
            team_id=TEAM,
        )

    async def busy_with(self, event_: dict[str, Any]) -> asyncio.Task[None]:
        """Start a turn for a message and come back once it waits for its answer."""
        agents = self.room.agents
        agents.may_answer.clear()
        before = len(agents.asked)
        task = self.hears(event_)
        await until(lambda: len(agents.asked) > before or task.done())
        assert not task.done(), "the turn ended before its answer"
        return task

    async def stop(self, client: Any = None) -> None:
        socket: Any = client or Socket()
        await self.app.drain_and_close(socket)

    async def gone(self) -> None:
        """It stopped cleanly: its rows are the next process's."""
        await self.room.sql(
            "UPDATE message_workers SET last_seen_at = NULL WHERE owner_key = :me", me=self.me
        )


async def stop_soon(process: Process, client: Any = None, *, grace_s: float = 0.1) -> None:
    """Stop a process whose running turns get `grace_s` to end."""
    with pytest.MonkeyPatch.context() as limits:
        limits.setattr(app_module, "_DRAIN_GRACE_S", grace_s)
        limits.setattr(app_module, "_DRAIN_CLEANUP_S", 1.0)
        limits.setattr(app_module, "_DRAIN_POLL_S", 0.01)
        async with hang_limit("the stop"):
            await process.stop(client)
    assert process.messages.stopping


class Socket:
    """The Socket Mode client, as far as a stop needs it."""

    def __init__(self, close: Callable[[], Awaitable[None]] | None = None) -> None:
        self.closed = 0
        self._close = close

    async def send_socket_mode_response(self, _: object) -> None: ...

    async def close(self) -> None:
        self.closed += 1
        if self._close is not None:
            await self._close()


@dataclass
class Room:
    sessions: async_sessionmaker[AsyncSession]
    faults: Faults
    slack: Wire
    agents: Agents
    crypto_key: str
    processes: list[Process] = field(default_factory=list[Process])
    #: The test has ended: what ignores a cancel stops doing so.
    over: bool = False

    async def workspace(self, team: str) -> None:
        """A workspace that installed the app."""
        await provision_workspace(
            self.sessions, team, platform="slack", signup_credit=Decimal("10")
        )
        async with self.sessions.begin() as session:
            token = encrypt_token(build_multifernet((self.crypto_key,)), "xoxb-recorded")
            await upsert_slack_bot_token(session, team_id=team, encrypted_token=token)

    async def process(self, mode: str = "writer", *, cap: int = 100) -> Process:
        """A process that is alive and registered."""
        app, _ = make_orchestrate_app(
            self.sessions,
            max_concurrent_turns_per_tenant=cap,
            crypto_key=self.crypto_key,
            provider=self.agents.dispatch,  # pyright: ignore[reportArgumentType]  # async is fine
        )
        settings: Any = app.runtime.settings
        settings.features = {"workflows": "on", "workflow_mentions": "on"}
        settings.mcp, settings.workflows = McpSettings(), WorkflowsSettings()
        settings.slack.qa_bot_user_ids = []
        owner = new_owner_key()
        async with self.sessions.begin() as session:
            await register_process(
                session,
                platform="slack",
                mode="writer" if mode == "writer" else "reader",
                owner_key=owner,
            )
        runtime = dataclasses.replace(
            app.runtime,
            owner_key=owner,
            message_mode="writer" if mode == "writer" else "reader",
            heartbeat=OwnerHeartbeat(confirmed_at=time.monotonic()),
        )
        process = Process(SlackApp(runtime=runtime), self)
        self.processes.append(process)
        return process

    # --- The database ---

    async def one(self, statement: str, **values: Any) -> Any:
        async with self.sessions() as session:
            return (await session.execute(text(statement), values)).one_or_none()

    async def sql(self, statement: str, **values: Any) -> Any:
        async with self.sessions.begin() as session:
            result: Any = await session.execute(text(statement), values)
            return result.scalar() if result.returns_rows else result.rowcount

    async def protect(self, *channels: str) -> None:
        """Nobody may post in these channels."""
        policy = TenantAccessPolicy.model_validate(
            {"channel_rules": {channel: {"writers": "none"} for channel in channels}}
        )
        async with self.sessions.begin() as session:
            await seed_access_policy(session, tenant_id=TENANT, policy=policy)

    async def workflow_listens(self) -> None:
        """Publish a workflow of Alice's that every mention in this workspace starts."""
        nodes = {"f": {"kind": "finish"}}
        spec: dict[str, Any] = {"schema": "daimon.workflow/v1", "name": "T", "start": "f"}
        spec |= {"nodes": nodes, "triggers": [{"id": "tag", "kind": "mention"}]}
        async with self.sessions.begin() as session:
            person = await get_or_create_platform_principal(
                session, tenant_id=TENANT, platform="slack", external_id=ALICE
            )
            flow = await workflows.create_workflow(
                session, tenant_id=TENANT, owner_account_id=person.account_id, name="T", spec=spec
            )
            await workflows.publish_version(
                session,
                tenant_id=TENANT,
                workflow_id=flow.id,
                spec=spec,
                spec_hash="h",
                source="web",
                published_by=person.account_id,
                now=datetime.now(UTC),
            )

    async def work_waits(
        self,
        thread: str,
        what: str = "finish the report",
        *,
        reason: ContinuationReason = "timer",
        agent: str = "ag_daimon",
    ) -> uuid.UUID:
        """One follow-up of Alice's that waits for its thread."""
        key = uuid.uuid4()
        async with self.sessions.begin() as session:
            person = await get_or_create_platform_principal(
                session, tenant_id=TENANT, platform="slack", external_id=ALICE
            )
            await record_continuation(
                session,
                tenant_id=TENANT,
                platform="slack",
                parent_channel_id=CHANNEL,
                thread_id=thread,
                requester_account_id=person.account_id,
                requester_external_user_id=ALICE,
                target_ma_agent_id=agent,
                target_name="daimon",
                requested_work=what,
                reason=reason,
                idempotency_key=key,
                available_at=datetime.now(UTC),
            )
        return key

    async def workflow_starts(self) -> int:
        return await self.sql("SELECT count(*) FROM workflow_runs")

    async def left_by(
        self,
        mode: str | None,
        event_: dict[str, Any],
        *,
        silent_for_s: float | None = None,
        **columns: Any,
    ) -> int:
        """A row another process left: a stopped one unless `silent_for_s`, and one that never
        registered (an earlier release) for None."""
        owner = new_owner_key()
        row: dict[str, Any] = {
            "team_id": TEAM,
            "channel": event_["channel"],
            "event_ts": event_["event_ts"],
        }
        if mode is not None:
            async with self.sessions.begin() as session:
                await register_process(
                    session,
                    platform="slack",
                    mode="writer" if mode == "writer" else "reader",
                    owner_key=owner,
                    silent_for_s=silent_for_s,
                )
            thread = event_.get("thread_ts") or event_["ts"]
            row |= {"owner_key": owner, "handled": False, "thread_ts": thread, **columns}
        names, marks = ", ".join(row), ", ".join(f":{name}" for name in row)
        await self.sql(f"INSERT INTO slack_event_dedup ({names}) VALUES ({marks})", **row)
        return owner

    async def waits_for_a_lock(self) -> None:
        """Until some statement waits for a message's row of this test: others run beside it in
        the same database, each in a schema of its own."""

        async def waiting() -> bool:
            found = await self.one(
                "SELECT count(*) FROM pg_stat_activity JOIN pg_locks USING (pid)"
                " WHERE wait_event_type = 'Lock' AND query LIKE '%slack_event_dedup%'"
                " AND relation = 'slack_event_dedup'::regclass"
            )
            return bool(found[0])

        assert await eventually(waiting), "nothing waited for the row"

    @asynccontextmanager
    async def row_locked(self, event_: dict[str, Any]) -> AsyncIterator[AsyncSession]:
        """Another transaction holds the message's row until the block ends."""
        async with self.sessions() as session:
            await session.execute(
                text("SELECT 1 FROM slack_event_dedup WHERE event_ts = :ts FOR UPDATE"),
                {"ts": event_["event_ts"]},
            )
            try:
                yield session
            finally:
                await session.rollback()


@asynccontextmanager
async def open_room(engine: AsyncEngine) -> AsyncIterator[Room]:
    """A workspace that is set up, with no process yet."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    key = Fernet.generate_key().decode()
    slack_stand_in._current_host_team_id = TEAM  # pyright: ignore[reportPrivateUsage]
    with AioResponsesMock() as mock:
        room = Room(sessions, Faults(engine), Wire(mock), Agents(), key)
        await room.workspace(TEAM)
        try:
            yield room
        finally:
            room.over = True
            room.faults.away = False
            room.agents.may_answer.set()
            for process in room.processes:
                process.messages.stop()
                left = {*process.app._bg_tasks, *process.tasks}  # pyright: ignore[reportPrivateUsage]
                for task in left:
                    task.cancel()
                if left:
                    await asyncio.wait(
                        left, timeout=5
                    )  # sleep-ok: a teardown that a broken test may fill
                await process.messages.close()
            room.faults.close()
