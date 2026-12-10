"""Server history's tools learn who asks and from where on the server, from the turn origin
their call's signed session names, and read, rename and undo through the data store.

Main's side is real (the tenant, accounts, turn origins and main's channel rules, in the test's
worker schema). The data side is the tools' ports, faked by `FakeStore`, except in two tests
that run every port for real against a store database: that main's rule binds the read on
the store's own connection, and that a rename and its undo are the caller's own. The read
decision itself is proven against the store in `packages/data/tests/test_demo_workspace.py`,
and the change and its undo in `packages/data/tests/test_demo_change.py`.

The notebook Undo runs on a real store against the host's admin and upload routes in process,
through the host's own test harness loaded by path (`apps/notebook-host/tests/
test_publication.py`: no marimo and no jail). The caller's identity is seeded, as above.
"""

from __future__ import annotations

import ast
import asyncio
import importlib.util
import json
import os
import re
import secrets
import sys
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType, ModuleType, SimpleNamespace
from typing import Any, Literal, cast, get_args
from unittest.mock import AsyncMock, MagicMock

import anyio
import httpx
import pytest
import pytest_asyncio
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.demo_ports import DemoPorts, Retry
from daimon.adapters.mcp.middleware.capability_gate import CapabilityGateMiddleware
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import demo_workspace, notebook_undo
from daimon.adapters.mcp.tools import notebook as notebook_tools
from daimon.adapters.mcp.tools import publish as publish_tools
from daimon.adapters.mcp.tools import receipted as receipted_module
from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
from daimon.adapters.mcp.tools._copied_content import BOUNDED, FAILED
from daimon.adapters.mcp.tools.demo_refusals import (
    ALONE,
    APP,
    CLASSES,
    LASTING,
    NO_ROLES,
    NOT_KEPT,
    POLICY_UNREADABLE,
    SETTING_UP,
)
from daimon.adapters.mcp.tools.demo_workspace import (
    MOVING,
    NO_MATCH,
    NOT_A_PERIOD,
    NOTHING,
    QUERY_SHORTENED,
    READ_TOOL,
    REFRESHING,
    SEARCH_TOO_WIDE,
    UNDO_TOOL,
    caller_of,
    read_for_caller,
    register_demo_workspace_tools,
    rename_for_caller,
    undo_for_caller,
)
from daimon.adapters.mcp.tools.notebook import EDITABLE_NOTE, UNDO_NOTE, register_notebook_tools
from daimon.adapters.mcp.tools.publish import register_publish_tools
from daimon.adapters.mcp.tools.receipted import NOT_RECORDED
from daimon.core import session_update_ops
from daimon.core.access_policy import (
    AccessPolicyUnreadable,
    AgentRule,
    ChannelRule,
    TenantAccessPolicy,
)
from daimon.core.audience import (
    AccessExpr,
    AudienceContext,
    group_holder,
    person_holder,
    room_holder,
    scope,
)
from daimon.core.audience_facts import RoomFacts
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.changes import (
    ALREADY_UNDONE,
    CHANGED_MEANWHILE,
    NO_SUCH_CHANGE,
    NOT_FOUND,
    TOOK_TOO_LONG,
    ChangeRequest,
    Receipt,
    ToolAct,
    UndoRequest,
)
from daimon.core.config import McpSettings, Settings
from daimon.core.directory import AskedFrom
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import deployment_on
from daimon.core.features.tool_gate import gated_tools, server_gate_key
from daimon.core.ids import (
    AccountId,
    HolderKey,
    IdentityRef,
    Platform,
    RecordId,
    RoomKey,
    TenantId,
    check_room,
    cli_identity,
    discord_room,
    person_identity,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.notebooks import take_down
from daimon.core.purge import purge_account
from daimon.core.scope import DeploymentDefault
from daimon.core.session_compat import (
    DEFAULT_MA_CAPABILITIES,
    ReplaceToolsAndMcpServers,
    ReuseAsIs,
    UpdateInPlace,
    decide_session_compatibility,
)
from daimon.core.session_snapshot import (
    desired_snapshot,
    hash_tools,
    session_tools,
    snapshot_from_created_session,
)
from daimon.core.session_update_ops import AppliedOps, apply_update_ops
from daimon.core.stores.access_policy import PolicyBusyError, set_access_policy
from daimon.core.stores.account_identities import Link, link_account, unlink_account
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import (
    AccountRow,
    FeatureTarget,
    Role,
    TenantRow,
    TurnOriginRow,
    TurnStarter,
)
from daimon.core.stores.domain import (
    Platform as OriginPlatform,
)
from daimon.core.stores.feature_values import clear_feature_value, set_feature_value
from daimon.core.stores.identity import (
    delete_for_principal,
    find_platform_principal,
    mark_principal_foreign,
)
from daimon.core.stores.privacy_session_deletes import lock_account
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.stores.workspace_file_revisions import NewRevision, add_revision
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn_hold import TurnHold
from daimon.core.turn_origin import turn_origin
from daimon.data import demo_edit, read_tool
from daimon.data.connectors.discord import person_key
from daimon.data.demo_edit import RENAME_DAY, TITLE_REFUSED, NewTitle, TitleState
from daimon.data.read_tool import (
    ANY_TIME,
    COPYING,
    HIDDEN,
    NOT_COPIED_YET,
    UNAVAILABLE,
    UNREADABLE,
    CopyState,
    DemoRead,
    DemoRecord,
    Period,
)
from daimon.data.sources.erased import take_erasures
from daimon.data.store import (
    MAX_QUERY,
    RELEASE_INPUTS,
    CallReceipt,
    Coverage,
    MainMoved,
    Opened,
    StaleRead,
    embed_pending,
    reader_role,
    use_role_prefix,
)
from daimon.testing.data_search import has_vectors, leave_previous_search_by_meaning
from daimon.testing.data_template import build_template, drop_template, superuser
from daimon.testing.data_world import DataDb, World, make_world, stored_receipts
from daimon.testing.db import DatabasePreflight
from daimon.testing.embedder import MadeUpEmbedder
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, publish_rooms, run
from daimon.testing.sources.made_up_chat import MadeUpChat, MadeUpRoom
from daimon.testing.world import WORLD
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import FunctionTool
from fastmcp.tools.base import ToolResult
from mcp import types as mt
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentSpec
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
)
from pydantic import BaseModel, HttpUrl, JsonValue, SecretStr
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool
from structlog.testing import capture_logs

from .harness import auth_identity

pytestmark = pytest.mark.asyncio

AGENT = "agt_daimon"
GUILD = "100"
PEOPLE = {"alice": "1001", "bob": "1002"}
TEAM, GENERAL, ALICES_DM = "201", "202", "5001"
#: Each day the fake store holds, by its channel.
DAYS = {
    channel: DemoRecord(RecordId(uuid.uuid4()), f"{name} 2026-12-05", f"10:00 alice: in {name}\n")
    for channel, name in ((TEAM, "team"), (GENERAL, "general"), (ALICES_DM, "alice-dm"))
}
#: The channels each person reads, as the directory would say, by their user id.
HELD = {"1001": (TEAM, GENERAL, ALICES_DM), "1002": (GENERAL,)}
#: The rooms the directory holds: no thread, as Discord's directory holds none.
ROOMS = frozenset(discord_room(GUILD, channel) for channel in DAYS)
#: A day's title line: its title, then its number in brackets.
HOST_SECRET = "test-secret"
"""The notebook host harness's admin secret, which Daimon also signs upload links with."""
TITLE_LINE = re.compile(r"^(.+) \(day ([0-9a-f-]{36})\)$", re.MULTILINE)
#: The builds a call makes at most while the directory moves under it.
ATTEMPTS = Retry().attempts


#: A rename's reply: what changed, then that rename, its number in brackets for the tools.
RENAMED = re.compile(r"(.+) That rename: \(change ([0-9a-f-]{36})\)")
#: The undo's answers: one for a change it cannot undo, of any kind; one for a rename undone.
NO_SUCH, ALREADY = NO_SUCH_CHANGE.format(noun="change"), ALREADY_UNDONE.format(noun="rename")


def titles(answer: str) -> list[str]:
    return sorted(m[1] for m in TITLE_LINE.finditer(answer))


def days_by_title(answer: str) -> dict[str, str]:
    """Each day's number in a read's answer, by its title."""
    return {m[1]: m[2] for m in TITLE_LINE.finditer(answer)}


def shown(channel: str) -> str:
    """How a read shows the fake store's day of ``channel``."""
    day = DAYS[channel]
    return f"{day.title} (day {day.id})\n{day.text}".rstrip()


@dataclass
class FakeStore:
    """The data side: the directory's answer for each asker, main's policy as the store reads
    it in the read's transaction, and the reads that go stale before one is not, each by its
    cause (None: the directory or the content moved, else how main's facts moved);
    ``refusal`` is main's refusal of every read. ``apps`` are the user ids the directory says
    are apps; ``copy`` is where the copy stands, said when a read finds nothing. ``settled`` is
    the outcome of each receipt written after a call that ended without one. ``directory`` is what
    `check_directory` raises for a place the directory holds no audience for (None: it is
    current). The call's clock is ``t``, which only a wait or a test moves."""

    policy: TenantAccessPolicy = field(default_factory=TenantAccessPolicy)
    stale: list[str | None] = field(default_factory=list[str | None])
    refusal: MainMoved | None = None
    apps: frozenset[str] = frozenset()
    copy: CopyState = "kept"
    directory: str | None = None
    asked: list[AskedFrom] = field(default_factory=list[AskedFrom])
    checked: list[TenantId] = field(default_factory=list[TenantId])
    policy_reads: int = 0
    coverage: Coverage = field(default_factory=Coverage)
    reads: list[AudienceContext] = field(default_factory=list[AudienceContext])
    settled: list[str] = field(default_factory=list[str])
    periods: list[Period] = field(default_factory=list[Period])
    t: float = 0.0
    slept: list[float] = field(default_factory=list[float])

    def clock(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.t += seconds

    async def check_directory(
        self, engine: AsyncEngine, tenant_id: TenantId, *, clock: Callable[[], datetime]
    ) -> None:
        self.checked.append(tenant_id)
        if self.directory is not None:
            raise MainMoved(self.directory)  # type: ignore[arg-type]

    async def build_audience(
        self,
        bind: AsyncEngine | AsyncConnection,
        tenant_id: TenantId,
        asked: AskedFrom,
        *,
        now: datetime,
        clock: Callable[[], float] = time.monotonic,
    ) -> AudienceContext | None:
        self.asked.append(asked)
        channels = HELD.get(asked.user_id)
        if channels is None or asked.platform != "discord" or asked.place() not in ROOMS:
            return None
        return AudienceContext(
            tenant_id=tenant_id,
            asker=person_identity("discord", asked.guild, asked.user_id),
            place=asked.place(),
            held=frozenset(room_holder(discord_room(asked.guild, c)) for c in channels),
            at=now,
            generation=1,
            clock=clock,
            built=clock(),
            app=asked.user_id in self.apps,
        )

    async def room_policy(
        self, conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy:
        self.policy_reads += 1
        return self.policy

    async def read(
        self,
        engine: AsyncEngine,
        audience: AudienceContext | None,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        period: Period = ANY_TIME,
    ) -> DemoRead:
        self.periods.append(period)
        assert audience is not None
        records = await self.read_records(
            engine, audience, receipt=receipt, limit=limit, query=query
        )
        return DemoRead(records, self.coverage, copy="kept" if records else self.copy)

    async def read_records(
        self,
        engine: AsyncEngine,
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
    ) -> list[DemoRecord]:
        """As the store's read entry: main's rule read on the read's own connection, then the
        days of the rooms left, those whose text holds the query's words when there is one,
        with the call's receipt taken as committed after its deadline's check, as
        `commit_with_receipt` does."""
        self.reads.append(audience)
        if self.refusal is not None:
            raise self.refusal
        if self.stale:
            cause = self.stale.pop(0)
            raise StaleRead("the directory moved") if cause is None else MainMoved(cause)  # type: ignore[arg-type]
        if audience.room_rule is not None:
            async with engine.connect() as conn:
                rule = await audience.room_rule(conn, audience.use_time())
            audience = audience.narrowed(rule)
        channels = [check_room(h.removeprefix("r:")).rsplit(":", 1)[1] for h in audience.held]
        days = sorted((DAYS[c] for c in channels if c in DAYS), key=lambda d: d.title)
        words = (query or "").split()
        if receipt.deadline is not None:
            receipt.deadline.last_check()
        receipt.written = True
        return [d for d in days if all(w in d.text for w in words)][:limit]

    async def settle_receipt(self, engine: AsyncEngine, call: CallReceipt) -> None:
        self.settled.append(call.outcome)
        call.written = True

    def ports(self) -> DemoPorts:
        return DemoPorts(
            build_audience=self.build_audience,
            room_policy=self.room_policy,
            read=self.read,
            check_directory=self.check_directory,
            settle_receipt=self.settle_receipt,
            clock=self.clock,
            sleep=self.sleep,
        )


_DEPLOYMENT = {
    "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
    "data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"},
}
#: A deployment with a data store, where Server history is On unless a workspace turns it Off.
SETTINGS = Settings.model_validate(_DEPLOYMENT | {"features": {"server_history": "on"}})
#: The same deployment with Server history Off unless a workspace turns it On.
DEMO_OFF = Settings.model_validate(_DEPLOYMENT)


@pytest_asyncio.fixture
async def data_engine() -> AsyncIterator[AsyncEngine]:
    """An engine the fake store opens its read's connection on."""
    engine = create_async_engine(os.environ["DAIMON_DATABASE__TEST_URL"], poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()


def runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
    engine: AsyncEngine,
    ports: DemoPorts,
    settings: Settings = SETTINGS,
) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=AsyncAnthropic(api_key="test"),
        settings=settings,
        deployment_default=DeploymentDefault(),
        data_engine=engine,
        demo=ports,
    )


@dataclass(frozen=True)
class Workspace:
    tenant: TenantRow
    members: dict[str, AccountRow]

    def auth(
        self,
        name: str,
        session: str | None,
        platform: str = "discord",
        agent: str = AGENT,
        **claims: object,
    ) -> AuthIdentity:
        """The call's identity, as a chat turn's token gives it, executing as ``agent``."""
        return auth_identity(
            self.members[name].id, self.tenant.id, role=Role.USER, platform=platform,
            chat_session_id=session, token_jti=uuid.uuid4(),
            chat_agent_id=derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=agent),
            **claims,
        )  # fmt: skip


async def workspace(
    db_session: AsyncSession, platform: Platform = "discord", guild: str = GUILD
) -> Workspace:
    """The server and its two people, as main records them."""
    tenant = await make_tenant(db_session, platform=platform, workspace_id=guild)
    members: dict[str, AccountRow] = {}
    for name, user in PEOPLE.items():
        account = await make_account(db_session, tenant=tenant)
        await make_platform_principal(
            db_session, platform=platform, external_id=user, tenant=tenant, account=account
        )
        members[name] = account
    await db_session.commit()
    return Workspace(tenant, members)


@asynccontextmanager
async def asking(
    sessionmaker: async_sessionmaker[AsyncSession],
    ws: Workspace,
    name: str,
    place: str,
    session: str,
    *,
    thread: str | None = None,
    platform: str = "discord",
    started_by: TurnStarter | None = "person",
    public_thread: bool = False,
    agent: str = AGENT,
) -> AsyncIterator[TurnOriginRow]:
    """A live turn of ``name`` in ``place`` as a chat adapter records it, answered by
    ``agent``: started by a person unless ``started_by`` says otherwise (None: an origin that
    records no starter), in ``thread`` if one is named, public only where ``public_thread``
    records the platform's word (false, the column's default, is also a row written before the
    field was recorded)."""
    async with turn_origin(
        sessionmaker, tenant_id=ws.tenant.id, account_id=ws.members[name].id, platform=platform,
        parent_channel_id=place, thread_id=thread or place, responder_ma_agent_id=agent,
        responder_name="daimon", role=Role.USER, chat_session_id=session, sender_foreign=False,
        shared_channel=False, started_by=started_by, public_thread=public_thread,
    ) as origin:  # fmt: skip
        async with sessionmaker.begin() as db:
            # Main's own flag says a person started it in every case: the starter decides.
            await bind_origin_session(
                db, origin_id=origin.id, chat_session_id=session, human_invocation=True
            )
        yield origin


async def test_the_tool_reads_for_the_asker_the_turn_origin_names(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """Who asks, from which room and thread, come from the live turn the call's session names:
    the account's user id and server, the origin's room. A call that names no live turn reads
    nothing."""
    ws, store = await workspace(db_session), FakeStore()
    rt = runtime(sessionmaker, data_engine, store.ports())
    answers: dict[str, str] = {}
    for name, place, thread in (
        ("alice", TEAM, None),
        ("bob", GENERAL, None),
        ("alice", TEAM, "301"),
    ):
        session = f"s-{name}-{thread}"
        async with asking(sessionmaker, ws, name, place, session, thread=thread):
            answers[f"{name}-{thread}"] = await read_for_caller(rt, ws.auth(name, session))
    assert store.asked == [
        AskedFrom("discord", GUILD, TEAM, None, "1001"),
        AskedFrom("discord", GUILD, GENERAL, None, "1002"),
        AskedFrom("discord", GUILD, TEAM, "301", "1001"),
    ]
    assert titles(answers["alice-None"]) == [
        d.title for d in sorted(DAYS.values(), key=lambda d: d.title)
    ]
    assert answers["bob-None"] == shown(GENERAL)
    assert await read_for_caller(rt, ws.auth("bob", "no-such-session")) == NOTHING
    assert len(store.asked) == 3, "no live turn: nothing is built"


async def test_the_tool_says_what_is_missing_after_what_it_found(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """The product path of the notice: each of the four causes is one sentence after the
    records. An empty newest read while part is still being copied says so first, then that
    nothing is copied yet; an empty match says it matched nothing, then what is missing, never
    that the copy is empty. Either one's reason is that part is still being copied."""
    ws, store = await workspace(db_session), FakeStore()
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        auth = ws.auth("bob", "s-bob")
        assert await read_for_caller(rt, auth) == shown(GENERAL)
        for cause, line in (
            (Coverage(copying=True), COPYING),
            (Coverage(cannot=True), UNREADABLE),
            (Coverage(hidden=True), HIDDEN),
            (Coverage(absent=True), UNAVAILABLE),
        ):
            store.coverage = cause
            assert await read_for_caller(rt, auth) == f"{shown(GENERAL)}\n\n{line}"
        store.coverage = Coverage(copying=True, cannot=True, hidden=True, absent=True)
        assert (await read_for_caller(rt, auth)).splitlines()[-4:] == [
            COPYING,
            UNREADABLE,
            HIDDEN,
            UNAVAILABLE,
        ]
        assert await read_for_caller(rt, auth, query="nothing says this by words") == "\n".join(
            [NO_MATCH, COPYING, UNREADABLE, HIDDEN, UNAVAILABLE]
        )
        store.coverage = Coverage(copying=True)
        with capture_logs() as logs:
            empty = await read_for_caller(rt, auth, limit=0)  # the fake store gives no day
            searched = await read_for_caller(rt, auth, query="nothing says this")
        assert (empty, searched) == (f"{COPYING}\n{NOT_COPIED_YET}", f"{NO_MATCH}\n{COPYING}")
        assert [e["cause"] for e in logs if e["event"] == "demo.read"] == ["copying"] * 2
        store.coverage = Coverage()
        assert await read_for_caller(rt, auth, limit=0) == NOTHING


_REPO = Path(__file__).resolve().parents[4]
_THIS = "packages/adapters/mcp/tests/test_demo_workspace_tool.py::"
_READY = "packages/data/tests/test_room_readiness.py::"
_DATA = "packages/data/tests/"
_LISTED = "packages/adapters/mcp/tests/test_server_history_listed.py::"
_WHAT_FOR = (
    f"{_THIS}test_a_period_is_read_by_whole_days_and_one_that_is_not_a_date_is_sent_back",
    f"{_DATA}test_search.py::test_a_query_through_the_read_tool_follows_the_audience",
    f"{_LISTED}test_the_tool_search_finds_server_history_for_what_people_ask",
)
_PERIOD = (f"{_THIS}test_a_period_is_read_by_whole_days_and_one_that_is_not_a_date_is_sent_back",)
#: Each sentence of Server history's descriptions to the model that says what works, mapped to
#: the tests that prove it: the read tool's, its arguments', and the sentence the live tools
#: add about it. A new such sentence fails
#: `test_every_sentence_server_history_tells_the_model_is_proven_or_is_guidance` until listed.
CLAIMS: dict[str, tuple[str, ...]] = {
    "Search this Discord server's past messages, from Daimon's copy of its rooms, which can be "
    "some minutes behind.": (
        f"{_DATA}test_copy_run.py::test_the_first_copy_ends_only_when_every_room_it_recorded_is_done",
    ),
    "Use it for what was discussed over days or weeks": _WHAT_FOR,
    "In a room it shows only what everyone who will see the answer may read": (
        f"{_DATA}test_demo_workspace.py::"
        "test_a_person_reads_alone_in_their_dm_and_with_every_reader_in_a_room",
        f"{_THIS}test_a_stored_day_follows_the_read_rule_of_the_room_it_came_from",
    ),
    "Results are days, best match or newest first": (
        f"{_THIS}test_the_tool_searches_for_its_caller",
        f"{_THIS}test_the_tool_reads_for_the_asker_the_turn_origin_names",
    ),
    "Lines after the days say what part of the history is missing here": (
        f"{_THIS}test_the_tool_says_what_is_missing_after_what_it_found",
        f"{_READY}test_each_cause_is_told_on_its_own",
        f"{_READY}test_a_notice_names_only_what_the_audience_may_read",
        f"{_READY}test_a_first_copy_still_running_is_told_to_every_reader_of_its_source",
        f"{_READY}test_a_room_found_later_is_told_to_every_reader_until_it_is_copied",
        f"{_READY}test_a_room_that_opens_between_the_content_and_the_notice_is_still_told_of",
    ),
    "If the answer says they may read more in a direct message": (
        f"{_THIS}test_a_room_answer_says_the_asker_may_read_more_alone_whatever_matched",
    ),
    "If nothing comes back, say that nothing they may read here matches": (
        f"{_THIS}test_the_tool_says_what_is_missing_after_what_it_found",
    ),
    "At most this many days, up to 20.": (
        f"{_DATA}test_demo_workspace.py::test_the_limit_is_bounded",
    ),
    'A word also finds its other forms, so "deploy" finds "deployed".': (
        f"{_DATA}test_word_handling.py::"
        "test_changing_the_handling_rewrites_in_batches_and_search_stays_right_between_them",
    ),
    "Leave it out for the newest days.": (f"{_DATA}test_search.py::test_no_query_reads_as_before",),
    "First day of a period the person named": _PERIOD,
    "Last day of that period": _PERIOD,
    "On Discord, when Server history is available, use search_server_history": _WHAT_FOR,
}
#: The sentences that tell the model what to do, and claim nothing about what works.
GUIDANCE = (
    "For a room's latest messages, one exact message, or a search by author",
    'Words to look for, such as "the launch budget".',
    "Do not invent a period they did not name.",
)


def _docstring(module: ModuleType, name: str) -> str:
    source = Path(cast(str, module.__file__)).read_text()
    [doc] = [
        ast.get_docstring(node) or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == name
    ]
    return doc


def _sentences(text: str) -> list[str]:
    return re.split(r"(?<=[.!?])\s+", " ".join(text.split()))


async def test_every_sentence_server_history_tells_the_model_is_proven_or_is_guidance() -> None:
    """The read tool's description and its arguments' whole, and the one sentence each live
    tool says of Server history: each sentence names its tests (`CLAIMS`) or only guides the
    model (`GUIDANCE`)."""
    from daimon.adapters.mcp.tools import channels

    sentences = _sentences(_docstring(demo_workspace, "search_server_history"))
    for words in demo_workspace.READ_INPUTS.values():
        sentences += _sentences(words)
    for tool in ("read_channel", "search_messages"):
        [live] = [
            s
            for s in _sentences(_docstring(channels, tool))
            if s.startswith("On Discord, when Server history is available,")
        ]
        sentences.append(live)
    keys = (*CLAIMS, *GUIDANCE)
    unplaced = [s for s in sentences if sum(s.startswith(key) for key in keys) != 1]
    assert not unplaced, f"map each to its tests in CLAIMS, or to GUIDANCE: {unplaced}"
    for key in keys:
        assert any(s.startswith(key) for s in sentences), f"stale: {key!r}"
    for key, node_ids in CLAIMS.items():
        for node_id in node_ids:
            path, name = node_id.split("::")
            assert f"def {name}(" in (_REPO / path).read_text(), f"{node_id} backs {key!r}"


@pytest.mark.parametrize(
    ("stale", "moved", "answer", "outcome"),
    [
        (ATTEMPTS - 1, "moved", shown(GENERAL), "passed"),
        (ATTEMPTS, "moved", REFRESHING, "refused"),
        (ATTEMPTS, None, MOVING, "moving"),
    ],
    ids=["caught up", "main moving", "directory moving"],
)
async def test_the_tool_reads_again_when_the_directory_moves_under_it(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    stale: int,
    moved: str | None,
    answer: str,
    outcome: str,
) -> None:
    """A read that meets a moved directory, content or main's facts is dropped and the audience
    built again, after 0.5, 1.0 and 1.5 s. When every build meets main's facts moving, the
    answer is that room permissions are changing; when they meet only the directory or the
    content, that server history was changing. Never an error, never part of a read, and one
    log line."""
    ws, store = await workspace(db_session), FakeStore(stale=[moved] * stale)
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        with capture_logs() as logs:
            assert await read_for_caller(rt, ws.auth("bob", "s-bob")) == answer
    assert len(store.asked) == len(store.reads) == ATTEMPTS, "built anew for each read"
    assert store.slept == [0.5, 1.0, 1.5]
    [line] = [e for e in logs if e["event"] == "demo.read"]
    assert (line["outcome"], line["builds"], line["wait_requested_s"]) == (outcome, ATTEMPTS, 3.0)
    assert line["cause"] == ("stale" if moved is None else moved)


async def test_the_last_cause_decides_the_answer(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """Main's facts moved for the first builds and the directory for the last: the answer is
    server history's, and the other way round it is the refusal."""
    ws = await workspace(db_session)
    answers: list[str] = []
    for first, last in (("moved", None), (None, "lapsed")):
        store = FakeStore(stale=[first] * (ATTEMPTS - 1) + [last])
        rt = runtime(sessionmaker, data_engine, store.ports())
        async with asking(sessionmaker, ws, "bob", GENERAL, f"s-{first}"):
            answers.append(await read_for_caller(rt, ws.auth("bob", f"s-{first}")))
    assert answers == [MOVING, REFRESHING]


@pytest.mark.parametrize(
    ("build_s", "overrun_s", "builds"),
    [(1.2, 0.0, 2), (0.0, 3.0, 1)],
    ids=["slow builds", "a wait that overruns"],
)
async def test_no_build_starts_past_the_refresh_budget(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    build_s: float,
    overrun_s: float,
    builds: int,
) -> None:
    """Main's facts keep moving. Builds of 1.2 s: the second ends at 2.9 s, and a wait of
    1.0 s would start a third past 3.5 s. A first wait of 0.5 s that takes 3.5 s (a stalled
    loop) ends at the bound. Either way no build starts past 3.5 s, and the call is refused."""
    ws, store = await workspace(db_session), FakeStore(stale=["moved"] * ATTEMPTS)
    build, sleep = store.build_audience, store.sleep

    async def slow(*args: object, **kwargs: object) -> AudienceContext | None:
        store.t += build_s
        return await build(*args, **kwargs)  # type: ignore[arg-type]

    async def overrunning(seconds: float) -> None:
        await sleep(seconds)
        store.t += overrun_s

    ports = replace(store.ports(), build_audience=slow, sleep=overrunning)
    rt = runtime(sessionmaker, data_engine, ports)
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        assert await read_for_caller(rt, ws.auth("bob", "s-bob")) == REFRESHING
    assert (len(store.asked), store.slept) == (builds, [0.5])


async def test_a_place_missing_reads_nothing_and_a_directory_behind_is_refused(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """bob asks in a room the directory holds no audience for. While the directory holds
    main's facts as they stand, the room is simply missing and he reads nothing; while it does
    not, he is told room permissions are changing, after the waits, as a read would be."""
    ws = await workspace(db_session)
    answers: list[tuple[str, int]] = []
    for directory in (None, "lapsed"):
        store = FakeStore(directory=directory)
        rt = runtime(sessionmaker, data_engine, store.ports())
        async with asking(sessionmaker, ws, "bob", "299", f"s-{directory}"):
            answers.append((await read_for_caller(rt, ws.auth("bob", f"s-{directory}")),
                            len(store.checked)))  # fmt: skip
        assert store.reads == []
    assert answers == [(NOTHING, 1), (REFRESHING, ATTEMPTS)]


@pytest.mark.parametrize(
    ("refusal", "answer", "cause"),
    [
        (MainMoved("no_state", lasting=True), LASTING, "lasting"),
        (MainMoved("no_roles"), NO_ROLES, "no_roles"),
        (MainMoved("no_roles", lasting=True), NO_ROLES, "no_roles"),
    ],
    ids=["unusable past the limit", "no internal roles", "no internal roles, lasting"],
)
async def test_a_refusal_no_wait_will_change_names_who_must_act_at_once(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    refusal: MainMoved,
    answer: str,
    cause: str,
) -> None:
    """Main's facts unusable past the limit, or a server with no internal roles named: the
    answer says who must act, after one build and no wait, and its log line the reason."""
    ws, store = await workspace(db_session), FakeStore(refusal=refusal)
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        with capture_logs() as logs:
            assert await read_for_caller(rt, ws.auth("bob", "s-bob")) == answer
    assert (len(store.asked), store.slept) == (1, [])
    [line] = [e for e in logs if e["event"] == "demo.read"]
    assert (line["outcome"], line["cause"]) == ("refused", cause)


@pytest.mark.parametrize(
    ("copy", "answer"),
    [("setting_up", SETTING_UP), ("not_kept", NOT_KEPT), ("kept", NO_MATCH)],
)
async def test_nothing_found_says_when_the_copy_is_still_set_up_or_no_longer_kept(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    copy: CopyState,
    answer: str,
) -> None:
    """A read that finds nothing says why when the copy is not readable at all, and who to
    ask; a kept copy says nothing matches. Something found is shown whatever the copy."""
    ws, store = await workspace(db_session), FakeStore(copy=copy)
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        with capture_logs() as logs:
            assert await read_for_caller(rt, ws.auth("bob", "s-bob"), query="nowhere") == answer
        assert await read_for_caller(rt, ws.auth("bob", "s-bob")) == shown(GENERAL)
    line = next(e for e in logs if e["event"] == "demo.read")
    assert (line["outcome"], line["cause"]) == ("nothing", "nothing" if copy == "kept" else copy)


async def test_an_app_asking_is_told_copied_history_is_only_for_people(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """The directory says the asker is an app: it reads nothing, wherever it asks, and is told
    why; its log line names the cause, apart from a person who reads no room here."""
    ws, store = await workspace(db_session), FakeStore(apps=frozenset({PEOPLE["bob"]}))
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        with capture_logs() as logs:
            assert await read_for_caller(rt, ws.auth("bob", "s-bob"), query="general") == APP
    assert store.reads == []
    [line] = [e for e in logs if e["event"] == "demo.read"]
    assert (line["outcome"], line["cause"]) == ("nothing", "app")


def _march(day: int) -> datetime:
    return datetime(2026, 3, day, tzinfo=UTC)


@pytest.mark.parametrize(
    ("since", "until", "read"),
    [
        ("2026-03-01", "2026-03-31", Period(_march(1), datetime(2026, 4, 1, tzinfo=UTC))),
        ("2026-03-05", "2026-03-05", Period(_march(5), _march(6))),
        (None, " 2026-03-05 ", Period(None, _march(6))),
        ("", None, ANY_TIME),
        ("last spring", None, None),
        ("2026-03-06", "2026-03-05", None),
        ("2026-02-30", None, None),
        (None, "9999-12-31", None),
    ],
    ids=[
        "a month",
        "one day",
        "until alone",
        "blank",
        "words",
        "reversed",
        "no such day",
        "past the calendar",
    ],
)
async def test_a_period_is_read_by_whole_days_and_one_that_is_not_a_date_is_sent_back(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    since: str | None,
    until: str | None,
    read: Period | None,
) -> None:
    """``since`` and ``until`` are dates, both days included. Anything else is sent back to
    the agent before any read, with what to correct; it asks the person only when their
    period is unclear."""
    ws, store = await workspace(db_session), FakeStore()
    rt = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        answer = await read_for_caller(rt, ws.auth("bob", "s-bob"), since=since, until=until)
    assert store.periods == ([] if read is None else [read])
    assert (answer == NOT_A_PERIOD) is (read is None)
    if read is None:
        assert store.asked == []


async def test_a_long_query_says_only_its_first_part_was_searched(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """A query longer than a search takes is searched by its first part (`read_demo`), and the
    answer says so after what was found; a query of that length says nothing."""
    ws = await workspace(db_session)
    answers: list[str] = []
    for query in ("x" * MAX_QUERY, "x" * (MAX_QUERY + 1)):
        rt = runtime(sessionmaker, data_engine, FakeStore().ports())
        async with asking(sessionmaker, ws, "bob", GENERAL, f"s-{len(query)}"):
            answers.append(await read_for_caller(rt, ws.auth("bob", f"s-{len(query)}"), 5, query))
    assert answers == [NO_MATCH, f"{NO_MATCH}\n{QUERY_SHORTENED}"]


async def test_a_read_of_copied_history_is_bounded_whole_by_its_deadline(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """One deadline bounds every read, search or not, building included: a deadline already
    past starts no build; a build that never returns is cut off (here after 0.05 s); work that
    returns after the deadline is dropped; each says the read took too long. A deadline met
    while waiting for room permissions is that refusal instead: a wait that would end past it
    is not started, and one that stalls is cut off at it, its time so far counted."""
    ws = await workspace(db_session)
    never = asyncio.Event()

    async def stuck(*args: object, **kwargs: object) -> AudienceContext | None:
        await never.wait()
        return None

    def stalling(store: FakeStore) -> Callable[[float], Awaitable[None]]:
        async def sleep(seconds: float) -> None:
            store.t += 0.02
            await never.wait()

        return sleep

    def late_read(store: FakeStore) -> Callable[..., Awaitable[DemoRead]]:
        async def read(*args: object, **kwargs: object) -> DemoRead:
            store.t += 15.0
            return await store.read(*args, **kwargs)  # type: ignore[arg-type]

        return read

    got: dict[str, tuple[str, str, int, float]] = {}
    for case in ("past", "stuck build", "late work", "late wait", "stalled wait"):
        waits = case in ("late wait", "stalled wait")
        store = FakeStore(stale=["moved"] * ATTEMPTS) if waits else FakeStore()
        ports = replace(
            store.ports(), read_deadline_s={"past": 0.0, "stuck build": 0.05}.get(case, 1.0)
        )
        if case == "stuck build":
            ports = replace(ports, build_audience=stuck)
        if case == "late work":
            ports = replace(ports, read=late_read(store), read_deadline_s=15.0)
        if case == "stalled wait":
            ports = replace(
                ports, sleep=stalling(store), retry=Retry(waits=(0.01,)), read_deadline_s=0.05
            )
        rt = runtime(sessionmaker, data_engine, ports)
        async with asking(sessionmaker, ws, "bob", GENERAL, f"s-{case}"):
            with capture_logs() as logs:
                answer = await read_for_caller(rt, ws.auth("bob", f"s-{case}"))
        [line] = [e for e in logs if e["event"] == "demo.read"]
        got[case] = (answer, line["outcome"], line["builds"], line["wait_measured_s"])
    assert got == {
        "past": (SEARCH_TOO_WIDE, "too_wide", 0, 0.0),
        "stuck build": (SEARCH_TOO_WIDE, "too_wide", 1, 0.0),
        "late work": (SEARCH_TOO_WIDE, "too_wide", 1, 0.0),
        "late wait": (REFRESHING, "refused", 2, 0.5),
        "stalled wait": (REFRESHING, "refused", 1, 0.02),
    }


@pytest.mark.parametrize("error", [RuntimeError, asyncio.CancelledError])
async def test_a_read_that_fails_unexpectedly_still_ends_in_one_line(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    error: type[BaseException],
    production_log: Callable[[], str],
) -> None:
    """An error the tool does not expect, or the call cancelled, goes up as it is, after the
    read's one log line, which names the error's type: production's log holds nothing of its
    message or its cause."""
    ws, store = await workspace(db_session), FakeStore()

    async def fails(*args: object, **kwargs: object) -> AudienceContext | None:
        raise error("a private detail") from ValueError("a private detail")

    rt = runtime(sessionmaker, data_engine, replace(store.ports(), build_audience=fails))
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        with pytest.raises(error):
            await read_for_caller(rt, ws.auth("bob", "s-bob"))
    out = production_log()
    assert "a private detail" not in out
    [line] = [json.loads(x) for x in out.splitlines() if '"event": "demo.read"' in x]
    assert (line["outcome"], line["err_type"], line["builds"]) == ("error", error.__name__, 1)


#: A room rule: team may be read only by a conversation inside it.
TEAM_INSIDE = TenantAccessPolicy(channel_rules={TEAM: ChannelRule(readers="inside")})


async def test_a_stored_day_follows_the_read_rule_of_the_room_it_came_from(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """team's readers are limited to conversations inside it, so the live channel tool reads
    team only from a turn in team. Its stored days follow the same rule, read by the store in
    the read's transaction: alice reads them in team and not from her DM. Where an agent rule
    keeps the agent the call executes as to another room, an agent the lookup cannot find
    reads nothing, as the agent found would. Access settings that cannot be read answer at
    once that whoever runs Daimon must look, the same words for everyone, whether the room's
    rules or, with no audience built, the store's check of the directory found them so."""
    ws, store = await workspace(db_session), FakeStore(policy=TEAM_INSIDE)
    rt = runtime(sessionmaker, data_engine, store.ports())
    answers: dict[str, str] = {}
    for place in (TEAM, ALICES_DM):
        async with asking(sessionmaker, ws, "alice", place, f"s-{place}"):
            answers[place] = await read_for_caller(rt, ws.auth("alice", f"s-{place}"))
    assert "team 2026-12-05" in titles(answers[TEAM])
    assert titles(answers[ALICES_DM]) == ["alice-dm 2026-12-05", "general 2026-12-05"]

    kept_elsewhere = TenantAccessPolicy(
        channel_rules={"299": ChannelRule(readers="own", writers="own")},
        agent_rules={AGENT: AgentRule(runs_in=("299",))},
    )
    rt = runtime(sessionmaker, data_engine, FakeStore(policy=kept_elsewhere).ports())
    async with asking(sessionmaker, ws, "alice", ALICES_DM, "s-not-found"):
        # No such self-hosted agent, and the provider is not asked.
        unfound = ws.auth("alice", "s-not-found", anthropic_disabled=True)
        assert await read_for_caller(rt, unfound) == NOTHING

    async def unreadable(
        conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)

    async def unreadable_check(
        engine: AsyncEngine, tenant_id: TenantId, *, clock: Callable[[], datetime]
    ) -> None:
        raise AccessPolicyUnreadable(tenant_id=tenant_id)

    # The room rules' read, and the store's when no audience is built (a server main has
    # published no facts for yet, whose policy says whether internal roles are named).
    ports = store.ports()
    unreadable_paths = {
        TEAM: replace(ports, room_policy=unreadable),
        "299": replace(ports, check_directory=unreadable_check),
    }
    for place, broken in unreadable_paths.items():
        rt = runtime(sessionmaker, data_engine, broken)
        async with asking(sessionmaker, ws, "alice", place, f"s-unreadable-{place}"):
            with capture_logs() as logs:
                said = await read_for_caller(rt, ws.auth("alice", f"s-unreadable-{place}"))
        assert said == POLICY_UNREADABLE, f"{place}: who must act, at once and not as an error"
        [line] = [e for e in logs if e["event"] == "demo.read"]
        assert (line["outcome"], line["cause"], line["builds"]) == (
            "refused",
            "policy_unreadable",
            1,
        ), place


@pytest_asyncio.fixture(scope="module")
async def store_db(db_preflight: DatabasePreflight) -> AsyncIterator[DataDb]:
    """A database migrated through every migration, main's and the store's, with the store's
    logins: main writes as the migration login, the store reads as the app's test login."""
    before = reader_role().removesuffix("daimon_data_read")
    prefix = os.environ.get("DAIMON_DATA_TEST_PREFIX", "dt_") + secrets.token_hex(3) + "_"
    t = await build_template(make_url(db_preflight.url), prefix, "head")
    use_role_prefix(t.prefix)
    try:
        yield DataDb(t, t.template)
    finally:
        use_role_prefix(before)
        await drop_template(t)


async def test_main_limiting_a_room_binds_the_next_read_on_the_stores_connection(
    store_db: DataDb,
) -> None:
    """Everything real: main's rows, the directory, the stored days, and the store reading
    main's rules through its views on its one pooled connection. Main's own login, on another
    connection, limits team's readers to conversations inside it. Committed before a call
    starts, or after the tool settles who asks and before its read, the limit binds that
    call: alice, asking from her DM, reads team's day before it and not after."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    team = WORLD.team.rsplit(":", 1)[1]
    limited = TenantAccessPolicy(channel_rules={team: ChannelRule(readers="inside")})
    try:
        ws, _ = await _stored_world(main, store, owner)

        async def limit(policy: TenantAccessPolicy) -> None:
            async with main.begin() as other:
                await set_access_policy(other, tenant_id=ws.tenant.id, policy=policy)

        real = DemoPorts(now=lambda: NOW)

        async def limited_meanwhile(
            runtime: McpRuntime,
            auth: AuthIdentity,
            *,
            origin_context_id: str | None,
            resolve_without_seals: bool = False,
        ) -> ChannelReadPolicy:
            got = await real.read_policy(
                runtime, auth, origin_context_id=origin_context_id,
                resolve_without_seals=resolve_without_seals,
            )  # fmt: skip
            await limit(limited)
            return got

        answers: list[list[str]] = []
        for when in ("before", "before the call", "during the call"):
            ports = (
                replace(real, read_policy=limited_meanwhile) if when == "during the call" else real
            )
            if when == "before the call":
                await limit(limited)
            async with asking(main, ws, "alice", ALICES_DM, f"s-{when}"):
                answers.append(titles(await read_for_caller(
                    runtime(main, store, ports), ws.auth("alice", f"s-{when}"),
                )))  # fmt: skip
            await limit(TenantAccessPolicy())
    finally:
        await owner.dispose()
        await store.dispose()
    everything = ["alice-dm 2026-12-05", "general 2026-12-05", "team 2026-12-05"]
    assert answers == [everything, everything[:2], everything[:2]]


@dataclass(frozen=True)
class Rig:
    """The stored world as one case of the release test changes it: main's sessions, the
    store's world, the server's people, its agent's name, and the store's login apart from
    the read's own connection."""

    main: async_sessionmaker[AsyncSession]
    world: World
    ws: Workspace
    agent: str
    directory: AsyncEngine

    async def policy(self, policy: TenantAccessPolicy) -> None:
        async with self.main.begin() as session:
            await set_access_policy(session, tenant_id=self.ws.tenant.id, policy=policy)

    async def feature(self, key: str, value: str | None) -> None:
        """Set ``key`` at the workspace, or clear it there (None) so it inherits."""
        target = FeatureTarget("workspace")
        async with self.main.begin() as session:
            if value is None:
                await clear_feature_value(
                    session, tenant_id=self.ws.tenant.id, target=target, key=key
                )
            else:
                await set_feature_value(
                    session, tenant_id=self.ws.tenant.id, target=target, key=key, value=value,
                    set_by=None, surface="chat",
                )  # fmt: skip

    async def main_state(self, sql: str, **params: object) -> None:
        for statement in sql.split("; "):
            await self.world.as_owner(
                f"{statement} WHERE tenant_id = :t", {"t": self.world.tenant_id, **params}
            )

    async def link(self, to: IdentityRef | None) -> None:
        """Link alice to ``to`` at the notes tool, or unlink her there (None)."""
        tenant, alice = TenantId(self.ws.tenant.id), AccountId(self.ws.members["alice"].id)
        async with self.main.begin() as session:
            if to is None:
                assert await unlink_account(session, tenant, alice, NOTES, "")
            else:
                made = await link_account(session, tenant, alice, to, came_from="test")
                assert isinstance(made, Link)

    async def cli(self, os_user: str | None) -> None:
        """Give alice the command-line principal ``os_user``, or take hers away (None)."""
        args = {"t": self.ws.tenant.id, "o": os_user, "a": self.ws.members["alice"].id}
        sql = (
            "DELETE FROM cli_principals WHERE tenant_id = :t AND account_id = :a"
            if os_user is None
            else "INSERT INTO cli_principals (id, tenant_id, os_user, account_id) "
            "VALUES (gen_random_uuid(), :t, :o, :a)"
        )
        async with self.main.begin() as session:
            await session.execute(text(sql), args)

    async def apply(
        self,
        revision: int,
        groups: Mapping[str, list[str]],
        readers: Mapping[str, list[str]] | None = None,
        families: list[JsonValue] | None = None,
    ) -> None:
        """The workspace file's ``revision``: its groups by login, its reader lines
        (``<family>:<label>`` to groups) and its add-on families."""
        accounts = {name: row.id for name, row in self.ws.members.items()}
        new = NewRevision(
            tenant_id=TenantId(self.ws.tenant.id), revision=revision, parent=revision - 1 or None,
            body={"tool_families": families or []},
            groups={g: [accounts[p] for p in people] for g, people in groups.items()},
            readers=readers or {}, people={}, digest=f"d{revision}", applied_by="test",
        )  # fmt: skip
        async with self.main.begin() as session:
            assert await add_revision(session, new)


async def _team_narrow(rig: Rig) -> None:
    """Main's facts say team is narrow, which only the audience hold makes a limit."""
    rooms = {
        str(201 + n): StoredRoom(RoomFacts(contained=n == 0, narrow=n == 0)) for n in range(12)
    }
    rooms[ALICES_DM] = StoredRoom(RoomFacts(contained=False, narrow=False))
    async with rig.main.begin() as session:
        await publish_facts(
            session, tenant_id=rig.ws.tenant.id, rooms=rooms, now=NOW,
            fresh_until=NOW + timedelta(hours=1),
        )  # fmt: skip
    await rig.world.main_publishes(fresh_until=None)


@dataclass(frozen=True)
class Change:
    """A change of one input of a read, committed after the read's content and before its
    release: alice, asking in ``place``, may no longer read team's day, or the day ``held``
    names, or Server history is Off for her. ``before`` sets up what it changes. Server history starts
    On at the workspace, or at the deployment with no workspace value where
    ``deployment_on``."""

    commit: Callable[[Rig], Awaitable[None]]
    before: Callable[[Rig], Awaitable[None]] | None = None
    deployment_on: bool = False
    place: str = ALICES_DM
    held: str | None = None


NOTES = "notes"
#: The day each identity case gives alice, by its title: held by her account at the notes
#: tool, by her command-line principal, or by the file's finance group.
HELD_BY_LINK, HELD_BY_CLI, HELD_BY_GROUP = "notes day", "terminal day", "finance day"
U_ALICE = IdentityRef(NOTES, "", "u-alice")


async def _held(rig: Rig, title: str, holder: HolderKey) -> None:
    await rig.world.write(AccessExpr.of([holder]), title=title)


async def _linked(rig: Rig) -> None:
    await _held(rig, HELD_BY_LINK, person_holder(U_ALICE))
    await rig.link(U_ALICE)


async def _with_cli(rig: Rig) -> None:
    await _held(
        rig, HELD_BY_CLI, person_holder(cli_identity(TenantId(rig.ws.tenant.id), "alice-os"))
    )
    await rig.cli("alice-os")


#: Reader lines and an add-on family the file names: no day of the store depends on them, but
#: they are part of what the read was decided with.
READERS: Mapping[str, list[str]] = {f"{NOTES}:shared": ["finance"]}
FAMILY: JsonValue = {"key": NOTES, "connection": "notes-a"}


async def _in_finance(rig: Rig) -> None:
    await _held(rig, HELD_BY_GROUP, group_holder("finance"))
    await rig.apply(1, {"finance": ["alice"]}, READERS, [FAMILY])


async def _agent_made_another_rooms_own(rig: Rig, *, found: bool = True) -> None:
    """The agent's rule runs it only in room 299, whose readers are its own agents; not
    ``found``, it is archived too, so the lookup of the agent the call executes as fails."""
    await rig.policy(
        TenantAccessPolicy(
            channel_rules={"299": ChannelRule(readers="own", writers="own")},
            agent_rules={rig.agent: AgentRule(runs_in=("299",))},
        )
    )
    if not found:
        await rig.main_state("UPDATE selfhosted_agents SET archived_at = now()")


async def _an_account_erased(rig: Rig) -> None:
    """Main's purge of alice's account asks the copy to take her out, as it does, and the copy
    worker has taken her out before the read's release: no request is left waiting."""
    erase = "SELECT data.erase_from_copies(:t, :g, ARRAY[CAST(:k AS text)], true)"
    alice = person_key(GUILD, PEOPLE["alice"])
    async with rig.main.begin() as session:
        await session.execute(text(erase), {"t": rig.ws.tenant.id, "g": GUILD, "k": alice})
    assert await take_erasures(rig.directory)
    async with rig.directory.begin() as conn:
        await scope(conn, rig.world.tenant_id)
        assert (await conn.execute(text("SELECT count(*) FROM data.erasures"))).scalar() == 0


async def _team_removed(rig: Rig) -> None:
    """The directory's own login removes team, on a connection of its own."""
    async with rig.directory.begin() as conn:
        await scope(conn, rig.world.tenant_id)
        await conn.execute(text("DELETE FROM dir_rooms WHERE room_key = :r"), {"r": WORLD.team})


async def _alices_principal(main: async_sessionmaker[AsyncSession], ws: Workspace) -> uuid.UUID:
    async with main() as session:
        found = await find_platform_principal(
            session, tenant_id=ws.tenant.id, platform="discord",
            external_id=WORLD.people["alice"].discord_id,
        )  # fmt: skip
    assert found is not None
    return found.id


async def _alice_marked_foreign(main: async_sessionmaker[AsyncSession], ws: Workspace) -> None:
    """Turn admission's writer marks alice as another organisation's, as a turn of hers from
    the web or Slack that finds her home elsewhere does."""
    principal = await _alices_principal(main, ws)
    async with main.begin() as session:
        await mark_principal_foreign(session, principal_id=principal, home_id="another-org")


async def _alices_principal_erased(main: async_sessionmaker[AsyncSession], ws: Workspace) -> None:
    """An erasure deletes alice's Discord person, so her account has no platform user id."""
    principal = await _alices_principal(main, ws)
    async with main.begin() as session:
        assert await delete_for_principal(session, principal_id=principal, kind="platform") == 1


type IdentityChange = Callable[[async_sessionmaker[AsyncSession], Workspace], Awaitable[None]]

#: How a case changes each stored fact of the caller a build reads again (`READ_AGAIN`), by
#: its input in ``RELEASE_INPUTS``: for a copied read (``RELEASE_CHANGES``), an add-on's read
#: and a rename.
IDENTITY_CHANGES: dict[str, IdentityChange] = {
    "foreign_mark": _alice_marked_foreign,
    "platform_user": _alices_principal_erased,
}


#: Each input of ``RELEASE_INPUTS``, by how a case changes it. A new input fails at collection
#: until it has a case here.
RELEASE_CHANGES: dict[str, dict[str, Change]] = {
    "directory": {"team removed": Change(_team_removed)},
    "main_mark": {
        "a change folded in place": Change(
            lambda rig: rig.main_state("UPDATE discord_audience_state SET changes = changes + 1")
        )
    },
    "main_withdrawal": {
        "a withdrawal and a recovery": Change(
            lambda rig: rig.main_state(
                "UPDATE discord_audience_state SET complete = false, generation = generation + 1; "
                "UPDATE discord_audience_state SET complete = true, generation = generation + 1"
            )
        )
    },
    "main_freshness": {
        "past fresh_until": Change(
            lambda rig: rig.main_state("UPDATE discord_audience_state SET fresh_until = :f", f=NOW)
        )
    },
    "channel_rules": {"team inside": Change(lambda rig: rig.policy(TEAM_INSIDE))},
    "own_readers": {
        "team, asked in, kept to its own agents": Change(
            lambda rig: rig.policy(
                TenantAccessPolicy(channel_rules={TEAM: ChannelRule(readers="own", writers="own")})
            ),
            place=TEAM,
        )
    },
    "agent_rules": {
        "the agent made another room's own": Change(_agent_made_another_rooms_own),
        "the agent made another room's own, and not found": Change(
            lambda rig: _agent_made_another_rooms_own(rig, found=False)
        ),
    },
    "audience_hold": {
        "turned on": Change(lambda rig: rig.feature("audience_hold", "on"), before=_team_narrow)
    },
    "foreign_mark": {
        "alice marked as another organisation's": Change(
            lambda rig: IDENTITY_CHANGES["foreign_mark"](rig.main, rig.ws)
        )
    },
    "platform_user": {
        "alice's Discord person erased": Change(
            lambda rig: IDENTITY_CHANGES["platform_user"](rig.main, rig.ws)
        )
    },
    "outside_accounts": {
        "alice's notes account unlinked": Change(
            lambda rig: rig.link(None), before=_linked, held=HELD_BY_LINK
        )
    },
    "cli_principals": {
        "alice's command-line principal removed": Change(
            lambda rig: rig.cli(None), before=_with_cli, held=HELD_BY_CLI
        )
    },
    "file_groups": {
        "alice taken out of finance": Change(
            lambda rig: rig.apply(2, {"finance": []}, READERS, [FAMILY]),
            before=_in_finance,
            held=HELD_BY_GROUP,
        )
    },
    "file_reader_lines": {
        "the notes reader line removed": Change(
            lambda rig: rig.apply(2, {"finance": ["alice"]}, {}, [FAMILY]),
            before=_in_finance,
            held=HELD_BY_GROUP,
        )
    },
    "file_families": {
        "the notes family bound elsewhere": Change(
            lambda rig: rig.apply(
                2, {"finance": ["alice"]}, READERS, [{"key": NOTES, "connection": "notes-b"}]
            ),
            before=_in_finance,
            held=HELD_BY_GROUP,
        )
    },
    "server_history": {
        "the workspace's On set Off": Change(lambda rig: rig.feature("server_history", "off")),
        "no workspace value, then Off": Change(
            lambda rig: rig.feature("server_history", "off"), deployment_on=True
        ),
        "the workspace's On cleared to the deployment's Off": Change(
            lambda rig: rig.feature("server_history", None)
        ),
    },
    "erasure": {"a member's account erased and taken out": Change(_an_account_erased)},
}
RELEASE_CASES = [(name, case) for name in RELEASE_INPUTS for case in RELEASE_CHANGES[name]]


@pytest.mark.parametrize(
    ("name", "case"),
    [*RELEASE_CASES, ("", "nothing")],
    ids=[*map("/".join, RELEASE_CASES), "nothing"],
)
async def test_a_change_of_any_input_between_open_and_release_refuses_the_read(
    store_db: DataDb, monkeypatch: pytest.MonkeyPatch, name: str, case: str
) -> None:
    """Everything real, through the tool: alice asks in her DM, or in team, executing as a
    self-hosted agent, and reads team's day among hers. Each input of who may read what is
    changed after the read's content and before its release, and the read releases nothing:
    the tool, building once, says the history was changing, or that room permissions are, or
    gives Server history's refusal. With nothing changed she reads all three days."""
    owner = store_db.engine(store_db.template.migrate_role)
    store, directory = store_db.engine(connections=1), store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    change = RELEASE_CHANGES[name][case] if name else None
    try:
        ws, world = await _stored_world(main, store, owner)
        agent = await SelfHostedAgents(main).create(
            Scope(tenant_id=str(ws.tenant.id), account_id=str(ws.members["alice"].id),
                  principal_id="test", authorization_id="test"),
            AgentSpec(name="local-agent", model=ModelRef(provider="selfhosted", id="m")),
            key="local-agent",
        )  # fmt: skip
        rig = Rig(main, world, ws, "local-agent", directory)
        deployment_on = change is not None and change.deployment_on
        if not deployment_on:
            await rig.feature("server_history", "on")
        if change is not None and change.before is not None:
            await change.before(rig)
        settings = SETTINGS if deployment_on else DEMO_OFF
        real = read_tool._read  # pyright: ignore[reportPrivateUsage]

        async def then_change(conn: AsyncConnection, *args: object) -> DemoRead:
            got = await real(conn, *args)  # type: ignore[arg-type]
            let_in = [r.title for r in got.records]
            assert "team 2026-12-05" in let_in, "let in to team's day"
            if change is not None and change.held is not None:
                assert change.held in let_in, f"let in to {change.held}"
            if change is not None:
                await change.commit(rig)
            return got

        monkeypatch.setattr(read_tool, "_read", then_change)
        rt = runtime(
            main, store, DemoPorts(now=lambda: NOW, retry=Retry(attempts=1)), settings=settings
        )
        place = ALICES_DM if change is None else change.place
        async with asking(main, ws, "alice", place, "s-alice", agent=agent.ref.id):
            auth = ws.auth("alice", "s-alice", agent=agent.ref.id, anthropic_disabled=True)
            try:
                answer = await read_for_caller(rt, auth)
            except ToolError as refused:
                answer = str(refused)
    finally:
        for engine in (owner, store, directory):
            await engine.dispose()
    if change is None:
        assert titles(answer) == ["alice-dm 2026-12-05", "general 2026-12-05", "team 2026-12-05"]
    elif name == "server_history":
        assert answer.startswith("Server history is turned off here")
    elif name == "erasure":  # a stale read, which passes: the next build reads the new days
        assert answer == MOVING and CLASSES["stale"] == "passes"
    else:
        assert answer in (MOVING, REFRESHING)


@pytest.mark.parametrize("name", list(IDENTITY_CHANGES))
async def test_a_stored_fact_of_the_caller_changed_during_a_rename_refuses_it(
    store_db: DataDb, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Everything real, through the tool: alice renames team's day from her DM, and a stored
    fact of hers that each build reads again changes after the rename's first read of the day
    and before that read's release. The rename is not made: the tool, building once, answers
    as for a day not found, and the journal holds no change."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    pending = [IDENTITY_CHANGES[name]]
    real = demo_edit.read_for

    @asynccontextmanager
    async def then_change(
        conn: AsyncConnection, audience: AudienceContext, *, clock: Callable[[], datetime]
    ) -> AsyncIterator[Opened]:
        async with real(conn, audience, clock=clock) as opened:
            yield opened
            while pending:  # after the read's statement, before its release
                await pending.pop()(main, ws)

    try:
        ws, _ = await _stored_world(main, store, owner)
        monkeypatch.setattr(demo_edit, "read_for", then_change)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW, retry=Retry(attempts=1)))
        async with asking(main, ws, "alice", ALICES_DM, "s-rename"):
            day = str((await _team_day(store, ws)).id)
            answer = await rename_for_caller(rt, ws.auth("alice", "s-rename"), day, "Plan")
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    assert not pending, "changed during the rename"
    assert (answer, after.title_override, after.changes) == (NOT_FOUND, None, 0)


async def test_the_tool_searches_for_its_caller(store_db: DataDb) -> None:
    """Everything real. The words to look for are the only thing the caller adds: who asks and
    from where still come from the turn origin. alice, in her DM, is shown the day whose words
    match; bob, in general, never gets alice's DM or team's day, whatever he looks for. The
    search is by words, on a database that still has the previous release's search by meaning
    (its migrate step did not run): no statement the store is sent names it."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    sent: list[str] = []

    def log(*args: object) -> None:
        sent.append(str(args[2]))

    event.listen(store.sync_engine, "before_cursor_execute", log)
    try:
        ws, _ = await _stored_world(main, store, owner)
        if await has_vectors(store):
            await leave_previous_search_by_meaning(owner)
        async with asking(main, ws, "alice", ALICES_DM, "s-alice-numbers"):
            plain = runtime(main, store, DemoPorts(now=lambda: NOW))
            numbers = days_by_title(
                await read_for_caller(plain, ws.auth("alice", "s-alice-numbers"), 20)
            )
        answers: dict[str, str] = {}
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for name, place in (("alice", ALICES_DM), ("bob", GENERAL)):
            for query in ("in team", "alice-dm", "nothing says this"):
                session = f"s-{name}-{query}"
                async with asking(main, ws, name, place, session):
                    answer = await read_for_caller(rt, ws.auth(name, session), 5, query)
                answers[f"{name} {query}"] = answer
    finally:
        await owner.dispose()
        await store.dispose()
    assert [s for s in sent if re.search("search_vectors|chunk_vectors_v", s)] == []
    team = f"team 2026-12-05 (day {numbers['team 2026-12-05']})\n10:00 alice: in team"
    assert answers["alice in team"] == team
    assert answers["alice nothing says this"] == NO_MATCH
    for query in ("in team", "alice-dm", "nothing says this"):
        assert answers[f"bob {query}"] == f"{NO_MATCH}\n{ALONE}", "bob reads finance alone"


async def _searches(
    store_db: DataDb,
    asks: tuple[tuple[str, str, str], ...],
    hold: TurnHold | None = None,
    server_copy: str = "published",
) -> dict[str, str]:
    """Each of ``asks`` (who, where, what words; none reads the newest) through the tool on the
    stored world, everything real, each call's turn held by ``hold``; by its index. The
    server's Discord copy is in the publication state ``server_copy``."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    answers: dict[str, str] = {}
    try:
        ws, world = await _stored_world(main, store, owner)
        async with store.begin() as conn:
            await scope(conn, world.tenant_id)
            await conn.execute(
                text("UPDATE data.sources SET publication = :p "
                     "WHERE tenant_id = :t AND kind = 'discord' AND connection = :g"),
                {"t": world.tenant_id, "g": WORLD.guild, "p": server_copy},
            )  # fmt: skip
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for i, (name, place, query) in enumerate(asks):
            async with asking(main, ws, name, place, f"s-{i}"):
                auth = ws.auth(name, f"s-{i}", hold=hold)
                answers[str(i)] = await read_for_caller(rt, auth, 5, query or None)
    finally:
        await owner.dispose()
        await store.dispose()
    return answers


#: The world's server's own Discord source, in a publication state (`_kept_server_copy`).
_SERVER_SOURCE = (
    "INSERT INTO data.sources (id, tenant_id, kind, connection, publication) "
    f"VALUES (gen_random_uuid(), :t, 'discord', '{WORLD.guild}', :p)"
)


async def test_a_room_answer_says_the_asker_may_read_more_alone_whatever_matched(
    store_db: DataDb,
) -> None:
    """alice reads team; general's other readers do not all. In general, a search of team's
    words answers as a search that matches nothing, plus that she may read more in a direct
    message; a search that matches general's day carries the same line. In her DM the same
    search finds team's day, without it. Every ending in general carries the line, her
    server's copy no longer kept or still being set up included: it follows access alone."""
    asks = (
        ("alice", GENERAL, "in team"),
        ("alice", GENERAL, "in general"),
        ("alice", ALICES_DM, "in team"),
    )
    answers = await _searches(store_db, asks)
    assert answers["0"] == f"{NO_MATCH}\n{ALONE}"
    assert titles(answers["1"]) == ["general 2026-12-05"]
    assert answers["1"].endswith(f"\n\n{ALONE}")
    assert titles(answers["2"]) == ["team 2026-12-05"] and ALONE not in answers["2"]
    for server_copy, told in (("retired", NOT_KEPT), ("started", SETTING_UP)):
        ending = await _searches(store_db, asks[:1], server_copy=server_copy)
        assert ending["0"] == f"{told}\n{ALONE}", server_copy


async def test_a_turn_held_to_its_room_reads_that_room_alone(store_db: DataDb) -> None:
    """Main holds an outsider's turn to its channel. alice, held to team, asks in team: she
    gets team's day and never general's, which she and team's readers may read in Discord;
    a search of general's words from there finds nothing, and one of team's finds team's."""
    hold = TurnHold("discord", TEAM, client=True)
    asks = (("alice", TEAM, ""), ("alice", TEAM, "in general"), ("alice", TEAM, "in"))
    held = await _searches(store_db, asks, hold=hold)
    free = await _searches(store_db, asks[:1])
    assert titles(free["0"]) == ["general 2026-12-05", "team 2026-12-05"]
    assert titles(held["0"]) == ["team 2026-12-05"]
    assert held["1"].startswith(NO_MATCH)
    assert titles(held["2"]) == ["team 2026-12-05"]


#: In place of the newest read, a statement that runs far past any read's deadline, named so
#: the server's list of running statements can find it.
_SLOW_READ = "SELECT gen_random_uuid() AS id, 'slow' AS title, pg_sleep(60)::text AS text"


async def test_a_read_cut_off_by_its_deadline_leaves_no_statement_running(
    store_db: DataDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Everything real, with a deadline of 0.5 s and a store whose read sleeps for a minute:
    the person is told the read took too long, and the database stops the statement at once;
    it is not left running for its minute."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    monkeypatch.setattr(read_tool, "NEWEST", _SLOW_READ)
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW, read_deadline_s=0.5))
        async with asking(main, ws, "alice", ALICES_DM, "s-slow"):
            answer = await read_for_caller(rt, ws.auth("alice", "s-slow"))
        assert answer == SEARCH_TOO_WIDE
        running = 1
        async with superuser(store_db.template.server, store_db.name) as su:
            for _ in range(20):  # at most a second, at once where the statement is stopped
                running = (await su.execute(text(_STILL_RUNNING), {"q": "pg_sleep(60)"})).scalar()
                if not running:
                    break
                await asyncio.sleep(0.05)
        assert running == 0, "the cut-off read still runs in the database"
    finally:
        await owner.dispose()
        await store.dispose()


@pytest.mark.parametrize("tool", [RENAME_DAY.name, UNDO_TOOL])
async def test_a_rename_or_undo_ends_by_its_deadline_and_changes_nothing(
    store_db: DataDb, tool: str
) -> None:
    """Everything real, with a deadline of 0.5 s and the change journal locked by another
    transaction, so the change cannot be journaled: the call ends at its deadline as one whose
    builds ran out, team's day keeps its title, and the journal holds no new change. The undo
    undoes a rename made before the lock, with the usual deadline: only the call under test
    has 0.5 s."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW, call_deadline_s=0.5))
        usual = runtime(main, store, DemoPorts(now=lambda: NOW))
        auth = ws.auth("alice", "s-late")
        async with asking(main, ws, "alice", ALICES_DM, "s-late"):
            day = str((await _team_day(store, ws)).id)
            renamed = None
            if tool == UNDO_TOOL:
                renamed = RENAMED.fullmatch(await rename_for_caller(usual, auth, day, "Plan"))
                assert renamed, "the rename the undo undoes"
            before = await _team_day(store, ws)
            async with main.begin() as locked:
                await locked.execute(text("LOCK TABLE public.change_journal IN EXCLUSIVE MODE"))
                with anyio.fail_after(5):
                    if renamed is not None:
                        answer = await undo_for_caller(rt, auth, renamed[2])
                    else:
                        answer = await rename_for_caller(rt, auth, day, "Other")
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    assert answer == (NO_SUCH if renamed else NOT_FOUND)
    assert after == before


def _moves_the_clock(port: Callable[..., Awaitable[Any]], now: list[float]) -> Any:
    """``port``, which first moves the call's clock (``now``) far past any deadline: the work
    still runs whole, and only the clock says the call is late, so no cancellation comes."""

    async def moved(*args: Any, **kwargs: Any) -> Any:
        now[0] += 1000.0
        return await port(*args, **kwargs)

    return moved


@pytest.mark.parametrize("tool", [READ_TOOL, RENAME_DAY.name, UNDO_TOOL])
async def test_a_call_whose_clock_passes_its_deadline_before_its_commit_lets_nothing_out(
    store_db: DataDb, tool: str
) -> None:
    """Everything real but the clock: the port that does each call's work moves the clock past
    the deadline before it starts, so the work finishes with no cancellation delivered. The
    deadline's one check, just before the commit that carries the receipt, rolls the call
    back: the answer is the call's late answer, team's day keeps its title, the journal gains
    no row, and the call's one receipt says ``failed`` and names nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    now = [0.0]
    ports = DemoPorts(now=lambda: NOW, clock=lambda: now[0], retry=Retry(attempts=1))
    port = {READ_TOOL: "read", RENAME_DAY.name: "run_change", UNDO_TOOL: "undo_change"}[tool]
    try:
        ws, _ = await _stored_world(main, store, owner)
        tenant_id, auth = TenantId(ws.tenant.id), ws.auth("alice", "s-late")
        late = runtime(
            main, store, replace(ports, **{port: _moves_the_clock(getattr(ports, port), now)})
        )
        async with asking(main, ws, "alice", ALICES_DM, "s-late"):
            day = str((await _team_day(store, ws)).id)
            renamed = None
            if tool == UNDO_TOOL:
                made = await rename_for_caller(runtime(main, store, ports), auth, day, "Plan")
                assert (renamed := RENAMED.fullmatch(made)), "the rename the undo undoes"
            before, kept = await _team_day(store, ws), len(await stored_receipts(owner, tenant_id))
            if tool == READ_TOOL:
                answer = await read_for_caller(late, auth)
            elif renamed is not None:
                answer = await undo_for_caller(late, auth, renamed[2])
            else:
                answer = await rename_for_caller(late, auth, day, "Other")
        after = await _team_day(store, ws)
        left = (await stored_receipts(owner, tenant_id))[kept:]
    finally:
        await owner.dispose()
        await store.dispose()
    assert (
        answer == {READ_TOOL: SEARCH_TOO_WIDE, RENAME_DAY.name: NOT_FOUND, UNDO_TOOL: NO_SUCH}[tool]
    )
    assert after == before
    assert [(r.tool, r.outcome, r.items) for r in left] == [(tool, "failed", [])]


async def test_a_rename_committed_in_time_answers_with_its_number_however_slow_its_reply(
    store_db: DataDb,
) -> None:
    """Everything real but the clock: the rename commits while the call's clock stands still,
    then the clock moves far past the deadline before its reply comes back, so the reply is
    late by any measure. The deadline was checked before the commit, so the answer still says
    what was renamed and gives the rename's number, and the receipt says ``released``. The
    clock only moves by hand, so how fast the database is changes nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    now = [0.0]
    ports = DemoPorts(now=lambda: NOW, clock=lambda: now[0])
    real = ports.run_change

    async def slow_reply(*args: Any, **kwargs: Any) -> Any:
        done = await real(*args, **kwargs)
        now[0] += 1000.0
        return done

    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, replace(ports, run_change=slow_reply))
        async with asking(main, ws, "alice", ALICES_DM, "s-slow-reply"):
            day = str((await _team_day(store, ws)).id)
            with anyio.fail_after(5):
                answer = await rename_for_caller(rt, ws.auth("alice", "s-slow-reply"), day, "Plan")
        after = await _team_day(store, ws)
        left = await stored_receipts(owner, TenantId(ws.tenant.id))
    finally:
        await owner.dispose()
        await store.dispose()
    assert RENAMED.fullmatch(answer), answer
    assert (after.title_override, after.changes) == ("Plan", 1)
    assert [r.outcome for r in left] == ["released"]


_STILL_RUNNING = """SELECT count(*) FROM pg_stat_activity
 WHERE state = 'active' AND pid <> pg_backend_pid() AND position(:q IN query) > 0"""


@dataclass(frozen=True)
class Ask:
    """How a call is made: who asks, in which room, on which platform, in a live turn or not (a
    coding client's call names none), with which tool, the words looked for, the title a
    rename gives, what of the store breaks (``BROKEN``), if anything, and whether this server
    has Server history set up."""

    name: str
    place: str
    platform: str = "discord"
    turn: bool = True
    tool: str = READ_TOOL
    query: str | None = None
    title: str = "Plan"
    broken: str | None = None
    set_up: bool = True


@dataclass(frozen=True)
class Left:
    """The one receipt a call leaves: its outcome, how many items it names, and whether it
    names the room asked from."""

    outcome: str
    items: int = 0
    room: bool = False


RENAME = RENAME_DAY.name
#: Each way a call of a tool ends, and its one receipt (None: the capability gate refused it
#: before its body, so it leaves none). A rename names team's day; an undo undoes that rename.
CALLS: dict[str, tuple[Ask, Left | None]] = {
    "a read in alice's dm": (Ask("alice", ALICES_DM), Left("released", 3, room=True)),
    "a search that matches nothing": (
        Ask("bob", GENERAL, query="nothing says this"),
        Left("nothing", room=True),
    ),
    "every attempt stale": (Ask("alice", ALICES_DM, broken="stale"), Left("stale", room=True)),
    "a call from slack": (Ask("bob", GENERAL, platform="slack"), None),
    "a room the directory does not know": (Ask("bob", "299"), Left("refused")),
    "the audience fails to build": (Ask("alice", ALICES_DM, broken="directory"), Left("failed")),
    "a call from a coding client": (Ask("bob", GENERAL, turn=False), Left("refused")),
    "a rename": (Ask("alice", ALICES_DM, tool=RENAME), Left("released", 1, room=True)),
    "an undo": (Ask("alice", ALICES_DM, tool=UNDO_TOOL), Left("released", 1, room=True)),
    "a rename to a title it refuses": (
        Ask("alice", ALICES_DM, tool=RENAME, title="\u202e"),
        Left("refused", room=True),
    ),
    "a rename whose day changed meanwhile": (
        Ask("alice", ALICES_DM, tool=RENAME, broken="changed"),
        Left("stale", room=True),
    ),
    "server history off": (Ask("alice", ALICES_DM, set_up=False), None),
}


async def _directory_down(
    engine: AsyncEngine,
    tenant_id: TenantId,
    asked: AskedFrom,
    *,
    now: datetime,
    clock: Callable[[], float] = time.monotonic,
) -> AudienceContext | None:
    raise ConnectionError("the directory cannot be reached")


async def _always_stale(
    engine: AsyncEngine,
    audience: AudienceContext | None,
    *,
    receipt: CallReceipt,
    limit: int = 20,
    query: str | None = None,
    period: Period = ANY_TIME,
) -> DemoRead:
    raise StaleRead("the directory moved")


async def _changed_meanwhile(
    engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
) -> Receipt:
    return Receipt("failed", CHANGED_MEANWHILE)


#: What of the store breaks for a call (``Ask.broken``).
BROKEN: dict[str, Callable[[DemoPorts], DemoPorts]] = {
    "stale": lambda ports: replace(ports, read=_always_stale),
    "directory": lambda ports: replace(ports, build_audience=_directory_down),
    "changed": lambda ports: replace(ports, run_change=_changed_meanwhile),
}


async def _call(rt: McpRuntime, auth: AuthIdentity, ask: Ask) -> str:
    """``ask``'s one call of its tool. A rename first reads which number team's day has, and an
    undo first renames it; each of those calls leaves its own receipt."""
    if ask.tool == READ_TOOL:
        return await read_for_caller(rt, auth, query=ask.query)
    team = days_by_title(await read_for_caller(rt, auth, 20))["team 2026-12-05"]
    if ask.tool == RENAME:
        return await rename_for_caller(rt, auth, team, ask.title)
    renamed = RENAMED.fullmatch(await rename_for_caller(rt, auth, team, ask.title))
    assert renamed, "the rename an undo undoes"
    return await undo_for_caller(rt, auth, renamed[2])


@pytest.mark.parametrize("case", list(CALLS))
async def test_each_call_leaves_one_receipt_of_who_asked_and_from_where(
    store_db: DataDb, case: str
) -> None:
    """Everything real. Each call that reaches a tool leaves exactly one receipt, with the
    call's token and who asked and the turn they asked in, once the turn is verified as this
    workspace's: a read that shows something, one that shows nothing, and one that went stale
    on every attempt also name the room, and so do a rename, its undo (each naming the day it
    changed, by its access expression), a rename refused for its title and one whose day
    changed meanwhile. A call refused on its way to an audience (from a room the directory does
    not know) or one whose audience fails to build names no room; a call with no live turn
    names no one. A call the capability gate refuses (Server history Off, or a call from
    Slack, where it does not run) never reaches the tool and leaves none."""
    ask, left = CALLS[case]
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    real = DemoPorts(now=lambda: NOW)
    try:
        ws, _ = await _stored_world(main, store, owner)
        ports = BROKEN[ask.broken](real) if ask.broken else real
        rt = runtime(main, store, ports, SETTINGS if ask.set_up else DEMO_OFF)
        auth = ws.auth(ask.name, "s-ask" if ask.turn else None, platform=ask.platform)
        async with AsyncExitStack() as turn:
            origin = None
            if ask.turn:
                origin = await turn.enter_async_context(
                    asking(main, ws, ask.name, ask.place, "s-ask", platform=ask.platform)
                )
            if left is None:
                mcp = FastMCP("demo")
                register_demo_workspace_tools(mcp, rt)
                mcp.add_middleware(_SeedAuth(auth))
                mcp.add_middleware(CapabilityGateMiddleware(rt))
                async with Client(mcp) as client:
                    with pytest.raises(ToolError):
                        await client.call_tool(READ_TOOL, {})
            elif left.outcome == "failed":
                with pytest.raises(ConnectionError):
                    await _call(rt, auth, ask)
            else:
                await _call(rt, auth, ask)
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        team = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    if left is None:
        assert receipts == []
        return
    [receipt] = [r for r in receipts if r.tool == ask.tool]
    assert (receipt.outcome, receipt.token_id) == (left.outcome, auth.token_jti)
    who = (ws.members[ask.name].id, origin.id) if origin else (None, None)
    where = WORLD.room(ask.place) if left.room else None
    assert (receipt.account_id, receipt.turn_origin_id, receipt.place) == (*who, where)
    assert receipt.attempts == (ATTEMPTS if ask.broken == "stale" else 1)
    assert len(receipt.items) == left.items
    if ask.tool != READ_TOOL and receipt.items:
        [item] = receipt.items
        assert (item.ref, item.why, item.expr_id) == (str(team.id), "expression", team.acl)
        assert receipt.file_revision is None, "no workspace file was applied"
        assert receipt.content_epoch is not None and receipt.directory_generation is not None


async def _alice_erased(main: async_sessionmaker[AsyncSession], ws: Workspace) -> None:
    await purge_account(sm=main, account_id=ws.members["alice"].id)


@pytest.mark.parametrize("outcome", ["released", "stale", "refused", "failed"])
async def test_an_account_erased_while_its_read_runs_is_in_none_of_its_receipt(
    store_db: DataDb, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    """Everything real, through the tool: alice reads in her DM, and her account is erased
    (main's purge commits) after the read opened and before its receipt is written: after its
    release decided (released); after its content, so the release finds her gone (stale);
    as the room rules are read, which then cannot be (refused); or before an error ends the
    read (failed, the wrapper's receipt). Her purge cleared every receipt there was; the one
    written after it holds no id of hers."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        real_read, real_write = read_tool._read, read_tool.write_read_receipt  # pyright: ignore[reportPrivateUsage]

        async def then_erase(conn: AsyncConnection, *args: object) -> DemoRead:
            got = await real_read(conn, *args)  # type: ignore[arg-type]
            await _alice_erased(main, ws)
            if outcome == "failed":
                raise ConnectionError("the read's connection dropped")
            return got

        async def erase_then_write(conn: AsyncConnection, *args: Any, **kwargs: Any) -> None:
            await _alice_erased(main, ws)
            await real_write(conn, *args, **kwargs)

        async def erased_unreadable(*args: object, **kwargs: object) -> TenantAccessPolicy:
            await _alice_erased(main, ws)
            raise AccessPolicyUnreadable(tenant_id=TenantId(ws.tenant.id))

        ports = DemoPorts(now=lambda: NOW, retry=Retry(attempts=1))
        if outcome == "released":
            monkeypatch.setattr(read_tool, "write_read_receipt", erase_then_write)
        elif outcome == "refused":
            ports = replace(ports, room_policy=erased_unreadable)
        else:
            monkeypatch.setattr(read_tool, "_read", then_erase)
        rt = runtime(main, store, ports)
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            auth = ws.auth("alice", "s-alice")
            if outcome == "failed":
                with pytest.raises(ConnectionError):
                    await read_for_caller(rt, auth)
            else:
                answer = await read_for_caller(rt, auth)
                assert bool(titles(answer)) == (outcome == "released"), answer
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
    finally:
        await owner.dispose()
        await store.dispose()
    [receipt] = receipts
    assert receipt.outcome == outcome
    assert receipt.account_id is None
    assert all(item.owner_account_id is None for item in receipt.items)
    assert receipt.items or outcome != "released"


#: An advisory lock some backend waits for: a receipt's hold, or a purge's account lock.
_LOCK_WAITED = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"


async def _waited(owner: AsyncEngine, *, waits: bool = True) -> None:
    """Until a backend waits for an advisory lock (or none does): a state, not a timeout."""
    async with asyncio.timeout(5):
        while True:
            async with owner.connect() as conn:
                if bool((await conn.execute(text(_LOCK_WAITED))).scalar()) == waits:
                    return
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("first", ["purge", "receipt"])
async def test_a_receipt_and_a_purge_wait_for_each_other_only_to_the_calls_deadline(
    store_db: DataDb, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    """Everything real, with a read deadline of 1 s. A purge holding alice's account lock:
    her read's receipt waits for it until the deadline, and the wrapper's receipt until its
    own bound; the read rolls back, she is told it couldn't be recorded, and nothing is left
    waiting. A receipt whose commit stalls after it took her lock: her purge waits for it
    until the read's deadline ends the read's transaction, then runs, and the wrapper's
    receipt, written after it, holds no id of hers."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    real_commit = read_tool.commit_with_receipt
    stalled = asyncio.Event()

    async def stall_then_commit(conn: AsyncConnection, call: CallReceipt) -> None:
        stalled.set()
        await asyncio.sleep(60)  # cut off by the read's deadline
        await real_commit(conn, call)

    if first == "purge":
        monkeypatch.setattr(receipted_module, "SETTLE_SECONDS", 0.2)
    else:
        monkeypatch.setattr(read_tool, "commit_with_receipt", stall_then_commit)
    try:
        ws, _ = await _stored_world(main, store, owner)
        alice = ws.members["alice"].id
        rt = runtime(main, store, DemoPorts(now=lambda: NOW, read_deadline_s=1.0))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            read = asyncio.create_task(read_for_caller(rt, ws.auth("alice", "s-alice")))
            if first == "purge":
                async with main.begin() as purge:
                    await lock_account(purge, account_id=alice)
                    await _waited(owner)
                    assert await read == NOT_RECORDED
                    await _waited(owner, waits=False)
            else:
                await stalled.wait()
                purging = asyncio.create_task(purge_account(sm=main, account_id=alice))
                await _waited(owner)
                assert not purging.done()
                assert await read == SEARCH_TOO_WIDE
                await purging
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
    finally:
        await owner.dispose()
        await store.dispose()
    if first == "purge":
        assert receipts == []
    else:
        [receipt] = receipts
        assert (receipt.outcome, receipt.account_id, receipt.items) == ("failed", None, [])


class _Day(BaseModel):
    """A stored day as the store holds it: its id, access expression and person's title, and
    how many changes the journal holds for it."""

    id: RecordId
    acl: int
    title_override: str | None
    changes: int


async def _team_day(store: AsyncEngine, ws: Workspace) -> _Day:
    """team's day, read by the store's login in the workspace."""
    async with store.connect() as conn:
        await scope(conn, TenantId(ws.tenant.id))
        found = await conn.execute(
            text(
                "SELECT r.id, r.acl, r.title_override, (SELECT count(*) "
                "FROM public.change_journal j WHERE j.target = r.id::text) AS changes "
                "FROM data.records r WHERE r.title = 'team 2026-12-05'"
            )
        )
        return _Day.model_validate(found.one(), from_attributes=True)


#: How a test makes the receipt of a call that would release something fail, in its own
#: database: half way, after the receipt and before its items; or at the commit.
FAIL_THE_RECEIPT = {
    "half way": "CREATE TRIGGER fail_receipt BEFORE INSERT ON data.read_receipt_items "
    "FOR EACH ROW EXECUTE FUNCTION public.fail_receipt()",
    "at the commit": "CREATE CONSTRAINT TRIGGER fail_receipt AFTER INSERT ON data.read_receipts "
    "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.outcome = 'released') "
    "EXECUTE FUNCTION public.fail_receipt()",
}


@pytest.mark.parametrize("tool", [READ_TOOL, RENAME, UNDO_TOOL])
@pytest.mark.parametrize("where", list(FAIL_THE_RECEIPT))
async def test_a_call_whose_receipt_cannot_be_written_releases_and_changes_nothing(
    store_db: DataDb, where: str, tool: str
) -> None:
    """A read's receipt, a rename's or an undo's fails half way, or its commit fails: the call
    rolls back, the agent is told that nothing could be recorded or shared, and the call's one
    receipt says ``failed``, with no item. team's day keeps the title it had before the call,
    and the journal holds no new change of it. The undo undoes a rename made before."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        auth = ws.auth("alice", "s-fail")
        async with asking(main, ws, "alice", ALICES_DM, "s-fail"):
            day = str((await _team_day(store, ws)).id)
            renamed = None
            if tool == UNDO_TOOL:
                renamed = RENAMED.fullmatch(await rename_for_caller(rt, auth, day, "Plan"))
                assert renamed, "the rename the undo undoes"
            before = await _team_day(store, ws)
            async with owner.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE FUNCTION public.fail_receipt() RETURNS trigger LANGUAGE plpgsql "
                        "AS $f$ BEGIN RAISE EXCEPTION 'this test fails the receipt'; END $f$"
                    )
                )
                await conn.execute(text(FAIL_THE_RECEIPT[where]))
            try:
                if renamed is not None:
                    answer = await undo_for_caller(rt, auth, renamed[2])
                elif tool == RENAME:
                    answer = await rename_for_caller(rt, auth, day, "Plan")
                else:
                    answer = await read_for_caller(rt, auth)
            finally:
                async with owner.begin() as conn:
                    await conn.execute(text("DROP FUNCTION public.fail_receipt() CASCADE"))
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    assert answer == NOT_RECORDED
    assert [(r.outcome, r.items) for r in receipts if r.tool == tool] == [("failed", [])]
    assert after == before


@asynccontextmanager
async def receipts_fail(owner: AsyncEngine) -> AsyncIterator[None]:
    """Every receipt written meanwhile fails, in the test's own database."""
    async with owner.begin() as conn:
        await conn.execute(
            text(
                "CREATE FUNCTION public.fail_receipt() RETURNS trigger LANGUAGE plpgsql "
                "AS $f$ BEGIN RAISE EXCEPTION 'this test fails the receipt'; END $f$"
            )
        )
        await conn.execute(
            text(
                "CREATE TRIGGER fail_receipt BEFORE INSERT ON data.read_receipts "
                "FOR EACH ROW EXECUTE FUNCTION public.fail_receipt()"
            )
        )
    try:
        yield
    finally:
        async with owner.begin() as conn:
            await conn.execute(text("DROP FUNCTION public.fail_receipt() CASCADE"))


@asynccontextmanager
async def receipts_wait(owner: AsyncEngine) -> AsyncIterator[None]:
    """Every receipt written meanwhile waits on a lock main's login holds until the end."""
    async with owner.connect() as holder:
        await holder.execute(text("LOCK TABLE data.read_receipts IN EXCLUSIVE MODE"))
        yield
        await holder.rollback()


#: How a test keeps the receipt of a call that ended without one from being written.
UNSETTLED = {"fails": receipts_fail, "times out": receipts_wait}


@pytest.mark.parametrize("how", list(UNSETTLED))
async def test_a_refusal_whose_receipt_cannot_be_written_is_not_recorded(
    store_db: DataDb, how: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A call refused before it reads (a coding client's, which names no live turn) is
    recorded after its body. When that receipt fails, or is not written in time, the agent
    is told that nothing could be recorded or shared, not the refusal's answer, and no
    receipt is kept. The time allowed is cut short so the test never waits it out."""
    monkeypatch.setattr(receipted_module, "SETTLE_SECONDS", 0.2)
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        async with UNSETTLED[how](owner):
            answer = await read_for_caller(rt, ws.auth("bob", None))
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
    finally:
        await owner.dispose()
        await store.dispose()
    assert (answer, receipts) == (NOT_RECORDED, [])


#: Where a cancelled call is held: a read before or after its receipt commits, or a rename
#: inside its transaction, after its decision and before its write.
HOLDS = ["a read before its receipt", "a read after its receipt", "a rename in its transaction"]


@pytest.mark.parametrize("where", HOLDS)
async def test_a_cancelled_call_leaves_one_receipt_and_releases_nothing(
    store_db: DataDb, where: str
) -> None:
    """A call held on an event the test holds, then cancelled as the server cancels a call: its
    task group's scope, which cancels every later wait in the call too. Before its receipt
    commits, the call leaves one ``failed`` receipt and releases nothing; a rename also changes
    nothing and journals nothing. After, a read's ``released`` receipt stands, with no second
    one."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    real = DemoPorts(now=lambda: NOW)
    reached, hold = anyio.Event(), anyio.Event()

    async def wait() -> None:
        reached.set()
        await hold.wait()

    async def held(
        engine: AsyncEngine,
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        period: Period = ANY_TIME,
    ) -> DemoRead:
        read = DemoRead([], Coverage())
        if where == "a read after its receipt":
            read = await real.read(engine, audience, receipt=receipt)
        await wait()
        return read

    async def held_rename(
        engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt:
        return await real.run_change(engine, replace(request, act=_Meanwhile(request.act, wait)))

    try:
        ws, _ = await _stored_world(main, store, owner)
        before = await _team_day(store, ws)
        auth = ws.auth("alice", "s-cut")
        async with (
            asking(main, ws, "alice", ALICES_DM, "s-cut"),
            anyio.create_task_group() as calls,
        ):
            if where == "a rename in its transaction":
                rt = runtime(main, store, replace(real, run_change=held_rename))
                calls.start_soon(rename_for_caller, rt, auth, str(before.id), "Plan")
            else:
                rt = runtime(main, store, replace(real, read=held))
                calls.start_soon(read_for_caller, rt, auth)
            await reached.wait()
            calls.cancel_scope.cancel()
        receipts = await stored_receipts(owner, TenantId(ws.tenant.id))
        after = await _team_day(store, ws)
    finally:
        await owner.dispose()
        await store.dispose()
    [receipt] = receipts
    if where == "a read after its receipt":
        assert (receipt.outcome, len(receipt.items)) == ("released", 3)
    else:
        assert (receipt.outcome, receipt.items) == ("failed", [])
    assert after == before


async def _stored_world(
    main: async_sessionmaker[AsyncSession],
    store: AsyncEngine,
    owner: AsyncEngine,
    chat: MadeUpChat | None = None,
    how: Publication | None = None,
    dms: Mapping[str, str] = MappingProxyType({"alice": ALICES_DM}),
) -> tuple[Workspace, World]:
    """The test world's server as main records it, with alice's and bob's accounts, and the
    store's directory of ``chat``'s rooms published as ``how`` says, with one stored day each
    of team, general and each direct chat of ``dms`` (by its owner's name; alice's alone by
    default) besides what ``chat`` holds."""
    world = await make_world(store, owner=owner)
    # The module's tests share one database: an earlier test's server gives up its id first.
    await world.as_owner(
        "UPDATE tenants SET external_id = id::text WHERE external_id = :g", {"g": WORLD.guild}
    )
    await world.as_owner(
        "UPDATE tenants SET external_id = 'earlier-' || CAST(id AS text) "
        "WHERE external_id = :g AND id <> :t",
        {"g": WORLD.guild, "t": world.tenant_id},
    )
    await world.as_owner(
        "UPDATE tenants SET external_id = :g WHERE id = :t",
        {"g": WORLD.guild, "t": world.tenant_id},
    )
    members: dict[str, AccountRow] = {}
    async with main.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        assert tenant is not None
        for name in ("alice", "bob"):
            members[name] = await make_account(session, tenant=tenant)
            await make_platform_principal(
                session,
                platform="discord",
                external_id=WORLD.people[name].discord_id,
                tenant=tenant,
                account=members[name],
            )
    chat = chat or MadeUpChat()
    direct = {WORLD.room(channel): name for name, channel in dms.items()}
    for key, name in direct.items():
        chat.add_room(key, f"{name}-dm", kind="dm")
    for key in (*direct, WORLD.team, WORLD.general):
        chat.say(key, at(5), "alice", f"in {chat.room(key).name}")
    how = how or Publication()
    dm_readers = {key: (name,) for key, name in direct.items()}
    await publish(world, chat, replace(how, readers={**how.readers, **dm_readers}))
    await run(world, chat)
    await embed_pending(store, MadeUpEmbedder(), world.tenant_id, limit=10)
    await _kept_server_copy(world, chat)
    return Workspace(tenant, members), world


async def _kept_server_copy(world: World, chat: MadeUpChat) -> None:
    """The server's own Discord copy, published, with every room of ``chat`` read to its end
    and nothing new owed: it says only that the server's copy is kept. The stored days are
    ``chat``'s, read by its own source."""
    rows = {"i": uuid.uuid4(), "t": world.tenant_id}
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        await conn.execute(
            text(_SERVER_SOURCE.replace("gen_random_uuid()", ":i")), {**rows, "p": "published"}
        )
        await conn.execute(
            text("INSERT INTO data.source_work (source_id, tenant_id, new_due_at) "
                 "VALUES (:i, :t, :at)"),
            {**rows, "at": NOW},
        )  # fmt: skip
        for key in chat.rooms_by_key:
            await conn.execute(
                text("INSERT INTO data.copy_positions (source_id, tenant_id, room_key, "
                     "channel_id, state) VALUES (:i, :t, :k, :c, 'scanned')"),
                {**rows, "k": key, "c": key.rsplit(":", 1)[-1]},
            )  # fmt: skip


FORUM = "213"
#: A public thread of each kind, by its parent channel and its id: a new reply thread in
#: general, team's plan-thread, archived on 5 December with a day said in it, and a post in a
#: forum. Discord calls each public; the tool sees each as an origin in a thread of its parent.
THREADS = {
    "new thread": (GENERAL, "399"),
    "archived thread": (TEAM, "301"),
    "forum post": (FORUM, "499"),
}
#: A room rule: general may be read only by a conversation inside it.
GENERAL_INSIDE = TenantAccessPolicy(channel_rules={GENERAL: ChannelRule(readers="inside")})


async def _thread_world(
    main: async_sessionmaker[AsyncSession], store: AsyncEngine, owner: AsyncEngine
) -> tuple[Workspace, World, MadeUpChat, Publication]:
    """The stored world with a forum that alice and bob read, and no thread the directory
    holds: team's plan-thread is held back, as a thread not yet reconciled. Main limits
    general's readers to conversations inside it."""
    chat = MadeUpChat()
    del chat.rooms_by_key[WORLD.t1]
    forum = WORLD.room(FORUM)
    chat.add_room(forum, "ideas")
    chat.say(forum, at(5), "bob", "in ideas")
    how = Publication(readers={forum: ("alice", "bob"), WORLD.room(ALICES_DM): ("alice",)})
    ws, world = await _stored_world(main, store, owner, chat, how)
    async with main.begin() as session:
        await set_access_policy(session, tenant_id=ws.tenant.id, policy=GENERAL_INSIDE)
    return ws, world, chat, how


async def _reconcile_thread(world: World, chat: MadeUpChat, how: Publication) -> None:
    """team's plan-thread is reconciled: a day said in it is copied, and the directory,
    published again, holds it as a room that team's readers read."""
    chat.rooms_by_key[WORLD.t1] = MadeUpRoom(WORLD.t1, WORLD.name_of(WORLD.t1))
    chat.say(WORLD.t1, at(5, 14), "bob", "in plan-thread")
    await run(world, chat)
    await publish_rooms(world, chat, how)


type Rooms = tuple[RoomKey, frozenset[HolderKey], tuple[frozenset[HolderKey], ...] | None]


async def _rooms_of(rt: McpRuntime, auth: AuthIdentity, store: AsyncEngine) -> Rooms | None:
    """What ``caller_of`` gives the call: the place, the rooms main's read rule leaves the
    asker from there, and the readers every record must suit."""
    caller = await caller_of(rt, auth, READ_TOOL)
    if caller is None:
        return None
    audience = caller.audience
    assert audience.room_rule is not None
    async with store.begin() as conn:
        rule = await audience.room_rule(conn, NOW)
    readers = audience.room_readers
    held = None if readers is None else tuple(reader.held for reader in readers)
    return audience.place, audience.narrowed(rule).held, held


async def test_through_the_tool_a_public_thread_reads_as_its_room(store_db: DataDb) -> None:
    """Everything real, with main's rule that only a conversation inside general reads general.
    For a new thread, an archived one and a forum post, before and after the thread is
    reconciled, ``caller_of`` gives a question in the public thread exactly the place, rooms
    and readers of the same question in its parent, and the tool reads the same days: general's
    in general's thread and nowhere else, and the reconciled thread's once it is reconciled."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    shown: dict[tuple[str, str], list[str]] = {}
    try:
        ws, world, chat, how = await _thread_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for stage in ("before", "after"):
            if stage == "after":
                await _reconcile_thread(world, chat, how)
            for kind, (parent, thread) in THREADS.items():
                got: dict[str, tuple[Rooms | None, str]] = {}
                for where, in_thread in (("room", None), ("thread", thread)):
                    session = f"s-{stage}-{kind}-{where}"
                    async with asking(main, ws, "alice", parent, session, thread=in_thread,
                                      public_thread=in_thread is not None):  # fmt: skip
                        auth = ws.auth("alice", session)
                        got[where] = (await _rooms_of(rt, auth, store),
                                      await read_for_caller(rt, auth))  # fmt: skip
                assert got["thread"] == got["room"], (stage, kind)
                assert got["room"][0] is not None, (stage, kind)
                shown[stage, kind] = titles(got["thread"][1])
    finally:
        await owner.dispose()
        await store.dispose()
    general, plan = ["general 2026-12-05"], "plan-thread 2026-12-05"
    assert shown["before", "new thread"] == shown["after", "new thread"] == general
    assert shown["before", "archived thread"] == ["team 2026-12-05"]
    assert shown["after", "archived thread"] == sorted([plan, "team 2026-12-05"])
    assert shown["before", "forum post"] == ["ideas 2026-12-05", "team 2026-12-05"]
    assert shown["after", "forum post"] == sorted([plan, "ideas 2026-12-05", "team 2026-12-05"])


async def test_an_origin_recorded_public_reads_as_its_room_and_one_recorded_private_reads_nothing(
    store_db: DataDb,
) -> None:
    """The platform's word on the origin decides. The same thread of each kind, recorded
    public, reads as its room; recorded private (a private thread, or a row written before the
    field was recorded) it is its own place, which the directory does not hold, as Discord's
    holds no thread: ``caller_of`` gives nothing and the tool reads nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine(connections=1)
    main = async_sessionmaker(owner, expire_on_commit=False)
    answers: dict[tuple[str, bool], str] = {}
    try:
        ws, _, _, _ = await _thread_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        for kind, (parent, thread) in THREADS.items():
            for public in (True, False):
                session = f"s-{kind}-{public}"
                async with asking(main, ws, "alice", parent, session, thread=thread,
                                  public_thread=public):  # fmt: skip
                    auth = ws.auth("alice", session)
                    assert (await caller_of(rt, auth, READ_TOOL) is None) is not public, (
                        kind,
                        public,
                    )
                    answers[kind, public] = await read_for_caller(rt, auth)
    finally:
        await owner.dispose()
        await store.dispose()
    for kind in THREADS:
        assert answers[kind, False] == NOTHING, kind
        assert answers[kind, True] != NOTHING, kind
    assert titles(answers["new thread", True]) == ["general 2026-12-05"]


async def test_the_undo_tool_takes_the_number_the_renames_reply_gave_and_only_its_maker_may(
    store_db: DataDb,
) -> None:
    """Everything real, through the server's own tools; no model runs here. alice, asking from
    her DM, renames team's day: the reply says what changed and names that rename, with its
    number for the tools. The test takes that number from the reply's text and passes it to
    the undo tool, as the agent's next call would when she says "undo that"; the same rename
    retried in between changes nothing and gives no number, so the undo still reaches the
    first. bob, asking in general, can rename neither her DM's day nor undo her rename: each
    gets the answer for one not found. A call that names no live turn changes nothing."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = runtime(main, store, DemoPorts(now=lambda: NOW))
        mcp = FastMCP("demo")
        register_demo_workspace_tools(mcp, rt)
        mcp.add_middleware(_SeedAuth(ws.auth("alice", "s-alice")))
        async with (
            asking(main, ws, "alice", ALICES_DM, "s-alice"),
            asking(main, ws, "bob", GENERAL, "s-bob"),
            Client(mcp) as alice,
        ):
            bob = ws.auth("bob", "s-bob")

            async def said(tool: str, arguments: dict[str, int | str]) -> str:
                return str((await alice.call_tool(tool, arguments)).data)

            days = days_by_title(await said("search_server_history", {"limit": 20}))
            team, dm = days["team 2026-12-05"], days["alice-dm 2026-12-05"]
            assert await rename_for_caller(rt, bob, dm, "Mine") == NOT_FOUND
            assert await said("rename_server_history_day", {"day": team, "title": "\u202e"}) == (
                TITLE_REFUSED
            )
            reply = await said("rename_server_history_day", {"day": team, "title": "  Plan "})
            done = 'Renamed "team 2026-12-05" to "Plan". I can undo this if you ask.'
            change = RENAMED.fullmatch(reply)
            assert change and change[1] == done, reply
            assert "Plan" in titles(await said("search_server_history", {"limit": 20}))
            again = await said("rename_server_history_day", {"day": team, "title": "Plan"})
            assert again == 'That day is already called "Plan". Nothing changed.'
            assert await undo_for_caller(rt, bob, change[2]) == NO_SUCH
            nobody = ws.auth("alice", "no-such-session")
            assert await rename_for_caller(rt, nobody, team, "x") == NOTHING
            assert await undo_for_caller(rt, nobody, change[2]) == NO_SUCH
            undone = await said("undo_change", {"change": change[2]})
            assert undone == 'Put the title back to "team 2026-12-05".'
            assert await said("undo_change", {"change": change[2]}) == ALREADY
            assert await said("undo_change", {"change": "nope"}) == NO_SUCH
            assert "team 2026-12-05" in titles(await said("search_server_history", {"limit": 20}))
    finally:
        await owner.dispose()
        await store.dispose()


class _MockClient(httpx.AsyncClient):
    def __init__(self, host: Callable[[httpx.Request], httpx.Response]) -> None:
        super().__init__(transport=httpx.MockTransport(host))


class _Meanwhile:
    """A rename's act that runs ``meanwhile`` just before it writes, after the decision taken
    under its locks."""

    def __init__(
        self, act: ToolAct[TitleState, NewTitle], meanwhile: Callable[[], Awaitable[None]]
    ) -> None:
        self._act, self._meanwhile = act, meanwhile

    @property
    def state_model(self) -> type[TitleState]:
        return self._act.state_model

    @property
    def noun(self) -> str:
        return self._act.noun

    async def readable(self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId) -> bool:
        return await self._act.readable(conn, tenant_id, target)

    async def capture(
        self, conn: AsyncConnection, tenant_id: TenantId, target: RecordId
    ) -> TitleState | None:
        return await self._act.capture(conn, tenant_id, target)

    async def apply(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        intent: NewTitle,
        before: TitleState,
    ) -> TitleState:
        await self._meanwhile()
        return await self._act.apply(conn, tenant_id, target, intent, before)

    async def restore(
        self,
        conn: AsyncConnection,
        tenant_id: TenantId,
        target: RecordId,
        before: TitleState,
        after: TitleState,
    ) -> TitleState:
        await self._meanwhile()
        return await self._act.restore(conn, tenant_id, target, before, after)

    def unchanged(self, before: TitleState, intent: NewTitle) -> str | None:
        return self._act.unchanged(before, intent)

    def words(self, before: TitleState, after: TitleState, *, undone: bool) -> str:
        return self._act.words(before, after, undone=undone)


@pytest.mark.parametrize("op", ["rename", "undo"])
async def test_main_cannot_limit_a_room_while_a_rename_or_its_undo_holds_its_rule(
    store_db: DataDb, op: str
) -> None:
    """Everything real. alice, asking from her DM, renames team's day, or undoes that rename.
    Just before the write, main's own login, on another connection, tries to limit team's
    readers to conversations inside it. The change holds main's per-room rule through its
    commit, so main's save finds the rule busy and the change commits under the rule it was
    decided by; the limit lands after it, and alice's next read no longer shows team's day."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    team = WORLD.team.rsplit(":", 1)[1]
    limited = TenantAccessPolicy(channel_rules={team: ChannelRule(readers="inside")})
    saves: list[str] = []
    try:
        ws, _ = await _stored_world(main, store, owner)

        async def limit() -> None:
            try:
                async with main.begin() as other:
                    await set_access_policy(other, tenant_id=ws.tenant.id, policy=limited)
            except PolicyBusyError:
                saves.append("busy")
            else:
                saves.append("limited")

        real = DemoPorts(now=lambda: NOW)

        async def rename_meanwhile(
            engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
        ) -> Receipt:
            return await real.run_change(
                engine, replace(request, act=_Meanwhile(request.act, limit))
            )

        async def undo_meanwhile(
            engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
        ) -> Receipt:
            return await real.undo_change(
                engine, replace(request, act=_Meanwhile(request.act, limit))
            )

        plain = runtime(main, store, real)
        rt = runtime(main, store, replace(real, run_change=rename_meanwhile))
        if op == "undo":
            rt = runtime(main, store, replace(real, undo_change=undo_meanwhile))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            alice = ws.auth("alice", "s-alice")
            day = days_by_title(await read_for_caller(plain, alice, 20))["team 2026-12-05"]
            if op == "rename":
                got = await rename_for_caller(rt, alice, day, "Plan")
                done = 'Renamed "team 2026-12-05" to "Plan".'
            else:
                change = RENAMED.fullmatch(await rename_for_caller(plain, alice, day, "Plan"))
                assert change
                got = await undo_for_caller(rt, alice, change[2])
                done = 'Put the title back to "team 2026-12-05".'
            assert got.startswith(done), got
            assert saves == ["busy"], "main's save committed under the change"
            await limit()
            assert saves == ["busy", "limited"]
            assert titles(await read_for_caller(plain, alice, 20)) == [
                "alice-dm 2026-12-05",
                "general 2026-12-05",
            ]
    finally:
        await owner.dispose()
        await store.dispose()


_ERASURE_LOCK = text("SELECT pg_advisory_xact_lock(data.erasure_lock(:t))")
_DAY_LOCK = text("SELECT 1 FROM data.records WHERE tenant_id = :t AND id = :i FOR UPDATE")
_JOURNALED = text("SELECT count(*) FROM public.change_journal WHERE tenant_id = :t")


@dataclass
class _LateBuild:
    """A call's clock that moves only by hand: it stands at 0 when a call starts, so the call's
    one deadline is its full `CALL_DEADLINE_S` (25 s) and the bound around its work is that
    long, and building the caller's audience moves it to ``left_s`` before that deadline. A
    rename or an undo then starts its change with ``left_s`` of the call's time left, and
    any lock wait it has is real time against that. ``again`` sets it back for a new call."""

    left_s: float
    now: float = 0.0

    def ports(self, ports: DemoPorts) -> DemoPorts:
        build = ports.build_audience

        async def late(*args: Any, **kwargs: Any) -> Any:
            built = await build(*args, **kwargs)
            self.now = ports.call_deadline_s - self.left_s
            return built

        return replace(ports, build_audience=late, clock=lambda: self.now)

    def again(self) -> None:
        self.now = 0.0


async def _journaled(store_db: DataDb, tenant: uuid.UUID) -> object:
    async with superuser(store_db.template.server, store_db.name) as su:
        return (await su.execute(_JOURNALED, {"t": tenant})).scalar()


@pytest.mark.parametrize("op", ["rename", "undo"])
async def test_a_rename_or_its_undo_waits_for_the_erasure_lock_no_longer_than_its_time(
    store_db: DataDb, op: str
) -> None:
    """Everything real. The copy worker holds the workspace's erasure lock, as it does while it
    puts "an erased account" in place of a person in the change journal, for longer than
    alice's call has left (0.5 s of its 25 here, by a clock moved by hand). Her rename of
    team's day, or her undo of that rename, waits for it no longer than that: its transaction
    rolls back, she is told it took too long, the day keeps its title and nothing is
    journaled. Once the lock is let go, the same call, with the same time, goes through."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        plain = runtime(main, store, DemoPorts(now=lambda: NOW))
        hand = _LateBuild(left_s=0.5)
        short = runtime(main, store, hand.ports(DemoPorts(now=lambda: NOW)))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            alice = ws.auth("alice", "s-alice")
            day = days_by_title(await read_for_caller(plain, alice, 20))["team 2026-12-05"]
            title, done = "team 2026-12-05", 'Renamed "team 2026-12-05" to "Plan".'
            change = None
            if op == "undo":
                change = RENAMED.fullmatch(await rename_for_caller(plain, alice, day, "Plan"))
                assert change
                title, done = "Plan", 'Put the title back to "team 2026-12-05".'

            async def call() -> str:
                hand.again()
                if change is None:
                    return await rename_for_caller(short, alice, day, "Plan")
                return await undo_for_caller(short, alice, change[2])

            rows = await _journaled(store_db, ws.tenant.id)
            async with store.connect() as worker:
                await worker.execute(_ERASURE_LOCK, {"t": ws.tenant.id})
                began = time.monotonic()
                async with asyncio.timeout(5):  # a call that waited the lock out would hang
                    got = await call()
                waited = time.monotonic() - began
                await worker.rollback()
            assert (got, waited < 2.0) == (TOOK_TOO_LONG, True)
            assert await _journaled(store_db, ws.tenant.id) == rows
            assert title in titles(await read_for_caller(plain, alice, 20))
            assert (await call()).startswith(done)
    finally:
        await owner.dispose()
        await store.dispose()


async def test_a_rename_that_waits_on_two_locks_in_turn_has_one_time_for_both(
    store_db: DataDb,
) -> None:
    """Everything real but the call's clock, which moves by hand: alice's rename of team's
    day starts its change 24 s into the call's 25 (`CALL_DEADLINE_S`), so 1 s is left of its
    one deadline. The copy holds the day's row for 0.6 s, then the worker holds the
    workspace's erasure lock for 0.6 s more, which her change's journal row waits for: each a
    little under her time, both over it. The rename is refused as too long at the deadline,
    not after a time per lock (twice it) or the retry's 3.5 s (`Retry.bound_s`), either of
    which would let it through; it rolls back whole: the title is the day's own and nothing
    is journaled."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        plain = runtime(main, store, DemoPorts(now=lambda: NOW))
        timed = runtime(main, store, _LateBuild(left_s=1.0).ports(DemoPorts(now=lambda: NOW)))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            alice = ws.auth("alice", "s-alice")
            day = days_by_title(await read_for_caller(plain, alice, 20))["team 2026-12-05"]
            rows = await _journaled(store_db, ws.tenant.id)
            async with store.connect() as copy, store.connect() as worker:
                await scope(copy, TenantId(ws.tenant.id))
                await copy.execute(_DAY_LOCK, {"t": ws.tenant.id, "i": day})
                await worker.execute(_ERASURE_LOCK, {"t": ws.tenant.id})

                async def let_go() -> None:
                    await asyncio.sleep(0.6)
                    await copy.rollback()
                    await asyncio.sleep(0.6)
                    await worker.rollback()

                holds = asyncio.create_task(let_go())
                async with asyncio.timeout(5):
                    got = await rename_for_caller(timed, alice, day, "Plan")
                await holds
            assert got == TOOK_TOO_LONG
            assert await _journaled(store_db, ws.tenant.id) == rows
            assert "team 2026-12-05" in titles(await read_for_caller(plain, alice, 20))
    finally:
        await owner.dispose()
        await store.dispose()


async def test_a_rename_whose_time_runs_out_between_statements_writes_nothing(
    store_db: DataDb,
) -> None:
    """Everything real but the call's clock, which moves by hand: alice's rename has 0.5 s of
    its call's time left when its change starts and waits for no lock, but its act takes
    0.6 s before it writes: the write is never sent, the rename is refused as too long, and
    the day keeps its title."""
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    try:
        ws, _ = await _stored_world(main, store, owner)
        real = _LateBuild(left_s=0.5).ports(DemoPorts(now=lambda: NOW))

        async def slow_rename(
            engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
        ) -> Receipt:
            slow = _Meanwhile(request.act, lambda: asyncio.sleep(0.6))
            return await real.run_change(engine, replace(request, act=slow))

        plain = runtime(main, store, DemoPorts(now=lambda: NOW))
        rt = runtime(main, store, replace(real, run_change=slow_rename))
        async with asking(main, ws, "alice", ALICES_DM, "s-alice"):
            alice = ws.auth("alice", "s-alice")
            day = days_by_title(await read_for_caller(plain, alice, 20))["team 2026-12-05"]
            rows = await _journaled(store_db, ws.tenant.id)
            assert await rename_for_caller(rt, alice, day, "Plan") == TOOK_TOO_LONG
            assert await _journaled(store_db, ws.tenant.id) == rows
            assert "team 2026-12-05" in titles(await read_for_caller(plain, alice, 20))
    finally:
        await owner.dispose()
        await store.dispose()


async def test_a_change_whose_time_is_spent_runs_no_statement(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """A rename or an undo given no time left is refused as too long at once: the runner
    sends the database nothing."""
    ws, store = await workspace(db_session), FakeStore()
    sent: list[str] = []

    def heard(*args: object) -> None:
        sent.append(str(args[2]))

    real = DemoPorts()

    async def spent_rename(
        engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt:
        event.listen(engine.sync_engine, "before_cursor_execute", heard)
        try:
            return await real.run_change(engine, replace(request, wait_s=0.0))
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", heard)

    async def spent_undo(
        engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
    ) -> Receipt:
        event.listen(engine.sync_engine, "before_cursor_execute", heard)
        try:
            return await real.undo_change(engine, replace(request, wait_s=-1.0))
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", heard)

    ports = replace(store.ports(), run_change=spent_rename, undo_change=spent_undo)
    rt = runtime(sessionmaker, data_engine, ports)
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        auth = ws.auth("bob", "s-bob")
        renamed = await rename_for_caller(rt, auth, str(uuid.uuid4()), "Mine")
        undone = await undo_for_caller(rt, auth, str(uuid.uuid4()))
    assert (renamed, undone, sent) == (TOOK_TOO_LONG, TOOK_TOO_LONG, [])


async def test_a_change_that_keeps_meeting_stale_reads_answers_as_a_missing_one(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """When the attempts run out, a rename answers as for a day that is not there and an undo
    as for a change that is not there; only a read says server history was changing. Each
    attempt builds the caller anew."""
    ws, store = await workspace(db_session), FakeStore(stale=[None] * ATTEMPTS)

    async def stale_rename(
        engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt:
        raise StaleRead("the directory moved")

    async def stale_undo(
        engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
    ) -> Receipt:
        raise StaleRead("the directory moved")

    ports = replace(store.ports(), run_change=stale_rename, undo_change=stale_undo)
    rt = runtime(sessionmaker, data_engine, ports)
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"):
        auth = ws.auth("bob", "s-bob")
        renamed = await rename_for_caller(rt, auth, str(uuid.uuid4()), "Mine")
        undone = await undo_for_caller(rt, auth, str(uuid.uuid4()))
        read = await read_for_caller(rt, auth)
    assert (renamed, undone, read) == (NOT_FOUND, NO_SUCH, MOVING)
    assert len(store.asked) == 3 * ATTEMPTS


async def test_the_demo_workspace_is_not_offered_without_a_data_store(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A feature that is on is usable or not offered: with no data store server history is not
    offered, by its registered requirement, whatever its switch says, and the server has no
    tool to offer."""
    base = {
        "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
        "features": {"server_history": "on"},
    }
    assert not deployment_on(Settings.model_validate(base), "server_history", "discord")
    store = {"data_store": {"url": "postgresql+asyncpg://data:p@localhost/d"}}
    assert deployment_on(Settings.model_validate(base | store), "server_history", "discord")
    bare = FastMCP("demo")
    register_demo_workspace_tools(
        bare,
        McpRuntime(
            session_factory=sessionmaker,
            client=AsyncAnthropic(api_key="test"),
            settings=SETTINGS,
            deployment_default=DeploymentDefault(),
        ),  # fmt: skip
    )
    for name in ("search_server_history", "rename_server_history_day", "undo_change"):
        assert await bare.get_tool(name) is None, name


async def linked_and_grouped(
    sessionmaker: async_sessionmaker[AsyncSession], ws: Workspace, name: str
) -> None:
    """``name`` linked to an account at an outside tool, and in the finance group of the
    workspace file's head, as main records them."""
    tenant_id, account_id = TenantId(ws.tenant.id), AccountId(ws.members[name].id)
    async with sessionmaker.begin() as db:
        made = await link_account(
            db, tenant_id, account_id, IdentityRef.parse(f"notes::u-{name}"), came_from="test"
        )
        assert isinstance(made, Link)
        written = await add_revision(
            db,
            NewRevision(
                tenant_id=tenant_id, revision=1, parent=None, body={},
                groups={"finance": [account_id]}, readers={}, people={}, digest="d",
                applied_by="test",
            ),
        )  # fmt: skip
        assert written


@dataclass(frozen=True)
class Origin:
    """Where a call comes from: the caller's platform ("" names none), who started its turn
    (None: an origin that records none), its thread, and whether it has a live turn at all (a
    coding client's call names none)."""

    platform: str
    started_by: TurnStarter | None
    thread: str | None = None
    turn: bool = True


def _not_built() -> dict[str, Origin]:
    """Each origin server history is not built for, from the code's kinds: every platform with
    every starter but a person on Discord; a Discord person's coding client, which names no
    live turn; a call that names no platform; and a private thread (its thread). A person
    asking in a Discord room, DM or public thread is the one origin built."""
    cases = {
        f"{platform}-{starter or 'unrecorded'}": Origin(platform, starter)
        for platform in get_args(OriginPlatform)
        for starter in (*get_args(TurnStarter), None)
        if (platform, starter) != ("discord", "person")
    }
    return cases | {
        "mcp_client": Origin("discord", "person", turn=False),
        "no_platform": Origin("", "person", turn=False),
        "private_thread": Origin("discord", "person", "399"),
    }


#: The answer to a call of a Server history tool off Discord: its feature runs on Discord only
#: (`FeatureSpec.platforms`), so the capability gate refuses it before the tool runs.
OFF_DISCORD = re.compile(
    r"Server history isn't available here, so \w+ can't run\. Nothing was done\."
)


NOT_BUILT = _not_built()


@pytest.mark.parametrize("path", sorted(NOT_BUILT))
async def test_each_origin_that_is_not_built_reads_nothing(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    path: str,
) -> None:
    """The same person in the same room reads the room's day from a Discord turn they started,
    and reads and renames nothing from an origin that is not built, nor undoes with no person,
    though they are linked to an outside account and in a group of the workspace's file. The
    audience is the real one, on a store that cannot be reached: an origin that is not built
    never gets as far as the store, and each call's receipt says ``refused``. Off Discord, where
    the feature does not run, the server refuses a call of Server history's tools in the
    feature's words before it runs (`test_server_history_listed`); called directly, as here,
    the tool's own check of the switch refuses it the same way, and its receipt says
    ``failed``. The Undo tool, not Server history's alone, answers as it does on Discord. A
    thread that is not public gets as far as the directory, which holds no room for it, and no
    further: never as far as asking whether the directory is current."""
    origin = NOT_BUILT[path]
    platform, started_by, thread = origin.platform, origin.started_by, origin.thread
    elsewhere = platform != "discord"
    ws, store = await workspace(db_session), FakeStore()
    await linked_and_grouped(sessionmaker, ws, "bob")
    nowhere = create_async_engine(
        "postgresql+asyncpg://nobody@127.0.0.1:1/none", poolclass=NullPool
    )
    ports = (
        store.ports()
        if thread
        else replace(store.ports(), build_audience=DemoPorts().build_audience)
    )
    rt = runtime(sessionmaker, nowhere, ports)
    built = runtime(sessionmaker, data_engine, store.ports())
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-built"):
        assert "general" in await read_for_caller(built, ws.auth("bob", "s-built"))

    # The Undo tool is built on every path a person asks from, for a published notebook
    # (`test_the_undo_tool_takes_down_a_read_only_notebook_for_its_maker_only`), so it reads
    # the store there; with no person it answers before the store, as the others do.
    nobody = started_by != "person" or not origin.turn
    undo = [NO_SUCH] if nobody else []
    expected = ["refused off Discord"] * 2 + undo if elsewhere else [NOTHING, NOTHING, *undo]
    settled = ["failed"] * 2 if elsewhere else ["refused"] * 2

    async def answer(call: Awaitable[str]) -> str:
        try:
            return await call
        except ToolError as refused:
            return "refused off Discord" if OFF_DISCORD.fullmatch(str(refused)) else str(refused)

    async def each_tool(auth: AuthIdentity) -> list[str]:
        number = str(uuid.uuid4())
        said = [
            await answer(read_for_caller(rt, auth)),
            await answer(rename_for_caller(rt, auth, number, "Mine")),
        ]
        return [*said, await answer(undo_for_caller(rt, auth, number))] if nobody else said

    async with AsyncExitStack() as turn:
        if origin.turn:
            await turn.enter_async_context(
                asking(sessionmaker, ws, "bob", GENERAL, "s-path", platform=platform,
                       started_by=started_by, thread=thread)
            )  # fmt: skip
        auth = ws.auth("bob", "s-path" if origin.turn else None, platform=platform)
        assert await each_tool(auth) == expected, path
    if thread:
        assert store.asked[-1] == AskedFrom("discord", GUILD, GENERAL, thread, "1002", False)
    assert len(store.reads) == 1, "only the built origin read"
    assert store.checked == []
    assert store.settled == settled + ["refused"] * len(undo), path
    await nowhere.dispose()


async def test_an_origin_in_another_workspace_reads_nothing(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """A live turn of another workspace, by a person of that workspace, however the session
    came to name it, reads nothing here and builds nothing."""
    ws, store = await workspace(db_session), FakeStore()
    other = await workspace(db_session, guild="300")
    async with asking(sessionmaker, other, "alice", TEAM, "s-other") as theirs:

        async def elsewhere(runtime: McpRuntime, auth: AuthIdentity) -> TurnOriginRow | None:
            return theirs

        rt = runtime(sessionmaker, data_engine, replace(store.ports(), session_origin=elsewhere))
        assert await read_for_caller(rt, ws.auth("alice", "s-other")) == NOTHING
    assert store.asked == []


class _SeedAuth(Middleware):
    def __init__(self, auth: AuthIdentity) -> None:
        self.auth = auth

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self.auth, serializable=False)
        return await call_next(context)


async def test_the_model_cannot_name_who_asks_or_where(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
) -> None:
    """The read takes only how many days to show, the words to look for and the period, the
    rename only the day and its title, the undo only the change's number: an argument that
    names a person, a room, a workspace or a change's maker is refused, and each call is the
    asker's own."""
    ws, store = await workspace(db_session), FakeStore()
    mcp = FastMCP("demo")
    register_demo_workspace_tools(mcp, runtime(sessionmaker, data_engine, store.ports()))
    takes = {
        "search_server_history": {"limit": 5, "query": "team", "since": None, "until": None},
        "rename_server_history_day": {"day": str(uuid.uuid4()), "title": "Mine"},
        "undo_change": {"change": str(uuid.uuid4())},
    }
    for name, arguments in takes.items():
        tool = await mcp.get_tool(name)
        assert tool is not None and set(tool.parameters["properties"]) == set(arguments), name
    mcp.add_middleware(_SeedAuth(ws.auth("bob", "s-bob")))
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"), Client(mcp) as client:
        plain = await client.call_tool("search_server_history", {"limit": 5})
        assert titles(str(plain.data)) == ["general 2026-12-05"]
        searched = await client.call_tool("search_server_history", {"query": "in team"})
        assert searched.data == NO_MATCH, "bob does not read team"
        for claim in ({"user_id": "1001"}, {"channel_id": TEAM}, {"tenant_id": str(uuid.uuid4())},
                      {"guild": "200", "person": "alice"}, {"maker": "alice"}):  # fmt: skip
            for name, arguments in takes.items():
                with pytest.raises(ToolError):
                    await client.call_tool(name, {**arguments, **claim})
    assert {a.user_id for a in store.asked} == {"1002"}


def _host_harness(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The notebook host's own test harness, loaded by path: the real admin routes and proxy
    in process, with a stub for marimo and no jail."""
    monkeypatch.setenv("DAIMON_NOTEBOOK__ADMIN_SECRET", HOST_SECRET)
    path = Path(__file__).parents[4] / "apps/notebook-host/tests/test_publication.py"
    spec = importlib.util.spec_from_file_location("notebook_host_publication_harness", path)
    assert spec is not None and spec.loader is not None
    harness = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, harness)
    spec.loader.exec_module(harness)
    return harness


class _Kept:
    """The host's in-process client, as `async with httpx.AsyncClient()` yields it, left open
    for the rest of the test."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def __aenter__(self) -> httpx.AsyncClient:
        return self._client

    async def __aexit__(self, *_: object) -> None:
        return None


@dataclass
class OnHost:
    """Two people of the stored world, Daimon's tools on a real store login with a seeded
    identity, and the notebook host's routes in process."""

    ws: Workspace
    rt: McpRuntime
    main: async_sessionmaker[AsyncSession]
    store: AsyncEngine
    host: Any
    harness: Any
    servers: dict[int, tuple[FastMCP, _SeedAuth]] = field(default_factory=dict)
    """Daimon's tools on each runtime, built once: the call's person is set per call."""

    async def call(self, person: str, session: str | None, tool: str, **args: object) -> Any:
        return await self.call_as(self.ws.auth(person, session), tool, **args)

    async def call_as(self, auth: AuthIdentity, tool: str, **args: object) -> Any:
        if (built := self.servers.get(id(self.rt))) is None:
            mcp, seed = FastMCP("on-host"), _SeedAuth(auth)
            register_notebook_tools(mcp, self.rt)
            register_demo_workspace_tools(mcp, self.rt)
            register_publish_tools(mcp, self.rt)
            mcp.add_middleware(seed)
            built = self.servers[id(self.rt)] = (mcp, seed)
        mcp, built[1].auth = built[0], auth
        async with Client(mcp) as client:
            return (await client.call_tool(tool, args)).data

    async def journal_rows(self) -> int:
        """The workspace's journal rows, read as the store reads them: main sees none."""
        async with self.store.connect() as conn:
            await scope(conn, TenantId(self.ws.tenant.id))
            found = await conn.execute(text("SELECT count(*) FROM public.change_journal"))
            return found.scalar_one()

    async def upload(self, minted: dict[str, Any], source: bytes) -> int:
        token = minted["upload_url"].rsplit("/upload/", 1)[1]
        return (await self.host.client.put(f"/upload/{token}", content=source)).status_code


async def _report_published(**_: object) -> SimpleNamespace:
    """A report published: Daimon's report page is not what this test is about."""
    return SimpleNamespace(upload_url="http://reports/upload/t", links={"Ana": "http://r/a"})


@asynccontextmanager
async def on_host(
    store_db: DataDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[OnHost]:
    harness = _host_harness(monkeypatch)
    host = harness.make_host(tmp_path, monkeypatch)
    fake = SimpleNamespace(AsyncClient=lambda: _Kept(host.client))
    monkeypatch.setattr(notebook_undo, "httpx", fake)
    # Daimon's own delete reaches the same host (its client is a default argument).
    deletes = vars(notebook_tools)["_delete_notebook_impl"].__kwdefaults__
    monkeypatch.setitem(deletes, "client_factory", lambda: _Kept(host.client))
    owner = store_db.engine(store_db.template.migrate_role)
    store = store_db.engine()
    main = async_sessionmaker(owner, expire_on_commit=False)
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
            "mcp": {"jwt_secret": "report-signing-key-for-tests-only-32b"},
            "report_host": {"host_url": "http://reports", "admin_secret": "r"},
            "notebook": {
                "host_url": "http://host", "admin_secret": HOST_SECRET, "allow_editable": True
            },
        }
    )  # fmt: skip
    try:
        ws, _ = await _stored_world(main, store, owner)
        rt = replace(runtime(main, store, DemoPorts(now=lambda: NOW)), settings=settings)
        async with (
            asking(main, ws, "bob", GENERAL, "s-bob"),
            asking(main, ws, "alice", ALICES_DM, "s-alice"),
        ):
            yield OnHost(ws, rt, main, store, host, harness)
    finally:
        await host.client.aclose()
        await owner.dispose()
        await store.dispose()


async def test_on_the_real_host_undo_takes_down_only_the_version_its_publish_made(
    store_db: DataDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """bob publishes read-only and uploads, with server history off. alice's Undo of it, a
    malformed number and a call with no live turn get the one refusal, and the host keeps it.
    bob publishes the same name again: the first publish's Undo finds a different version and
    leaves it; the second's takes it down. So too when he deletes it through Daimon and
    publishes again. A link made and never used is "none there", and the upload that comes
    after it is taken down by the next Undo."""
    async with on_host(store_db, tmp_path, monkeypatch) as w:
        first = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="nb")
        assert first["undo_note"] == UNDO_NOTE
        name = first["slug"]
        assert await w.upload(first, w.harness.J) == 200
        refused = [
            await w.call("alice", "s-alice", "undo_change", change=first["change"]),
            await w.call("bob", "s-bob", "undo_change", change="nope"),
            await w.call("bob", None, "undo_change", change=first["change"]),
        ]
        assert refused == [NO_SUCH] * 3 and w.host.source(name) == w.harness.J
        second = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="nb")
        assert second["slug"] == name and await w.upload(second, w.harness.K) == 200
        older = await w.call("bob", "s-bob", "undo_change", change=first["change"])
        assert older == take_down.WORDS["other"] and w.host.source(name) == w.harness.K
        newer = await w.call("bob", "s-bob", "undo_change", change=second["change"])
        assert newer == take_down.WORDS["removed"] and w.host.source(name) is None

        ghost = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="ghost")
        none = await w.call("bob", "s-bob", "undo_change", change=ghost["change"])
        assert none == take_down.WORDS["none"]
        assert await w.upload(ghost, w.harness.L) == 200
        later = await w.call("bob", "s-bob", "undo_change", change=ghost["change"])
        assert later == take_down.WORDS["removed"] and w.host.source(ghost["slug"]) is None

        made = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="dr")
        assert await w.upload(made, w.harness.J) == 200
        gone = await w.call("bob", "s-bob", "delete_notebook", slug="dr")
        assert gone["deleted"] is True
        remade = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="dr")
        assert remade["slug"] == made["slug"] and await w.upload(remade, w.harness.K) == 200
        old = await w.call("bob", "s-bob", "undo_change", change=made["change"])
        assert old == take_down.WORDS["other"] and w.host.source(made["slug"]) == w.harness.K
        new = await w.call("bob", "s-bob", "undo_change", change=remade["change"])
        assert new == take_down.WORDS["removed"] and w.host.source(made["slug"]) is None

        # What each publish of bob's adds: a read-only notebook, scratch for a given lifetime
        # or a blog, gets a row, its change and the Undo words, and without a data store none
        # of them. The editable one says it has no Undo either way; an attachment or a report
        # adds nothing.
        monkeypatch.setattr(publish_tools, "publish_report", _report_published)
        kinds: list[tuple[str, dict[str, object], str | None]] = [
            ("create_notebook_upload_url", {"slug": "s7", "ttl_days": 7}, UNDO_NOTE),
            ("create_notebook_upload_url", {"slug": "blog", "permanent": True}, UNDO_NOTE),
            ("create_notebook_upload_url", {"slug": "ed", "editable": True}, EDITABLE_NOTE),
            ("create_attachment_upload_url", {"slug": "s7", "name": "d.csv"}, None),
            ("publish", {"what": "report", "slug": "q3", "title": "Q3", "cap_usd": 1.0,
                         "recipients": [{"name": "Ana", "label": "ana"}]}, None),
        ]  # fmt: skip
        stored = w.rt
        for store in (True, False):
            w.rt = stored if store else replace(stored, data_engine=None)
            for tool, args, note in kinds:
                rows = await w.journal_rows()
                made = await w.call("bob", "s-bob", tool, **args)
                undoable = store and note == UNDO_NOTE
                assert await w.journal_rows() == rows + undoable, (store, tool, args)
                said = note if undoable or note == EDITABLE_NOTE else None
                assert ("change" in made, made.get("undo_note")) == (undoable, said), (store, args)
        w.rt = stored

        # A routine's or a key's publish is as before Undo, with a data store or without: no
        # row, no change, no Undo words.
        rows = await w.journal_rows()
        starters: list[tuple[Literal["routine", "key"], bool]] = [
            ("routine", True),
            ("key", True),
            ("routine", False),
        ]
        for starter, store in starters:
            w.rt = stored if store else replace(stored, data_engine=None)
            async with asking(w.main, w.ws, "bob", GENERAL, starter, started_by=starter):
                for editable in (False, True):
                    made = await w.call(
                        "bob", starter, "create_notebook_upload_url", slug="r", editable=editable
                    )
                    assert "change" not in made and "undo_note" not in made, (starter, editable)
        w.rt = stored
        assert await w.journal_rows() == rows

        # The call's one deadline covers finding the change: a journal that does not answer
        # by then ends the call with the undo's one answer, and its one receipt says failed.
        w.rt = replace(w.rt, demo=replace(w.rt.demo, call_deadline_s=0.3))
        again = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="late")
        owner, tenant_id = w.main.kw["bind"], TenantId(w.ws.tenant.id)
        kept = len(await stored_receipts(owner, tenant_id))
        async with w.main.begin() as locked:
            await locked.execute(text("LOCK TABLE public.change_journal IN ACCESS EXCLUSIVE MODE"))
            with anyio.fail_after(5):
                late = await w.call("bob", "s-bob", "undo_change", change=again["change"])
        assert late == NO_SUCH
        left = (await stored_receipts(owner, tenant_id))[kept:]
        assert [(r.tool, r.outcome) for r in left] == [(UNDO_TOOL, "failed")]
    # Nothing hides or refuses the Undo tool where server history is off.
    off = gated_tools(("server_history",))
    assert "undo_change" not in off and "rename_server_history_day" in off
    assert server_gate_key("undo_change") is None


async def test_on_the_real_host_the_scheduler_finishes_an_undo_and_tells_the_chat(
    store_db: DataDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The host is out when bob asks: the Undo says it will keep trying and tell him in the
    chat. Asked by bob signed in from a coding client, which has no chat, it says only that it
    will keep trying. The scheduler's pass sends both again to the real host, which takes them
    down, and one wake tells bob's thread, however many passes run."""
    async with on_host(store_db, tmp_path, monkeypatch) as w:
        minted = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="nb")
        assert await w.upload(minted, w.harness.J) == 200

        def out(_: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("the host is out")

        down = SimpleNamespace(AsyncClient=lambda: _MockClient(out))
        monkeypatch.setattr(notebook_undo, "httpx", down)
        said = await w.call("bob", "s-bob", "undo_change", change=minted["change"])
        assert said == take_down.UNRESOLVED_IN_CHAT and w.host.source(minted["slug"]) is not None
        coding = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="mcp")
        assert await w.upload(coding, w.harness.K) == 200
        signed_in = replace(w.ws.auth("bob", None), signed_in_person=True)
        said = await w.call_as(signed_in, "undo_change", change=coding["change"])
        assert said == take_down.UNRESOLVED, "bob's own, with no chat to tell"

        later = datetime.now(UTC) + 2 * take_down.LEASE
        io = take_down.Io(
            take_down.host_sender(HttpUrl("http://host"), SecretStr(HOST_SECRET), w.host.client),
            take_down.chat_teller(w.main, now=lambda: later),
        )
        for _ in range(2):
            await take_down.redrive(
                w.store, [TenantId(w.ws.tenant.id)], now=lambda: later, io=io,
                deadline=asyncio.get_running_loop().time() + take_down.PASS_BUDGET,
            )  # fmt: skip
        assert w.host.source(minted["slug"]) is None and w.host.source(coding["slug"]) is None
        async with w.main() as session:
            rows = await session.execute(
                text(
                    "SELECT reason, thread_id, requested_work FROM task_continuations "
                    "WHERE tenant_id = :t"
                ),
                {"t": w.ws.tenant.id},
            )
            [(reason, thread, work)] = rows.all()
        assert (reason, thread) == ("job_finished", GENERAL)
        assert take_down.WORDS["removed"] in work


async def test_a_take_down_keeps_its_own_answer_when_its_receipt_cannot_be_written(
    store_db: DataDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A notebook's take-down shows no stored content, so its receipt is best effort. With
    every receipt failing, bob's Undo that took his notebook down says so, and one made while
    the host is out says it is not confirmed yet; neither says nothing was recorded. Each
    receipt that failed is logged by its type, and none is kept."""
    async with on_host(store_db, tmp_path, monkeypatch) as w:
        done = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="nb")
        assert await w.upload(done, w.harness.J) == 200
        held = await w.call("bob", "s-bob", "create_notebook_upload_url", slug="out")
        assert await w.upload(held, w.harness.K) == 200
        owner, tenant_id = w.main.kw["bind"], TenantId(w.ws.tenant.id)
        kept = len(await stored_receipts(owner, tenant_id))

        def out(_: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("the host is out")

        async with receipts_fail(owner):
            with capture_logs() as logs:
                removed = await w.call("bob", "s-bob", "undo_change", change=done["change"])
                monkeypatch.setattr(
                    notebook_undo, "httpx", SimpleNamespace(AsyncClient=lambda: _MockClient(out))
                )
                unconfirmed = await w.call("bob", "s-bob", "undo_change", change=held["change"])
        left = (await stored_receipts(owner, tenant_id))[kept:]
    assert removed == take_down.WORDS["removed"] and w.host.source(done["slug"]) is None
    assert unconfirmed == take_down.UNRESOLVED_IN_CHAT
    assert w.host.source(held["slug"]) is not None
    failed = [
        (line["tool"], line["error_type"], line["log_level"])
        for line in logs
        if line["event"] == "read_receipt_not_written"
    ]
    assert failed == [(UNDO_TOOL, "ReceiptNotWritten", "warning")] * 2 and left == []


async def test_a_session_begun_before_undo_publishes_and_undoes_after_its_next_message(
    store_db: DataDb, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before notebooks could be undone, the Undo tool was server history's, so a session begun
    with server history off ran with it turned off. Its next message replaces the session's
    tools through the real reconciliation; then, calling only the tools that session has on,
    bob publishes on the real host and undoes it."""
    monkeypatch.setattr(
        session_update_ops, "resolve_hidden_mcp_server_names", AsyncMock(return_value=frozenset())
    )

    @dataclass(frozen=True)
    class BeforeUndo(SessionToolset):
        @property
        def hidden_daimon_tools(self) -> frozenset[str]:
            return super().hidden_daimon_tools | {"undo_change"}

    toolset: list[dict[str, Any]] = [
        {
            "type": "mcp_toolset", "mcp_server_name": "daimon-mcp", "configs": [],
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        }
    ]  # fmt: skip
    state = FakeSessionsState(ma=FakeMAState())
    state.ma.agents["ag"] = ma_agent_payload(id="ag", tools=toolset)
    sent: list[dict[str, Any]] = []

    def capture(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.count("/") == 3:
            sent.append(json.loads(request.content))
        raise NotHandled

    client = build_fake_anthropic(
        combine_handlers(capture, make_fake_sessions_handler(state), make_fake_ma_handler(state.ma))
    )
    created = await client.beta.sessions.create(agent="ag", environment_id="env")
    agent = ma_agent(id="ag", tools=toolset)
    demo_off = SessionToolset(off_capabilities=frozenset({"server_history"}))
    hidden = BeforeUndo(off_capabilities=demo_off.off_capabilities)
    before = session_tools(
        agent, frozenset(), tool_safety=OPEN_TOOL_SAFETY, public_url=None, toolset=hidden
    )
    recorded = snapshot_from_created_session(
        created, env_sha256=None, env_file_id=None, repo_token_issued_at=None, vault_id=None,
        sent_skills=created.agent.skills,
    ).model_copy(update={"tools_sha256": hash_tools(before)})  # fmt: skip
    desired = desired_snapshot(
        agent, hidden_mcp_server_names=frozenset(), environment_id="env", env_sha256=None,
        repo_url=None, repo_branch=None, memory_store_id=None, vault_id=None,
        tool_safety=OPEN_TOOL_SAFETY, toolset=demo_off,
    )  # fmt: skip
    decision = decide_session_compatibility(
        recorded=recorded, desired=desired, capabilities=DEFAULT_MA_CAPABILITIES, now=NOW
    )
    assert isinstance(decision, UpdateInPlace) and ReplaceToolsAndMcpServers() in decision.ops
    result = await apply_update_ops(
        client, MagicMock(), ops=(ReplaceToolsAndMcpServers(),), session_id=created.id,
        recorded=recorded, agent=agent, tenant_id=uuid.uuid4(), agent_uuid=uuid.uuid4(),
        account_id=uuid.uuid4(), mcp=McpSettings(), tool_safety=OPEN_TOOL_SAFETY, fernet=None,
        github_fallback_pat=None, github_app_id=None, github_app_private_key=None,
        toolset=demo_off, now=NOW,
    )  # fmt: skip
    assert isinstance(result, AppliedOps)
    again = decide_session_compatibility(
        recorded=result.snapshot, desired=desired, capabilities=DEFAULT_MA_CAPABILITIES, now=NOW
    )
    assert isinstance(again, ReuseAsIs)
    [daimon] = [
        tool for body in sent if "agent" in body for tool in body["agent"]["tools"]
        if tool.get("mcp_server_name") == "daimon-mcp"
    ]  # fmt: skip
    off = {c["name"] for c in daimon["configs"] if c.get("enabled") is False}
    assert {"search_server_history", "rename_server_history_day"} <= off

    async with on_host(store_db, tmp_path, monkeypatch) as w:

        async def in_session(tool: str, **args: object) -> Any:
            assert tool not in off, f"the session has {tool} off"
            return await w.call("bob", "s-bob", tool, **args)

        minted = await in_session("create_notebook_upload_url", slug="nb")
        assert await w.upload(minted, w.harness.J) == 200
        said = await in_session("undo_change", change=minted["change"])
        assert said == take_down.WORDS["removed"] and w.host.source(minted["slug"]) is None


def copied_content_tools() -> set[str]:
    """The tools of every feature that needs the data store: what reads copied content."""
    return {
        tool
        for key, spec in FEATURES.items()
        if "data_store" in spec.requires
        for tool in CAPABILITY_TOOLS.get(key, frozenset())
    }


async def test_each_tool_that_reads_copied_content_is_bounded(
    sessionmaker: async_sessionmaker[AsyncSession], data_engine: AsyncEngine
) -> None:
    """Every tool of a feature that needs the data store, found from the feature registry, is
    registered through the boundary that keeps its errors from the MCP library."""
    mcp = FastMCP("demo")
    register_demo_workspace_tools(mcp, runtime(sessionmaker, data_engine, FakeStore().ports()))
    names = copied_content_tools()
    assert names, "the registry names server history's tools"
    for name in sorted(names):
        tool = await mcp.get_tool(name)
        assert isinstance(tool, FunctionTool), name
        assert tool.fn in BOUNDED, f"{name} is not registered through copied_content_tool"


async def test_a_tool_that_fails_reaches_the_library_as_fixed_words_alone(
    db_session: AsyncSession,
    sessionmaker: async_sessionmaker[AsyncSession],
    data_engine: AsyncEngine,
    production_log: Callable[[], str],
) -> None:
    """Each server history tool, called through MCP, failing with copied words in the error and its
    cause: the agent gets fixed words, and production's log, FastMCP's lines included, holds
    the error's type and never the words."""
    planted = "planted private words"
    ws, store = await workspace(db_session), FakeStore()

    async def fails(*args: object, **kwargs: object) -> AudienceContext | None:
        raise RuntimeError(planted) from ValueError(planted)

    mcp = FastMCP("demo")
    rt = runtime(sessionmaker, data_engine, replace(store.ports(), build_audience=fails))
    register_demo_workspace_tools(mcp, rt)
    mcp.add_middleware(_SeedAuth(ws.auth("bob", "s-bob")))
    calls = {
        "search_server_history": {"limit": 5},
        "rename_server_history_day": {"day": str(uuid.uuid4()), "title": "Mine"},
        "undo_change": {"change": str(uuid.uuid4())},
    }
    async with asking(sessionmaker, ws, "bob", GENERAL, "s-bob"), Client(mcp) as client:
        for name, arguments in calls.items():
            with pytest.raises(ToolError) as said:
                await client.call_tool(name, arguments)
            assert str(said.value) == FAILED, name
    out = production_log()
    assert planted not in out
    assert out.count('"event": "mcp.copied_content_tool_failed"') == len(calls)
    assert "Error calling tool" in out, "FastMCP's own line is in what was read"
