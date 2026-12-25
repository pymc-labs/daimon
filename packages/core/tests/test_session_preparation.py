"""What a bind does to a caller's session when their configuration moved.

Integration tests drive the real `prepare_session_for_turn` against real Postgres and
the stateful MA sessions fake, with `turn.prepare`'s own primitives injected —
the same wiring `bind_session` builds. Nothing is stubbed at a seam daimon owns.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from anthropic import AsyncAnthropic, NotFoundError
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsAnthropicSkill,
    BetaManagedAgentsCustomSkill,
    BetaManagedAgentsMCPServerURLDefinition,
)
from anthropic.types.beta.beta_managed_agents_custom_tool import BetaManagedAgentsCustomTool
from anthropic.types.beta.beta_managed_agents_custom_tool_input_schema import (
    BetaManagedAgentsCustomToolInputSchema,
)
from anthropic.types.beta.session_create_params import Resource
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools._ctx import _admission_recheck
from daimon.adapters.mcp.tools.agent_chat import _continue_turn_impl
from daimon.core._models import TenantLedger, UsageEvent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpIdentitySettings, McpSettings
from daimon.core.credential_env import assemble_env_bytes
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.service import set_workspace_feature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import ChannelScopeRef, ResolvedConfig
from daimon.core.session_preparation import (
    PreparationBusy,
    PreparationDeferred,
    PreparationFailure,
    PreparedReplacement,
    SessionOps,
    prepare_session_for_turn,
)
from daimon.core.session_snapshot import hash_env_bytes, hash_mcp_servers, hash_tools
from daimon.core.skills.unresolved import SkillUnavailable
from daimon.core.stores import usage_events
from daimon.core.stores.access_policy import lock_access_policy, set_access_policy
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.agent_memory_stores import (
    get_memory_store_id,
    get_personal_memory_store_id,
    insert_memory_store,
)
from daimon.core.stores.channel_skills import add_channel_skill
from daimon.core.stores.domain import AccountRow, Role, TenantRow, ThreadSessionRow
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.core.stores.thread_session_lineage import request_fresh_start
from daimon.core.stores.thread_sessions import (
    clear_active_turn,
    create_thread_session,
    get_live_thread_session,
    get_thread_session_by_id,
    mark_turn_active,
    mark_workspace_fresh_start,
    record_session_seals,
    set_pending_unsaved_work,
    update_mutable_fingerprint,
)
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, ToolSafetyPolicy, has_confirmation_gate
from daimon.core.turn.admission import Admission
from daimon.core.turn.carry_over import thread_predecessor
from daimon.core.turn.ceiling import TURN_CEILING_S
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import SessionAgentMismatch, SessionBusyError
from daimon.core.turn.outcomes import TurnObservation
from daimon.core.turn.prepare import (
    ContinuityOutcome,
    PreparedTurn,
    ReceiverOffer,
    ReceiverOffers,
    bind_recorder,
    create_fresh_session,
    room_space_for_turn,
)
from daimon.core.turn_hold import TurnHold
from daimon.core.usage_sweep import settle_stamped_session
from daimon.testing.builders import admit_chat, new_agent_file, new_thread_session, plain_turn_deps
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.membership import FixtureMembershipResolver
from daimon.testing.turn_fakes import run_prepared
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore
from mux.state.store import released_successor
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    make_fake_ma_handler,
    make_fake_memory_store_handler,
    not_found_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_model_usage
from sqlalchemy import Connection, event, select, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import QueuePool
from structlog.testing import capture_logs

_binding = partial(
    create_binding,
    platform="discord",
    thread_id="thread-1",
    responder_ma_agent_id="ag_successor",
    responder_name="research-bot",
    kind="handoff",
)


_prepared_replacement = partial(
    PreparedReplacement, extra_resources=(), transfer_file_id=None, transfer_kind="transcript"
)


_NOW = datetime(2026, 9, 13, 12, 0, tzinfo=UTC)
_AGENT_ID = "ag_prep"
_ENV_ID = "env_prep"
_MODEL = "claude-sonnet-4-6"


def _agent(
    *,
    agent_id: str = _AGENT_ID,
    model_id: str = _MODEL,
    tools: list[BetaManagedAgentsCustomTool] | None = None,
) -> BetaManagedAgentsAgent:
    return ma_agent(
        id=agent_id,
        name="daimon",
        model=model_id,
        tools=list(tools) if tools else [],
        created_at=_NOW,
    )


def _admission(
    *,
    account: AccountRow,
    agent: BetaManagedAgentsAgent | None = None,
    thread_binding_id: uuid.UUID | None = None,
) -> Admission:
    return Admission(
        account_id=account.id,
        agent=agent if agent is not None else _agent(),
        environment=ma_environment(id=_ENV_ID, name="default", created_at=_NOW.isoformat()),
        config=ResolvedConfig(
            agent_name="daimon", environment_name="default", thread_binding_id=thread_binding_id
        ),
    )


def _register(state: FakeSessionsState, agent: BetaManagedAgentsAgent) -> None:
    """Mirror an agent into the fake's store, so a created session freezes it."""
    state.ma.agents[agent.id] = {
        "id": agent.id,
        "type": "agent",
        "name": agent.name,
        "version": agent.version,
        "model": {"id": agent.model.id},
        "system": agent.system,
        "description": None,
        "metadata": dict(agent.metadata or {}),
        "mcp_servers": [server.model_dump(mode="json") for server in agent.mcp_servers],
        "tools": [tool.model_dump(mode="json") for tool in agent.tools],
        "skills": [],
        "created_at": _NOW.isoformat(),
        "updated_at": _NOW.isoformat(),
    }


class _Transport:
    """The MA surface a bind touches, with every request path recorded."""

    def __init__(self) -> None:
        self.state = FakeSessionsState(ma=FakeMAState())
        self.calls: list[tuple[str, str]] = []
        self.updates: list[dict[str, Any]] = []
        self.fail_session_create = False
        self.fail_message = "boom"
        # A skill id the provider refuses to resolve on any create that sends it.
        self.refuse_skill: str | None = None
        self.fail_shared_memory_create = False
        self.retrieve_error: int | None = None
        # Extra transport handlers, tried after the recorder and before the stock fakes.
        self.extra_handlers: list[Any] = []
        self.before_request = None
        _register(self.state, _agent())

    @property
    def creates(self) -> int:
        return sum(1 for method, path in self.calls if (method, path) == ("POST", "/v1/sessions"))

    def paths(self, method: str, fragment: str) -> list[str]:
        return [p for m, p in self.calls if m == method and fragment in p]

    def client(self) -> AsyncAnthropic:
        def _record(request: httpx.Request) -> httpx.Response:
            self.calls.append((request.method, request.url.path))
            path = request.url.path
            if (
                self.retrieve_error is not None
                and request.method == "GET"
                and path in {f"/v1/sessions/{sid}" for sid in self.state.sessions}
            ):
                return httpx.Response(
                    self.retrieve_error,
                    json={
                        "type": "error",
                        "error": {"type": "api_error", "message": "unavailable"},
                    },
                )
            if (
                request.method == "POST"
                and path.startswith("/v1/sessions/")
                and path.count("/") == 3
            ):
                self.updates.append(json.loads(request.content))
            if (
                self.fail_shared_memory_create
                and (request.method, path) == ("POST", "/v1/memory_stores")
                and not json.loads(request.content)["name"].startswith("personal ")
            ):
                return httpx.Response(
                    400,
                    json={
                        "type": "error",
                        "error": {"type": "invalid_request_error", "message": "outage"},
                    },
                )
            if self.refuse_skill is not None and (request.method, path) == ("POST", "/v1/sessions"):
                agent = json.loads(request.content)["agent"]
                sent = agent.get("skills", []) if isinstance(agent, dict) else []
                if any(skill["skill_id"] == self.refuse_skill for skill in sent):
                    return httpx.Response(
                        400,
                        json={
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "Could not resolve one or more skills: "
                                f'skill "{self.refuse_skill}"',
                            },
                        },
                    )
            if self.fail_session_create and (request.method, request.url.path) == (
                "POST",
                "/v1/sessions",
            ):
                # 400, not 500: the SDK retries 5xx, and this test counts
                # preparation attempts, not HTTP attempts.
                return httpx.Response(
                    400,
                    json={
                        "type": "error",
                        "error": {
                            "type": "invalid_request_error",
                            "message": self.fail_message,
                        },
                    },
                )
            raise NotHandled

        handle = combine_handlers(
            _record,
            *self.extra_handlers,
            make_fake_sessions_handler(self.state),
            make_fake_memory_store_handler(),
            make_fake_ma_handler(self.state.ma),
        )
        before_request = self.before_request
        if before_request is None:
            return build_fake_anthropic(handle)

        async def observed(request):
            await before_request(request)
            return handle(request)

        return build_fake_anthropic(observed)


async def _settle_every_session(
    deps: TurnDeps, transport: Any, sessionmaker: async_sessionmaker[AsyncSession]
) -> int:
    """Settle every session the fake holds by its stamps; the calls debited."""
    debited = 0
    for session in list(transport.state.sessions.values()):
        result = await settle_stamped_session(
            deps.anthropic, sessionmaker, session, markup=Decimal("1"), max_pages=None
        )
        debited += result.debited if result is not None else 0
    return debited


def _deps(sessionmaker: async_sessionmaker[AsyncSession], transport: _Transport) -> TurnDeps:
    return plain_turn_deps(
        transport.client(), sessionmaker, membership_resolver=FixtureMembershipResolver("user-1")
    )


_PUBLIC_URL = "https://daimon.example/mcp"


def _gated_deps(sessionmaker: async_sessionmaker[AsyncSession], transport: _Transport) -> TurnDeps:
    """A deployment with tool safety on and its own MCP server, as production runs it."""
    return replace(
        _deps(sessionmaker, transport),
        mcp=McpSettings(public_url=_PUBLIC_URL),  # pyright: ignore[reportArgumentType]
        public_url=_PUBLIC_URL,
        tool_safety=ToolSafetyPolicy(enabled=True),
    )


def _toolset(server: str, *configs: str) -> dict[str, Any]:
    allow = {"type": "always_allow"}
    return {
        "type": "mcp_toolset",
        "mcp_server_name": server,
        "default_config": {"enabled": True, "permission_policy": allow},
        "configs": [
            {"name": name, "enabled": True, "permission_policy": allow} for name in configs
        ],
    }


def _agent_with_servers(*extra: BetaManagedAgentsCustomTool) -> BetaManagedAgentsAgent:
    """Daimon's own server and a third-party one, both stored `always_allow` on the agent."""
    return ma_agent(
        id=_AGENT_ID,
        name="daimon",
        model=_MODEL,
        created_at=_NOW,
        mcp_servers=[
            {"type": "url", "name": "daimon-mcp", "url": _PUBLIC_URL},
            {"type": "url", "name": "linear", "url": "https://linear.example/mcp"},
        ],
        tools=[_toolset("daimon-mcp"), _toolset("linear", "create_issue"), *extra],
    )


def _gate(tools: list[dict[str, Any]]) -> tuple[bool, str, list[str]]:
    """Whether add_skill asks, and the third-party toolset's default and per-tool policies."""
    linear = next(tool for tool in tools if tool.get("mcp_server_name") == "linear")
    return (
        has_confirmation_gate(tools, tool_name="add_skill"),
        linear["default_config"]["permission_policy"]["type"],
        [config["permission_policy"]["type"] for config in linear["configs"]],
    )


def _session_gate(transport: _Transport, session_id: str) -> tuple[bool, str, list[str]]:
    agent = transport.state.sessions[session_id].agent
    return _gate([tool.model_dump(mode="json") for tool in agent.tools])


_GATED = (True, "always_ask", ["always_ask"])


async def test_a_tool_safety_session_is_not_drifted_on_its_next_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The bind compares the session against the arrays create_session sent, gated."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    agent = _agent_with_servers()
    _register(transport.state, agent)
    deps = _gated_deps(db_session_factory, transport)

    first = await _prepare(
        deps, _admission(account=account, agent=agent), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    assert _session_gate(transport, first.ma_session_id) == _GATED, (
        "the created session asks before add_skill and before a third-party write"
    )

    second = await _prepare(
        deps, _admission(account=account, agent=agent), tenant=tenant, account=account
    )

    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id
    assert second.continuity == ContinuityOutcome(), "an unchanged agent is not a tools change"
    assert transport.updates == [], "and nothing writes the agent's always_allow over the session"
    assert _session_gate(transport, first.ma_session_id) == _GATED


async def test_an_in_place_tools_update_keeps_the_tool_safety_gate(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A real tools change is pushed gated, then reads as current on the turn after."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    _register(transport.state, _agent_with_servers())
    deps = _gated_deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        _admission(account=account, agent=_agent_with_servers()),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)

    search = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    changed = _agent_with_servers(search)
    _register(transport.state, changed)
    second = await _prepare(
        deps, _admission(account=account, agent=changed), tenant=tenant, account=account
    )

    assert isinstance(second, PreparedTurn)
    assert second.continuity.applied == ("tools",)
    assert [_gate(update["agent"]["tools"]) for update in transport.updates] == [_GATED], (
        "the update carries add_skill's always_ask and the third-party toolset's"
    )
    third = await _prepare(
        deps, _admission(account=account, agent=changed), tenant=tenant, account=account
    )
    assert isinstance(third, PreparedTurn)
    assert third.continuity == ContinuityOutcome(), "the recorded tools are the gated ones"
    assert len(transport.updates) == 1, "so the update is not repeated every turn"


_OPS = SessionOps(
    read_live_row=get_live_thread_session,
    create_fresh=create_fresh_session,
    bind_record=bind_recorder,
)


async def _prepare(
    deps: TurnDeps,
    admission: Admission,
    *,
    tenant: TenantRow,
    account: AccountRow,
    thread_id: str = "thread-1",
    transfer: Any = None,
    now: datetime = _NOW,
    receiver_offer: ReceiverOffer | None = None,
    space_binding: str | None = None,
) -> PreparedTurn | PreparationDeferred | PreparationBusy | PreparationFailure:
    if space_binding is not None:
        from daimon.core.session_preparation import (
            _prepare_session_for_turn_locked,  # pyright: ignore[reportPrivateUsage]
        )

        prepare = _prepare_session_for_turn_locked
    else:
        prepare = prepare_session_for_turn
    return await prepare(
        deps,
        admission,
        ops=_OPS,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id=thread_id,
        session_account_id=account.id,
        reuse_existing=True,
        transfer=transfer,
        now=lambda: now,
        receiver_offer=receiver_offer,
        **({"space_binding": space_binding} if space_binding is not None else {}),
    )


async def _prepare_message(
    deps: TurnDeps,
    base: PreparedTurn,
    *,
    tenant: TenantRow,
    account: AccountRow,
    thread_id: str = "thread-1",
) -> PreparedTurn:
    """Prepare one message the way production does: its own admission, its own turn.

    A `PreparedTurn` is single-use on the mux path: its admission carries the
    turn observation whose id keys the send operation (`turn/binding.py:46`), so
    two distinct messages sent through one prepared turn collide on that key and
    the second is refused as `OperationConflict`. Adapters admit and prepare per
    message, so a fresh observation is what each message would have been given.
    """
    prepared = await _prepare(
        deps,
        replace(base.admission, observation=None),
        tenant=tenant,
        account=account,
        thread_id=thread_id,
    )
    assert isinstance(prepared, PreparedTurn)
    return prepared


@dataclass
class _SendGates:
    """Which tasks reached the gate where concurrent sends on one session queue.

    Legacy sends queue on the session-mutation fence (a Postgres advisory lock).
    Mux sends queue first on the binding lease (`PostgresStateStore.acquire_lease`,
    polled with nothing held), then cross the same fence. `reached` is set once
    `threshold` distinct tasks have arrived at either gate; `lease_tasks` is how a
    test proves the mux turn I/O ran at all.
    """

    threshold: int
    arrived: set[asyncio.Task[Any] | None] = field(default_factory=set)
    lease_tasks: set[asyncio.Task[Any] | None] = field(default_factory=set)
    reached: asyncio.Event = field(default_factory=asyncio.Event)

    def note(self, *, lease: bool) -> None:
        task = asyncio.current_task()
        self.arrived.add(task)
        if lease:
            self.lease_tasks.add(task)
        if len(self.arrived) >= self.threshold:
            self.reached.set()

    def assert_turn_path(self, *, prepared_entry: bool) -> None:
        """A prepared turn took the binding lease."""
        if prepared_entry:
            assert self.lease_tasks, "no send took the binding lease"


def _observe_send_gates(monkeypatch: pytest.MonkeyPatch, *, threshold: int) -> _SendGates:
    from daimon.core import session_mutation

    gates = _SendGates(threshold=threshold)
    original_lock = session_mutation.lock_session_mutation
    original_lease = PostgresStateStore.acquire_lease

    async def observed_lock(*args: Any, **kwargs: Any) -> Any:
        gates.note(lease=False)
        return await original_lock(*args, **kwargs)

    async def observed_lease(self: PostgresStateStore, *args: Any, **kwargs: Any) -> Any:
        gates.note(lease=True)
        return await original_lease(self, *args, **kwargs)

    monkeypatch.setattr(session_mutation, "lock_session_mutation", observed_lock)
    monkeypatch.setattr(PostgresStateStore, "acquire_lease", observed_lease)
    return gates


async def _live_row(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant: TenantRow,
    account: AccountRow,
    thread_id: str = "thread-1",
) -> ThreadSessionRow | None:
    async with sessionmaker() as session:
        return await get_live_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=thread_id,
            account_id=account.id,
        )


async def _count_live_rows(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant: TenantRow, account: AccountRow
) -> int:
    async with sessionmaker() as session:
        result = await session.execute(
            text(
                "SELECT count(*) FROM thread_sessions "
                "WHERE tenant_id = :tenant AND account_id = :account AND status = 'live'"
            ),
            {"tenant": tenant.id, "account": account.id},
        )
        return int(result.scalar_one())


async def test_a_foreign_daimon_server_is_healed_at_the_bind_and_in_the_update(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An agent whose `daimon-mcp` points elsewhere gets sessions pointed at this
    deployment: the next bind reads that as current, and a real tools change
    pushes the healed server, so neither updates the session on every turn."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()

    def foreign(*extra: BetaManagedAgentsCustomTool) -> BetaManagedAgentsAgent:
        payload = _agent_with_servers(*extra).model_dump(mode="json")
        payload["mcp_servers"][0]["url"] = "https://elsewhere.example/mcp"
        return BetaManagedAgentsAgent.model_validate(payload)

    agent = foreign()
    _register(transport.state, agent)
    deps = _gated_deps(db_session_factory, transport)

    async def prepare(current: BetaManagedAgentsAgent) -> PreparedTurn:
        prepared = await _prepare(
            deps, _admission(account=account, agent=current), tenant=tenant, account=account
        )
        assert isinstance(prepared, PreparedTurn)
        return prepared

    first = await prepare(agent)
    session_servers = transport.state.sessions[first.ma_session_id].agent.mcp_servers
    assert [server.url for server in session_servers if server.name == "daimon-mcp"] == [
        _PUBLIC_URL
    ], "the session runs this deployment's server"
    second = await prepare(agent)
    assert (second.continuity, transport.updates) == (ContinuityOutcome(), []), (
        "the healed server reads as current on the next bind"
    )

    search = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    changed = foreign(search)
    _register(transport.state, changed)
    third = await prepare(changed)
    assert third.continuity.applied == ("tools",), "one in-place update"
    [update] = transport.updates
    assert [
        server["url"] for server in update["agent"]["mcp_servers"] if server["name"] == "daimon-mcp"
    ] == [_PUBLIC_URL], "the update pushes the healed server"
    fourth = await prepare(changed)
    assert fourth.continuity == ContinuityOutcome(), "and that reads as current after"


@pytest.mark.parametrize("held", [True, False])
async def test_a_session_does_not_keep_identity_servers_for_a_turn_in_a_contained_room(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    held: bool,
) -> None:
    """A room that became contained drops the signed-identity servers: the reused provider
    session loses them too (an update or a replacement), not only the admission's agent."""
    from daimon.core.relay_scope import without_identity_relays

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    payload = _agent_with_servers().model_dump(mode="json")
    payload["mcp_servers"].append(
        {
            "type": "url",
            "name": "old-records",
            "url": "https://daimon.example/mcp-identity/old-records",
        }
    )
    payload["tools"].append(_toolset("old-records"))
    agent = BetaManagedAgentsAgent.model_validate(payload)
    _register(transport.state, agent)
    deps = _gated_deps(db_session_factory, transport)
    stripped, names = without_identity_relays(agent, public_url=_PUBLIC_URL)
    assert names == {"old-records"}

    first = await _prepare(
        deps, _admission(account=account, agent=agent), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    assert "old-records" in {
        s.name for s in transport.state.sessions[first.ma_session_id].agent.mcp_servers
    }

    hold = TurnHold(platform="discord", channel_id="C-1", client=False)
    second = await _prepare(
        deps,
        replace(_admission(account=account, agent=stripped), hold=hold if held else None),
        tenant=tenant,
        account=account,
    )

    assert isinstance(second, PreparedTurn)
    assert second.continuity != ContinuityOutcome(), "the session is not reused unchanged"
    if second.ma_session_id == first.ma_session_id:
        # Reused: the provider session is updated in place, without the identity server.
        [update] = transport.updates
        assert {s["name"] for s in update["agent"]["mcp_servers"]} == {"daimon-mcp", "linear"}
        assert "old-records" not in {t.get("mcp_server_name") for t in update["agent"]["tools"]}
    else:
        live = transport.state.sessions[second.ma_session_id].agent.mcp_servers
        assert "old-records" not in {s.name for s in live}


@pytest.mark.parametrize("first_held", [False, True])
async def test_a_held_turn_never_shares_a_session_with_an_unheld_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    first_held: bool,
) -> None:
    """The session mounts a Daimon credential bound to one hold, so a turn whose
    hold differs (held after unheld, unheld after held) gets a new session; the same
    hold reuses it."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    hold = TurnHold(platform="slack", channel_id="C-SYN-1", client=True)
    plain = _admission(account=account)
    held = replace(plain, hold=hold)
    before, after = (held, plain) if first_held else (plain, held)

    first = await _prepare(deps, before, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    same = await _prepare(deps, before, tenant=tenant, account=account)
    assert isinstance(same, PreparedTurn) and same.ma_session_id == first.ma_session_id

    other = await _prepare(deps, after, tenant=tenant, account=account)

    assert isinstance(other, PreparedTurn)
    assert other.ma_session_id != first.ma_session_id
    assert other.continuity.state == "replaced"
    # The hold also moves the memory: a held turn mounts its channel's store alone.
    assert other.continuity.applied == (
        ("memory_store", "credential_hold", "memory_scope")
        if first_held
        else ("memory_store", "personal_memory_store", "credential_hold", "memory_scope")
    )


async def test_a_compatible_session_is_reused_without_touching_ma(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)

    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    before = len(transport.calls)

    second = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn), "an unchanged configuration reuses the session"
    assert second.ma_session_id == first.ma_session_id, "and reuses the same MA session"
    assert second.reused is True
    assert second.continuity == ContinuityOutcome(), (
        "nothing changed, so the turn reports a session that simply continued"
    )
    assert transport.calls[before:] == [], (
        "a compatible session must cost no MA call at all on the reuse path"
    )


@pytest.mark.parametrize("session_gone", [True, False], ids=["session_gone", "vault_only_gone"])
async def test_a_reused_session_whose_vault_404s_is_left_to_recovery_only_when_the_session_is_gone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    session_gone: bool,
) -> None:
    """A compatible session's vault is refreshed before its turn. When the session
    went with its vault, the bind hands the session to the turn's dead-session
    recovery, as it does a row that recorded nothing; a live session whose vault
    is missing still fails as before."""
    from pydantic import SecretStr

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    vaults = _FakeVaults()
    transport.extra_handlers.append(vaults.handler)
    agent = _agent_with_servers()
    _register(transport.state, agent)
    deps = replace(
        _gated_deps(db_session_factory, transport),
        mcp=McpSettings(public_url=_PUBLIC_URL, jwt_secret=SecretStr("s" * 32)),  # pyright: ignore[reportArgumentType]
    )
    admission = _admission(account=account, agent=agent)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn), "the first bind creates the session"
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None, "the new row records its session"
    recorded = row.effective_config
    assert recorded.vault_id is not None and recorded.chat_session_id is not None, (
        "the session records the vault and chat session its turn refreshes"
    )

    del vaults.names[recorded.vault_id], vaults.credentials[recorded.vault_id]
    if session_gone:
        del transport.state.sessions[first.ma_session_id]
    else:
        with pytest.raises(NotFoundError):
            await _prepare(deps, admission, tenant=tenant, account=account)
        return

    second = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn), "a gone session never fails the bind"
    assert (second.ma_session_id, second.reused, second.continuity) == (
        first.ma_session_id,
        True,
        ContinuityOutcome(),
    ), "the turn is bound to the gone session, whose 404 starts its recovery"
    assert transport.creates == 1, "the bind creates nothing: the recovery builds the successor"


@pytest.mark.parametrize("drift", ["tools", "env"])
async def test_a_gone_session_with_drift_is_left_to_recovery_instead_of_failing_the_update(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    drift: str,
) -> None:
    """Updating a session that is gone 404s. The bind hands it to the turn's
    dead-session recovery, whose successor is built from the current configuration,
    rather than failing this message and every one after it."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID)
    await new_agent_file(db_session, tenant, agent_id=agent_uuid, key="TOGGL_TOKEN", content="tok")
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn), "the first bind creates the session"

    agent = _agent()
    if drift == "tools":
        agent = _agent(
            tools=[
                BetaManagedAgentsCustomTool(
                    description="search the corpus",
                    input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
                    name="search",
                    type="custom",
                )
            ]
        )
        _register(transport.state, agent)
    else:
        async with db_session_factory() as session, session.begin():
            await new_agent_file(
                session, tenant, agent_id=agent_uuid, key="LINEAR_TOKEN", content="lin"
            )
    del transport.state.sessions[first.ma_session_id]

    second = await _prepare(
        deps, _admission(account=account, agent=agent), tenant=tenant, account=account
    )

    assert isinstance(second, PreparedTurn), "a gone session never fails the update"
    assert (second.ma_session_id, second.continuity) == (
        first.ma_session_id,
        ContinuityOutcome(),
    ), "the turn is bound to the gone session, whose 404 starts its recovery"
    assert transport.creates == 1, "the bind creates nothing: the recovery builds the successor"


async def test_missed_usage_after_budget_channel_change_is_recovered_to_current_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-a"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)
    second = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-b"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(second, PreparedTurn)
    assert not second.reused and second.ma_session_id != first.ma_session_id
    assert second.continuity.applied == ("budget_channel",)

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_missed_after_channel_change",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
        processed_at=_NOW,
        type="span.model_request_end",
    )
    # The MA event exists, but the live recorder never saw it.
    transport.state.events[second.ma_session_id].append(event.model_dump(mode="json"))
    assert await _settle_every_session(deps, transport, db_session_factory) == 1
    async with db_session_factory() as session:
        usage = (await session.scalars(select(UsageEvent))).one()
        debit = (await session.scalars(select(TenantLedger))).one()
    assert usage.channel_id == "channel-b"
    assert debit.channel_id == "channel-b"


@pytest.mark.parametrize(
    "source,admitted,replace_session",
    [(None, None, False), ("channel-a", "channel-a", False), ("channel-a", "channel-b", True)],
)
async def test_legacy_budget_stamp_uses_ma_before_deciding_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    source: str | None,
    admitted: str | None,
    replace_session: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id=source),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with db_session_factory() as session, session.begin():
        await session.execute(
            text("UPDATE thread_sessions SET budget_channel_id = '' WHERE id = :id"),
            {"id": first.mapping_id},
        )

    second = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id=admitted),
        tenant=tenant,
        account=account,
    )
    assert isinstance(second, PreparedTurn)
    assert (second.ma_session_id != first.ma_session_id) is replace_session
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.budget_channel_id == admitted
    async with db_session_factory() as session:
        predecessor = await get_thread_session_by_id(session, id=first.mapping_id)
    assert predecessor is not None and predecessor.budget_channel_id == source
    third = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id=admitted),
        tenant=tenant,
        account=account,
    )
    assert isinstance(third, PreparedTurn) and third.ma_session_id == second.ma_session_id


@pytest.mark.parametrize("missing_snapshot", [True, False], ids=["reuse", "replace"])
async def test_legacy_budget_stamp_does_not_block_independent_writes(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    missing_snapshot: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    deps = _deps(factory, _Transport())
    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-a"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with factory() as session:
        original = await get_thread_session_by_id(session, id=first.mapping_id)
    assert original is not None and original.effective_config is not None
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "UPDATE thread_sessions SET budget_channel_id = '', "
                "effective_config = CASE WHEN :missing THEN NULL ELSE effective_config END "
                "WHERE id = :id"
            ),
            {"id": first.mapping_id, "missing": missing_snapshot},
        )
    async with factory() as session:
        legacy = await get_thread_session_by_id(session, id=first.mapping_id)
    assert legacy is not None and (legacy.effective_config is None) is missing_snapshot

    admitted = "channel-a" if missing_snapshot else "channel-b"

    def bound_lock_wait(connection: Connection) -> None:
        connection.exec_driver_sql("SET LOCAL lock_timeout = '2s'")

    # A stamp held by preparation must not block a later independent write.
    # Bound actual database lock waits, rather than healthy I/O under host load.
    event.listen(db_committing_engine.sync_engine, "begin", bound_lock_wait)
    try:
        second = await _prepare(
            deps,
            replace(_admission(account=account), budget_channel_id=admitted),
            tenant=tenant,
            account=account,
        )
    finally:
        event.remove(db_committing_engine.sync_engine, "begin", bound_lock_wait)
    assert isinstance(second, PreparedTurn)
    assert (second.ma_session_id == first.ma_session_id) is missing_snapshot
    async with factory() as session:
        predecessor = await get_thread_session_by_id(session, id=first.mapping_id)
    assert predecessor is not None and predecessor.budget_channel_id == "channel-a"
    if missing_snapshot:
        assert predecessor.effective_config is not None
    else:
        assert predecessor.status == "superseded"


async def test_legacy_budget_stamp_read_failure_keeps_mapping_unknown(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-a"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with db_session_factory() as session, session.begin():
        await session.execute(
            text("UPDATE thread_sessions SET budget_channel_id = '' WHERE id = :id"),
            {"id": first.mapping_id},
        )
    transport.retrieve_error = 400
    second = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-b"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.budget_channel_id == ""


async def test_replacement_checkpoint_live_and_recovered_debits_use_old_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.workspace_transfer import WorkspaceTransferRunner, _bind_checkpoint_recorder

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-a"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)
    observation = TurnObservation(db_session_factory, tenant.id, "discord", "channel-b", "thread-1")
    observation.session_id = first.ma_session_id

    async def checkpoint(self: WorkspaceTransferRunner, **kwargs: Any) -> PreparedReplacement:
        old_session_id = kwargs["old_session_id"]
        snapshot = kwargs["old_snapshot"]
        event = BetaManagedAgentsSpanModelRequestEndEvent(
            id="evt_checkpoint_live",
            is_error=False,
            model_request_start_id="start_live",
            model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
            processed_at=_NOW,
            type="span.model_request_end",
        )
        recorder = _bind_checkpoint_recorder(
            self.sessionmaker,
            tenant_id=self.tenant_id,
            external_user_id=self.external_user_id,
            ma_session_id=old_session_id,
            model_id=snapshot.model_id,
            markup=self.markup,
            channel_id=self.channel_id,
            agent_id=snapshot.ma_agent_id,
        )
        observation.note_usage(event, metered=True)
        await recorder(event=event)
        missed = event.model_copy(update={"id": "evt_checkpoint_missed"})
        transport.state.events[old_session_id].append(missed.model_dump(mode="json"))
        return _prepared_replacement(transfer_kind="history", user_prefix="")

    monkeypatch.setattr(WorkspaceTransferRunner, "__call__", checkpoint)
    runner = WorkspaceTransferRunner(
        anthropic=deps.anthropic,
        sessionmaker=db_session_factory,
        tenant_id=tenant.id,
        external_user_id="user-1",
        markup=Decimal("1"),
        channel_id="channel-b",
        tool_safety=OPEN_TOOL_SAFETY,
        public_url=None,
        platform="discord",
    )
    with observation.activate():
        second = await _prepare(
            deps,
            replace(_admission(account=account), budget_channel_id="channel-b"),
            tenant=tenant,
            account=account,
            transfer=runner,
        )
    assert isinstance(second, PreparedTurn) and second.ma_session_id != first.ma_session_id
    assert observation._samples[(first.ma_session_id, "evt_checkpoint_live")].cost is not None
    assert observation.model_by_session[second.ma_session_id] == _MODEL
    new_event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_successor_live",
        is_error=False,
        model_request_start_id="start_successor",
        model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
        processed_at=_NOW,
        type="span.model_request_end",
    )
    observation.session_id = second.ma_session_id
    observation.note_usage(new_event, metered=True)
    await second._record(event=new_event)
    transport.state.events[second.ma_session_id].append(new_event.model_dump(mode="json"))
    assert observation._samples[(second.ma_session_id, new_event.id)].cost is not None
    assert await _settle_every_session(deps, transport, db_session_factory) == 1
    async with db_session_factory() as session:
        rows = (await session.scalars(select(UsageEvent).order_by(UsageEvent.id))).all()
        debits = (await session.scalars(select(TenantLedger).order_by(TenantLedger.id))).all()
    assert len(rows) == len(debits) == 3
    assert {row.channel_id for row in rows} == {"channel-a", "channel-b"}
    assert {row.channel_id for row in debits} == {"channel-a", "channel-b"}
    assert sum(row.channel_id == "channel-a" for row in debits) == 2
    assert sum(row.channel_id == "channel-b" for row in debits) == 1
    assert all(row.delta_usd < 0 for row in debits)


async def test_budget_channel_change_waits_for_active_session_before_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    first = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-a"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with db_session_factory() as session, session.begin():
        await mark_turn_active(
            session, id=first.mapping_id, active_turn_message_id="in-flight", now=_NOW
        )

    second = await _prepare(
        deps,
        replace(_admission(account=account), budget_channel_id="channel-b"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(second, PreparationBusy)
    assert second.pending_reasons == ("budget_channel",)


async def test_seal_channel_backfill_does_not_change_the_budget_stamp(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    async with db_session_factory() as session, session.begin():
        await record_session_seals(
            session,
            tenant_id=tenant.id,
            ma_session_id=first.ma_session_id,
            seals=frozenset(),
            channel_id="origin-channel",
        )

    second = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(second, PreparedTurn)
    assert second.reused and second.ma_session_id == first.ma_session_id


async def test_compatible_bind_releases_connection_during_vault_io(
    db_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.core.session_preparation as preparation

    _ = db_clean
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    async with sm() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await session.commit()
    deps = _deps(sm, _Transport())
    admission = _admission(account=account)
    await _prepare(deps, admission, tenant=tenant, account=account)

    engine = db_engine
    checked_out_at: dict[int, float] = {}
    held_s = 0.0

    def checkout(dbapi: object, record: object, proxy: object) -> None:
        checked_out_at[id(record)] = time.monotonic()

    def checkin(dbapi: object, record: object) -> None:
        nonlocal held_s
        held_s += time.monotonic() - checked_out_at.pop(id(record))

    started = asyncio.Event()
    release = asyncio.Event()
    original = preparation.apply_update_ops

    async def slow_vault(*args: Any, **kwargs: Any) -> Any:
        started.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(preparation, "apply_update_ops", slow_vault)
    event.listen(engine.sync_engine.pool, "checkout", checkout)
    event.listen(engine.sync_engine.pool, "checkin", checkin)
    try:
        task = asyncio.create_task(_prepare(deps, admission, tenant=tenant, account=account))
        await asyncio.wait_for(started.wait(), timeout=5)
        await asyncio.sleep(0.2)
        checkedout_during_io = cast(QueuePool, engine.sync_engine.pool).checkedout()
        release.set()
        assert isinstance(await task, PreparedTurn)
        assert held_s < 0.1, f"compatible bind held {held_s:.3f} connection-seconds"
        assert checkedout_during_io == 0
    finally:
        release.set()
        event.remove(engine.sync_engine.pool, "checkout", checkout)
        event.remove(engine.sync_engine.pool, "checkin", checkin)


async def test_compatible_bind_rechecks_mapping_after_vault_io(
    db_engine: AsyncEngine,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import daimon.core.session_preparation as preparation

    _ = db_clean
    sm = async_sessionmaker(db_engine, expire_on_commit=False)
    async with sm() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        await session.commit()
    deps = _deps(sm, _Transport())
    admission = _admission(account=account)
    await _prepare(deps, admission, tenant=tenant, account=account)

    started = asyncio.Event()
    release = asyncio.Event()
    original = preparation.apply_update_ops

    async def slow_vault(*args: Any, **kwargs: Any) -> Any:
        started.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(preparation, "apply_update_ops", slow_vault)
    task = asyncio.create_task(_prepare(deps, admission, tenant=tenant, account=account))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        row = await _live_row(sm, tenant=tenant, account=account)
        assert row is not None
        async with sm.begin() as session:
            await request_fresh_start(session, id=row.id, at=_NOW)
        release.set()
        with pytest.raises(SessionBusyError):
            await task
    finally:
        release.set()


async def test_a_new_key_is_swapped_into_the_live_session_without_replacing_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)

    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)

    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID)
    async with db_session_factory() as session, session.begin():
        await new_agent_file(session, tenant, agent_id=agent_uuid, key="TOGGL_TOKEN", content="tok")

    second = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn), "a key change never costs the caller their session"
    assert second.ma_session_id == first.ma_session_id, "the same session picks up the new .env"
    assert second.continuity.state == "updated"
    assert second.continuity.applied == ("env_file",)
    assert transport.creates == 1, "only the first bind may create a session"
    assert len(transport.paths("POST", "/resources")) == 1, "the new .env is mounted once"

    async with db_session_factory() as session:
        rows = await list_agent_files(session, tenant_id=tenant.id, agent_id=agent_uuid)
    refreshed = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert refreshed is not None and refreshed.effective_config is not None
    assert refreshed.effective_config.env_sha256 == hash_env_bytes(assemble_env_bytes(rows)), (
        "the row must record the secrets the session now mounts, or the next bind redoes it"
    )
    assert refreshed.id == row.id, "an in-place refresh is the same row, not a new one"


async def test_a_tool_added_to_the_agent_is_pushed_to_the_live_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)

    tool = BetaManagedAgentsCustomTool(
        description="search the corpus",
        input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        name="search",
        type="custom",
    )
    updated_agent = _agent(tools=[tool])
    _register(transport.state, updated_agent)

    second = await _prepare(
        deps, _admission(account=account, agent=updated_agent), tenant=tenant, account=account
    )

    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id, "tools are updatable in place"
    assert second.continuity.applied == ("tools",), (
        "only the axis that actually differed is reported as applied"
    )
    assert transport.paths("POST", f"/v1/sessions/{first.ma_session_id}") != [], (
        "the tool change must reach MA as a sessions.update"
    )
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.tools_sha256 == hash_tools([tool])


async def test_an_in_place_change_is_deferred_while_a_turn_is_running(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)

    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None

    async with db_session_factory() as session, session.begin():
        await new_agent_file(
            session,
            tenant,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID),
            key="KEY",
            content="v",
        )
        await mark_turn_active(session, id=row.id, active_turn_message_id="msg-in-flight", now=_NOW)
    before = len(transport.calls)

    from daimon.core.session_preparation import (
        _prepare_session_for_turn_locked,  # pyright: ignore[reportPrivateUsage]
    )

    deferred = await _prepare_session_for_turn_locked(
        deps,
        admission,
        ops=_OPS,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id="thread-1",
        session_account_id=account.id,
        reuse_existing=True,
        now=lambda: _NOW,
        space_binding="north",
    )

    assert isinstance(deferred, PreparationDeferred), (
        "swapping a running session's .env is a race we have no reason to run"
    )
    assert deferred.pending_reasons == ("env_file",)
    assert deferred.prepared.ma_session_id == first.ma_session_id, "the turn runs as it is"
    assert deferred.prepared.space_binding == "north", "the output stop uses this turn's known room"
    assert deferred.prepared.continuity.pending == ("env_file",), (
        "the deferral must be visible on the prepared turn, for the adapter to say so"
    )
    assert transport.calls[before:] == [], "a deferred change touches MA not at all"


@pytest.mark.parametrize("reason", ["model", "mcp_servers"])
async def test_a_replacement_is_deferred_while_a_turn_is_running(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    reason: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    async with db_session_factory() as session, session.begin():
        await mark_turn_active(session, id=row.id, active_turn_message_id="msg-in-flight", now=_NOW)

    moved = _agent(model_id="claude-opus-5") if reason == "model" else _agent()
    _register(transport.state, moved)
    offer = (
        AsyncMock(return_value=ReceiverOffers(pending=(("tools", "digest", "servers"),)))
        if reason == "mcp_servers"
        else None
    )
    deferred = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        receiver_offer=offer,
    )

    assert isinstance(deferred, PreparationDeferred), (
        "a replacement must never interrupt work already in flight"
    )
    assert deferred.pending_reasons == (reason,)
    assert deferred.prepared.ma_session_id == first.ma_session_id, (
        "a change that keeps the same responder still runs on the caller's own session"
    )
    assert transport.creates == 1, "no successor may be created while the old turn runs"
    still_live = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert still_live is not None and still_live.id == row.id

    async with db_session_factory() as session, session.begin():
        await clear_active_turn(session, id=row.id)
    successor = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        receiver_offer=offer,
    )
    assert isinstance(successor, PreparedTurn)
    assert not successor.reused and successor.continuity.applied == (reason,)


async def test_a_model_change_replaces_the_session_and_bills_the_new_model(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    second = await _prepare(
        deps, _admission(account=account, agent=moved), tenant=tenant, account=account
    )

    assert isinstance(second, PreparedTurn), "a model change is applied by replacement"
    assert second.ma_session_id != first.ma_session_id, (
        "the frozen session cannot run the new model"
    )
    assert second.continuity.state == "replaced"
    assert second.continuity.applied == ("model",)
    assert transport.creates == 2

    superseded = await get_thread_session_by_id(db_session, id=old_row.id)
    assert superseded is not None
    assert superseded.status == "superseded", "the old row hands its task on, it is not deleted"
    assert superseded.replaced_by_id == second.mapping_id, "and names its successor"
    assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 1, (
        "a caller has exactly one live session at a time"
    )
    successor = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert successor is not None and successor.predecessor_id == old_row.id

    event = BetaManagedAgentsSpanModelRequestEndEvent(
        id="evt_replaced",
        is_error=False,
        model_request_start_id="start_1",
        model_usage=ma_model_usage(input_tokens=1000, output_tokens=0),
        processed_at=_NOW,
        type="span.model_request_end",
    )
    await second._record(event=event)  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=tenant.id)
    assert [row.model for row in rows] == ["claude-opus-5"], (
        "the recorder must bill the model the successor froze, not the one it replaced"
    )
    assert [row.managed_session_id for row in rows] == [second.ma_session_id]


async def test_a_channels_skills_are_added_at_create_and_read_as_current_on_the_next_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Create and the drift check build the same skill list; dropping one replaces the session.

    The list leads with a platform's built-in (Teams' Office skills), which
    rides the same override at its latest version.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    extra = (
        BetaManagedAgentsAnthropicSkill(type="anthropic", skill_id="docx", version="latest"),
        BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="v7"),
    )
    with_skill = replace(_admission(account=account), channel_skills=extra)

    first = await _prepare(deps, with_skill, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    frozen = transport.state.sessions[first.ma_session_id].agent.skills
    assert [(s.type, s.skill_id, s.version) for s in frozen] == [
        ("anthropic", "docx", "latest"),
        ("custom", "skill_team", "v7"),
    ], "the session runs the platform's skills, then the channel's"

    second = await _prepare(deps, with_skill, tenant=tenant, account=account)
    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id, "the channel's skills are not drift"
    assert transport.creates == 1

    third = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(third, PreparedTurn)
    assert third.ma_session_id != first.ma_session_id, "a removed channel skill leaves the session"
    assert transport.state.sessions[third.ma_session_id].agent.skills == []


def _with_features(admission: Admission, **values: str) -> Admission:
    """`admission` whose place sets each identity feature in `values` at the channel."""
    place = FeaturePlace(uuid.uuid4(), "discord", "c1", agent_id=admission.agent.id)
    resolved = {key: ResolvedFeature(key, value, "channel") for key, value in values.items()}
    return replace(admission, features=FeatureSnapshot(place, 1, resolved))


async def test_identity_features_keep_a_live_session_and_apply_on_new(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Turning channel skills off never replaces a running session; `/new` builds without them."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    extra = (BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="v7"),)
    on = replace(_admission(account=account), channel_skills=extra)
    off = _with_features(on, channel_skills="off")

    first = await _prepare(deps, on, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    kept = await _prepare(deps, off, tenant=tenant, account=account)
    assert isinstance(kept, PreparedTurn)
    assert kept.ma_session_id == first.ma_session_id, "a live session keeps its identity"
    assert transport.state.sessions[kept.ma_session_id].agent.skills, "still has the skill"

    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    async with db_session_factory() as session, session.begin():
        await request_fresh_start(session, id=row.id, at=_NOW)
    fresh = await _prepare(deps, off, tenant=tenant, account=account)
    assert isinstance(fresh, PreparedTurn)
    assert fresh.ma_session_id != first.ma_session_id, "/new starts a new session"
    assert transport.state.sessions[fresh.ma_session_id].agent.skills == [], "built without"
    recorded = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert recorded is not None and recorded.effective_config is not None
    assert recorded.effective_config.identity_features == (("channel_skills", "off"),), (
        "the new session records what it was built with"
    )

    again = await _prepare(deps, off, tenant=tenant, account=account)
    assert isinstance(again, PreparedTurn)
    assert again.ma_session_id == fresh.ma_session_id, "the frozen values read as current"


async def _exhaust_receiver_offers(
    session: AsyncSession, row: ThreadSessionRow, agent: BetaManagedAgentsAgent
) -> None:
    from daimon.core.receiver_offer_history import ReceiverOfferKeys
    from daimon.core.session_snapshot import fingerprint_identity, fingerprint_mutable
    from daimon.core.stores.thread_sessions import record_snapshot

    assert row.effective_config is not None
    keys = ReceiverOfferKeys(hash_mcp_servers(agent.mcp_servers))
    markers = tuple(
        ("reports", "declaration", marker)
        for marker in (keys.tool("summary"), f"{keys.retry_prefix}2", f"{keys.retry_prefix}3")
    )
    snapshot = row.effective_config.model_copy(update={"receiver_offered": markers})
    await record_snapshot(
        session,
        id=row.id,
        snapshot=snapshot,
        identity_fingerprint=fingerprint_identity(snapshot),
        mutable_fingerprint=fingerprint_mutable(snapshot),
    )


@pytest.mark.parametrize("space_change", [False, True])
@pytest.mark.parametrize(
    ("workspace", "hold"),
    [
        pytest.param(False, None, id="new"),
        pytest.param(True, None, id="workspace"),
        pytest.param(True, TurnHold("discord", "room", client=False), id="held-workspace"),
    ],
)
async def test_a_fresh_start_retires_the_old_row_and_carries_nothing(
    workspace: bool,
    hold: TurnHold | None,
    space_change: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = replace(_admission(account=account), hold=hold)

    first = await _prepare(
        deps,
        admission,
        tenant=tenant,
        account=account,
        space_binding="north" if space_change else None,
    )
    assert isinstance(first, PreparedTurn)
    assert _mounted_stores(transport, first)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None
    async with db_session_factory() as session, session.begin():
        await _exhaust_receiver_offers(session, old_row, admission.agent)
        if workspace:
            assert (
                await mark_workspace_fresh_start(
                    session, tenant_id=tenant.id, at=_NOW, dry_run=False
                )
                == 1
            )
        else:
            await request_fresh_start(session, id=old_row.id, at=_NOW)

    transfers: list[str] = []

    async def _transfer(*, old_session_id: str, **_kwargs: Any) -> PreparedReplacement:
        transfers.append(old_session_id)
        raise AssertionError("a fresh start must carry nothing")

    current = _with_features(admission, **_NO_MEMORY) if workspace else admission
    second = await _prepare(
        deps,
        current,
        tenant=tenant,
        account=account,
        transfer=_transfer,
        space_binding="south" if space_change else None,
    )

    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id != first.ma_session_id, "starting over means a new session"
    assert second.snapshot is not None and second.snapshot.receiver_offered == ()
    if workspace:
        assert not _mounted_stores(transport, second), "no store or its instructions"
    again = await _prepare(deps, current, tenant=tenant, account=account, transfer=_transfer)
    assert isinstance(again, PreparedTurn)
    assert again.reused and again.ma_session_id == second.ma_session_id
    assert transport.creates == 2
    assert transfers == [], "nothing is carried into a session the caller asked to be empty"
    retired = await get_thread_session_by_id(db_session, id=old_row.id)
    assert retired is not None
    assert retired.status == "retired", "a fresh start retires the old row, it is not superseded"
    assert retired.fresh_start_requested_at is None, "the request is cleared once honoured"
    assert second.continuity.applied == (), "a fresh start is not a configuration change"
    assert second.continuity.crossed_space is space_change


async def _released_openai(
    store: MemoryStateStore, slot: Slot, *, at: datetime, space_binding: str | None = None
) -> None:
    old = ProviderBinding(
        id=f"binding-{slot.thread.thread_id}",
        thread=slot.thread,
        provider="openai",
        profile="openai.persistent_workspace",
        native_refs={
            "session": f"openai-{slot.thread.thread_id}",
            "account_scope": "scope-1",
            **({"space_binding": space_binding} if space_binding is not None else {}),
        },
        generation=1,
        config_revision=1,
        legacy_account_id=slot.account_id,
    )
    await store.put_binding(old, expected_generation=0)
    await store.put_binding(released_successor(old, released_at=at), expected_generation=1)


def _carry_finder(
    deps: TurnDeps, store: MemoryStateStore, slot: Slot, *, tenant: TenantRow, account: AccountRow
) -> Any:
    """A `find_carry_over` that looks the predecessor up as the bind does."""
    request = SimpleNamespace(
        deps=deps,
        admission=SimpleNamespace(backend_revision=None),
        tenant_id=tenant.id,
        platform="discord",
        thread_id=slot.thread.thread_id,
        session_account_id=account.id,
        reuse_existing=True,
        space_binding=None,
        now=lambda: datetime.now(UTC) + timedelta(hours=1),
    )

    async def find(space_binding: str | None) -> Any:
        request.space_binding = space_binding
        found = await thread_predecessor(cast(Any, request), store, slot)
        if found is None:
            return None

        async def seed(session_id: str) -> ContinuityOutcome:
            return ContinuityOutcome(
                state="replaced", user_prefix=f"carried {found.native_refs['session']}"
            )

        return seed, found.native_refs.get("space_binding")

    return find


async def test_a_move_back_to_claude_carries_the_earlier_provider_on_both_create_paths(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The predecessor is found before the new row commits: found after, the new row is
    newer than the release and the move from OpenAI would carry nothing."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    store = MemoryStateStore()

    def slot(thread_id: str) -> Slot:
        channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="c")
        return Slot(thread=ThreadRef(channel=channel, thread_id=thread_id), account_id="a")

    await _released_openai(store, slot("thread-1"), at=datetime.now(UTC) - timedelta(minutes=1))
    first = await prepare_session_for_turn(
        deps,
        admission,
        ops=_OPS,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id="thread-1",
        session_account_id=account.id,
        reuse_existing=True,
        now=lambda: _NOW,
        find_carry_over=_carry_finder(
            deps, store, slot("thread-1"), tenant=tenant, account=account
        ),
    )
    assert isinstance(first, PreparedTurn), first
    assert first.continuity.user_prefix == "carried openai-thread-1", "new thread carried nothing"

    # A thread that ran on Claude, moved to OpenAI, and is now back: a fresh start.
    earlier = await _prepare(deps, admission, tenant=tenant, account=account, thread_id="t-2")
    assert isinstance(earlier, PreparedTurn), earlier
    await _released_openai(store, slot("t-2"), at=datetime.now(UTC))
    row = await _live_row(db_session_factory, tenant=tenant, account=account, thread_id="t-2")
    assert row is not None, "the earlier Claude session is live"
    async with db_session_factory() as session, session.begin():
        await request_fresh_start(session, id=row.id, at=_NOW)
    back = await prepare_session_for_turn(
        deps,
        admission,
        ops=_OPS,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id="t-2",
        session_account_id=account.id,
        reuse_existing=True,
        now=lambda: _NOW,
        find_carry_over=_carry_finder(deps, store, slot("t-2"), tenant=tenant, account=account),
    )
    assert isinstance(back, PreparedTurn), back
    assert back.ma_session_id != earlier.ma_session_id, "the fresh start makes a new session"
    assert back.continuity.user_prefix == "carried openai-t-2", "fresh start carried nothing"


@pytest.mark.parametrize("older_claude", [False, True])
async def test_claude_successor_keeps_the_predecessors_space_when_room_facts_are_unknown(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    older_claude: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    store = MemoryStateStore()
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="c")
    slot = Slot(thread=ThreadRef(channel=channel, thread_id="t-stale"), account_id="a")
    if older_claude:
        from daimon.core.stores.thread_sessions import record_snapshot

        earlier = await _prepare(
            deps, admission, tenant=tenant, account=account, thread_id="t-stale"
        )
        assert isinstance(earlier, PreparedTurn) and earlier.snapshot is not None
        async with db_session_factory.begin() as session:
            await record_snapshot(
                session,
                id=earlier.mapping_id,
                snapshot=earlier.snapshot.model_copy(update={"space_binding": "south"}),
                identity_fingerprint="earlier",
                mutable_fingerprint="earlier",
            )
            await request_fresh_start(session, id=earlier.mapping_id, at=_NOW)
    await _released_openai(
        store,
        slot,
        at=datetime.now(UTC) + timedelta(minutes=1)
        if older_claude
        else datetime.now(UTC) - timedelta(minutes=1),
        space_binding="north",
    )
    prepared = await prepare_session_for_turn(
        deps,
        admission,
        ops=_OPS,
        tenant_id=tenant.id,
        platform="discord",
        external_user_id="user-1",
        thread_id="t-stale",
        session_account_id=account.id,
        reuse_existing=True,
        now=lambda: _NOW,
        find_carry_over=_carry_finder(deps, store, slot, tenant=tenant, account=account),
    )
    assert isinstance(prepared, PreparedTurn)
    assert prepared.continuity.user_prefix == "carried openai-t-stale"
    assert prepared.snapshot is not None and prepared.snapshot.space_binding == "north"


async def test_a_marked_active_session_is_not_returned_for_reuse(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with db_session_factory.begin() as session:
        await mark_turn_active(
            session, id=first.mapping_id, active_turn_message_id="running", now=_NOW
        )
        await request_fresh_start(session, id=first.mapping_id, at=_NOW)

    second = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(second, PreparationBusy)
    row = await get_thread_session_by_id(db_session, id=first.mapping_id)
    assert row is not None and row.fresh_start_requested_at is not None


@pytest.mark.parametrize("removed", [False, True])
async def test_reused_session_announces_new_rotation_exclusion_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    removed: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    url = "https://github.com/acme/refused"
    rotated = row.effective_config.model_copy(
        update={
            "unavailable_repos": () if removed else ((url, _NOW - timedelta(minutes=61)),),
            "unavailable_notice_pending": (url,),
        }
    )
    async with db_session_factory.begin() as session:
        await update_mutable_fingerprint(
            session,
            id=row.id,
            snapshot=rotated,
            mutable_fingerprint=row.mutable_fingerprint or "",
        )
    second = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(second, PreparedTurn)
    assert url in second.continuity.user_prefix
    third = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(third, PreparedTurn)
    assert "<github_access_notice>" not in third.continuity.user_prefix
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.unavailable_notice_pending == ()
    assert row.effective_config.unavailable_notice_sent == (() if removed else (url,))


async def test_the_transfer_hook_is_given_the_old_session_and_its_result_is_mounted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)

    client = transport.client()
    bundle = await client.beta.files.upload(
        file=("daimon-handoff.tar.gz", b"tarball", "application/gzip")
    )
    seen: list[dict[str, Any]] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        seen.append(kwargs)
        resource: Resource = {
            "type": "file",
            "file_id": bundle.id,
            "mount_path": "/daimon-handoff.tar.gz",
        }
        return PreparedReplacement(
            extra_resources=(resource,),
            transfer_file_id=bundle.id,
            transfer_kind="full",
            user_prefix="Picking up where the last session left off.",
        )

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    second = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert isinstance(second, PreparedTurn)
    assert len(seen) == 1, "the hook runs once per replacement"
    assert seen[0]["old_session_id"] == first.ma_session_id, (
        "the hook must be pointed at the session holding the work"
    )
    assert seen[0]["destination_model_id"] == "claude-opus-5"
    assert seen[0]["old_snapshot"].model_id == _MODEL, (
        "and told what the old session was actually running"
    )
    assert (
        transport.state.sandbox[second.ma_session_id]["/mnt/session/uploads/daimon-handoff.tar.gz"]
        == b"tarball"
    ), "the carried bundle must be mounted in the successor"
    assert second.continuity.transfer_kind == "full"
    assert second.continuity.user_prefix.startswith("Picking up"), (
        "the framing the hook produced must reach the adapter"
    )
    successor = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert successor is not None
    assert successor.transfer_file_id == bundle.id, "the row records what was carried"
    assert successor.transfer_kind == "full"


async def test_a_crash_after_the_successor_exists_finishes_the_supersede_on_the_next_bind(
    db_session: AsyncSession,
    db_schema: str,
) -> None:
    """The successor is created and committed before the old row is closed, so
    a process that dies between them leaves two live rows and one usable
    session. The next bind must adopt that session, not pay for another."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    engine = create_async_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        connect_args={"server_settings": {"search_path": f"{db_schema},public"}},
        pool_size=2,
        max_overflow=0,
        pool_timeout=0.05,
    )
    db_session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        transport = _Transport()
        deps = _deps(db_session_factory, transport)
        admission = _admission(account=account)

        first = await _prepare(deps, admission, tenant=tenant, account=account)
        assert isinstance(first, PreparedTurn)
        old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
        assert old_row is not None

        # The half-finished state: a successor exists, the old row is still live.
        successor = await create_fresh_session(
            deps,
            admission,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            session_account_id=account.id,
            predecessor_id=old_row.id,
        )
        assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 2
        creates_before = transport.creates

        resumed = await _prepare(deps, admission, tenant=tenant, account=account)

        assert isinstance(resumed, PreparedTurn)
        assert resumed.ma_session_id == successor.ma_session_id, (
            "the session the interrupted replacement created is the one to use"
        )
        assert transport.creates == creates_before, "and no second session may be paid for"
        healed = await get_thread_session_by_id(db_session, id=old_row.id)
        assert healed is not None and healed.status == "superseded", (
            "the supersede the crash interrupted must be finished"
        )
        assert healed.replaced_by_id == successor.mapping_id
        assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 1

    finally:
        await engine.dispose()


@pytest.mark.parametrize("reason", ["model", "mcp_servers"])
async def test_a_failed_replacement_backs_off_and_leaves_the_old_session_live(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    reason: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None

    moved = _agent(model_id="claude-opus-5") if reason == "model" else _agent()
    _register(transport.state, moved)
    transport.fail_session_create = True
    offer = (
        AsyncMock(return_value=ReceiverOffers(pending=(("tools", "digest", "servers"),)))
        if reason == "mcp_servers"
        else None
    )

    failed = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        receiver_offer=offer,
    )
    assert isinstance(failed, PreparationFailure), "a failed create must not run the turn"
    assert failed.stage == "create"
    assert failed.reasons == (reason,)
    assert failed.preserved is True, "nothing was torn down, so nothing was lost"

    still_live = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert still_live is not None and still_live.id == old_row.id, (
        "the caller's session is exactly where they left it"
    )

    creates_after_failure = transport.creates
    again = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        receiver_offer=offer,
    )
    assert isinstance(again, PreparationFailure), "the retry is refused until the backoff expires"
    assert again.retry_after > _NOW, "and says when it may be tried again"
    assert transport.creates == creates_after_failure, (
        "a backed-off preparation must not hammer MA on every mention"
    )

    later = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        now=_NOW + timedelta(hours=2),
        receiver_offer=offer,
    )
    assert isinstance(later, PreparationFailure)
    assert transport.creates == creates_after_failure + 1, (
        "once the backoff expires the replacement is attempted again"
    )


async def test_a_replacement_for_a_deleted_channel_skill_names_it_instead_of_retrying(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Finding #6: a channel skill that no longer exists fails the replacement.

    Asking again fails the same way, so the turn is refused with copy naming
    the skill and how to detach it, not "Ask again to retry".
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await add_channel_skill(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="chan-1",
        skill_id="skill_gone",
        version="1791633132940669",
        name="qa-haiku-canary",
        owner_agent_name=None,
        actor_account_id=None,
    )
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)

    transport.fail_session_create = True
    transport.fail_message = (
        'Could not resolve one or more skills: skill "skill_gone" version '
        '"1791633132940669" not found'
    )
    extra = (
        BetaManagedAgentsCustomSkill(
            type="custom", skill_id="skill_gone", version="1791633132940669"
        ),
    )
    with pytest.raises(SkillUnavailable) as refused:
        await _prepare(
            deps,
            replace(_admission(account=account), channel_skills=extra),
            tenant=tenant,
            account=account,
        )

    message = str(refused.value)
    assert "this channel adds" in message
    assert '"qa-haiku-canary"' in message and "remove_channel_skill" in message
    assert "Ask again to retry" not in message
    still_live = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert still_live is not None and still_live.ma_session_id == first.ma_session_id


async def test_a_refused_platform_skill_is_left_out_without_a_message_or_a_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A built-in a platform adds that the provider refuses never fails the turn.

    The create is retried without it and the user sees nothing about channel
    skills; it stays out of new sessions for a while, so the next turn, whose
    admission leaves it out, reuses the session instead of replacing it.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    transport.refuse_skill = "docx"
    deps = _deps(db_session_factory, transport)
    team = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_team", version="v7")
    docx = BetaManagedAgentsAnthropicSkill(type="anthropic", skill_id="docx", version="latest")
    admission = replace(
        _admission(account=account),
        channel_skills=(docx, team),
        platform_skill_ids=frozenset({"docx"}),
    )

    with capture_logs() as logs:
        first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn), "the turn runs"
    frozen = transport.state.sessions[first.ma_session_id].agent.skills
    assert [s.skill_id for s in frozen] == ["skill_team"], "it runs without the refused skill"
    assert transport.creates == 2, "one retry"
    assert [
        log["skill_id"] for log in logs if log["event"] == "session.platform_skill_refused"
    ] == ["docx"], "the operator is told once"
    assert deps.platform_skill_memory.is_refused(tenant.id, "docx", now=datetime.now(UTC)), (
        "admission leaves it out for a while"
    )

    without = replace(admission, channel_skills=(team,), platform_skill_ids=frozenset())
    second = await _prepare(deps, without, tenant=tenant, account=account)
    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id, "no replacement on the next turn"
    assert transport.creates == 2


async def test_the_missing_skill_message_holds_through_the_replacement_backoff(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    """PR #857 review: a retry inside the backoff names the skill too, without calling MA.

    Separate connections, as in production: the failed preparation's stored
    reason must survive the first refusal being raised.
    """
    sessionmaker = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await add_channel_skill(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="chan-1",
        skill_id="skill_gone",
        version="1",
        name="qa-haiku-canary",
        owner_agent_name=None,
        actor_account_id=None,
    )
    await db_session.commit()
    transport = _Transport()
    deps = _deps(sessionmaker, transport)
    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    transport.fail_session_create = True
    transport.fail_message = (
        'Could not resolve one or more skills: skill "skill_gone" version "1" not found'
    )
    admission = replace(
        _admission(account=account),
        channel_skills=(
            BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_gone", version="1"),
        ),
    )
    with pytest.raises(SkillUnavailable, match="qa-haiku-canary") as first_refusal:
        await _prepare(deps, admission, tenant=tenant, account=account)
    creates = transport.creates

    with pytest.raises(SkillUnavailable, match="qa-haiku-canary") as again:
        await _prepare(deps, admission, tenant=tenant, account=account)

    assert str(again.value) == str(first_refusal.value), "the same copy as the first refusal"
    assert transport.creates == creates, "the backoff still holds: no new create"
    live = await _live_row(sessionmaker, tenant=tenant, account=account)
    assert live is not None and live.ma_session_id == first.ma_session_id


async def test_preparation_statement_timeout_is_retryable_without_creating_a_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_schema: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    engine = create_async_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        connect_args={"server_settings": {"search_path": f"{db_schema},public"}},
    )

    @event.listens_for(engine.sync_engine, "before_cursor_execute", retval=True)
    def slow_fence(conn, cursor, statement, params, context, executemany):
        if "pg_try_advisory_xact_lock(" in statement:
            # The preparation fence itself is nonblocking. Simulate a slow
            # server at that statement and let PostgreSQL cancel it.
            conn.exec_driver_sql("SET LOCAL statement_timeout = '20ms'")
            statement += " FROM pg_sleep(0.08)"
        return statement, params

    transport = _Transport()
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        with pytest.raises(SessionBusyError) as busy:
            await _prepare(
                _deps(sessions, transport),
                _admission(account=account),
                tenant=tenant,
                account=account,
                now=datetime.now(UTC),
            )
        assert busy.value.pending_reasons == ("session_unavailable",)
        assert transport.creates == 0
        assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 0
    finally:
        await engine.dispose()


async def test_two_concurrent_preparations_for_one_caller_create_exactly_one_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Two mentions landing together must not mint two sessions for one task.

    The shared-connection test factory cannot express concurrency (asyncpg
    refuses two operations on one connection), so each caller gets its own
    engine pointed at this test's schema — which is also what the advisory
    lock has to work across in production: separate connections.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    schema = (await db_session.execute(text("SELECT current_schema()"))).scalar_one()
    dsn = os.environ["DAIMON_DATABASE__TEST_URL"]
    engines = [
        create_async_engine(
            dsn, connect_args={"server_settings": {"search_path": f"{schema},public"}}
        )
        for _ in range(2)
    ]
    transport = _Transport()
    admission = _admission(account=account)

    try:
        both = await asyncio.gather(
            *(
                _prepare(
                    _deps(async_sessionmaker(engine, expire_on_commit=False), transport),
                    admission,
                    tenant=tenant,
                    account=account,
                )
                for engine in engines
            )
        )
    finally:
        for engine in engines:
            await engine.dispose()

    assert all(isinstance(result, PreparedTurn) for result in both)
    session_ids = {result.ma_session_id for result in both if isinstance(result, PreparedTurn)}
    assert len(session_ids) == 1, (
        "the advisory lock is what stops two mentions minting two sessions for one task"
    )
    assert transport.creates == 1
    assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 1


@pytest.mark.parametrize(
    ("pool_size", "gate_limit"),
    [(20, 6), (20, 1), (2, 1)],
    ids=["pre-fix-unbounded-reference", "bounded-same-pool", "bounded-burst"],
)
@pytest.mark.parametrize("replacement", [False, True], ids=["fresh", "replacement"])
async def test_fresh_burst_waits_before_pool_checkout(
    db_session: AsyncSession,
    db_schema: str,
    monkeypatch: pytest.MonkeyPatch,
    pool_size: int,
    gate_limit: int,
    replacement: bool,
) -> None:
    """Fresh and replacement bursts leave room for short DB transactions."""
    import daimon.core.turn.prepare as turn_prepare
    from daimon.core.session_preparation_gate import PreparationGate, preparation_counts

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    engine = create_async_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        connect_args={"server_settings": {"search_path": f"{db_schema},public"}},
        pool_size=pool_size,
        max_overflow=0,
        pool_timeout=0.05,
    )
    sm = async_sessionmaker(engine, expire_on_commit=False)
    transport = _Transport()
    deps = replace(_deps(sm, transport), preparation_gate=PreparationGate(gate_limit))
    admission = _admission(account=account)
    if replacement:
        for index in range(6):
            await _prepare(
                deps, admission, tenant=tenant, account=account, thread_id=f"fresh-{index}"
            )
        moved = _agent(model_id="claude-opus-5")
        _register(transport.state, moved)
        admission = _admission(account=account, agent=moved)
    original = turn_prepare.create_ma_session
    upstream_calls = 0
    checked_out_at: dict[int, float] = {}
    held_s = 0.0
    peak_checked_out = 0

    async def slow_create(*args: Any, **kwargs: Any) -> Any:
        nonlocal upstream_calls
        upstream_calls += 1
        assert cast(QueuePool, engine.sync_engine.pool).checkedout() >= 1
        await asyncio.sleep(0.12)
        return await original(*args, **kwargs)

    def checkout(dbapi: object, record: object, proxy: object) -> None:
        nonlocal peak_checked_out
        checked_out_at[id(record)] = time.monotonic()
        peak_checked_out = max(
            peak_checked_out, cast(QueuePool, engine.sync_engine.pool).checkedout()
        )

    def checkin(dbapi: object, record: object) -> None:
        nonlocal held_s
        held_s += time.monotonic() - checked_out_at.pop(id(record))

    monkeypatch.setattr(turn_prepare, "create_ma_session", slow_create)
    event.listen(engine.sync_engine.pool, "checkout", checkout)
    event.listen(engine.sync_engine.pool, "checkin", checkin)
    try:
        tasks = [
            asyncio.create_task(
                _prepare(
                    deps,
                    admission,
                    tenant=tenant,
                    account=account,
                    thread_id=f"fresh-{index}",
                )
            )
            for index in range(6)
        ]
        await asyncio.sleep(0.04)
        if gate_limit == 1:
            assert preparation_counts()["waiting"] >= 4
        results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)
        assert all(isinstance(result, PreparedTurn) for result in results)
        assert upstream_calls == 6
        assert peak_checked_out <= pool_size
        assert held_s >= 0.72, "the advisory-lock connection still spans upstream creation"
        logging.getLogger(__name__).info(
            "fresh_burst_measurement mode=%s connection_seconds=%.3f "
            "per_session=%.3f peak_checked_out=%d",
            f"bounded_pool_{pool_size}" if gate_limit == 1 else "unbounded_reference",
            held_s,
            held_s / 6,
            peak_checked_out,
        )
        assert preparation_counts() == {"waiting": 0, "active": 0}
    finally:
        event.remove(engine.sync_engine.pool, "checkout", checkout)
        event.remove(engine.sync_engine.pool, "checkin", checkin)
        await engine.dispose()


async def test_two_callers_in_one_thread_each_refresh_only_their_own_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    first_account = await make_account(db_session, tenant=tenant)
    second_account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    mine = await _prepare(
        deps, _admission(account=first_account), tenant=tenant, account=first_account
    )
    theirs = await _prepare(
        deps, _admission(account=second_account), tenant=tenant, account=second_account
    )
    assert isinstance(mine, PreparedTurn) and isinstance(theirs, PreparedTurn)
    assert mine.ma_session_id != theirs.ma_session_id, "a thread session is per caller"
    their_resources_before = list(transport.state.resources[theirs.ma_session_id])

    async with db_session_factory() as session, session.begin():
        await new_agent_file(
            session,
            tenant,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID),
            key="KEY",
            content="v",
        )

    refreshed = await _prepare(
        deps, _admission(account=first_account), tenant=tenant, account=first_account
    )

    assert isinstance(refreshed, PreparedTurn)
    assert refreshed.continuity.applied == ("env_file",)
    assert transport.state.resources[theirs.ma_session_id] == their_resources_before, (
        "one caller's key must never be mounted into another caller's session"
    )
    their_row = await _live_row(db_session_factory, tenant=tenant, account=second_account)
    assert their_row is not None and their_row.effective_config is not None
    assert their_row.effective_config.env_sha256 is None, (
        "the other caller's session is refreshed at their own next bind, not here"
    )


async def test_a_legacy_row_without_a_snapshot_is_backfilled_and_reused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    client = transport.client()
    created = await client.beta.sessions.create(agent=_AGENT_ID, environment_id=_ENV_ID)

    async with db_session_factory() as session, session.begin():
        legacy = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="thread-1",
            account_id=account.id,
            ma_session_id=created.id,
            ma_agent_id=_AGENT_ID,
        )
    assert legacy.effective_config is None, "the pre-continuity shape records no configuration"
    before = len(transport.paths("GET", f"/v1/sessions/{created.id}"))

    prepared = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)

    assert isinstance(prepared, PreparedTurn)
    assert prepared.ma_session_id == created.id, "a legacy row is still reused"
    retrieves = transport.paths("GET", f"/v1/sessions/{created.id}")
    assert len(retrieves) - before == 1, "a legacy row costs exactly one sessions.retrieve"
    backfilled = await get_thread_session_by_id(db_session, id=legacy.id)
    assert backfilled is not None and backfilled.effective_config is not None, (
        "what the session was found to be running must be written back to the row"
    )
    assert backfilled.effective_config.model_id == _MODEL
    assert backfilled.effective_config.github_mode == "app"


@pytest.mark.parametrize("unknown_identity", [False, True])
async def test_retired_github_key_session_starts_fresh_without_its_env_mount(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    unknown_identity: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    client = transport.client()
    file = await client.beta.files.upload(
        file=("legacy.env", b"GH_TOKEN=synthetic\n", "text/plain")
    )
    created = await client.beta.sessions.create(
        agent=_AGENT_ID,
        environment_id=_ENV_ID,
        resources=[{"type": "file", "file_id": file.id, "mount_path": "/workspace/.env"}],
    )
    assert any(resource.type == "file" for resource in transport.state.resources[created.id])
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID)
    async with db_session_factory() as session, session.begin():
        mapping = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="thread-1",
            account_id=account.id,
            ma_session_id=created.id,
            ma_agent_id=None if unknown_identity else _AGENT_ID,
        )
        await session.execute(
            text("""
                INSERT INTO agent_files (tenant_id, agent_id, key, content)
                VALUES (:tenant, :agent, 'GH_TOKEN', 'synthetic')
            """),
            {"tenant": tenant.id, "agent": agent_uuid},
        )
        # 0105 sets this marker and retires the DB key in one transaction.
        await session.execute(
            text("""
                UPDATE thread_sessions
                SET fresh_start_requested_at=now(), budget_channel_id=''
                WHERE id=:id
            """),
            {"id": mapping.id},
        )
        await session.execute(
            text("DELETE FROM agent_files WHERE tenant_id=:tenant AND agent_id=:agent"),
            {"tenant": tenant.id, "agent": agent_uuid},
        )

    if not unknown_identity:
        transport.retrieve_error = 400
        blocked = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
        assert isinstance(blocked, PreparationBusy), "a failed metadata read must not reuse the key"
        still_marked = await get_thread_session_by_id(db_session, id=mapping.id)
        assert still_marked is not None and still_marked.fresh_start_requested_at is not None
        transport.retrieve_error = None

    prepared = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(prepared, PreparedTurn)
    assert prepared.ma_session_id != created.id
    assert not any(
        resource.type == "file" for resource in transport.state.resources[prepared.ma_session_id]
    ), "the new session must not mount the retired token file"
    old = await get_thread_session_by_id(db_session, id=mapping.id)
    assert old is not None and old.status == "retired"


async def test_a_responder_change_without_a_handoff_binding_leaves_the_workspace_alone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    other = _agent(agent_id="ag_other")
    _register(transport.state, other)

    with pytest.raises(SessionAgentMismatch):
        await _prepare(
            deps, _admission(account=account, agent=other), tenant=tenant, account=account
        )

    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.ma_session_id == first.ma_session_id, (
        "one agent's workspace is not another's to take over"
    )
    assert row.status == "live"
    assert transport.creates == 1


@pytest.mark.parametrize("space_change", [False, True])
async def test_a_responder_change_authorized_by_a_handoff_binding_replaces_the_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    space_change: bool,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(
        deps,
        _admission(account=account),
        tenant=tenant,
        account=account,
        space_binding="north" if space_change else None,
    )
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None

    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        assert first.admission.agent.mcp_servers == successor_agent.mcp_servers
        await _exhaust_receiver_offers(session, old_row, first.admission.agent)
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="channel-1")

    handed = await _prepare(
        deps,
        _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
        tenant=tenant,
        account=account,
        space_binding="south" if space_change else None,
    )

    assert isinstance(handed, PreparedTurn), "an authorized handoff continues the task"
    assert handed.ma_session_id != first.ma_session_id, "under the new agent's own session"
    assert handed.snapshot is not None and handed.snapshot.receiver_offered == ()
    assert handed.continuity.state == "replaced"
    assert handed.continuity.applied == ("agent_identity",)
    assert handed.continuity.crossed_space is space_change
    superseded = await get_thread_session_by_id(db_session, id=old_row.id)
    assert superseded is not None and superseded.status == "superseded"
    assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 1


async def test_a_responder_change_does_not_run_the_new_agent_on_the_old_agents_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Observed on staging: `hand_off_task` dispatched its follow-up turn while
    the source agent's own turn marker was still fresh. The uniform deferral
    ran that turn on the CURRENT session — the source agent's workspace,
    credentials and memory — while the footer named the destination. A
    responder change is the one change that has nowhere safe to defer to."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None

    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="channel-1")
        await mark_turn_active(
            session, id=old_row.id, active_turn_message_id="msg-in-flight", now=_NOW
        )
    before = len(transport.calls)

    busy = await _prepare(
        deps,
        _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
        tenant=tenant,
        account=account,
    )

    assert isinstance(busy, PreparationBusy), (
        "the incoming responder must not be handed the outgoing responder's session"
    )
    assert busy.pending_reasons == ("agent_identity",)
    assert busy.retry_after > _NOW, "the caller is told when the switch can be made"
    assert transport.calls[before:] == [], "no turn is prepared, so MA is not touched at all"
    unchanged = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert unchanged is not None and unchanged.id == old_row.id, (
        "the in-flight session is left exactly as it was"
    )
    assert transport.creates == 1, "and no successor is created behind the running turn"


async def test_a_responder_change_proceeds_once_the_turn_marker_has_gone_stale(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A marker older than the per-turn ceiling belongs to a turn that died
    with its process, so it must not block the switch forever."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None

    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="channel-1")
        await mark_turn_active(
            session,
            id=old_row.id,
            active_turn_message_id="msg-abandoned",
            now=_NOW - timedelta(seconds=TURN_CEILING_S + 1),
        )

    handed = await _prepare(
        deps,
        _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
        tenant=tenant,
        account=account,
    )

    assert isinstance(handed, PreparedTurn), "an abandoned marker must not wedge the thread"
    assert handed.ma_session_id != first.ma_session_id
    assert handed.continuity.applied == ("agent_identity",)
    superseded = await get_thread_session_by_id(db_session, id=old_row.id)
    assert superseded is not None and superseded.status == "superseded"


async def test_the_callers_unsaved_work_answer_reaches_the_transfer_hook_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The question is answered in one turn and used in the next, so the answer
    rides the caller's row into the replacement it was given for — and is gone
    from the row afterwards, so it cannot govern a second one."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    old_row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert old_row is not None
    async with db_session_factory() as session, session.begin():
        await set_pending_unsaved_work(session, id=old_row.id, choice="leave")

    seen: list[Any] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        seen.append(kwargs["unsaved_work"])
        return _prepared_replacement(user_prefix="")

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    second = await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert isinstance(second, PreparedTurn)
    assert seen == ["leave"], "the transfer decides what to capture from the caller's answer"
    closed = await get_thread_session_by_id(db_session, id=old_row.id)
    assert closed is not None and closed.pending_unsaved_work is None, (
        "one answer governs one replacement"
    )


async def test_a_caller_who_was_never_asked_carries_no_unsaved_work_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)

    seen: list[Any] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        seen.append(kwargs["unsaved_work"])
        return _prepared_replacement(user_prefix="")

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    await _prepare(
        deps,
        _admission(account=account, agent=moved),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert seen == [None], "an unanswered question is None, which the transfer reads as 'capture'"


@pytest.mark.parametrize("active", [False, True])
@pytest.mark.parametrize("fresh_start", [False, True])
async def test_tightening_memory_access_never_runs_the_writable_session(
    active: bool,
    fresh_start: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    if active:
        async with db_session_factory.begin() as session:
            await mark_turn_active(session, id=row.id, active_turn_message_id="in-flight", now=_NOW)

    async def forbidden_checkpoint(**kwargs: Any) -> Any:
        pytest.fail("a writable session must not execute a checkpoint after policy tightens")

    if fresh_start:
        async with db_session_factory.begin() as session:
            await request_fresh_start(session, id=row.id, at=_NOW)
    restricted = replace(admission, memory_read_only=True)
    second = await _prepare(
        deps, restricted, tenant=tenant, account=account, transfer=forbidden_checkpoint
    )
    if active:
        assert isinstance(second, PreparationBusy)
        assert second.pending_reasons == (() if fresh_start else ("memory_access",))
        assert transport.creates == 1
    else:
        assert isinstance(second, PreparedTurn)
        assert second.ma_session_id != first.ma_session_id
        assert second.continuity.applied == (() if fresh_start else ("memory_access",))
        current = await _live_row(db_session_factory, tenant=tenant, account=account)
        assert current is not None and current.effective_config is not None
        assert current.effective_config.memory_read_only
        third = await _prepare(deps, restricted, tenant=tenant, account=account)
        assert isinstance(third, PreparedTurn)
        assert third.ma_session_id == second.ma_session_id


@pytest.mark.parametrize("memory", ["both", "shared-only", "shared-off", "shared-unavailable"])
async def test_existing_private_chat_tightens_shared_memory_at_most_once(
    memory: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    transport.fail_shared_memory_create = memory == "shared-unavailable"
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)
    if memory == "shared-only":
        admission = _with_features(admission, memory_personal="off")
    if memory == "shared-off":
        admission = _with_features(admission, memory_shared="off")
    scope = "dm:private-chat"
    # Create the pre-deployment resources in the same slot without the new mount policy.
    old = await _prepare(deps, admission, tenant=tenant, account=account, thread_id=scope)
    assert isinstance(old, PreparedTurn)
    assert all(mount.access == "read_write" for mount in _mounted_stores(transport, old))
    if memory == "shared-unavailable":
        assert old.snapshot is not None and old.snapshot.memory_store_id is None
        # A store becomes available after this session failed to mount it.
        async with db_session_factory.begin() as session:
            await insert_memory_store(
                session,
                tenant_id=tenant.id,
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=admission.agent.id),
                memory_store_id="memstore_recovered",
            )

    async def forbidden_checkpoint(**kwargs: Any) -> Any:
        pytest.fail("the predecessor must not execute a checkpoint with writable shared memory")

    private = replace(admission, private_dm_id=scope)
    next_turn = await _prepare(
        deps,
        private,
        tenant=tenant,
        account=account,
        thread_id=scope,
        transfer=forbidden_checkpoint,
    )
    assert isinstance(next_turn, PreparedTurn)
    if memory in ("both", "shared-only"):
        assert next_turn.ma_session_id != old.ma_session_id
        assert next_turn.continuity.applied == ("memory_access",)
        assert next_turn.continuity.transfer_kind is None
        assert next_turn.snapshot is not None and next_turn.snapshot.shared_memory_read_only
        shared_id = next_turn.snapshot.memory_store_id
        personal_id = next_turn.snapshot.personal_memory_store_id
        mounts = {
            mount.memory_store_id: mount.access for mount in _mounted_stores(transport, next_turn)
        }
        assert shared_id is not None and mounts[shared_id] == "read_only"
        if memory == "both":
            assert personal_id is not None and mounts[personal_id] == "read_write"
    else:
        assert next_turn.ma_session_id == old.ma_session_id

    third = await _prepare(deps, private, tenant=tenant, account=account, thread_id=scope)
    assert isinstance(third, PreparedTurn)
    assert third.ma_session_id == next_turn.ma_session_id
    assert transport.creates == (2 if memory in ("both", "shared-only") else 1)


async def _repoint_shared_store(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant: TenantRow, store_id: str
) -> None:
    """Point the agent's shared memory binding at another store, as a place moving
    to its own store would."""
    from daimon.core._models import AgentMemoryStore
    from sqlalchemy import update

    async with sessionmaker.begin() as session:
        await session.execute(
            update(AgentMemoryStore)
            .where(
                AgentMemoryStore.tenant_id == tenant.id,
                AgentMemoryStore.agent_id
                == derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_AGENT_ID),
            )
            .values(memory_store_id=store_id)
        )


@pytest.mark.parametrize("budget_moves", [False, True], ids=["store-only", "with-budget-channel"])
@pytest.mark.parametrize("active", [False, True], ids=["idle", "active"])
async def test_leaving_a_memory_store_carries_nothing_and_never_reruns_the_old_session(
    active: bool,
    budget_moves: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The old session has read the store it leaves. An idle one is replaced
    with nothing checkpointed or transferred into the new store; an active one
    refuses the turn rather than being handed back while replacement waits.
    A billing channel changing at the same time picks another replacement
    reason, and must not let the old store's work through either."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first_admission = replace(_admission(account=account), budget_channel_id="channel-a")
    admission = (
        replace(first_admission, budget_channel_id="channel-b") if budget_moves else first_admission
    )
    first = await _prepare(deps, first_admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    if active:
        async with db_session_factory.begin() as session:
            await mark_turn_active(session, id=row.id, active_turn_message_id="in-flight", now=_NOW)
    await _repoint_shared_store(db_session_factory, tenant=tenant, store_id="memstore_elsewhere")

    async def forbidden_transfer(**kwargs: Any) -> Any:
        pytest.fail("work read from the old store must not be carried into another one")

    second = await _prepare(
        deps, admission, tenant=tenant, account=account, transfer=forbidden_transfer
    )

    reason = "budget_channel" if budget_moves else "memory_store"
    if active:
        assert isinstance(second, PreparationBusy)
        assert reason in second.pending_reasons
        assert transport.creates == 1
    else:
        assert isinstance(second, PreparedTurn)
        assert second.ma_session_id != first.ma_session_id
        assert reason in second.continuity.applied
        mounted = transport.state.sessions[second.ma_session_id].resources
        stores = [r for r in mounted if r.type == "memory_store"]
        assert [getattr(r, "memory_store_id", None) for r in stores][:1] == ["memstore_elsewhere"]


@pytest.mark.parametrize(
    ("recorded", "desired", "leaves"),
    [
        (("memstore_a", None), ("memstore_b", None), True),
        ((None, None), ("memstore_b", None), False),
        (("memstore_a", "personal_a"), ("memstore_a", "personal_b"), True),
        (("memstore_a", "personal_a"), ("memstore_a", None), True),
        (("memstore_a", None), ("memstore_a", "personal_a"), False),
        (("memstore_a", "personal_a"), ("memstore_a", "personal_a"), False),
    ],
    ids=[
        "shared-changes",
        "shared-gained",
        "personal-changes",
        "personal-dropped",
        "personal-gained",
        "unchanged",
    ],
)
def test_only_a_mounted_store_that_changes_is_a_memory_boundary(
    recorded: tuple[str | None, str | None],
    desired: tuple[str | None, str | None],
    leaves: bool,
) -> None:
    from daimon.core.session_preparation import (
        _leaves_memory_store,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.session_snapshot import SessionSnapshot

    def snapshot(stores: tuple[str | None, str | None]) -> SessionSnapshot:
        return SessionSnapshot(
            ma_agent_id="agent_baseline",
            model_id="claude-sonnet-5",
            system_sha256="system-hash",
            skills_sha256="skills-hash",
            environment_id="env_baseline",
            repo_url=None,
            repo_branch=None,
            memory_store_id=stores[0],
            personal_memory_store_id=stores[1],
            vault_id=None,
            tools_sha256="tools-hash",
            mcp_servers_sha256="mcp-hash",
            env_sha256="env-hash",
            agent_version=1,
            agent_name="research-bot",
        )

    assert _leaves_memory_store(snapshot(recorded), snapshot(desired)) is leaves
    assert _leaves_memory_store(None, snapshot(desired)) is False


@pytest.mark.parametrize(
    ("sealed", "is_dm", "dm_read_only", "expected", "platform"),
    [
        (False, False, False, False, "discord"),
        (True, False, False, True, "discord"),
        (False, True, False, False, "discord"),
        (False, True, True, True, "discord"),
        (False, True, True, True, "teams"),
        (False, True, False, False, "teams"),
        (False, True, False, False, "slack"),
    ],
    ids=[
        "open-channel",
        "sealed-thread",
        "open-dm",
        "restricted-dm",
        "restricted-teams-chat",
        "open-teams-chat",
        "open-slack-dm",
    ],
)
async def test_admission_origin_controls_the_actual_memory_mount(
    sealed: bool,
    is_dm: bool,
    dm_read_only: bool,
    expected: bool,
    platform: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.testing.factories import make_ledger_entry, make_tenant_config
    from daimon.testing.ma import resolved_agent_env_router

    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            sealed_channel_ids=("channel-1",) if sealed else (),
        ),
    )
    await set_workspace_feature(
        db_session,
        None,
        tenant_id=tenant.id,
        platform=platform,
        key="dm_memory_read_only",
        value="on" if dm_read_only else "off",
        account_id=None,
        surface="cli",
    )
    await db_session.commit()
    agent = ma_agent(id=_AGENT_ID, name="daimon", tenant_id=tenant.id)
    environment = ma_environment(id=_ENV_ID, name="default", tenant_id=tenant.id)
    transport = _Transport()
    _register(transport.state, agent)
    deps = _deps(db_session_factory, transport)
    admission_deps = replace(
        deps, anthropic=build_fake_anthropic(resolved_agent_env_router(agent, environment).dispatch)
    )
    admission = await admit_chat(
        admission_deps,
        tenant,
        platform=platform,
        channel_id="channel-1",
        thread_id="thread-1",
        is_dm=is_dm,
        now=_NOW,
    )
    fresh = await create_fresh_session(
        deps,
        admission,
        tenant_id=tenant.id,
        platform=platform,
        thread_id="thread-1",
        session_account_id=admission.account_id,
    )
    assert fresh.snapshot.memory_store_id is not None
    assert fresh.snapshot.memory_read_only is expected
    observed = await deps.anthropic.beta.sessions.retrieve(fresh.ma_session_id)
    mounts = {r.memory_store_id: r.access for r in observed.resources if r.type == "memory_store"}
    assert fresh.snapshot.personal_memory_store_id is not None
    assert mounts[fresh.snapshot.memory_store_id] == (
        "read_only" if expected or is_dm else "read_write"
    )
    assert mounts[fresh.snapshot.personal_memory_store_id] == (
        "read_only" if expected else "read_write"
    )


async def test_restricted_turn_replaces_a_missing_legacy_session_safely(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    legacy = await new_thread_session(
        db_session,
        tenant_id=tenant.id,
        thread_id="thread-1",
        account_id=account.id,
        ma_session_id="ses_gone",
    )
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = replace(_admission(account=account), memory_read_only=True)
    prepared = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(prepared, PreparedTurn)
    assert prepared.ma_session_id != legacy.ma_session_id
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.memory_read_only


# --- the seal a successor inherits -------------------------------------------


def _sealed(
    admission: Admission, *, seal_id: str | None, also: frozenset[str] = frozenset()
) -> Admission:
    """A channel turn in thread-1 under vault, sealed by `seal_id` (or open)."""
    return replace(
        admission,
        origin_channel_id="vault",
        origin_thread_id="thread-1",
        origin_seal_ids=also | (frozenset() if seal_id is None else frozenset({seal_id})),
    )


def _sealed_stamp(transport: _Transport, session_id: str) -> str | None:
    return transport.state.sessions[session_id].metadata.get("daimon_sealed")


async def test_a_replacement_after_an_unseal_keeps_the_predecessors_seal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Sealed turn, unseal, model change: the successor carries the old work
    and must stay under the seal it was written under."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(
        deps, _sealed(_admission(account=account), seal_id="vault"), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    assert _sealed_stamp(transport, first.ma_session_id) == "vault"

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    second = await _prepare(
        deps,
        _sealed(_admission(account=account, agent=moved), seal_id=None),
        tenant=tenant,
        account=account,
    )

    assert isinstance(second, PreparedTurn)
    assert second.continuity.state == "replaced"
    assert _sealed_stamp(transport, second.ma_session_id) == "vault"


async def test_an_environment_switch_successor_keeps_the_predecessors_seal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A channel's environment changes under a sealed conversation: the session
    in the new environment carries the old work, so it keeps the old seal ids,
    even once the channel was unsealed in between."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    first = await _prepare(
        deps,
        _sealed(_admission(account=account), seal_id="vault", also=frozenset({"thread-1"})),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)
    switched = replace(
        _sealed(_admission(account=account), seal_id=None),
        environment=ma_environment(id="env_gpu", name="gpu", created_at=_NOW.isoformat()),
    )
    second = await _prepare(deps, switched, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn)
    assert second.continuity.state == "replaced", "a new environment replaces the session"
    assert transport.state.sessions[second.ma_session_id].environment_id == "env_gpu", (
        "the successor runs in the channel's new environment"
    )
    assert _sealed_stamp(transport, second.ma_session_id) == "thread-1,vault", (
        "the successor inherits every seal id its predecessor ran under"
    )


async def test_a_transcript_or_bundle_transfer_keeps_the_predecessors_seal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        _sealed(_admission(account=account), seal_id="thread-1"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)

    async def _transfer(**_kwargs: Any) -> PreparedReplacement:
        return _prepared_replacement(user_prefix="Carrying the transcript over.")

    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    second = await _prepare(
        deps,
        _sealed(_admission(account=account, agent=moved), seal_id="vault"),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert isinstance(second, PreparedTurn)
    assert second.continuity.transfer_kind == "transcript"
    assert _sealed_stamp(transport, second.ma_session_id) == "thread-1,vault", (
        "the thread seal it inherits is kept beside the channel seal of this turn"
    )


async def test_a_handoff_successor_keeps_the_predecessors_seal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps, _sealed(_admission(account=account), seal_id="vault"), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="vault")

    handed = await _prepare(
        deps,
        _sealed(
            _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
            seal_id=None,
        ),
        tenant=tenant,
        account=account,
    )

    assert isinstance(handed, PreparedTurn)
    assert handed.continuity.state == "replaced"
    assert _sealed_stamp(transport, handed.ma_session_id) == "vault"


async def test_a_sealed_turn_on_a_reused_session_keeps_its_narrower_seal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Thread sealed on its own, then its channel sealed: both stay recorded."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        _sealed(_admission(account=account), seal_id="thread-1"),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)

    from daimon.core.turn.prepare import (
        _stamp_reused_seal,  # pyright: ignore[reportPrivateUsage]
    )

    reused = await _prepare(
        deps, _sealed(_admission(account=account), seal_id="vault"), tenant=tenant, account=account
    )
    assert isinstance(reused, PreparedTurn) and reused.reused
    await _stamp_reused_seal(deps, reused, tenant_id=tenant.id, now=lambda: _NOW)
    await transport.client().beta.sessions.events.send(
        reused.ma_session_id, events=[{"type": "user.message", "content": []}]
    )

    assert _sealed_stamp(transport, reused.ma_session_id) == "thread-1,vault"


async def test_a_successor_of_an_unreadable_predecessor_is_sealed_to_its_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    async with db_session_factory() as session, session.begin():
        gone = await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="thread-1",
            account_id=account.id,
            ma_session_id="sess_gone",
            ma_agent_id=_AGENT_ID,
        )
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    fresh = await create_fresh_session(
        deps,
        _sealed(_admission(account=account), seal_id=None),
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-1",
        session_account_id=account.id,
        predecessor_id=gone.id,
    )

    assert _sealed_stamp(transport, fresh.ma_session_id) == "thread-1"


async def test_a_thread_sealed_with_its_parent_records_both_seals(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Fresh and reused alike: unsealing the parent must leave the thread seal."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    both = _sealed(_admission(account=account), seal_id="vault", also=frozenset({"thread-1"}))

    first = await _prepare(deps, both, tenant=tenant, account=account)

    assert isinstance(first, PreparedTurn)
    assert _sealed_stamp(transport, first.ma_session_id) == "thread-1,vault"


# --- Same-thread handoff: the channel's agent changed under a running thread ---------


async def _changed_channel_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    sealed: bool = False,
) -> tuple[TenantRow, _Transport, TurnDeps, TurnDeps, Any]:
    """A thread whose first turn ran as `daimon`, then channel-1 switched to research-bot.

    Returns the tenant, the sessions transport, the prepare deps, the admission
    deps (whose MA serves both agents) and the first prepared turn.
    """
    from daimon.testing.factories import make_ledger_entry, make_tenant_config
    from daimon.testing.ma import resolved_agent_env_router
    from mux.testing.drivers.anthropic.ma import MARouter

    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    if sealed:
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(sealed_channel_ids=("channel-1",)),
        )
    await db_session.commit()
    daimon = ma_agent(id=_AGENT_ID, name="daimon", tenant_id=tenant.id)
    research = ma_agent(id="ag_research", name="research-bot", tenant_id=tenant.id)
    environment = ma_environment(id=_ENV_ID, name="default", tenant_id=tenant.id)
    transport = _Transport()
    _register(transport.state, daimon)
    _register(transport.state, research)
    deps = _deps(db_session_factory, transport)
    router = MARouter()
    router.add_agent_list(daimon, research)
    resolved_agent_env_router(daimon, environment, router=router)
    router.add_agent(research)
    admission_deps = replace(deps, anthropic=build_fake_anthropic(router.dispatch))
    first_admission = await admit_chat(
        admission_deps, tenant, channel_id="channel-1", thread_id="thread-1", now=_NOW
    )
    account = await _account_of(db_session_factory, first_admission.account_id)
    first = await _prepare(deps, first_admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    async with db_session_factory.begin() as session:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="channel-1"),
            tenant_id=tenant.id,
            agent_name="research-bot",
        )
    return tenant, transport, deps, admission_deps, first


async def _account_of(
    sessionmaker: async_sessionmaker[AsyncSession], account_id: uuid.UUID
) -> AccountRow:
    from daimon.core.stores.accounts import get_account

    async with sessionmaker() as session:
        account = await get_account(session, account_id)
    assert account is not None
    return account


async def _admit_next(admission_deps: TurnDeps, tenant: TenantRow) -> Admission:

    return await admit_chat(
        admission_deps, tenant, channel_id="channel-1", thread_id="thread-1", now=_NOW
    )


@pytest.mark.parametrize(
    ("old_seal", "carried"),
    [("vault", True), ("vault-elsewhere", False)],
    ids=["inside-the-seal", "outside-the-seal"],
)
async def test_a_handoff_carries_the_old_work_only_to_an_agent_inside_its_seal(
    old_seal: str,
    carried: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The old session ran under `old_seal`; the new agent runs in thread-1 under vault.
    Its transcript reaches the new agent only when the new agent could read it there."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps,
        replace(_sealed(_admission(account=account), seal_id=old_seal), origin_channel_id=old_seal),
        tenant=tenant,
        account=account,
    )
    assert isinstance(first, PreparedTurn)
    assert _sealed_stamp(transport, first.ma_session_id) == old_seal
    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="vault")
    calls: list[str] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        calls.append(kwargs["old_session_id"])
        return _prepared_replacement(user_prefix="x")

    handed = await _prepare(
        deps,
        _sealed(
            _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
            seal_id="vault",
        ),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert isinstance(handed, PreparedTurn)
    assert handed.continuity.state == "replaced"
    if carried:
        assert calls == [first.ma_session_id]
        assert handed.continuity.transfer_kind == "transcript"
    else:
        assert calls == [], "nothing from outside the new agent's seal is built or carried"
        assert handed.continuity.transfer_kind is None
        assert handed.continuity.user_prefix == ""


async def _handoff_policy(factory, tenant_id, value):
    async with factory.begin() as db:
        await lock_access_policy(db, tenant_id=tenant_id)
        await set_access_policy(db, tenant_id=tenant_id, policy=value)


@pytest.mark.parametrize("status", [400, 429, 500])
@pytest.mark.parametrize("reason", ["model", "memory_access"])
async def test_replacement_retries_when_source_status_is_unavailable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    status: int,
    reason: str,
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    deps.anthropic.max_retries = 0
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    changed = (
        replace(admission, agent=_agent(model_id="claude-opus-5"))
        if reason == "model"
        else replace(admission, memory_read_only=True)
    )
    _register(transport.state, changed.agent)
    transport.retrieve_error = status
    busy = await _prepare(deps, changed, tenant=tenant, account=account)
    assert isinstance(busy, PreparationBusy)
    assert busy.pending_reasons == (reason,)
    assert busy.retry_after > _NOW
    live = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert live is not None and live.ma_session_id == first.ma_session_id
    assert transport.creates == 1
    transport.retrieve_error = None
    retried = await _prepare(deps, changed, tenant=tenant, account=account, now=busy.retry_after)
    assert isinstance(retried, PreparedTurn)
    assert retried.ma_session_id != first.ma_session_id


async def test_missing_legacy_source_is_not_retrieved_again_for_memory_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    async with db_session_factory.begin() as session:
        await new_thread_session(
            session,
            tenant_id=tenant.id,
            thread_id="thread-1",
            account_id=account.id,
            ma_session_id="sess_missing",
        )
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = replace(_admission(account=account), memory_read_only=True)
    result = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(result, PreparedTurn)
    assert result.ma_session_id != "sess_missing"
    assert len(transport.paths("GET", "/v1/sessions/sess_missing")) == 1


def _mark_headless_handle(transport, session_id):
    """The handle variant models an agent-chat-created session, with no human origin."""
    native = transport.state.sessions[session_id]
    transport.state.sessions[session_id] = native.model_copy(
        update={"metadata": {**(native.metadata or {}), "daimon_agent_chat": "true"}}
    )


@pytest.mark.parametrize("entry", ["handle", "prepared"])
async def test_concurrent_sends_and_replacement_preserve_pool_headroom(
    db_session, db_committing_engine, db_schema, monkeypatch, entry
):
    """Sol's paused production recheck probe, with preparation and replacement.

    Use the exact default 5+10 pool. Only scheduling and MA transport are
    controlled; ownership, authorization, retirement and PostgreSQL locks are
    real. Shorten the pool timeout so the original cycle fails quickly.
    """
    from daimon.core.session_mutation import SessionRetired
    from daimon.core.turn import run as turn_run
    from daimon.testing.db import build_test_engine
    from daimon.testing.turn_fakes import RecordingLifecycle

    seed_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, _, first = await _changed_channel_agent(db_session, seed_factory)
    account = await _account_of(seed_factory, first.admission.account_id)
    message_turns = [
        await _prepare_message(deps, first, tenant=tenant, account=account) for _ in range(15)
    ]
    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        db_schema,
        pool_size=5,
        max_overflow=10,
        pool_timeout=2,
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    deps = replace(deps, sessionmaker=factory)
    router = MARouter()
    router.add_agent_list(first.admission.agent)
    router.add_agent(first.admission.agent)
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(transport.state), router.dispatch)
    )
    runtime = SimpleNamespace(
        client=client,
        fernet=None,
        session_factory=factory,
        membership_resolver=deps.membership_resolver,
        settings=SimpleNamespace(
            mcp=deps.mcp,
            tool_safety=deps.tool_safety,
            billing=SimpleNamespace(markup=Decimal(1)),
        ),
    )
    auth = AuthIdentity(
        account_id=first.admission.account_id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user-1",
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=first.admission.agent.id),
    )
    real_recheck = _admission_recheck(
        auth,
        sessionmaker=factory,
        membership_resolver=deps.membership_resolver,
        tool_name="continue_turn",
        agent_names=None,
    )
    entered, release = asyncio.Event(), asyncio.Event()

    async def paused_recheck():
        entered.set()
        await release.wait()
        await real_recheck()

    original_decide = turn_run.decide_before_send
    decisions = 0

    def paused_decide(*args, **kwargs):
        nonlocal decisions
        decide = original_decide(*args, **kwargs)
        decisions += 1
        first_decision = decisions == 1

        async def checked():
            if first_decision:
                entered.set()
                await release.wait()
            await decide()

        return checked

    if entry == "prepared":
        monkeypatch.setattr(turn_run, "decide_before_send", paused_decide)

    async def send(index):
        if entry == "handle":
            _mark_headless_handle(transport, first.ma_session_id)
            return await _continue_turn_impl(
                runtime,
                auth,
                first.ma_session_id,
                f"message {index}",
                recheck=paused_recheck if index == 0 else real_recheck,
            )

        async def reseed():
            return f"message {index}"

        return await turn_run.run_prepared_turn(
            deps,
            message_turns[index],
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            external_user_id="user-1",
            user_message=f"message {index}",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda _: RecordingLifecycle(),
            render_interval_s=0.001,
        )

    async def replacement():
        async with seed_factory.begin() as db:
            await request_fresh_start(db, id=first.mapping_id, at=_NOW)
        return await _prepare(deps, first.admission, tenant=tenant, account=account)

    async def compatible_preparation():
        try:
            return await _prepare(deps, first.admission, tenant=tenant, account=account)
        except SessionBusyError as error:
            # The fresh-start request can land after compatible preparation
            # releases its lock for vault I/O. Its final recheck must refuse
            # that stale result; retry against the now-current mapping.
            assert error.pending_reasons == ("session_changed",)
            return await _prepare(deps, first.admission, tenant=tenant, account=account)

    gates = _observe_send_gates(monkeypatch, threshold=15)
    tasks = []
    try:
        tasks.append(asyncio.create_task(send(0)))
        await asyncio.wait_for(entered.wait(), 5)
        tasks.extend(asyncio.create_task(send(i)) for i in range(1, 15))
        # All peers must reach their queue before releasing the holder: the
        # real PostgreSQL fence on legacy, the binding lease on mux. Try-lock
        # contenders now back off outside the pool/gate.
        await asyncio.wait_for(gates.reached.wait(), 15)
        tasks.append(asyncio.create_task(compatible_preparation()))
        tasks.append(asyncio.create_task(replacement()))
        release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 15)
        assert not isinstance(results[0], BaseException), (
            "fence holder cannot recheck because waiters exhaust its shared pool",
            results[0],
        )
        assert all(
            not isinstance(r, BaseException) or isinstance(r, SessionRetired) for r in results[:15]
        ), results
        assert all(isinstance(r, PreparedTurn) for r in results[15:]), results[15:]
        assert transport.state.sessions[first.ma_session_id].archived_at is not None
        assert any(e["type"] == "user.message" for e in transport.state.events[first.ma_session_id])
        gates.assert_turn_path(prepared_entry=entry == "prepared")
    finally:
        release.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await client.close()
        await deps.anthropic.close()
        await engine.dispose()


@pytest.mark.parametrize("entry", ["handle", "prepared"])
async def test_sends_complete_while_two_replacements_block_on_ma_io(
    db_session, db_committing_engine, db_schema, monkeypatch, entry
):
    """Two checkpoints, then two MA creates, must leave sends usable at 5+10."""
    from daimon.core.session_preparation_gate import PreparationGate
    from daimon.core.turn import run as turn_run
    from daimon.testing.db import build_test_engine
    from daimon.testing.turn_fakes import RecordingLifecycle

    seed_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, seed_factory
    )
    account = await _account_of(seed_factory, first.admission.account_id)
    send_turns = []
    for thread in ("replacement-2", "send-1", "send-2"):
        result = await _prepare(
            deps, first.admission, tenant=tenant, account=account, thread_id=thread
        )
        assert isinstance(result, PreparedTurn)
        if thread.startswith("send-"):
            send_turns.append(result)
    # One prepared turn per message sent, as adapters prepare: a turn is not reused.
    phase_turns = {
        phase: [
            await _prepare_message(
                deps, turn, tenant=tenant, account=account, thread_id=f"send-{index + 1}"
            )
            for index, turn in enumerate(send_turns)
        ]
        for phase in ("checkpoint", "create")
    }

    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        db_schema,
        pool_size=5,
        max_overflow=10,
        pool_timeout=2,
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    deps = replace(deps, sessionmaker=factory, preparation_gate=PreparationGate(2))
    changed_agent = first.admission.agent.model_copy(
        update={"model": _agent(model_id="claude-opus-5").model}
    )
    _register(transport.state, changed_agent)
    changed = replace(first.admission, agent=changed_agent)
    checkpoint_entered, create_entered = asyncio.Event(), asyncio.Event()
    checkpoint_release, create_release = asyncio.Event(), asyncio.Event()
    checkpoints = creates = 0
    original_create = deps.anthropic.beta.sessions.create

    async def blocked_create(*args, **kwargs):
        nonlocal creates
        creates += 1
        if creates == 2:
            create_entered.set()
        await create_release.wait()
        return await original_create(*args, **kwargs)

    monkeypatch.setattr(deps.anthropic.beta.sessions, "create", blocked_create)

    async def checkpoint(**kwargs):
        nonlocal checkpoints
        await kwargs["before_send"]()
        checkpoints += 1
        if checkpoints == 2:
            checkpoint_entered.set()
        await checkpoint_release.wait()
        return _prepared_replacement(user_prefix="")

    auth = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user-1",
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=first.admission.agent.id),
    )
    runtime = SimpleNamespace(
        client=deps.anthropic,
        fernet=None,
        session_factory=factory,
        membership_resolver=deps.membership_resolver,
        settings=SimpleNamespace(
            mcp=deps.mcp,
            tool_safety=deps.tool_safety,
            billing=SimpleNamespace(markup=Decimal(1)),
        ),
    )
    recheck = _admission_recheck(
        auth,
        sessionmaker=factory,
        membership_resolver=deps.membership_resolver,
        tool_name="continue_turn",
        agent_names=None,
    )

    async def send(index, phase):
        prepared = phase_turns[phase][index]
        message = f"send during {phase} {index}"
        if entry == "handle":
            _mark_headless_handle(transport, prepared.ma_session_id)
            return await _continue_turn_impl(
                runtime, auth, prepared.ma_session_id, message, recheck=recheck
            )

        async def reseed():
            return message

        return await turn_run.run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=f"send-{index + 1}",
            external_user_id="user-1",
            user_message=message,
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda _: RecordingLifecycle(),
            render_interval_s=0.001,
        )

    gates = _observe_send_gates(monkeypatch, threshold=1)
    tasks = [
        asyncio.create_task(
            _prepare(
                deps, changed, tenant=tenant, account=account, thread_id=thread, transfer=checkpoint
            )
        )
        for thread in ("thread-1", "replacement-2")
    ]
    try:
        for phase, entered, release in (
            ("checkpoint", checkpoint_entered, checkpoint_release),
            ("create", create_entered, create_release),
        ):
            try:
                await asyncio.wait_for(entered.wait(), 5)
            except TimeoutError:
                assert not any(task.done() for task in tasks), [
                    task.result() for task in tasks if task.done()
                ]
                raise
            assert all(not task.done() for task in tasks)
            await asyncio.wait_for(asyncio.gather(*(send(i, phase) for i in range(2))), 2)
            for prepared in send_turns:
                assert any(
                    e["type"] == "user.message" and phase in json.dumps(e["content"])
                    for e in transport.state.events[prepared.ma_session_id]
                )
            assert all(not task.done() for task in tasks)
            release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks), 5)
        assert all(isinstance(result, PreparedTurn) for result in results)
        gates.assert_turn_path(prepared_entry=entry == "prepared")
    finally:
        checkpoint_release.set()
        create_release.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await deps.anthropic.close()
        await admission_deps.anthropic.close()
        await engine.dispose()


@pytest.mark.parametrize("entry", ["handle", "prepared"])
@pytest.mark.parametrize("contended", [False, True])
@pytest.mark.parametrize("blocked_phase", ["checkpoint", "create"])
async def test_independent_sends_during_replacements_with_old_session_waiters(
    db_session, db_committing_engine, db_schema, monkeypatch, entry, contended, blocked_phase
):
    """Two checkpoints, then two MA creates, must leave sends usable at 5+10."""
    from daimon.core.session_preparation_gate import PreparationGate
    from daimon.core.turn import run as turn_run
    from daimon.testing.db import build_test_engine
    from daimon.testing.turn_fakes import RecordingLifecycle

    seed_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, seed_factory
    )
    account = await _account_of(seed_factory, first.admission.account_id)
    send_turns = []
    replacement_turns = [first]
    for thread in ("replacement-2", "send-1", "send-2"):
        result = await _prepare(
            deps, first.admission, tenant=tenant, account=account, thread_id=thread
        )
        assert isinstance(result, PreparedTurn)
        if thread.startswith("send-"):
            send_turns.append(result)
        else:
            replacement_turns.append(result)
    # One prepared turn per message sent, as adapters prepare: a turn is not reused.
    phase_turns = {
        phase: [
            await _prepare_message(
                deps, turn, tenant=tenant, account=account, thread_id=f"send-{index + 1}"
            )
            for index, turn in enumerate(send_turns)
        ]
        for phase in ("checkpoint", "create")
    }
    predecessor_turns = [
        await _prepare_message(
            deps,
            replacement_turns[index % 2],
            tenant=tenant,
            account=account,
            thread_id="thread-1" if index % 2 == 0 else "replacement-2",
        )
        for index in range(5)
    ]

    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"],
        db_schema,
        pool_size=5,
        max_overflow=10,
        pool_timeout=2,
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    deps = replace(deps, sessionmaker=factory, preparation_gate=PreparationGate(2))
    changed_agent = first.admission.agent.model_copy(
        update={"model": _agent(model_id="claude-opus-5").model}
    )
    _register(transport.state, changed_agent)
    changed = replace(first.admission, agent=changed_agent)
    checkpoint_entered, create_entered = asyncio.Event(), asyncio.Event()
    checkpoint_release, create_release = asyncio.Event(), asyncio.Event()
    checkpoints = creates = 0
    original_create = deps.anthropic.beta.sessions.create

    async def blocked_create(*args, **kwargs):
        nonlocal creates
        creates += 1
        if creates == 2:
            create_entered.set()
        await create_release.wait()
        return await original_create(*args, **kwargs)

    monkeypatch.setattr(deps.anthropic.beta.sessions, "create", blocked_create)

    async def checkpoint(**kwargs):
        nonlocal checkpoints
        await kwargs["before_send"]()
        checkpoints += 1
        if checkpoints == 2:
            checkpoint_entered.set()
        await checkpoint_release.wait()
        return _prepared_replacement(user_prefix="")

    auth = AuthIdentity(
        account_id=account.id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user-1",
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=first.admission.agent.id),
    )
    runtime = SimpleNamespace(
        client=deps.anthropic,
        fernet=None,
        session_factory=factory,
        membership_resolver=deps.membership_resolver,
        settings=SimpleNamespace(
            mcp=deps.mcp,
            tool_safety=deps.tool_safety,
            billing=SimpleNamespace(markup=Decimal(1)),
        ),
    )
    recheck = _admission_recheck(
        auth,
        sessionmaker=factory,
        membership_resolver=deps.membership_resolver,
        tool_name="continue_turn",
        agent_names=None,
    )

    async def send(index, phase, retired=False):
        prepared = predecessor_turns[index] if retired else phase_turns[phase][index]
        message = f"send during {phase} {index}"
        if entry == "handle":
            _mark_headless_handle(transport, prepared.ma_session_id)
            return await _continue_turn_impl(
                runtime, auth, prepared.ma_session_id, message, recheck=recheck
            )

        async def reseed():
            return message

        return await turn_run.run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=("thread-1" if index % 2 == 0 else "replacement-2")
            if retired
            else f"send-{index + 1}",
            external_user_id="user-1",
            user_message=message,
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda _: RecordingLifecycle(),
            render_interval_s=0.001,
        )

    gates = _observe_send_gates(monkeypatch, threshold=5)
    waiters = []
    predecessor_waiters = []
    tasks = [
        asyncio.create_task(
            _prepare(
                deps, changed, tenant=tenant, account=account, thread_id=thread, transfer=checkpoint
            )
        )
        for thread in ("thread-1", "replacement-2")
    ]
    try:
        for phase, entered, release in (
            ("checkpoint", checkpoint_entered, checkpoint_release),
            ("create", create_entered, create_release),
        ):
            try:
                await asyncio.wait_for(entered.wait(), 5)
            except TimeoutError:
                assert not any(task.done() for task in tasks), [
                    task.result() for task in tasks if task.done()
                ]
                raise
            assert all(not task.done() for task in tasks)
            if contended and phase == blocked_phase:
                predecessor_waiters.extend(
                    asyncio.create_task(send(i, phase, retired=True)) for i in range(5)
                )
                waiters.extend(predecessor_waiters)
                await asyncio.wait_for(gates.reached.wait(), 5)
                # Let every observed acquisition reach PostgreSQL. On the old
                # implementation all five now block holding mutation permits.
                await asyncio.sleep(0.1)
            independent = [asyncio.create_task(send(i, phase)) for i in range(2)]
            waiters.extend(independent)
            # Prove independence by completing while replacement fences stay held.
            # Authorization round trips make a one-second latency assertion flaky;
            # pytest's deadlock watchdog bounds a regression that cannot progress.
            await asyncio.gather(*independent)
            assert not release.is_set()
            for prepared in send_turns:
                assert any(
                    e["type"] == "user.message" and phase in json.dumps(e["content"])
                    for e in transport.state.events[prepared.ma_session_id]
                )
            assert all(not task.done() for task in tasks)
            release.set()
        results = await asyncio.wait_for(asyncio.gather(*tasks), 5)
        assert all(isinstance(result, PreparedTurn) for result in results)
        # On mux the retired senders queue on the old binding's lease and learn
        # they are retired one at a time, each after a lease poll of up to
        # `LeaseWait.poll_max_s` (1 s): five of them can take about 5 s.
        retired = await asyncio.wait_for(
            asyncio.gather(*predecessor_waiters, return_exceptions=True), 10
        )
        from daimon.core.session_mutation import SessionRetired

        assert all(isinstance(result, SessionRetired) for result in retired), retired
        gates.assert_turn_path(prepared_entry=entry == "prepared")
    finally:
        checkpoint_release.set()
        create_release.set()
        for task in tasks + waiters:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, *waiters, return_exceptions=True)
        await deps.anthropic.close()
        await admission_deps.anthropic.close()
        await engine.dispose()


def _advance_fence_clock(monkeypatch):
    """Advance monotonic time without spending seconds asleep."""
    loop = asyncio.get_running_loop()
    original_time = loop.time
    offset = 0.0

    def time_now():
        return original_time() + offset

    def advance(seconds):
        nonlocal offset
        offset += seconds

    monkeypatch.setattr(loop, "time", time_now)
    return advance


async def test_replacement_prelock_ma_work_exceeds_old_fence_budget(
    db_session, db_session_factory, monkeypatch
):
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    moved = _agent(model_id="claude-opus-5")
    _register(transport.state, moved)
    # Legacy rows require an MA identity read before taking the mutation fence.
    async with db_session_factory.begin() as db:
        await db.execute(
            text("UPDATE thread_sessions SET ma_agent_id = NULL WHERE id = :id"),
            {"id": first.mapping_id},
        )
    advance = _advance_fence_clock(monkeypatch)
    original_retrieve = deps.anthropic.beta.sessions.retrieve
    advanced = False

    async def slow_read(*args, **kwargs):
        nonlocal advanced
        result = await original_retrieve(*args, **kwargs)
        if not advanced:
            advanced = True
            advance(6)
        return result

    monkeypatch.setattr(deps.anthropic.beta.sessions, "retrieve", slow_read)
    try:
        result = await _prepare(
            deps, _admission(account=account, agent=moved), tenant=tenant, account=account
        )
        assert isinstance(result, PreparedTurn)
        assert result.ma_session_id != first.ma_session_id
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("queue", ["gate", "same_session"])
async def test_turn_queued_behind_long_replacements_waits_then_runs(
    db_session, db_committing_engine, db_schema, monkeypatch, queue
):
    from daimon.core.session_preparation_gate import PreparationGate, preparation_counts
    from daimon.core.turn import run as turn_run
    from daimon.testing.db import build_test_engine
    from daimon.testing.turn_fakes import RecordingLifecycle

    seed_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, seed_factory
    )
    account = await _account_of(seed_factory, first.admission.account_id)
    await _prepare(deps, first.admission, tenant=tenant, account=account, thread_id="replacement-2")
    engine = build_test_engine(
        os.environ["DAIMON_DATABASE__TEST_URL"], db_schema, pool_size=5, max_overflow=10
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    deps = replace(deps, sessionmaker=factory, preparation_gate=PreparationGate(2))
    moved = first.admission.agent.model_copy(
        update={"model": _agent(model_id="claude-opus-5").model}
    )
    _register(transport.state, moved)
    changed = replace(first.admission, agent=moved)
    entered, release, attempted = asyncio.Event(), asyncio.Event(), asyncio.Event()
    rollback_entered, allow_rollback = asyncio.Event(), asyncio.Event()
    retry_backoff, resume_retry = asyncio.Event(), asyncio.Event()
    count = 0

    async def checkpoint(**kwargs):
        nonlocal count
        await kwargs["before_send"]()
        count += 1
        if count == 2:
            entered.set()
        await release.wait()
        return _prepared_replacement(user_prefix="")

    from daimon.core import session_preparation_stages
    from daimon.core.session_fence_retry import FenceUnavailable
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction

    original_lock = session_preparation_stages.try_fence_or_busy
    original_exit = AsyncSessionTransaction.__aexit__
    original_sleep = asyncio.sleep
    rollback_finished = asyncio.Event()

    async def observed_lock(*args, **kwargs):
        if asyncio.current_task() is waiter:
            attempted.set()
        return await original_lock(*args, **kwargs)

    async def delayed_rollback(self, exc_type, exc, tb):
        if (
            queue == "same_session"
            and asyncio.current_task() is waiter
            and exc_type is FenceUnavailable
        ):
            rollback_entered.set()
            await allow_rollback.wait()
            result = await original_exit(self, exc_type, exc, tb)
            rollback_finished.set()
            return result
        return await original_exit(self, exc_type, exc, tb)

    async def observed_sleep(delay, *args, **kwargs):
        if (
            queue == "same_session"
            and asyncio.current_task() is waiter
            and rollback_finished.is_set()
        ):
            retry_backoff.set()
            await resume_retry.wait()
        return await original_sleep(delay, *args, **kwargs)

    monkeypatch.setattr(session_preparation_stages, "try_fence_or_busy", observed_lock)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", delayed_rollback)
    monkeypatch.setattr(asyncio, "sleep", observed_sleep)
    advance = _advance_fence_clock(monkeypatch)
    tasks = [
        asyncio.create_task(
            _prepare(
                deps, changed, tenant=tenant, account=account, thread_id=thread, transfer=checkpoint
            )
        )
        for thread in ("thread-1", "replacement-2")
    ]
    waiter = None

    async def queued_turn():
        prepared = await _prepare(deps, changed, tenant=tenant, account=account)
        assert isinstance(prepared, PreparedTurn)

        async def reseed():
            return "queued message"

        await turn_run.run_prepared_turn(
            deps,
            prepared,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            external_user_id="user-1",
            user_message="queued message",
            lifecycle=RecordingLifecycle(),
            cancel=asyncio.Event(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda _: RecordingLifecycle(),
            render_interval_s=0.001,
        )
        return prepared

    try:
        await asyncio.wait_for(entered.wait(), 2)
        if queue == "same_session":
            # Let this waiter reach the PostgreSQL preparation fence instead of the gate.
            deps = replace(deps, preparation_gate=PreparationGate(3))
            # Also provide room at the connection headroom gate for its try-lock.
            from daimon.core import session_preparation_gate

            session_preparation_gate._preparation_pool_gates[engine.pool].release()
        waiter = asyncio.create_task(queued_turn())
        if queue == "same_session":
            await asyncio.wait_for(attempted.wait(), 2)
            # A try-lock attempt is not a rollback. Delay the transaction exit to
            # reproduce that gap, then wait for the retry sleep, which is entered
            # only after transaction and permit teardown.
            await asyncio.wait_for(rollback_entered.wait(), 2)
            assert engine.pool.checkedout() == 3
            allow_rollback.set()
            await asyncio.wait_for(retry_backoff.wait(), 2)
        else:
            while preparation_counts()["waiting"] == 0:
                await asyncio.sleep(0)
        assert not waiter.done()
        assert engine.pool.checkedout() == 2
        advance(6)
        # Let elapsed acquisition timers run before releasing the replacements.
        for _ in range(10):
            await asyncio.sleep(0)
        release.set()
        resume_retry.set()
        successors = await asyncio.wait_for(asyncio.gather(*tasks), 3)
        prepared = await asyncio.wait_for(waiter, 3)
        assert prepared.ma_session_id == successors[0].ma_session_id
        assert any(
            e["type"] == "user.message" and "queued message" in json.dumps(e["content"])
            for e in transport.state.events[prepared.ma_session_id]
        )
        assert not any(
            e["type"] == "user.message" and "queued message" in json.dumps(e["content"])
            for e in transport.state.events[first.ma_session_id]
        )
    finally:
        release.set()
        allow_rollback.set()
        resume_retry.set()
        for task in [*tasks, *([waiter] if waiter is not None else [])]:
            task.cancel()
        await asyncio.gather(
            *tasks, *([waiter] if waiter is not None else []), return_exceptions=True
        )
        await deps.anthropic.close()
        await admission_deps.anthropic.close()
        await engine.dispose()


async def test_chat_sessions_in_one_thread_each_mount_only_their_callers_personal_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    alice = await make_account(db_session, tenant=tenant)
    bob = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    prepared = {}
    for account in (alice, bob):
        turn = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
        assert isinstance(turn, PreparedTurn)
        prepared[account.id] = turn

    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_agent().id)
    async with db_session_factory() as session:
        shared = await get_memory_store_id(session, tenant_id=tenant.id, agent_id=agent_uuid)
        personal = {
            account.id: await get_personal_memory_store_id(
                session, tenant_id=tenant.id, agent_id=agent_uuid, account_id=account.id
            )
            for account in (alice, bob)
        }
    for account in (alice, bob):
        session_id = prepared[account.id].ma_session_id
        mounted = {
            r.memory_store_id
            for r in transport.state.sessions[session_id].resources
            if r.type == "memory_store"
        }
        assert mounted == {shared, personal[account.id]}, "own store and the shared one, only"
        row = await _live_row(db_session_factory, tenant=tenant, account=account)
        assert row is not None and row.effective_config is not None
        assert row.effective_config.memory_store_id == shared
        assert row.effective_config.personal_memory_store_id == personal[account.id]


async def test_a_session_from_before_personal_memory_is_reused_not_replaced(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Deploying personal memory must not end live conversations. A session
    recorded without a personal store keeps running, with no MA call, even once
    the caller has one; only a new session mounts it."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn) and first.mapping_id is not None
    async with db_session_factory() as session, session.begin():
        # What a row recorded before this change holds: no personal store.
        await session.execute(
            text(
                "UPDATE thread_sessions SET effective_config = "
                "effective_config - 'personal_memory_store_id' WHERE id = :id"
            ),
            {"id": first.mapping_id},
        )
    before = len(transport.calls)

    second = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id and second.reused
    assert second.continuity == ContinuityOutcome()
    assert transport.calls[before:] == []


@pytest.mark.parametrize("active", [False, True], ids=["idle", "active"])
async def test_a_writable_personal_only_mount_is_not_reused_for_a_read_only_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    active: bool,
) -> None:
    """The shared store failed to provision, so the session holds only the caller's
    writable personal store. Once the caller's turn must be read-only (a seal, or
    the DM policy), an idle session is replaced and an active one refuses the
    turn, exactly as for a writable shared mount."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    transport.fail_shared_memory_create = True
    deps = _deps(db_session_factory, transport)
    admission = _admission(account=account)
    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    mounted = transport.state.sessions[first.ma_session_id].resources
    assert [r.access for r in mounted if r.type == "memory_store"] == ["read_write"]
    if active:
        row = await _live_row(db_session_factory, tenant=tenant, account=account)
        assert row is not None
        async with db_session_factory.begin() as session:
            await mark_turn_active(session, id=row.id, active_turn_message_id="in-flight", now=_NOW)

    second = await _prepare(
        deps, replace(admission, memory_read_only=True), tenant=tenant, account=account
    )

    if active:
        assert isinstance(second, PreparationBusy), "never run it on writable personal memory"
    else:
        assert isinstance(second, PreparedTurn) and second.ma_session_id != first.ma_session_id
        fresh = transport.state.sessions[second.ma_session_id].resources
        assert [r.access for r in fresh if r.type == "memory_store"] == ["read_only"]


async def test_a_member_hands_the_thread_to_the_channels_new_agent_in_place(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The channel now answers with research-bot. Before the switch every turn in
    the old thread is refused; after it the next turn runs as research-bot in the
    same thread, with the old work handed over, and the old session is closed."""
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, db_session_factory
    )
    account = await _account_of(db_session_factory, first.admission.account_id)

    stuck = await _admit_next(admission_deps, tenant)
    assert stuck.agent.id == "ag_research"
    with pytest.raises(SessionAgentMismatch):
        await _prepare(deps, stuck, tenant=tenant, account=account)

    outcome = await _click_hand_over(admission_deps, tenant)
    assert outcome.switched, outcome.text

    carried: list[str] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        carried.append(kwargs["old_session_id"])
        return _prepared_replacement(user_prefix="<previous_session>...</previous_session>")

    handed = await _prepare(
        deps,
        await _admit_next(admission_deps, tenant),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )
    assert isinstance(handed, PreparedTurn)
    assert handed.admission.agent.id == "ag_research", "the thread now answers as research-bot"
    assert transport.state.sessions[handed.ma_session_id].agent.id == "ag_research"
    assert handed.continuity.state == "replaced"
    assert carried == [first.ma_session_id], "the old conversation was handed over"
    assert first.mapping_id is not None
    old = await get_thread_session_by_id(db_session, id=first.mapping_id)
    assert old is not None and old.status == "superseded", "the old session is closed"
    assert await _count_live_rows(db_session_factory, tenant=tenant, account=account) == 1

    again = await _prepare(
        deps, await _admit_next(admission_deps, tenant), tenant=tenant, account=account
    )
    assert isinstance(again, PreparedTurn)
    assert again.ma_session_id == handed.ma_session_id, "later messages stay with research-bot"


async def test_a_sealed_thread_handed_over_keeps_its_seal_and_read_only_memory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, db_session_factory, sealed=True
    )
    account = await _account_of(db_session_factory, first.admission.account_id)
    assert _sealed_stamp(transport, first.ma_session_id) == "channel-1"

    assert (await _click_hand_over(admission_deps, tenant)).switched

    handed = await _prepare(
        deps, await _admit_next(admission_deps, tenant), tenant=tenant, account=account
    )
    assert isinstance(handed, PreparedTurn)
    assert handed.admission.agent.id == "ag_research"
    assert _sealed_stamp(transport, handed.ma_session_id) == "channel-1", (
        "the new session carries the thread's seal ids"
    )
    observed = await deps.anthropic.beta.sessions.retrieve(handed.ma_session_id)
    memory = next(r for r in observed.resources if r.type == "memory_store")
    assert memory.access == "read_only", "research-bot's memory is read-only in a sealed thread"


async def test_old_session_cannot_be_written_after_successor_exists(db_session, db_session_factory):
    tenant, transport, deps, admission_deps, first, handed, transfers = await _review_replacement(
        db_session, db_session_factory
    )
    async with db_session_factory() as db:
        old = await get_thread_session_by_id(db, id=first.mapping_id)
    observed = await deps.anthropic.beta.sessions.retrieve(first.ma_session_id)
    router = MARouter()
    router.add_agent_list(first.admission.agent, handed.admission.agent)
    router.add_agent(first.admission.agent)
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(transport.state), router.dispatch)
    )
    runtime = SimpleNamespace(
        client=client,
        fernet=None,
        session_factory=db_session_factory,
        settings=SimpleNamespace(
            mcp=deps.mcp,
            tool_safety=deps.tool_safety,
            billing=SimpleNamespace(markup=Decimal(1)),
        ),
    )
    auth = AuthIdentity(
        account_id=first.admission.account_id,
        tenant_id=tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="user-1",
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=first.admission.agent.id),
    )
    recheck = _admission_recheck(
        auth,
        sessionmaker=db_session_factory,
        membership_resolver=deps.membership_resolver,
        tool_name="continue_turn",
        agent_names=None,
    )
    before = len(transport.state.events.get(first.ma_session_id, []))
    from daimon.core.session_mutation import SessionRetired
    from fastmcp.exceptions import ToolError

    with pytest.raises((SessionRetired, ToolError)):
        await _continue_turn_impl(
            runtime, auth, first.ma_session_id, "write after handoff", recheck=recheck
        )
    after = len(transport.state.events.get(first.ma_session_id, []))
    assert before == after, "superseded old session still accepts a real continue_turn"
    assert observed.archived_at is not None
    assert old.status == "superseded"
    history = [
        event async for event in deps.anthropic.beta.sessions.events.list(first.ma_session_id)
    ]
    assert len(history) == before


async def test_inherited_sealed_transcript_keeps_read_only_memory_after_unseal(
    db_session, db_session_factory
):
    tenant, transport, deps, admission_deps, first, handed, transfers = await _review_replacement(
        db_session, db_session_factory, sealed=True, lift=True
    )
    new = await deps.anthropic.beta.sessions.retrieve(handed.ma_session_id)
    old = await deps.anthropic.beta.sessions.retrieve(first.ma_session_id)
    # Shared and personal mounts alike: a sealed origin keeps both read-only.
    assert [r.access for r in old.resources if r.type == "memory_store"] == [
        "read_only",
        "read_only",
    ]
    assert _sealed_stamp(transport, handed.ma_session_id) == "channel-1"
    assert handed.admission.memory_read_only
    new_memory = [r.access for r in new.resources if r.type == "memory_store"]
    assert new_memory == ["read_only", "read_only"], (
        "sealed content is carried into the new agent with writable shared memory"
    )


async def test_unseal_during_preparation_retains_inherited_memory_restriction(
    db_session, db_committing_engine, monkeypatch
):
    from daimon.core import session_preparation

    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, factory, sealed=True
    )
    account = await _account_of(factory, first.admission.account_id)
    await _handoff_policy(factory, tenant.id, TenantAccessPolicy())
    assert (await _click_hand_over(admission_deps, tenant)).switched
    queued = await _admit_next(admission_deps, tenant)
    assert not queued.memory_read_only
    await _handoff_policy(factory, tenant.id, TenantAccessPolicy(sealed_channel_ids=("channel-1",)))
    entered, release = asyncio.Event(), asyncio.Event()
    original = session_preparation.reauthorize

    async def pause(*args):
        entered.set()
        await release.wait()
        return await original(*args)

    monkeypatch.setattr(session_preparation, "reauthorize", pause)

    async def carry(**_kwargs):
        return _prepared_replacement(user_prefix="sealed history")

    task = asyncio.create_task(
        _prepare(deps, queued, tenant=tenant, account=account, transfer=carry)
    )
    try:
        await asyncio.wait_for(entered.wait(), 5)
        await _handoff_policy(factory, tenant.id, TenantAccessPolicy())
    finally:
        release.set()
    successor = await asyncio.wait_for(task, 5)
    assert isinstance(successor, PreparedTurn)
    assert _sealed_stamp(transport, successor.ma_session_id) == "channel-1"
    assert successor.admission.memory_read_only
    assert [
        r.access
        for r in transport.state.sessions[successor.ma_session_id].resources
        if r.type == "memory_store"
    ] == ["read_only", "read_only"]


async def test_prepared_turn_cannot_resume_retired_session(
    db_session, db_committing_engine, monkeypatch
):
    from daimon.testing.turn_fakes import RecordingLifecycle

    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, _, first, successor, _ = await _review_replacement(db_session, factory)
    # Prove the DB fence itself rejects the stale prepared capability even if
    # an MA transport ignores archive state.
    transport.state.sessions[first.ma_session_id] = transport.state.sessions[
        first.ma_session_id
    ].model_copy(update={"archived_at": None})
    before = len(transport.state.events.get(first.ma_session_id, []))
    gates = _observe_send_gates(monkeypatch, threshold=1)

    async def reseed():
        return "stale prepared turn"

    from daimon.core.session_mutation import SessionRetired

    with pytest.raises(SessionRetired):
        await run_prepared(
            deps,
            first,
            tenant_id=tenant.id,
            thread_id="thread-1",
            user_message="stale prepared turn",
            lifecycle=RecordingLifecycle(),
            reseed_user_message=reseed,
            recovery_lifecycle=lambda _: RecordingLifecycle(),
        )
    assert len(transport.state.events.get(first.ma_session_id, [])) == before
    # The binding check answers before the turn takes its lease or reaches the fence.
    assert (len(gates.lease_tasks), len(gates.arrived)) == (0, 0)
    async with factory() as db:
        live = await get_live_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="thread-1",
            account_id=first.session_account_id,
        )
    assert live.id == successor.mapping_id


async def test_retired_mapping_is_reported_only_inside_the_callers_scope(
    db_session, db_committing_engine
):
    """A retired session says so to its own caller; anyone else gets a scope refusal.

    `prepared_persistence` is where the mux path checks the mapping a turn was
    prepared against. The retired answer must not leak another thread, tenant or
    account's mapping state, so each out-of-scope caller is refused as a scope
    violation instead.
    """
    from daimon.core.session_mutation import SessionRetired
    from daimon.core.turn.binding import prepared_persistence
    from mux.errors import ScopeViolation

    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, _, deps, _, first, successor, _ = await _review_replacement(db_session, factory)
    assert first.mapping_id is not None and successor.mapping_id is not None

    async def check(*, admission=first.admission, tenant_id=tenant.id, thread_id="thread-1"):
        return await prepared_persistence(
            deps,
            admission,
            tenant_id=tenant_id,
            platform="discord",
            thread_id=thread_id,
            session_id=first.ma_session_id,
            mapping_id=first.mapping_id,
        )

    with pytest.raises(SessionRetired):
        await check()
    for out_of_scope in (
        {"thread_id": "another-thread"},
        {"tenant_id": uuid.uuid4()},
        {"admission": replace(first.admission, account_id=uuid.uuid4())},
    ):
        with pytest.raises(ScopeViolation):
            await check(**out_of_scope)


async def test_failed_handoff_create_keeps_predecessor_writable(db_session, db_committing_engine):
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, factory
    )
    account = await _account_of(factory, first.admission.account_id)
    assert (await _click_hand_over(admission_deps, tenant)).switched
    transport.fail_session_create = True
    result = await _prepare(
        deps, await _admit_next(admission_deps, tenant), tenant=tenant, account=account
    )
    assert isinstance(result, PreparationFailure)
    assert transport.state.sessions[first.ma_session_id].archived_at is None
    async with factory() as db:
        old = await get_thread_session_by_id(db, id=first.mapping_id)
    assert old.status == "live"


async def test_create_fence_rechecks_inherited_seals(db_session, db_committing_engine, monkeypatch):
    from daimon.core.turn import prepare as prepare_module

    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, factory, sealed=True
    )
    account = await _account_of(factory, first.admission.account_id)
    await _handoff_policy(factory, tenant.id, TenantAccessPolicy())
    assert (await _click_hand_over(admission_deps, tenant)).switched
    original = prepare_module._env_bytes_sha256
    stamped = False

    async def stamp_during_build(*args, **kwargs):
        nonlocal stamped
        value = await original(*args, **kwargs)
        if not stamped:
            stamped = True
            await prepare_module.stamp_session_seal(
                deps,
                first.ma_session_id,
                replace(first.admission, origin_seal_ids=frozenset({"channel-1", "thread-1"})),
                tenant_id=tenant.id,
                now=lambda: _NOW,
            )
        return value

    monkeypatch.setattr(prepare_module, "_env_bytes_sha256", stamp_during_build)
    creates = transport.creates
    with pytest.raises(SessionBusyError):
        await _prepare(
            deps, await _admit_next(admission_deps, tenant), tenant=tenant, account=account
        )
    assert transport.creates == creates
    assert transport.state.sessions[first.ma_session_id].archived_at is None
    successor = await _prepare(
        deps,
        await _admit_next(admission_deps, tenant),
        tenant=tenant,
        account=account,
        now=_NOW + timedelta(minutes=2),
    )
    assert isinstance(successor, PreparedTurn)
    from daimon.core.session_seal import seal_ids

    assert seal_ids(transport.state.sessions[successor.ma_session_id].metadata) == frozenset(
        {"channel-1", "thread-1"}
    )
    assert successor.admission.memory_read_only
    assert [
        r.access
        for r in transport.state.sessions[successor.ma_session_id].resources
        if r.type == "memory_store"
    ] == ["read_only", "read_only"]


async def test_handoff_waits_for_an_inflight_handle_send(
    db_session, db_committing_engine, monkeypatch
):
    from daimon.core import session_preparation
    from daimon.core.session_fence_retry import FenceUnavailable

    contended = asyncio.Event()
    original_lock = session_preparation.lock_session_mutation

    async def observed_lock(*args, **kwargs):
        try:
            return await original_lock(*args, **kwargs)
        except FenceUnavailable:
            contended.set()
            raise

    monkeypatch.setattr(session_preparation, "lock_session_mutation", observed_lock)
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db_session, factory
    )
    account = await _account_of(factory, first.admission.account_id)
    assert (await _click_hand_over(admission_deps, tenant)).switched
    router = MARouter()
    router.add_agent_list(first.admission.agent)
    router.add_agent(first.admission.agent)
    client = build_fake_anthropic(
        combine_handlers(make_fake_sessions_handler(transport.state), router.dispatch)
    )
    entered, release = asyncio.Event(), asyncio.Event()
    real_send = client.beta.sessions.events.send

    async def paused_send(*args, **kwargs):
        entered.set()
        await release.wait()
        result = await real_send(*args, **kwargs)
        transport.state.sessions[first.ma_session_id] = transport.state.sessions[
            first.ma_session_id
        ].model_copy(update={"status": "running"})
        return result

    monkeypatch.setattr(client.beta.sessions.events, "send", paused_send)
    from daimon.core.session_mutation import session_mutation_fence

    async def platform_send():
        # A human session is driven by its admitted platform driver, not by an
        # external MCP handle. Exercise the same send/replacement fence here.
        async with session_mutation_fence(factory, first.ma_session_id):
            await client.beta.sessions.events.send(
                first.ma_session_id,
                events=[
                    {"type": "user.message", "content": [{"type": "text", "text": "in flight"}]}
                ],
            )

    sending = asyncio.create_task(platform_send())
    replacing = None
    entered_wait = asyncio.create_task(entered.wait())
    try:
        done, _ = await asyncio.wait(
            {entered_wait, sending}, timeout=5, return_when=asyncio.FIRST_COMPLETED
        )
        if sending in done:
            await sending  # Surface an early send failure rather than timing out on entered.
        assert entered_wait in done, "the send must enter while holding its mutation fence"
        replacing = asyncio.create_task(
            _prepare(
                deps, await _admit_next(admission_deps, tenant), tenant=tenant, account=account
            )
        )
        # Observe an actual failed PostgreSQL try-lock, not an assumed delay.
        await asyncio.wait_for(contended.wait(), 3)
        assert transport.state.sessions[first.ma_session_id].archived_at is None
        release.set()
        await asyncio.wait_for(sending, 5)
        with pytest.raises(SessionBusyError):
            await asyncio.wait_for(replacing, 5)
        assert transport.state.sessions[first.ma_session_id].archived_at is None
        assert await _count_live_rows(factory, tenant=tenant, account=account) == 1
    finally:
        release.set()
        entered_wait.cancel()
        await asyncio.gather(
            entered_wait,
            sending,
            *([replacing] if replacing is not None else []),
            return_exceptions=True,
        )


async def _click_hand_over(admission_deps: TurnDeps, tenant: TenantRow) -> Any:
    from daimon.core.native_admins import AdminCaller
    from daimon.core.thread_handoff import switch_thread_on_request

    return await switch_thread_on_request(
        admission_deps.anthropic,
        admission_deps.sessionmaker,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="channel-1",
        thread_id="thread-1",
        ma_agent_id="ag_research",
        caller=AdminCaller(platform_user_id="user-1"),
        default=admission_deps.deployment_default,
        channel="#channel-1",
        now=_NOW,
    )


async def _review_replacement(db, factory, *, sealed=False, lift=False):
    tenant, transport, deps, admission_deps, first = await _changed_channel_agent(
        db, factory, sealed=sealed
    )
    account = await _account_of(factory, first.admission.account_id)
    if lift:
        await _handoff_policy(factory, tenant.id, TenantAccessPolicy())
    assert (await _click_hand_over(admission_deps, tenant)).switched
    transfers = []

    async def carry(**kw):
        transfers.append(kw["old_session_id"])
        return _prepared_replacement(user_prefix="SEALED_WORK")

    handed = await _prepare(
        deps,
        await _admit_next(admission_deps, tenant),
        tenant=tenant,
        account=account,
        transfer=carry,
    )
    assert isinstance(handed, PreparedTurn)
    return tenant, transport, deps, admission_deps, first, handed, transfers


async def test_a_conversations_model_choice_is_frozen_kept_and_dropped_by_replacement(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The choice rides the session override: the stored agent keeps its own model."""
    from daimon.core.thread_models import apply_thread_model, choose_thread_model

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    async def admitted() -> Admission:
        async with db_session_factory() as session:
            applied = await apply_thread_model(
                session,
                agent=_agent(),
                tenant_id=tenant.id,
                platform="discord",
                conversation_id="thread-1",
                anthropic_backend=True,
            )
        return replace(
            _admission(account=account, agent=applied.agent),
            model_override=applied.model_override,
        )

    first = await _prepare(deps, await admitted(), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    assert transport.state.sessions[first.ma_session_id].agent.model.id == _MODEL

    await choose_thread_model(
        db_session_factory,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-1",
        choice="opus",
    )
    second = await _prepare(deps, await admitted(), tenant=tenant, account=account)
    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id != first.ma_session_id, "the frozen session can't change model"
    assert second.continuity.applied == ("model",), "the work is carried over as for any model edit"
    assert transport.state.sessions[second.ma_session_id].agent.model.id == "claude-opus-5-6"
    assert transport.state.ma.agents[_AGENT_ID]["model"] == {"id": _MODEL}, (
        "the stored agent is never edited"
    )

    third = await _prepare(deps, await admitted(), tenant=tenant, account=account)
    assert isinstance(third, PreparedTurn)
    assert third.ma_session_id == second.ma_session_id, "the next turn keeps the chosen session"

    await choose_thread_model(
        db_session_factory,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-1",
        choice="default",
    )
    fourth = await _prepare(deps, await admitted(), tenant=tenant, account=account)
    assert isinstance(fourth, PreparedTurn)
    assert fourth.ma_session_id != second.ma_session_id
    assert transport.state.sessions[fourth.ma_session_id].agent.model.id == _MODEL


# --- Held turns mount their channel's memory alone ---------------------------

_HELD = TurnHold(platform="slack", channel_id="C-SYN-1", client=False)


def _mounted_stores(transport: _Transport, prepared: PreparedTurn) -> list[Any]:
    resources = transport.state.sessions[prepared.ma_session_id].resources
    return [r for r in resources if r.type == "memory_store"]


async def _bound_store_ids(
    sessionmaker: async_sessionmaker[AsyncSession], *, tenant: TenantRow
) -> dict[str, list[str]]:
    from daimon.core._models import (
        AgentChannelMemoryStore,
        AgentMemoryStore,
        AgentPersonalMemoryStore,
    )
    from sqlalchemy import select

    async with sessionmaker() as session:
        return {
            name: list(
                (await session.execute(select(column).where(tenant_column == tenant.id))).scalars()
            )
            for name, column, tenant_column in (
                ("shared", AgentMemoryStore.memory_store_id, AgentMemoryStore.tenant_id),
                (
                    "personal",
                    AgentPersonalMemoryStore.memory_store_id,
                    AgentPersonalMemoryStore.tenant_id,
                ),
                (
                    "channel",
                    AgentChannelMemoryStore.memory_store_id,
                    AgentChannelMemoryStore.tenant_id,
                ),
            )
        }


async def test_a_held_turn_mounts_its_channel_store_and_no_personal_one(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    prepared = await _prepare(
        deps, replace(_admission(account=account), hold=_HELD), tenant=tenant, account=account
    )

    assert isinstance(prepared, PreparedTurn)
    bound = await _bound_store_ids(db_session_factory, tenant=tenant)
    assert bound["shared"] == [] and bound["personal"] == [], (
        "a held session provisions neither the agent-wide nor a personal store"
    )
    (mounted,) = _mounted_stores(transport, prepared)
    assert [mounted.memory_store_id] == bound["channel"]
    assert mounted.access == "read_write"
    assert "including people from another organisation" in (mounted.instructions or "")


async def test_an_unheld_turn_mounts_the_agent_wide_and_personal_stores_never_a_channels(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)

    prepared = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)

    assert isinstance(prepared, PreparedTurn)
    bound = await _bound_store_ids(db_session_factory, tenant=tenant)
    assert bound["channel"] == []
    assert sorted(m.memory_store_id for m in _mounted_stores(transport, prepared)) == sorted(
        [*bound["shared"], *bound["personal"]]
    )
    assert len(bound["shared"]) == 1 and len(bound["personal"]) == 1


async def test_two_held_channels_get_different_stores(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    other = TurnHold(platform="slack", channel_id="C-SYN-2", client=False)

    ids = []
    for thread, hold in (("thread-1", _HELD), ("thread-2", other)):
        prepared = await _prepare(
            deps,
            replace(_admission(account=account), hold=hold),
            tenant=tenant,
            account=account,
            thread_id=thread,
        )
        assert isinstance(prepared, PreparedTurn)
        ids.append(_mounted_stores(transport, prepared)[0].memory_store_id)

    assert ids[0] != ids[1]
    assert sorted(ids) == sorted(
        (await _bound_store_ids(db_session_factory, tenant=tenant))["channel"]
    )


async def test_a_channel_store_session_is_reused_on_the_next_held_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = replace(_admission(account=account), hold=_HELD)

    first = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    creates = transport.creates
    second = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn)
    assert second.ma_session_id == first.ma_session_id and second.reused
    assert second.continuity == ContinuityOutcome(), "a channel-store session is not churned"
    assert transport.creates == creates


@pytest.mark.parametrize("active", [False, True], ids=["idle", "active"])
async def test_a_channel_turning_shared_replaces_its_agent_wide_session_without_a_transfer(
    active: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The session that read agent-wide and personal memory never runs in the
    shared channel: idle, it is replaced with nothing carried over; active, the
    turn is refused until it ends (`_leaves_memory_store`, PR #1282)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    if active:
        async with db_session_factory.begin() as session:
            await mark_turn_active(session, id=row.id, active_turn_message_id="in-flight", now=_NOW)

    async def forbidden_transfer(**kwargs: Any) -> Any:
        pytest.fail("agent-wide memory work must not be carried into a channel's store")

    second = await _prepare(
        deps,
        replace(_admission(account=account), hold=_HELD),
        tenant=tenant,
        account=account,
        transfer=forbidden_transfer,
    )

    if active:
        assert isinstance(second, PreparationBusy)
        assert "memory_store" in second.pending_reasons
        assert transport.creates == 1
    else:
        assert isinstance(second, PreparedTurn)
        assert second.ma_session_id != first.ma_session_id
        assert {"memory_store", "personal_memory_store"} <= set(second.continuity.applied)
        bound = await _bound_store_ids(db_session_factory, tenant=tenant)
        assert [m.memory_store_id for m in _mounted_stores(transport, second)] == bound["channel"]


async def test_a_shared_thread_in_a_held_place_mounts_the_channel_store(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A shared thread's session has no caller (and so no credential to hold), but
    its memory is still the place's."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    admission = replace(_admission(account=account), hold=_HELD, shared_owner=account.id)

    prepared = await _prepare(deps, admission, tenant=tenant, account=account)

    assert isinstance(prepared, PreparedTurn)
    bound = await _bound_store_ids(db_session_factory, tenant=tenant)
    assert bound["shared"] == [] and bound["personal"] == []
    assert [m.memory_store_id for m in _mounted_stores(transport, prepared)] == bound["channel"]


_OTHER_HELD = TurnHold(platform="slack", channel_id="C-SYN-2", client=False)


@pytest.mark.parametrize(
    ("before", "after", "carried"),
    [
        (None, _HELD, False),
        (_HELD, None, False),
        (_HELD, _OTHER_HELD, False),
        (_HELD, _HELD, True),
        (None, None, True),
    ],
    ids=["entering", "leaving", "other-held-channel", "same-held-channel", "unheld"],
)
async def test_a_handoff_carries_nothing_across_the_isolation_boundary(
    before: TurnHold | None,
    after: TurnHold | None,
    carried: bool,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A permitted handoff still carries the old work to a new agent on the same
    side of memory isolation, and nothing into, out of or between held places."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    first = await _prepare(
        deps, replace(_admission(account=account), hold=before), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await _binding(session, tenant_id=tenant.id, parent_channel_id="vault")
    calls: list[str] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        calls.append(kwargs["old_session_id"])
        return _prepared_replacement(user_prefix="x")

    handed = await _prepare(
        deps,
        replace(
            _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
            hold=after,
        ),
        tenant=tenant,
        account=account,
        transfer=_transfer,
    )

    assert isinstance(handed, PreparedTurn)
    assert handed.continuity.state == "replaced"
    assert calls == ([first.ma_session_id] if carried else [])


async def test_a_held_place_whose_store_never_provisioned_still_has_its_scope(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """With the channel store down nothing mounts, so no store id tells two held
    places apart. The recorded scope does: the same place reuses its session,
    another place replaces it with nothing carried over."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    transport.fail_shared_memory_create = True
    deps = _deps(db_session_factory, transport)

    async def prepare(hold: TurnHold | None) -> Any:
        async def forbidden_transfer(**kwargs: Any) -> Any:
            pytest.fail("work from another place's session must not be carried")

        return await _prepare(
            deps,
            replace(_admission(account=account), hold=hold),
            tenant=tenant,
            account=account,
            transfer=forbidden_transfer,
        )

    first = await prepare(_HELD)
    assert isinstance(first, PreparedTurn)
    assert _mounted_stores(transport, first) == []
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    assert row.effective_config.memory_scope == "channel:slack:C-SYN-1"
    assert "memory_scope" in row.effective_config.model_dump(mode="json")

    same = await prepare(_HELD)
    assert isinstance(same, PreparedTurn) and same.ma_session_id == first.ma_session_id

    other = await prepare(_OTHER_HELD)
    assert isinstance(other, PreparedTurn)
    assert other.ma_session_id != first.ma_session_id
    assert "memory_scope" in other.continuity.applied

    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None
    async with db_session_factory.begin() as session:
        await mark_turn_active(session, id=row.id, active_turn_message_id="in-flight", now=_NOW)
    busy = await prepare(None)
    assert isinstance(busy, PreparationBusy)
    assert "memory_scope" in busy.pending_reasons


def test_an_unscoped_snapshot_serialises_without_a_scope() -> None:
    """The previous build reads what an unheld session stores: no new key."""
    from daimon.core.session_snapshot import SessionSnapshot

    snapshot = SessionSnapshot(
        ma_agent_id="agent_baseline",
        model_id="claude-sonnet-5",
        system_sha256="s",
        skills_sha256="k",
        environment_id="env",
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
        tools_sha256="t",
        mcp_servers_sha256="m",
        env_sha256=None,
        agent_version=1,
        agent_name="research-bot",
    )
    assert "memory_scope" not in snapshot.model_dump(mode="json")
    scoped = snapshot.model_copy(update={"memory_scope": "channel:slack:C-SYN-1"})
    assert scoped.model_dump(mode="json")["memory_scope"] == "channel:slack:C-SYN-1"


_NO_MEMORY = {"memory_personal": "off", "memory_shared": "off", "memory_channel": "off"}


async def test_a_relay_agents_channel_turns_never_reuse_a_session_or_carry_work(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Each relay channel turn is a new session with no transfer, built without memory;
    an agent with no relay server keeps its session (`daimon.core.relay_scope`)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    relay = _with_features(
        replace(
            _admission(account=account),
            relay_scoped=True,
            hold=TurnHold(platform="discord", channel_id="c1", client=False),
        ),
        **_NO_MEMORY,
    )

    async def _transfer(**_kwargs: Any) -> PreparedReplacement:
        raise AssertionError("a relay turn carries nothing from the earlier session")

    first = await _prepare(deps, relay, tenant=tenant, account=account, transfer=_transfer)
    second = await _prepare(deps, relay, tenant=tenant, account=account, transfer=_transfer)
    assert isinstance(first, PreparedTurn) and isinstance(second, PreparedTurn)
    assert second.ma_session_id != first.ma_session_id
    carried = second.continuity
    assert second.reused is False and carried.transfer_kind is None
    assert carried.user_prefix == "" and not carried.system_blocks
    row = await _live_row(db_session_factory, tenant=tenant, account=account)
    assert row is not None and row.effective_config is not None
    assert dict(row.effective_config.identity_features) == _NO_MEMORY

    plain = _admission(account=account)
    kept = await _prepare(deps, plain, tenant=tenant, account=account)
    again = await _prepare(deps, plain, tenant=tenant, account=account)
    assert isinstance(kept, PreparedTurn) and isinstance(again, PreparedTurn)
    assert again.ma_session_id == kept.ma_session_id and again.reused is True


async def test_a_relay_dm_replaces_a_session_recorded_with_memory_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A relay DM (no hold) may continue its own session, but never one built with memory on."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    before = await _prepare(deps, _admission(account=account), tenant=tenant, account=account)
    assert isinstance(before, PreparedTurn)
    relay_dm = _with_features(replace(_admission(account=account), relay_scoped=True), **_NO_MEMORY)

    first = await _prepare(deps, relay_dm, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    assert first.ma_session_id != before.ma_session_id, "the memory-on session is replaced"
    same = await _prepare(deps, relay_dm, tenant=tenant, account=account)
    assert isinstance(same, PreparedTurn) and same.ma_session_id == first.ma_session_id


@pytest.mark.parametrize("relay", [False, True])
async def test_a_session_with_no_readable_configuration_is_kept_unless_the_agent_is_relay(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    relay: bool,
) -> None:
    """An unheld turn binds a session whose configuration cannot be read, as before; a
    relay agent's turn replaces it, never reusing a session it cannot inspect."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    legacy = await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="thread-1",
        account_id=account.id,
        ma_session_id="ses_gone",
    )
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    admission = _admission(account=account)
    if relay:
        admission = _with_features(replace(admission, relay_scoped=True), **_NO_MEMORY)
    prepared = await _prepare(deps, admission, tenant=tenant, account=account)
    assert isinstance(prepared, PreparedTurn)
    assert (prepared.ma_session_id == legacy.ma_session_id) is (not relay)


@pytest.mark.parametrize("direction", ["from_relay", "to_relay", "neither"])
async def test_a_handoff_carries_nothing_out_of_or_into_a_relay_agents_turn(
    direction: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A relay turn's work never moves to another session or agent, and a relay agent
    takes none in; a handoff between agents with no relay server carries as before."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    deps = _deps(db_session_factory, transport)
    held = TurnHold(platform="discord", channel_id="vault", client=False, relay=True)
    old = _sealed(_admission(account=account), seal_id="vault")
    if direction == "from_relay":
        old = _with_features(replace(old, relay_scoped=True, hold=held), **_NO_MEMORY)
    first = await _prepare(deps, old, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    successor_agent = _agent(agent_id="ag_successor")
    _register(transport.state, successor_agent)
    async with db_session_factory() as session, session.begin():
        binding = await create_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="vault",
            thread_id="thread-1",
            responder_ma_agent_id="ag_successor",
            responder_name="research-bot",
            kind="handoff",
        )
    calls: list[str] = []

    async def _transfer(**kwargs: Any) -> PreparedReplacement:
        calls.append(kwargs["old_session_id"])
        return PreparedReplacement(
            extra_resources=(), transfer_file_id=None, transfer_kind="transcript", user_prefix="x"
        )

    new = _sealed(
        _admission(account=account, agent=successor_agent, thread_binding_id=binding.id),
        seal_id="vault",
    )
    if direction == "to_relay":
        new = _with_features(replace(new, relay_scoped=True, hold=held), **_NO_MEMORY)
    handed = await _prepare(deps, new, tenant=tenant, account=account, transfer=_transfer)

    assert isinstance(handed, PreparedTurn) and handed.continuity.state == "replaced"
    if direction == "neither":
        assert calls == [first.ma_session_id]
    else:
        assert calls == []
        assert handed.continuity.transfer_kind is None and handed.continuity.user_prefix == ""


@pytest.mark.parametrize("change", ["servers", "hold"])
async def test_a_reused_session_is_refused_when_the_room_turned_contained_after_admission(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """The session was prepared with the identity server and no hold. If the decision made
    again at reuse (`reauthorize`) strips the server or adds a hold, the turn waits so the
    next one rebuilds the session; it never keeps the servers in a contained room."""
    from daimon.core.relay_scope import without_identity_relays
    from daimon.core.turn import prepare as prepare_module

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    payload = _agent_with_servers().model_dump(mode="json")
    payload["mcp_servers"].append(
        {
            "type": "url",
            "name": "old-records",
            "url": "https://daimon.example/mcp-identity/old-records",
        }
    )
    payload["tools"].append(_toolset("old-records"))
    agent = BetaManagedAgentsAgent.model_validate(payload)
    _register(transport.state, agent)
    deps = _gated_deps(db_session_factory, transport)
    first = await _prepare(
        deps, _admission(account=account, agent=agent), tenant=tenant, account=account
    )
    assert isinstance(first, PreparedTurn)
    reused = replace(first, reused=True)

    stripped = without_identity_relays(agent, public_url=_PUBLIC_URL)[0]
    hold = TurnHold(platform="discord", channel_id="C-1", client=False)
    now_contained = (
        replace(reused.admission, agent=stripped)
        if change == "servers"
        else replace(reused.admission, hold=hold)
    )

    async def contained(_deps: object, _admission: object) -> object:
        return now_contained

    monkeypatch.setattr(prepare_module, "reauthorize", contained)
    with pytest.raises(SessionBusyError):
        await prepare_module._decide_reuse_again(  # pyright: ignore[reportPrivateUsage]
            deps, reused, now=lambda: datetime.now(UTC)
        )

    async def unchanged(_deps: object, admission: object) -> object:
        return admission

    monkeypatch.setattr(prepare_module, "reauthorize", unchanged)
    same = await prepare_module._decide_reuse_again(  # pyright: ignore[reportPrivateUsage]
        deps, reused, now=lambda: datetime.now(UTC)
    )
    assert same is reused


class _FakeVaults:
    """The vault surface a held session's credentials touch: vaults by name, credentials by vault."""

    def __init__(self) -> None:
        self.names: dict[str, str] = {}
        self.credentials: dict[str, list[dict[str, Any]]] = {}

    def handler(self, request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        if parts[:2] != ["v1", "vaults"]:
            raise NotHandled
        method = request.method
        if len(parts) == 2 and method == "GET":
            data = [
                {
                    "id": vault_id,
                    "type": "vault",
                    "display_name": name,
                    "metadata": None,
                    "archived_at": None,
                    "created_at": "2026-04-01T00:00:00Z",
                }
                for vault_id, name in self.names.items()
            ]
            return httpx.Response(200, json={"data": data, "has_more": False})
        if len(parts) == 2 and method == "POST":
            name = json.loads(request.content)["display_name"]
            vault_id = f"vlt_{len(self.names)}"
            self.names[vault_id] = name
            self.credentials[vault_id] = []
            return httpx.Response(
                200,
                json={
                    "id": vault_id,
                    "type": "vault",
                    "display_name": name,
                    "metadata": None,
                    "archived_at": None,
                    "created_at": "2026-04-01T00:00:00Z",
                },
            )
        vault_id = parts[2]
        if vault_id not in self.credentials:
            return not_found_response(f"no such vault: {vault_id}")
        if len(parts) == 4 and parts[3] == "credentials" and method == "GET":
            return httpx.Response(200, json={"data": self.credentials[vault_id], "has_more": False})
        if len(parts) == 4 and parts[3] == "credentials" and method == "POST":
            body = json.loads(request.content)
            slot = self._slot(vault_id, f"vcrd_{len(self.credentials[vault_id])}", body)
            self.credentials[vault_id].append(slot)
            return httpx.Response(200, json=slot)
        if len(parts) == 5 and parts[3] == "credentials" and method == "POST":
            body = json.loads(request.content)
            old = next(c for c in self.credentials[vault_id] if c["id"] == parts[4])
            metadata = {
                key: value
                for key, value in {**old["metadata"], **body.get("metadata", {})}.items()
                if value is not None
            }
            slot = self._slot(
                vault_id,
                old["id"],
                {**old, **body, "metadata": metadata, "auth": {**old["auth"], **body["auth"]}},
            )
            self.credentials[vault_id][self.credentials[vault_id].index(old)] = slot
            return httpx.Response(200, json=slot)
        raise AssertionError(f"unexpected vault call: {method} {request.url.path}")

    @staticmethod
    def _slot(vault_id: str, credential_id: str, body: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": credential_id,
            "type": "vault_credential",
            "vault_id": vault_id,
            "metadata": body.get("metadata") or {},
            "auth": {
                "type": "static_bearer",
                "mcp_server_url": body["auth"]["mcp_server_url"],
                "token": body["auth"].get("token"),
            },
            "created_at": "2026-04-01T00:00:00Z",
            "updated_at": "2026-04-01T00:00:00Z",
        }

    def session_credentials(self) -> list[dict[str, Any]]:
        return [
            slot
            for slots in self.credentials.values()
            for slot in slots
            if "daimon_chat_session" in slot["metadata"]
        ]


async def test_a_reused_held_session_gets_its_hold_back_on_a_credential_minted_without_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The real preparation and update path hands the turn's hold to the vault refresh: a reused
    held session whose mounted session credential lacks the hold is refreshed with it."""
    import jwt as pyjwt
    from daimon.core.mcp_hold import HOLD_CLAIM, parse_hold_claim
    from daimon.core.mcp_vault import HOLD_METADATA_KEY
    from pydantic import SecretStr

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    transport = _Transport()
    vaults = _FakeVaults()
    transport.extra_handlers.append(vaults.handler)
    agent = _agent_with_servers()
    _register(transport.state, agent)
    deps = replace(
        _gated_deps(db_session_factory, transport),
        mcp=McpSettings(public_url=_PUBLIC_URL, jwt_secret=SecretStr("s" * 32)),  # pyright: ignore[reportArgumentType]
    )
    held = replace(_admission(account=account, agent=agent), hold=_HELD)

    first = await _prepare(deps, held, tenant=tenant, account=account)
    assert isinstance(first, PreparedTurn)
    (minted,) = vaults.session_credentials()
    assert minted["metadata"][HOLD_METADATA_KEY], "a new held session mounts a held credential"

    # What a session created before the fix mounted: the same slot, no hold.
    del minted["metadata"][HOLD_METADATA_KEY]

    second = await _prepare(deps, held, tenant=tenant, account=account)

    assert isinstance(second, PreparedTurn) and second.ma_session_id == first.ma_session_id
    (refreshed,) = vaults.session_credentials()
    assert parse_hold_claim(json.loads(refreshed["metadata"][HOLD_METADATA_KEY])) == _HELD
    claims = pyjwt.decode(
        refreshed["auth"]["token"], "s" * 32, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert parse_hold_claim(claims[HOLD_CLAIM]) == _HELD


_RECEIVER_GUILD = "700000000000000001"
_RECEIVER_TEAM = "710000000000000001"
_RECEIVER_ROOM = "720000000000000001"
_RECEIVER_THREAD = "720000000000000004"
_RECEIVER_USER = "730000000000000001"


class _ReceiverVaults(_FakeVaults):
    def __init__(self) -> None:
        super().__init__()
        self.archived: list[str] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        if parts[:2] == ["v1", "vaults"] and len(parts) == 3 and request.method == "GET":
            vault_id = parts[2]
            if vault_id not in self.names:
                return not_found_response("unknown vault")
            return httpx.Response(
                200,
                json={
                    "id": vault_id,
                    "type": "vault",
                    "display_name": self.names[vault_id],
                    "metadata": None,
                    "archived_at": _NOW.isoformat() if vault_id in self.archived else None,
                    "created_at": _NOW.isoformat(),
                },
            )
        if parts[:2] == ["v1", "vaults"] and len(parts) == 4 and parts[3] == "archive":
            self.archived.append(parts[2])
            return httpx.Response(
                200,
                json={
                    "id": parts[2],
                    "type": "vault",
                    "display_name": self.names[parts[2]],
                    "metadata": None,
                    "archived_at": _NOW.isoformat(),
                    "created_at": _NOW.isoformat(),
                },
            )
        return super().handler(request)

    @staticmethod
    def _slot(vault_id: str, credential_id: str, body: dict[str, Any]) -> dict[str, Any]:
        slot_id = (
            credential_id
            if credential_id.startswith(f"{vault_id}_")
            else f"{vault_id}_{credential_id}"
        )
        slot = _FakeVaults._slot(vault_id, slot_id, body)
        slot["auth"].pop("token")
        return slot


async def _receiver_creation_world(
    committing_sessionmaker,
    monkeypatch,
    *,
    management=False,
    response_edit=None,
    request_observer=None,
    before_request=None,
    account_id=None,
    writes=(),
    reads=("summary",),
    packs=0,
    now=_NOW,
):
    from daimon.core import sessions
    from daimon.core._models import FeatureValue
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.authz import AgentRef, Place, Subject, Surface
    from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
    from daimon.core.config import Settings
    from daimon.core.continuity.continuation import ContinuationRequest
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.spaces import from_yaml_spaces
    from daimon.core.stores import audience_facts, discord_raw_facts, watches
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.spaces import put_named_spaces
    from daimon.core.stores.thread_sessions import mark_dead
    from daimon.core.turn.admission import AdmissionGrant
    from daimon.testing.factories import make_platform_principal, make_thread_session

    from .test_door_selection import REVISE

    monkeypatch.setattr(sessions, "_door_now", lambda: now, raising=False)
    from daimon.core.mcp_identity import relay_url

    pack_names = tuple(f"pack-{index}" for index in range(packs))
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": _PUBLIC_URL, "jwt_secret": "local-test-value" * 3},
            "mcp_identity": {
                "servers": [
                    *(
                        {
                            "name": name,
                            "url": f"https://service.example/{name}",
                            "issuer": "example",
                            "audience": name,
                            "channel_scoped": False,
                        }
                        for name in pack_names
                    ),
                    *(
                        {
                            "name": label,
                            "url": f"https://service.example/{label}",
                            "issuer": "example",
                            "audience": label,
                            "agents": ["reader"],
                            "workspaces": [f"discord:{_RECEIVER_GUILD}"],
                            "channel_scoped": False,
                            "door": {
                                "tools": [
                                    *[[tool, "read"] for tool in reads],
                                    *[[tool, "write"] for tool in writes],
                                ],
                                "cards": {tool: REVISE for tool in writes},
                            },
                        }
                        for label in ("reports", "totals")
                    ),
                ]
            },
        }
    )
    candidates = eligible_door_registrations(settings)
    assert len(candidates) == 2
    transport = _Transport()
    transport.before_request = before_request
    vaults = _ReceiverVaults()
    if request_observer is not None:
        transport.extra_handlers.append(request_observer)
    if response_edit is not None:
        provider_session = make_fake_sessions_handler(transport.state)

        def edit_created(request):
            if (request.method, request.url.path) != ("POST", "/v1/sessions"):
                raise NotHandled
            response = provider_session(request)
            if transport.creates == 1:
                body = response.json()
                response_edit(body)
                return httpx.Response(200, json=body)
            return response

        transport.extra_handlers.append(edit_created)
    transport.extra_handlers.append(vaults.handler)
    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db, workspace_id=_RECEIVER_GUILD)
        account = await make_account(db, tenant=tenant, id=account_id)
        await make_platform_principal(
            db, tenant=tenant, platform="discord", external_id=_RECEIVER_USER, account=account
        )
        agent = ma_agent(
            id=_AGENT_ID,
            name="reader",
            tenant_id=tenant.id,
            mcp_servers=[
                *(
                    {"type": "url", "name": name, "url": relay_url(_PUBLIC_URL, name)}
                    for name in pack_names
                ),
                *(
                    [{"type": "url", "name": "daimon-mcp", "url": _PUBLIC_URL}]
                    if management
                    else []
                ),
                *(
                    [{"type": "url", "name": "catalogue", "url": "https://catalogue.example/mcp"}]
                    if packs > 1
                    else []
                ),
            ],
            tools=[
                *(
                    {
                        "type": "mcp_toolset",
                        "mcp_server_name": name,
                        "default_config": {
                            "enabled": True,
                            "permission_policy": {"type": "always_ask"},
                        },
                        "configs": [],
                    }
                    for name in pack_names
                ),
                {
                    "type": "custom",
                    "name": "ordinary",
                    "description": "Read an item",
                    "input_schema": {"type": "object"},
                },
                *(
                    [
                        {
                            "type": "mcp_toolset",
                            "mcp_server_name": "daimon-mcp",
                            "default_config": {
                                "enabled": True,
                                "permission_policy": {"type": "always_ask"},
                            },
                            "configs": [],
                        }
                    ]
                    if management
                    else []
                ),
            ],
        )
        _register(transport.state, agent)
        db.add(
            FeatureValue(
                tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli"
            )
        )
        policy = from_yaml_spaces(
            {
                "team": {
                    "member_roles": [_RECEIVER_TEAM],
                    "rooms": [_RECEIVER_ROOM],
                    "mcp_servers": ["reports", "totals"],
                }
            }
        )
        await set_access_policy(
            db,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy.model_validate(
                {**policy, "internal_role_ids": [_RECEIVER_TEAM]}
            ),
        )
        await put_named_spaces(db, tenant_id=tenant.id, rooms={"team": (_RECEIVER_ROOM,)})
        facts = discord_raw_facts.RawFacts(
            _RECEIVER_GUILD,
            "730000000000000009",
            {_RECEIVER_GUILD: 0, _RECEIVER_TEAM: DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY},
            (
                discord_raw_facts.Channel(_RECEIVER_ROOM, 0),
                discord_raw_facts.Channel(_RECEIVER_THREAD, 11, _RECEIVER_ROOM),
            ),
            (discord_raw_facts.Member(_RECEIVER_USER, (_RECEIVER_GUILD, _RECEIVER_TEAM)),),
        )
        generation = await audience_facts.publish_facts(
            db, tenant_id=tenant.id, rooms={}, now=now, fresh_until=now + timedelta(minutes=3)
        )
        await discord_raw_facts.replace_raw_facts(
            db, tenant_id=tenant.id, facts=facts, generation=generation, now=now
        )
        previous = await make_thread_session(
            db,
            tenant=tenant,
            account=account,
            channel_id=_RECEIVER_ROOM,
            thread_id=_RECEIVER_THREAD,
            ma_agent_id=agent.id,
            ma_session_id="sess_previous",
        )
        watch_id, _ = await watches.wake_link(
            db,
            ContinuationRequest(
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id=_RECEIVER_ROOM,
                thread_id=_RECEIVER_THREAD,
                requester_account_id=account.id,
                requester_external_user_id=_RECEIVER_USER,
                target_ma_agent_id=agent.id,
                target_name="reader",
                requested_work=None,
                reason="watch_fired",
                idempotency_key=uuid.uuid4(),
            ),
            server="reports",
            lifetime=None,
            now=now,
        )
        await mark_dead(db, id=previous.id)

    from daimon.core.stores.identity import find_platform_principal

    async with committing_sessionmaker() as db:
        principal = await find_platform_principal(
            db,
            tenant_id=tenant.id,
            platform="discord",
            external_id=_RECEIVER_USER,
        )

    assert principal is not None
    assert principal.account_id == account.id
    assert isinstance(principal.account_id, uuid.UUID)
    assert type(principal.account_id) is not uuid.UUID

    place = Place(channel_id=_RECEIVER_THREAD, parent_channel_id=_RECEIVER_ROOM, public_thread=True)
    admission = replace(
        _admission(account=account, agent=agent),
        account_id=principal.account_id,
        config=ResolvedConfig(
            agent_name="reader", environment_name="default", responder_ma_agent_id=agent.id
        ),
        origin_channel_id=_RECEIVER_ROOM,
        origin_thread_id=_RECEIVER_THREAD,
        budget_channel_id=_RECEIVER_ROOM,
        grant=AdmissionGrant(
            tenant_id=principal.tenant_id,
            subject=Subject(platform_user_id=_RECEIVER_USER),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=AgentRef.of(agent.name),
            run_place=place,
            channel_id=_RECEIVER_ROOM,
            thread_id=_RECEIVER_THREAD,
            is_dm=False,
            public_thread=True,
            human_invocation=True,
            platform="discord",
        ),
    )
    deps = replace(
        _deps(committing_sessionmaker, transport),
        settings=settings,
        mcp=settings.mcp,
        public_url=_PUBLIC_URL,
        membership_resolver=FixtureMembershipResolver(_RECEIVER_USER),
    )
    create = partial(
        create_fresh_session,
        deps,
        admission,
        tenant_id=principal.tenant_id,
        platform="discord",
        thread_id=_RECEIVER_THREAD,
        session_account_id=principal.account_id,
        door_candidates=candidates,
        space_binding=await room_space_for_turn(
            deps,
            admission,
            tenant_id=principal.tenant_id,
            platform="discord",
            now=lambda: now,
        ),
    )
    return deps, create, transport, vaults, watch_id


@pytest.mark.parametrize("final_room", ["south", "outside"])
async def test_open_room_session_adopts_space_then_stays_during_stale_facts_and_moves_cleanly(
    committing_sessionmaker, monkeypatch, final_room
) -> None:
    from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
    from daimon.core.spaces import from_yaml_spaces
    from daimon.core.stores import audience_facts, discord_raw_facts
    from daimon.core.stores.access_policy import load_access_policy
    from daimon.core.stores.spaces import put_named_spaces
    from daimon.core.turn.prepare import bind_session

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    admission = create.args[1]
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    try:
        before = await create(space_binding=None)
        after = await bind_session(deps, admission, **kwargs)
        assert after.ma_session_id == before.ma_session_id
        assert after.snapshot is not None and after.snapshot.space_binding == "team"
        assert after.continuity.user_prefix == ""

        stale = await bind_session(
            deps, admission, **(kwargs | {"now": lambda: _NOW + timedelta(minutes=4)})
        )
        assert stale.ma_session_id == before.ma_session_id
        assert stale.snapshot is not None and stale.snapshot.space_binding == "team"
        fresh_again = await bind_session(deps, admission, **kwargs)
        assert fresh_again.ma_session_id == before.ma_session_id

        tenant_id = kwargs["tenant_id"]
        async with committing_sessionmaker.begin() as db:
            if final_room == "south":
                policy = await load_access_policy(db, tenant_id=tenant_id)
                changed = from_yaml_spaces(
                    {"south": {"member_roles": [_RECEIVER_TEAM], "rooms": [_RECEIVER_ROOM]}}
                )
                await set_access_policy(
                    db,
                    tenant_id=tenant_id,
                    policy=TenantAccessPolicy.model_validate(
                        {**changed, "internal_role_ids": policy.internal_role_ids}
                    ),
                )
                await put_named_spaces(db, tenant_id=tenant_id, rooms={"south": (_RECEIVER_ROOM,)})
            else:
                outsider = "730000000000000090"
                raw = discord_raw_facts.RawFacts(
                    _RECEIVER_GUILD,
                    "730000000000000009",
                    {
                        _RECEIVER_GUILD: 0,
                        _RECEIVER_TEAM: DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY,
                        "91": DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY,
                    },
                    (
                        discord_raw_facts.Channel(_RECEIVER_ROOM, 0),
                        discord_raw_facts.Channel(_RECEIVER_THREAD, 11, _RECEIVER_ROOM),
                    ),
                    (
                        discord_raw_facts.Member(_RECEIVER_USER, (_RECEIVER_GUILD, _RECEIVER_TEAM)),
                        discord_raw_facts.Member(outsider, ("91",)),
                    ),
                )
                generation = await audience_facts.publish_facts(
                    db,
                    tenant_id=tenant_id,
                    rooms={},
                    now=_NOW,
                    fresh_until=_NOW + timedelta(minutes=3),
                )
                await discord_raw_facts.replace_raw_facts(
                    db, tenant_id=tenant_id, facts=raw, generation=generation, now=_NOW
                )
        moved = await bind_session(deps, admission, **kwargs)
        assert moved.ma_session_id != before.ma_session_id
        assert moved.snapshot is not None
        assert moved.snapshot.space_binding == ("south" if final_room == "south" else "")
        assert moved.continuity.user_prefix == ""
        assert moved.continuity.transfer_kind is None
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("reuse_existing", [True, False])
async def test_claude_carries_from_another_provider_only_into_a_continued_thread(
    committing_sessionmaker, monkeypatch, reuse_existing
) -> None:
    """The thread left OpenAI. The next Claude session takes its conversation over when
    the turn may continue the thread's session."""
    from daimon.core.stores.mux_state import PostgresStateStore
    from daimon.core.turn.carry_over import carry_over_channel
    from daimon.core.turn.prepare import bind_session
    from mux.contracts.ids import ThreadRef
    from mux.contracts.resources import ProviderBinding
    from mux.state.lease import Slot
    from mux.state.store import released_successor

    deps, create, _, _, _ = await _receiver_creation_world(committing_sessionmaker, monkeypatch)
    admission, tenant_id = create.args[1], create.keywords["tenant_id"]
    account_id = create.keywords["session_account_id"]
    store = PostgresStateStore(committing_sessionmaker)
    deps = replace(deps, channel_backends=True, state_store=store)
    channel = carry_over_channel(admission, tenant_id=tenant_id, platform="discord")
    assert channel is not None
    slot = Slot(
        thread=ThreadRef(channel=channel, thread_id=_RECEIVER_THREAD), account_id=str(account_id)
    )
    old = ProviderBinding(
        id=str(uuid.uuid4()),
        thread=slot.thread,
        provider="openai",
        profile="openai.persistent_workspace",
        native_refs={"session": "old-session", "account_scope": "scope-1"},
        generation=1,
        config_revision=0,
        legacy_account_id=str(account_id),
    )
    await store.put_binding(old, expected_generation=0)
    await store.put_binding(released_successor(old, released_at=_NOW), expected_generation=1)
    try:
        prepared = await bind_session(
            deps,
            admission,
            tenant_id=tenant_id,
            platform="discord",
            external_user_id=_RECEIVER_USER,
            thread_id=_RECEIVER_THREAD,
            session_account_id=account_id,
            reuse_existing=reuse_existing,
            now=lambda: _NOW,
        )
    finally:
        await deps.anthropic.close()
    assert not prepared.reused
    assert (prepared.continuity == ContinuityOutcome()) is not reuse_existing, prepared.continuity
    assert ("was lost" in prepared.continuity.user_prefix) is reuse_existing


async def test_channel_timer_scope_id_uses_its_room_for_space_lookup(
    committing_sessionmaker, monkeypatch
) -> None:
    deps, create, _, _, _ = await _receiver_creation_world(committing_sessionmaker, monkeypatch)
    admission = create.args[1]
    assert admission.grant is not None
    try:
        scoped = replace(
            admission,
            grant=replace(admission.grant, thread_id=f"ch:{_RECEIVER_ROOM}"),
        )
        assert (
            await room_space_for_turn(
                deps,
                scoped,
                tenant_id=create.keywords["tenant_id"],
                platform="discord",
                now=lambda: _NOW,
            )
            == "team"
        )
    finally:
        await deps.anthropic.close()


def test_clean_space_change_tells_the_agent_what_was_left_behind() -> None:
    state = ContinuityOutcome(state="replaced", crossed_space=True).session_state()
    assert state.lost == (
        "earlier conversation",
        "tool results",
        "files",
        "pending retry text",
        "hand-off summary",
        "carried context",
    )


@pytest.mark.parametrize("management", [True, False], ids=["management", "receiver-only"])
@pytest.mark.parametrize("outcome", ["mounted", "no-selection", "rejected", "uncertain"])
async def test_receiver_sessions_with_signed_relays(
    committing_sessionmaker, monkeypatch, management, outcome
):
    from anthropic import APIConnectionError
    from daimon.core import sessions
    from daimon.core.door_creation import DoorFallback
    from daimon.core.mcp_identity import relay_url
    from daimon.core.mcp_vault import RELAY_GRANT_METADATA_KEY, RELAY_VAULT_PREFIX
    from daimon.core.turn import prepare

    events = []
    mount = sessions.install_session_doors
    make_relay = sessions.create_relay_vault
    create_ma = prepare.create_session

    async def install(*args, **kwargs):
        installed = await mount(*args, **kwargs)
        events.append("selected")
        return installed

    async def relay(*args, **kwargs):
        vault = await make_relay(*args, **kwargs)
        events.append("relay")
        return vault

    async def create_session(*args, **kwargs):
        for key in ("before_create", "before_door_create"):
            if key in kwargs:

                async def observe(callback=kwargs[key], name=key):
                    events.append(name)
                    await callback()

                kwargs[key] = observe
        try:
            return await create_ma(*args, **kwargs)
        except DoorFallback:
            events.append("fallback")
            raise

    def provider(request):
        if (request.method, request.url.path) == ("POST", "/v1/sessions"):
            events.append("create")
            if events.count("create") == 1:
                if outcome == "uncertain":
                    raise httpx.ReadError("session reply lost", request=request)
                if outcome == "rejected":
                    return httpx.Response(
                        400,
                        json={
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "Session rejected",
                            },
                        },
                    )
        raise NotHandled

    monkeypatch.setattr(sessions, "install_session_doors", install)
    monkeypatch.setattr(sessions, "create_relay_vault", relay)
    monkeypatch.setattr(prepare, "create_session", create_session)
    packs = 14 if management and outcome == "mounted" else 1
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        management=management,
        packs=packs,
        request_observer=provider,
    )
    reports = next(
        candidate for candidate in create.keywords["door_candidates"] if candidate.name == "reports"
    )
    create.keywords["door_candidates"] = (reports,)
    if outcome == "no-selection":
        saved = transport.state.ma.agents[create.args[1].agent.id]
        saved["mcp_servers"].append(
            {"type": "url", "name": reports.name, "url": "https://other.example/reports"}
        )
    try:
        if outcome == "uncertain":
            with pytest.raises(APIConnectionError):
                await create()
        else:
            fresh = await create()

        relay_vaults = [
            vault for vault, name in vaults.names.items() if name.startswith(RELAY_VAULT_PREFIX)
        ]
        callback = "before_create" if outcome == "no-selection" else "before_door_create"
        assert events[:4] == ["selected", "relay", callback, "create"]
        if outcome in {"rejected", "uncertain"}:
            assert vaults.archived.count(relay_vaults[0]) == 1
        else:
            assert not vaults.archived
        if outcome == "uncertain":
            assert events[4:] == [] and len(relay_vaults) == 1
            assert not transport.state.sessions
            return
        if outcome == "rejected":
            assert events[4:] == ["fallback", "relay", "before_create", "create"]
            assert len(relay_vaults) == 2 and relay_vaults[-1] not in vaults.archived
        else:
            assert events[4:] == [] and len(relay_vaults) == 1

        native = transport.state.sessions[fresh.ma_session_id]
        relay_vault = relay_vaults[-1]
        assert native.vault_ids[0] == relay_vault
        slots = vaults.credentials[relay_vault]
        assert len(slots) == packs
        relay_urls = {relay_url(_PUBLIC_URL, f"pack-{index}") for index in range(packs)}
        assert {slot["auth"]["mcp_server_url"] for slot in slots} == relay_urls
        assert {slot["metadata"].get(RELAY_GRANT_METADATA_KEY) for slot in slots} == {
            fresh.snapshot.chat_session_id
        }
        assert tuple(slot.name for slot in fresh.snapshot.declared_receivers) == (
            ("reports",) if outcome == "mounted" else ()
        )
        if outcome == "mounted":
            receiver = fresh.snapshot.declared_receivers[0]
            assert native.vault_ids == [
                relay_vault,
                fresh.snapshot.receiver_vault_id,
                fresh.snapshot.vault_id,
            ]
            assert len(set(native.vault_ids)) == len(native.vault_ids)
            assert len(native.agent.mcp_servers) == packs + int(management) + int(packs > 1) + 1
            receiver_slots = [
                vault
                for vault, credentials in vaults.credentials.items()
                for credential in credentials
                if credential["auth"]["mcp_server_url"] == receiver.local_url
            ]
            assert receiver_slots == [fresh.snapshot.receiver_vault_id]
            assert relay_urls.isdisjoint(
                slot["auth"]["mcp_server_url"]
                for slot in vaults.credentials[fresh.snapshot.receiver_vault_id]
            )
    finally:
        await deps.anthropic.close()


async def test_receiver_installation_keeps_the_private_routines_relay_binding(
    committing_sessionmaker,
    monkeypatch,
):
    import jwt
    from daimon.core.call_place import CallPlace
    from daimon.core.door_selection import DoorRequest
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mcp_identity import RELAY_CLAIM, DmRoutineRelay, parse_relay_claim
    from daimon.core.sessions import create_session

    signed = []

    def store(request):
        if request.method == "POST" and request.url.path.endswith("/credentials"):
            auth = json.loads(request.content)["auth"]
            if "/mcp-identity/pack-" in auth["mcp_server_url"]:
                signed.append(auth["token"])
        raise NotHandled

    deps, create, _, _, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        packs=1,
        request_observer=store,
    )
    admission = create.args[1]
    tenant_id = create.keywords["tenant_id"]
    account_id = create.keywords["session_account_id"]
    execution = uuid.uuid4()
    routine_id = uuid.uuid4()
    session_key = uuid.uuid4()
    dm = "dm:owner"
    fire = DmRoutineRelay(
        routine_id=routine_id,
        owner=_RECEIVER_USER,
        execution=execution,
        revision=_NOW.isoformat(),
        channel="730000000000000007",
    )
    caller = CallPlace(
        tenant_id,
        "turn",
        "discord",
        "dm",
        account_id,
        _RECEIVER_USER,
        None,
        dm,
        routine_id=routine_id,
    )
    mounts = []

    async def fence():
        return None

    try:
        intake_token = current_intake_execution.set((routine_id, execution))
        try:
            native = await create_session(
                deps.anthropic,
                agent=admission.agent,
                environment=admission.environment,
                mcp_settings=deps.mcp,
                account_id=account_id,
                tenant_id=tenant_id,
                agent_uuid=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=admission.agent.id),
                session_factory=committing_sessionmaker,
                personal_memory=True,
                private_dm_id=dm,
                origin_thread_id=dm,
                tool_safety=deps.tool_safety,
                door_request=DoorRequest(deps.settings, create.keywords["door_candidates"], caller),
                before_create=fence,
                before_door_create=fence,
                on_mount=mounts.append,
                session_kind="private",
                relay_session_key=session_key,
                relay_dm_routine=fire,
            )
        finally:
            current_intake_execution.reset(intake_token)
        (mount,) = mounts
        assert mount.receiver_only
        (token,) = signed
        claims = jwt.decode(token, deps.mcp.jwt_secret.get_secret_value(), algorithms=["HS256"])
        grant = native.metadata["daimon_chat_session_id"]
        binding = parse_relay_claim(claims[RELAY_CLAIM])
        assert binding == fire.binding(admission.agent.name, session_key=session_key, grant=grant)
        assert grant
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("busy_server_edit", [False, True])
async def test_a_legacy_refused_receiver_can_be_retried_twice(
    committing_sessionmaker, monkeypatch, busy_server_edit
):
    from daimon.core.session_snapshot import fingerprint_identity, fingerprint_mutable
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.core.turn import prepare

    def refuse_update(request):
        if (
            busy_server_edit
            and request.method == "POST"
            and request.url.path.startswith("/v1/sessions/")
            and request.url.path.count("/") == 3
        ):
            return httpx.Response(
                400,
                json={
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "message": "Cannot update agent while session is running.",
                    },
                },
            )
        raise NotHandled

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, writes=("revise",), request_observer=refuse_update
    )
    admission = create.args[1]
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    try:
        # Seed the durable state left by a read offer that installed no receiver.
        ordinary = await create_fresh_session(
            deps,
            admission,
            space_binding=await prepare.room_space_for_turn(
                deps,
                admission,
                tenant_id=create.keywords["tenant_id"],
                platform=create.keywords["platform"],
                now=lambda: _NOW,
            ),
            **{
                key: create.keywords[key]
                for key in ("tenant_id", "platform", "thread_id", "session_account_id")
            },
        )
        history = tuple(
            (item.name, item.digest, hash_mcp_servers(admission.agent.mcp_servers))
            for item in create.keywords["door_candidates"]
        )
        snapshot = ordinary.snapshot.model_copy(update={"receiver_offered": history})
        async with deps.sessionmaker.begin() as db:
            await record_snapshot(
                db,
                id=ordinary.mapping_id,
                snapshot=snapshot,
                identity_fingerprint=fingerprint_identity(snapshot),
                mutable_fingerprint=fingerprint_mutable(snapshot),
            )

        if busy_server_edit:
            server = BetaManagedAgentsMCPServerURLDefinition(
                name="ordinary", type="url", url="https://ordinary.example/mcp"
            )
            edited = admission.agent.model_copy(update={"mcp_servers": [server]})
            _register(transport.state, edited)
            follow_up = replace(
                admission, agent=edited, grant=replace(admission.grant, human_invocation=False)
            )
            deferred = await prepare.bind_session(deps, follow_up, **kwargs)
            assert deferred.continuity.pending == ("mcp_servers",)
            assert deferred.snapshot is not None and deferred.snapshot.receiver_offered == history
            _register(transport.state, admission.agent)

        create_session = prepare.create_ma_session

        async def refuse_receivers(*args, **kwargs):
            kwargs.pop("door_candidates", None)
            return await create_session(*args, **kwargs)

        monkeypatch.setattr(prepare, "create_ma_session", refuse_receivers)
        session_id = ordinary.ma_session_id
        for _ in range(2):
            retried = await prepare.bind_session(deps, admission, **kwargs)
            assert retried.ma_session_id != session_id
            assert retried.snapshot is not None and not retried.snapshot.receiver_bindings
            session_id = retried.ma_session_id
        reused = await prepare.bind_session(deps, admission, **kwargs)
        assert reused.ma_session_id == session_id
        assert transport.creates == 3
    finally:
        await deps.anthropic.close()


async def test_workspace_fresh_start_installs_the_receiver_on_the_only_replacement(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.turn.prepare import bind_session

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    admission = create.args[1]
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    try:
        # Seed the conversation before the receiver is offered.
        before = await bind_session(
            deps,
            replace(admission, grant=replace(admission.grant, human_invocation=False)),
            **kwargs,
        )
        assert before.snapshot is not None and not before.snapshot.declared_receivers
        async with deps.sessionmaker.begin() as db:
            assert (
                await mark_workspace_fresh_start(
                    db, tenant_id=kwargs["tenant_id"], at=_NOW, dry_run=False
                )
                == 1
            )

        off = _with_features(admission, **_NO_MEMORY)
        fresh = await bind_session(deps, off, **kwargs)
        assert fresh.ma_session_id != before.ma_session_id
        assert fresh.snapshot is not None and fresh.snapshot.declared_receivers
        assert not _mounted_stores(transport, fresh)
        again = await bind_session(deps, off, **kwargs)
        assert again.reused and again.ma_session_id == fresh.ma_session_id
        assert transport.creates == 2
    finally:
        await deps.anthropic.close()


async def test_a_read_only_receiver_is_replaced_once_to_offer_public_writes(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.turn.prepare import bind_session

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, writes=("revise",)
    )
    settings = deps.settings
    assert settings is not None
    blocked = replace(
        deps,
        settings=settings.model_copy(
            update={
                "tool_safety": ToolSafetyPolicy(denied=("reports/revise", "totals/revise")),
            }
        ),
    )
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    try:
        read_only = await bind_session(blocked, create.args[1], **kwargs)
        assert read_only.snapshot is not None
        assert [slot.writes for slot in read_only.snapshot.declared_receivers] == [(), ()]

        replaced = await bind_session(deps, create.args[1], **kwargs)
        assert replaced.ma_session_id != read_only.ma_session_id
        assert replaced.snapshot is not None
        assert [slot.writes for slot in replaced.snapshot.declared_receivers] == [
            ("revise",),
            ("revise",),
        ]
        reused = await bind_session(deps, create.args[1], **kwargs)
        assert reused.ma_session_id == replaced.ma_session_id
        assert transport.creates == 2
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("ordinary_settings", ["other-declaration", "no-settings"])
async def test_ordinary_turns_preserve_offer_history_across_processes(
    committing_sessionmaker, monkeypatch, ordinary_settings
):
    from daimon.core import session_preparation
    from daimon.core.turn import prepare

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    settings = deps.settings
    assert settings is not None
    doors = [
        door.model_dump(mode="json") | {"issuer": "new-issuer"}
        for door in settings.mcp_identity.doors
    ]
    other = replace(
        deps,
        settings=settings.model_copy(
            update={"mcp_identity": McpIdentitySettings.model_validate({"servers": doors})}
        ),
    )
    owner = create.args[1]
    ordinary = replace(owner, grant=replace(owner.grant, human_invocation=False))
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)

    create_session = prepare.create_ma_session

    async def refuse_receivers(*args, **kwargs):
        # Leave the attempted offer in history while the receiver mount falls back.
        kwargs.pop("door_candidates", None)
        return await create_session(*args, **kwargs)

    monkeypatch.setattr(prepare, "create_ma_session", refuse_receivers)
    persist = AsyncMock(wraps=session_preparation.update_mutable_fingerprint)
    monkeypatch.setattr(session_preparation, "update_mutable_fingerprint", persist)
    try:
        initial = await prepare.bind_session(deps, ordinary, **kwargs)
        session_id = initial.ma_session_id
        for offering, unaware in ((deps, other), (other, deps)):
            offered = await prepare.bind_session(offering, owner, **kwargs)
            assert offered.ma_session_id != session_id
            session_id = offered.ma_session_id
            assert offered.snapshot is not None and not offered.snapshot.receiver_bindings
            assert offered.snapshot.receiver_offered
            if ordinary_settings == "no-settings":
                unaware = replace(unaware, settings=None)
            for _ in range(2):
                turn = await prepare.bind_session(unaware, ordinary, **kwargs)
                assert turn.ma_session_id == session_id
                persist.assert_not_awaited()
                assert turn.snapshot is not None
                assert turn.snapshot.receiver_offered == offered.snapshot.receiver_offered
                offered = await prepare.bind_session(offering, owner, **kwargs)
                assert offered.ma_session_id != session_id
                session_id = offered.ma_session_id
            exhausted = await prepare.bind_session(offering, owner, **kwargs)
            assert exhausted.ma_session_id == session_id
        assert transport.creates == 7
    finally:
        await deps.anthropic.close()


async def test_an_exhausted_receiver_cannot_block_a_newly_eligible_one(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.turn.prepare import bind_session

    attempted: list[tuple[str, ...]] = []

    def reject_reports(request):
        if request.method == "POST" and request.url.path == "/v1/sessions":
            agent = json.loads(request.content)["agent"]
            if isinstance(agent, dict):
                servers = tuple(server["name"] for server in agent.get("mcp_servers", []))
                if servers:
                    attempted.append(servers)
                if "reports" in servers:
                    return httpx.Response(
                        400, json={"error": {"type": "invalid_request_error", "message": "refused"}}
                    )
        raise NotHandled

    deps, create, _, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, request_observer=reject_reports
    )
    settings = deps.settings
    assert settings is not None
    blocked = replace(
        deps,
        settings=settings.model_copy(
            update={"tool_safety": ToolSafetyPolicy(denied=("totals/summary",))}
        ),
    )
    owner = create.args[1]
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    try:
        for _ in range(3):
            failed = await bind_session(blocked, owner, **kwargs)
            assert failed.snapshot is not None and not failed.snapshot.receiver_bindings
        assert attempted == [("reports",)] * 3

        replaced = await bind_session(deps, owner, **kwargs)
        assert replaced.ma_session_id != failed.ma_session_id
        assert replaced.snapshot is not None
        assert [slot.name for slot in replaced.snapshot.receiver_bindings] == ["totals"]
        assert attempted == [("reports",)] * 3 + [("totals",)]
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("outcome", ["second-succeeds", "room-stops-fitting", "two-workers"])
async def test_failed_room_receiver_installation(committing_sessionmaker, monkeypatch, outcome):
    from daimon.core import session_preparation
    from daimon.core.session_fence_retry import FenceUnavailable
    from daimon.core.session_preparation_gate import PreparationGate
    from daimon.core.stores.access_policy import load_access_policy, set_access_policy
    from daimon.core.turn import prepare
    from daimon.testing.db import sibling_nullpool_engine

    from .creation_exit_checks.evidence import wait_for_event_or_caller

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    owner = create.args[1]
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    create_session = prepare.create_ma_session
    creating, finished = asyncio.Event(), asyncio.Event()
    calls = 0

    async def create_with_refusal(*args, **kwargs):
        nonlocal calls
        calls += 1
        if outcome != "second-succeeds" or calls == 1:
            kwargs.pop("door_candidates", None)
        if outcome == "two-workers" and calls == 3:
            creating.set()
            await finished.wait()
        return await create_session(*args, **kwargs)

    monkeypatch.setattr(prepare, "create_ma_session", create_with_refusal)
    engine = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])
    worker = replace(
        deps,
        sessionmaker=async_sessionmaker(engine, expire_on_commit=False),
        preparation_gate=PreparationGate(2),
    )
    try:
        first = await prepare.bind_session(deps, owner, **kwargs)
        assert first.snapshot is not None and not first.snapshot.receiver_bindings
        if outcome == "room-stops-fitting":
            tenant_id = kwargs["tenant_id"]
            async with committing_sessionmaker.begin() as db:
                policy = await load_access_policy(db, tenant_id=tenant_id)
                await set_access_policy(
                    db, tenant_id=tenant_id, policy=policy.model_copy(update={"spaces": {}})
                )
            refused = await prepare.bind_session(worker, owner, **kwargs)
            assert refused.ma_session_id != first.ma_session_id
            assert refused.snapshot is not None
            assert refused.snapshot.space_binding != first.snapshot.space_binding
            assert refused.continuity.state == "replaced"
            assert refused.snapshot.receiver_offered == first.snapshot.receiver_offered
            async with committing_sessionmaker.begin() as db:
                await set_access_policy(db, tenant_id=tenant_id, policy=policy)

        second = await prepare.bind_session(worker, owner, **kwargs)
        assert second.ma_session_id != first.ma_session_id
        assert second.snapshot is not None
        if outcome == "second-succeeds":
            assert second.snapshot.receiver_bindings
            last = second
        elif outcome == "two-workers":
            # Make the second worker hit the real PostgreSQL fence during the last retry.
            async def retry_after_winner(operation):
                try:
                    return await operation()
                except FenceUnavailable:
                    finished.set()
                    await winner
                    return await operation()

            async with asyncio.TaskGroup() as group:
                winner = group.create_task(prepare.bind_session(deps, owner, **kwargs))
                assert await wait_for_event_or_caller(creating, winner)
                monkeypatch.setattr(session_preparation, "retry_fences", retry_after_winner)
                try:
                    other = await prepare.bind_session(worker, owner, **kwargs)
                finally:
                    finished.set()
            last = winner.result()
            assert other.ma_session_id == last.ma_session_id
            assert last.ma_session_id != second.ma_session_id
        else:
            last = await prepare.bind_session(worker, owner, **kwargs)
            assert last.ma_session_id != second.ma_session_id

        reused = await prepare.bind_session(deps, owner, **kwargs)
        assert reused.ma_session_id == last.ma_session_id
        assert reused.snapshot is not None and last.snapshot is not None
        assert reused.snapshot.receiver_offered == last.snapshot.receiver_offered
        assert transport.creates == (
            2 if outcome == "second-succeeds" else 4 if outcome == "room-stops-fitting" else 3
        )
    finally:
        await engine.dispose()
        await deps.anthropic.close()


async def test_failed_receiver_setup_retries_with_signed_relays(
    committing_sessionmaker, monkeypatch
):
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
    from daimon.adapters.mcp.connector_relay import session_credential
    from daimon.core.mcp_identity import RELAY_CLAIM, parse_relay_claim
    from daimon.core.mcp_vault import RELAY_VAULT_PREFIX
    from daimon.core.turn.prepare import bind_session

    tokens = {}
    receiver_attempts = []

    def provider(request):
        path = request.url.path.split("/")
        if (
            request.method == "POST"
            and path[1:3] == ["v1", "vaults"]
            and path[4:5] == ["credentials"]
        ):
            auth = json.loads(request.content).get("auth", {})
            if "token" in auth:
                vault = path[3]
                address = auth.get("mcp_server_url")
                if address is None:
                    slot = next(slot for slot in vaults.credentials[vault] if slot["id"] == path[5])
                    address = slot["auth"]["mcp_server_url"]
                tokens[vault, address] = auth["token"]
        if (request.method, request.url.path) == ("POST", "/v1/sessions"):
            body = json.loads(request.content)
            overrides = body["agent"]
            if isinstance(overrides, dict) and any(
                "/connectors/" in entry["url"] for entry in overrides.get("mcp_servers", ())
            ):
                receiver_attempts.append(body)
                if len(receiver_attempts) == 1:
                    return httpx.Response(
                        400,
                        json={
                            "type": "error",
                            "error": {
                                "type": "invalid_request_error",
                                "message": "Session rejected",
                            },
                        },
                    )
        raise NotHandled

    now = datetime.now(UTC)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        management=True,
        packs=2,
        request_observer=provider,
        now=now,
    )
    owner = create.args[1]
    session_kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    bind_kwargs = dict(
        session_kwargs, external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: now
    )
    verifier = DaimonJWTVerifier(
        secret=deps.mcp.jwt_secret.get_secret_value().encode(), sessionmaker=committing_sessionmaker
    )

    async def verify_packs(turn):
        assert turn.snapshot is not None
        native = transport.state.sessions[turn.ma_session_id]
        relay_vault = native.vault_ids[0]
        assert vaults.names[relay_vault].startswith(RELAY_VAULT_PREFIX)
        assert relay_vault not in vaults.archived
        pack_addresses = {
            server.url for server in owner.agent.mcp_servers if "/mcp-identity/" in server.url
        }
        assert len(pack_addresses) == 2
        assert pack_addresses <= {server.url for server in native.agent.mcp_servers}
        assert {slot["auth"]["mcp_server_url"] for slot in vaults.credentials[relay_vault]} == (
            pack_addresses
        )
        for address in pack_addresses:
            access = await verifier.verify_token(tokens[relay_vault, address])
            assert access is not None
            relay = parse_relay_claim(access.claims[RELAY_CLAIM])
            assert (relay.session_key, relay.grant) == (
                turn.mapping_id,
                turn.snapshot.chat_session_id,
            )
        return relay_vault

    try:
        # Seed the conversation as it was before the data server was offered.
        existing = await create_fresh_session(deps, owner, **session_kwargs)
        assert not existing.snapshot.receiver_offered and not existing.snapshot.receiver_bindings

        fallback = await bind_session(deps, owner, **bind_kwargs)
        assert fallback.ma_session_id != existing.ma_session_id
        assert fallback.snapshot is not None and not fallback.snapshot.receiver_bindings
        assert len(receiver_attempts) == 1 and transport.creates == 3
        failed_vault = receiver_attempts[0]["vault_ids"][0]
        assert vaults.names[failed_vault].startswith(RELAY_VAULT_PREFIX)
        assert vaults.archived.count(failed_vault) == 1
        assert all(
            failed_vault not in session.vault_ids for session in transport.state.sessions.values()
        )
        fallback_vault = await verify_packs(fallback)
        assert fallback_vault != failed_vault

        await deps.anthropic.beta.sessions.events.send(
            fallback.ma_session_id,
            events=[
                {"type": "user.message", "content": [{"type": "text", "text": "Try the packs"}]}
            ],
        )
        assert transport.state.sent_batches[-1][0] == fallback.ma_session_id

        retried = await bind_session(deps, owner, **bind_kwargs)
        assert retried.ma_session_id != fallback.ma_session_id
        assert len(receiver_attempts) == 2 and transport.creates == 4
        retry_vault = await verify_packs(retried)
        assert retry_vault not in {failed_vault, fallback_vault}

        reused = await bind_session(deps, owner, **bind_kwargs)
        assert reused.reused and reused.ma_session_id == retried.ma_session_id
        assert len(receiver_attempts) == 2 and transport.creates == 4
        assert await verify_packs(reused) == retry_vault
        assert reused.snapshot is not None and reused.snapshot.receiver_vault_id is not None
        receiver_vault = reused.snapshot.receiver_vault_id
        native = transport.state.sessions[reused.ma_session_id]
        assert receiver_vault in native.vault_ids and receiver_vault != retry_vault
        assert {slot.name for slot in reused.snapshot.receiver_bindings} == {"reports", "totals"}
        for receiver in reused.snapshot.receiver_bindings:
            assert receiver.local_url in {server.url for server in native.agent.mcp_servers}
            token = await verifier.verify_receiver_token(
                tokens[receiver_vault, receiver.local_url], receiver=receiver.name
            )
            assert token is not None
            credential = session_credential(token.claims)
            assert credential is not None and credential.grant == reused.snapshot.chat_session_id
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    "way",
    [
        "first-pack",
        "switch-back",
        "switch-back-receiver-only",
        "already-refreshed",
        "no-vault",
        "receiver-offer",
    ],
)
async def test_a_live_session_that_cannot_reach_a_new_signed_server_is_replaced(
    committing_sessionmaker, monkeypatch, way
):
    """The provider fixes a session's vaults when it is created, so a signed server attached
    later has nowhere to keep its credential: every call would be refused. The open thread
    moves to a new session that has one, with its work, and stays there."""
    from daimon.core.config import SignedIdentityServer
    from daimon.core.mcp_identity import generate_signing_key, relay_url
    from daimon.core.session_snapshot import fingerprint_mutable
    from daimon.core.turn.prepare import bind_session

    from packages.adapters.mcp.tests.test_identity_relay import _relay, _tool_call, _Upstream

    tokens: dict[tuple[str, str], str] = {}

    def provider(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.split("/")
        if request.method == "POST" and parts[2:3] == ["vaults"] and "credentials" in parts:
            auth = json.loads(request.content)["auth"]
            if (address := auth.get("mcp_server_url")) is not None:
                tokens[parts[3], address] = auth["token"]
        raise NotHandled

    now = datetime.now(UTC)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        management=way not in ("no-vault", "switch-back-receiver-only"),
        request_observer=provider,
        now=now,
    )
    attached = SignedIdentityServer(
        name="pack-0",
        url="https://service.example/pack-0",
        issuer="example",
        audience="pack-0",
        channel_scoped=False,
    )
    pack = relay_url(_PUBLIC_URL, attached.name)
    before = create.args[1]
    agent = before.agent.model_copy(
        update={
            "mcp_servers": [
                *before.agent.mcp_servers,
                BetaManagedAgentsMCPServerURLDefinition(name=attached.name, type="url", url=pack),
            ]
        }
    )
    after = replace(before, agent=agent)
    without_doors = deps.settings.model_copy(
        update={"mcp_identity": McpIdentitySettings(servers=[attached])}
    )
    switched = replace(deps, settings=without_doors)
    carried: list[str] = []
    offer = AsyncMock(
        side_effect=(
            ReceiverOffers(),
            ReceiverOffers(pending=(("reports", "digest", "summary"),)),
            ReceiverOffers(),
        )
    )

    async def transfer(**kwargs: Any) -> PreparedReplacement:
        carried.append(kwargs["old_session_id"])
        return _prepared_replacement(user_prefix="Earlier work")

    async def bind(admission: Admission) -> PreparedTurn:
        prepare = (
            partial(prepare_session_for_turn, ops=_OPS, receiver_offer=offer)
            if way == "receiver-offer"
            else bind_session
        )
        prepared = await prepare(
            switched,
            admission,
            tenant_id=create.keywords["tenant_id"],
            platform="discord",
            external_user_id=_RECEIVER_USER,
            thread_id=_RECEIVER_THREAD,
            session_account_id=create.keywords["session_account_id"],
            reuse_existing=True,
            transfer=transfer,
            now=lambda: now,
        )
        assert isinstance(prepared, PreparedTurn)
        return prepared

    async def call_pack(turn: PreparedTurn) -> int:
        """What the provider does: send the mounted credential kept for this exact URL."""
        # The provider applies an update when the next turn starts.
        await deps.anthropic.beta.sessions.events.send(
            turn.ma_session_id,
            events=[{"type": "user.message", "content": [{"type": "text", "text": "Try it"}]}],
        )
        native = transport.state.sessions[turn.ma_session_id]
        assert pack in {server.url for server in native.agent.mcp_servers}
        held = [tokens[v, pack] for v in native.vault_ids if (v, pack) in tokens]
        async with _relay(
            committing_sessionmaker,
            _Upstream(),
            generate_signing_key(),
            attached,
            jwt_secret=deps.mcp.jwt_secret.get_secret_value().encode(),
        ) as client:
            response = await client.post(
                f"/mcp-identity/{attached.name}",
                content=_tool_call(),
                headers={
                    "content-type": "application/json",
                    **({"authorization": f"Bearer {held[0]}"} if held else {}),
                },
            )
        return response.status_code

    try:
        if not way.startswith("switch-back"):
            create.keywords["door_candidates"] = ()
        if way == "no-vault":
            before_mcp = replace(deps, mcp=McpSettings(), public_url=None)
            opened = await create.func(before_mcp, before, **create.keywords)
            assert opened.snapshot.vault_id is None
            assert not transport.state.sessions[opened.ma_session_id].vault_ids
        else:
            opened = await create()
        assert bool(opened.snapshot.receiver_bindings) is way.startswith("switch-back")
        _register(transport.state, agent)
        if way == "already-refreshed":
            # A session an earlier release refreshed: the server is on it, the credential is not.
            state = transport.state.sessions[opened.ma_session_id]
            state.agent.mcp_servers = [
                *state.agent.mcp_servers,
                agent.mcp_servers[-1],
            ]
            snapshot = opened.snapshot.model_copy(
                update={"mcp_servers_sha256": hash_mcp_servers(state.agent.mcp_servers)}
            )
            async with committing_sessionmaker.begin() as db:
                await update_mutable_fingerprint(
                    db,
                    id=opened.mapping_id,
                    snapshot=snapshot,
                    mutable_fingerprint=fingerprint_mutable(snapshot),
                )

        with capture_logs() as logs:
            moved = await bind(after)
        if way == "receiver-offer":
            assert [
                event["trigger"]
                for event in logs
                if event["event"] == "session_preparation.replaced"
            ] == ["relay_vault_missing"]
        status = await call_pack(moved)
        assert status == 200, f"the open thread's call to the new server answered {status}"
        assert moved.ma_session_id != opened.ma_session_id
        assert carried == [opened.ma_session_id], "the open thread's work moves with it"
        assert moved.continuity.state == "replaced"
        assert moved.continuity.user_prefix == "Earlier work"

        kept = await bind(after)
        assert kept.reused and kept.ma_session_id == moved.ma_session_id, "replaced once only"
        assert await call_pack(kept) == 200
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    ("sessions", "retries", "succeeds"),
    [
        pytest.param(("old", "new"), (None, "old", "new"), True, id="session-changed"),
        pytest.param(("old", "old"), (None, "old"), False, id="same-session"),
        pytest.param(("old", "new", "newer"), (None, "old", "new"), False, id="retry-limit"),
    ],
)
async def test_missing_relay_vault_retries_are_bounded_by_session(
    db_session, db_session_factory, monkeypatch, sessions, retries, succeeds
):
    from daimon.core import session_preparation
    from daimon.core.session_update_ops import RelayVaultMissing

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    deps = _deps(db_session_factory, _Transport())
    busy = PreparationBusy(pending_reasons=("mcp_servers",), retry_after=_NOW)
    locked_prepare = AsyncMock(
        side_effect=[*(RelayVaultMissing(session_id=session_id) for session_id in sessions), busy]
    )
    monkeypatch.setattr(session_preparation, "_prepare_session_for_turn_locked", locked_prepare)

    try:
        admission = _admission(account=account)
        if succeeds:
            assert await _prepare(deps, admission, tenant=tenant, account=account) is busy
        else:
            with pytest.raises(RelayVaultMissing) as error:
                await _prepare(deps, admission, tenant=tenant, account=account)
            assert error.value.session_id == sessions[-1]
        assert (
            tuple(call.kwargs.get("without_relay_vault") for call in locked_prepare.await_args_list)
            == retries
        )
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    ("installs", "draft_only"),
    [
        pytest.param(True, False, id="installs-on-third"),
        pytest.param(False, False, id="stops-after-third"),
        pytest.param(False, True, id="draft-only-stops-after-third"),
    ],
)
async def test_failed_private_receiver_installation(
    committing_sessionmaker, monkeypatch, installs, draft_only
):
    from daimon.core import door_selection
    from daimon.core.authz import Place, Surface
    from daimon.core.mcp_identity import PRIVATE_DRAFT
    from daimon.core.receiver_offer_history import ReceiverOfferKeys
    from daimon.core.session_snapshot import fingerprint_identity, fingerprint_mutable
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.core.turn import prepare

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        reads=() if draft_only else ("summary",),
        writes=(PRIVATE_DRAFT,),
    )
    if draft_only:
        receiver_declared_for = door_selection._receiver_declared_for

        def eligible_draft_fixture(declaration, **kwargs):
            # Satisfy the read requirement for catalogue eligibility in isolation.
            # The offer being retried still contains only the draft.
            tools = (*declaration.door.tools, ("summary", "read"))
            door = declaration.door.model_copy(update={"tools": tools})
            return receiver_declared_for(declaration.model_copy(update={"door": door}), **kwargs)

        monkeypatch.setattr(door_selection, "_receiver_declared_for", eligible_draft_fixture)
    owner = create.args[1]
    thread_id = f"dm:{_RECEIVER_USER}"
    place = Place(channel_id=thread_id)
    owner = replace(
        owner,
        origin_channel_id=thread_id,
        origin_thread_id=thread_id,
        private_dm_id=thread_id,
        grant=replace(
            owner.grant,
            surface=Surface.DM,
            turn_place=place,
            run_place=place,
            channel_id=thread_id,
            thread_id=thread_id,
            is_dm=True,
            dm_no_source=True,
            public_thread=False,
        ),
    )
    kwargs = {key: create.keywords[key] for key in ("tenant_id", "platform", "session_account_id")}
    kwargs.update(
        thread_id=thread_id, external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW
    )
    create_session = prepare.create_ma_session

    async def refuse_receivers(*args, **kwargs):
        if not installs or transport.creates < 2:
            kwargs.pop("door_candidates", None)
        return await create_session(*args, **kwargs)

    monkeypatch.setattr(prepare, "create_ma_session", refuse_receivers)
    try:
        session_ids = set()
        for attempt in range(1, 4):
            turn = await prepare.bind_session(deps, owner, **kwargs)
            assert turn.ma_session_id not in session_ids
            session_ids.add(turn.ma_session_id)
            assert turn.snapshot is not None
            assert bool(turn.snapshot.receiver_bindings) == (installs and attempt == 3)
            if attempt == 1 and not installs and not draft_only:
                # Older private chats tracked a draft offer with a single marker.
                assert turn.mapping_id is not None
                keys = ReceiverOfferKeys(hash_mcp_servers(owner.agent.mcp_servers))
                history = tuple(
                    (item.name, item.digest, keys.draft)
                    for item in create.keywords["door_candidates"]
                )
                snapshot = turn.snapshot.model_copy(update={"receiver_offered": history})
                async with committing_sessionmaker.begin() as db:
                    await record_snapshot(
                        db,
                        id=turn.mapping_id,
                        snapshot=snapshot,
                        identity_fingerprint=fingerprint_identity(snapshot),
                        mutable_fingerprint=fingerprint_mutable(snapshot),
                    )
            elif installs or draft_only:
                assert any(
                    marker.endswith(f":{PRIVATE_DRAFT}")
                    for _, _, marker in turn.snapshot.receiver_offered
                )
        if installs:
            assert all(slot.writes == (PRIVATE_DRAFT,) for slot in turn.snapshot.receiver_bindings)
        reused = await prepare.bind_session(deps, owner, **kwargs)
        assert reused.ma_session_id == turn.ma_session_id
        assert reused.snapshot is not None
        assert reused.snapshot.receiver_offered == turn.snapshot.receiver_offered
        assert transport.creates == 3
    finally:
        await deps.anthropic.close()


async def test_a_thread_keeps_its_reads_when_an_added_tool_is_rolled_back(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.door_comparison import installed_read_present
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.turn.prepare import bind_session

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    settings = deps.settings
    assert settings is not None
    doors = [door.model_dump(mode="json") for door in settings.mcp_identity.doors]
    doors[0]["door"]["tools"].append(["detail", "read"])
    expanded = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings.model_validate({"servers": doors})}
    )
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)

    def presents(turn, live_settings, tool):
        session = transport.state.sessions[turn.ma_session_id]
        registration = next(
            item for item in eligible_door_registrations(live_settings) if item.name == "reports"
        )
        declaration = next(
            door for door in live_settings.mcp_identity.doors if door.name == "reports"
        )
        return installed_read_present(
            session, declaration, registration.for_session(_PUBLIC_URL), tool
        )

    try:
        admission = create.args[1]
        first = await bind_session(deps, admission, **kwargs)
        assert presents(first, settings, "summary")
        updated = await bind_session(replace(deps, settings=expanded), admission, **kwargs)
        assert updated.ma_session_id != first.ma_session_id and transport.creates == 2
        assert presents(updated, expanded, "summary")
        assert presents(updated, expanded, "detail")
        assert presents(updated, settings, "summary")
        assert not presents(updated, settings, "detail")

        rolled_back = await bind_session(deps, admission, **kwargs)
        assert presents(rolled_back, settings, "summary")
        assert not presents(rolled_back, settings, "detail")
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    ("removed", "writes"),
    [
        pytest.param("revise", ("revise",), id="only-write"),
        pytest.param("revise", ("revise", "approve"), id="one-of-two-writes"),
        pytest.param("summary", (), id="read"),
    ],
)
async def test_rollback_reoffers_a_tool_removed_by_refresh_once(
    committing_sessionmaker, monkeypatch, removed, writes
):
    from daimon.core.turn.prepare import bind_session

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, reads=("summary", "detail"), writes=writes
    )
    settings = deps.settings
    assert settings is not None
    doors = [door.model_dump(mode="json") for door in settings.mcp_identity.doors]
    reports = doors[0]["door"]
    reports["tools"] = [pair for pair in reports["tools"] if pair[0] != removed]
    reports.get("cards", {}).pop(removed, None)
    reduced = settings.model_copy(
        update={"mcp_identity": McpIdentitySettings.model_validate({"servers": doors})}
    )
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)

    def report_tools(turn):
        session = transport.state.sessions[turn.ma_session_id]
        (toolset,) = [
            tool
            for tool in session.agent.tools
            if tool.type == "mcp_toolset" and tool.mcp_server_name == "reports"
        ]
        return {config.name for config in toolset.configs}

    try:
        owner = create.args[1]
        first = await bind_session(deps, owner, **kwargs)
        assert first.snapshot is not None
        reports_slot = next(
            slot for slot in first.snapshot.declared_receivers if slot.name == "reports"
        )
        markers = {
            marker
            for name, digest, marker in first.snapshot.receiver_offered
            if (name, digest) == ("reports", reports_slot.digest)
        }
        installed = {"summary", "detail", *writes}
        assert len(markers) == len(installed)
        assert report_tools(first) == installed

        extra_tool = BetaManagedAgentsCustomTool(
            type="custom",
            name="lookup",
            description="Look up an item",
            input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        )
        agent = owner.agent.model_copy(update={"tools": [*owner.agent.tools, extra_tool]})
        _register(transport.state, agent)
        owner = replace(owner, agent=agent)
        follow_up = replace(owner, grant=replace(owner.grant, human_invocation=False))
        refreshed = await bind_session(replace(deps, settings=reduced), follow_up, **kwargs)
        assert refreshed.ma_session_id == first.ma_session_id
        if removed == "summary":
            # Even if the ordinary tools change back before either queued edit takes
            # effect, the provider is still showing the receiver's old tool list.
            original_agent = create.args[1].agent
            _register(transport.state, original_agent)
            owner = replace(owner, agent=original_agent)
            follow_up = replace(follow_up, agent=original_agent)
            refreshed = await bind_session(replace(deps, settings=reduced), follow_up, **kwargs)
            assert refreshed.ma_session_id == first.ma_session_id
            early = await bind_session(deps, owner, **kwargs)
            assert early.ma_session_id == first.ma_session_id
            assert early.snapshot is not None and refreshed.snapshot is not None
            assert early.snapshot.receiver_offered == refreshed.snapshot.receiver_offered
        # Managed Agents applies the queued update when the turn sends its message.
        await deps.anthropic.beta.sessions.events.send(
            refreshed.ma_session_id,
            events=[{"type": "user.message", "content": [{"type": "text", "text": "Continue"}]}],
        )
        assert report_tools(refreshed) == installed - {removed}
        assert refreshed.snapshot is not None
        assert refreshed.snapshot.declared_receivers[0] == reports_slot.model_copy(
            update={"writes": tuple(tool for tool in writes if tool != removed)}
        )
        assert [
            marker for marker in refreshed.snapshot.receiver_offered if marker[0] == "totals"
        ] == [marker for marker in first.snapshot.receiver_offered if marker[0] == "totals"]

        restored = await bind_session(deps, owner, **kwargs)
        assert restored.ma_session_id != first.ma_session_id
        assert report_tools(restored) == installed

        reused = await bind_session(deps, owner, **kwargs)
        assert reused.ma_session_id == restored.ma_session_id
        assert transport.creates == 2
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    "case", ["ordinary-server-edit", "pre-offer", "blocked-write", "one-of-two-writes-blocked"]
)
async def test_reuse_records_tools_the_provider_already_holds(
    committing_sessionmaker, monkeypatch, case
):
    from daimon.core import session_ports_compat
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.stores.spaces import named_space_id
    from daimon.core.turn.prepare import bind_session

    from .test_place_decision import _rule

    writes = ("revise", "approve") if case == "one-of-two-writes-blocked" else ("revise",)
    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, writes=writes
    )
    settings = deps.settings
    assert settings is not None
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    owner = create.args[1]
    blocked_rule = None
    try:
        if case == "pre-offer":
            first = await create()
            assert not first.snapshot.receiver_offered
        else:
            first = await bind_session(deps, owner, **kwargs)
            assert first.snapshot is not None and first.snapshot.receiver_offered
            refresh_deps = deps
            if case == "ordinary-server-edit":
                agent = owner.agent.model_copy(
                    update={
                        "mcp_servers": [
                            BetaManagedAgentsMCPServerURLDefinition(
                                name="ordinary-server",
                                type="url",
                                url="https://ordinary.example/mcp",
                            )
                        ]
                    }
                )
            else:
                doors = [door.model_dump(mode="json") for door in settings.mcp_identity.doors]
                reports = doors[0]["door"]
                reports["tools"] = [pair for pair in reports["tools"] if pair[0] != "revise"]
                del reports["cards"]["revise"]
                refresh_deps = replace(
                    deps,
                    settings=settings.model_copy(
                        update={
                            "mcp_identity": McpIdentitySettings.model_validate({"servers": doors})
                        }
                    ),
                )
                extra_tool = BetaManagedAgentsCustomTool(
                    type="custom",
                    name="lookup",
                    description="Look up an item",
                    input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
                )
                agent = owner.agent.model_copy(update={"tools": [*owner.agent.tools, extra_tool]})
                reports_registration = next(
                    item for item in eligible_door_registrations(settings) if item.name == "reports"
                )
                tenant_id = kwargs["tenant_id"]
                blocked_rule = _rule(
                    tenant_id,
                    named_space_id(tenant_id, "team"),
                    "reports/revise",
                    "deny",
                    room=_RECEIVER_ROOM,
                    url=reports_registration.local_url,
                )
                async with committing_sessionmaker.begin() as db:
                    db.add(blocked_rule)
            _register(transport.state, agent)
            owner = replace(owner, agent=agent)
            follow_up = replace(owner, grant=replace(owner.grant, human_invocation=False))
            refreshed = await bind_session(refresh_deps, follow_up, **kwargs)
            assert refreshed.ma_session_id == first.ma_session_id
            assert refreshed.continuity.applied
            await deps.anthropic.beta.sessions.events.send(
                refreshed.ma_session_id,
                events=[
                    {"type": "user.message", "content": [{"type": "text", "text": "Continue"}]}
                ],
            )

        retrieve = AsyncMock(wraps=session_ports_compat.retrieve_session_record)
        monkeypatch.setattr(session_ports_compat, "retrieve_session_record", retrieve)
        for _ in range(3):
            reused = await bind_session(deps, owner, **kwargs)
            assert reused.ma_session_id == first.ma_session_id
        assert retrieve.await_count == 1
        assert transport.creates == 1

        if blocked_rule is not None:
            async with committing_sessionmaker.begin() as db:
                await db.delete(blocked_rule)
            restored = await bind_session(deps, owner, **kwargs)
            assert restored.ma_session_id != first.ma_session_id
            assert restored.snapshot is not None
            assert restored.snapshot.declared_receivers[0].writes == writes
    finally:
        await deps.anthropic.close()


async def test_receiver_offered_stays_bounded_across_server_edits(
    committing_sessionmaker, monkeypatch
):
    from daimon.core import session_ports_compat
    from daimon.core.turn.prepare import bind_session

    tools = ("summary", "detail", "revise")
    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, reads=tools[:2], writes=tools[2:]
    )
    kwargs = {
        key: create.keywords[key]
        for key in ("tenant_id", "platform", "thread_id", "session_account_id")
    }
    kwargs.update(external_user_id=_RECEIVER_USER, reuse_existing=True, now=lambda: _NOW)
    owner = create.args[1]
    retrieve = AsyncMock(wraps=session_ports_compat.retrieve_session_record)
    monkeypatch.setattr(session_ports_compat, "retrieve_session_record", retrieve)
    try:
        first = await bind_session(deps, owner, **kwargs)
        assert first.snapshot is not None
        receivers = first.snapshot.declared_receivers
        original_servers = owner.agent.mcp_servers
        edited_servers = [
            [
                BetaManagedAgentsMCPServerURLDefinition(
                    name="ordinary", type="url", url=f"https://ordinary.example/{suffix}"
                )
            ]
            for suffix in ("one", "two", "three")
        ]
        server_lists = (edited_servers[0], original_servers, *edited_servers[1:], original_servers)
        for servers in server_lists:
            agent = owner.agent.model_copy(update={"mcp_servers": servers})
            _register(transport.state, agent)
            owner = replace(owner, agent=agent)
            follow_up = replace(owner, grant=replace(owner.grant, human_invocation=False))
            refreshed = await bind_session(deps, follow_up, **kwargs)
            assert refreshed.ma_session_id == first.ma_session_id
            assert refreshed.snapshot is not None and not refreshed.snapshot.receiver_offered
            await deps.anthropic.beta.sessions.events.send(
                refreshed.ma_session_id,
                events=[
                    {"type": "user.message", "content": [{"type": "text", "text": "Continue"}]}
                ],
            )
            retrieve.reset_mock()
            marker_hash = hash_mcp_servers(servers)
            expected = {
                (slot.name, slot.digest, f"{marker_hash}:{tool}")
                for slot in receivers
                for tool in tools
            }
            for _ in range(2):
                prepared = await bind_session(deps, owner, **kwargs)
                assert prepared.ma_session_id == first.ma_session_id
                assert prepared.snapshot is not None
                assert set(prepared.snapshot.receiver_offered) == expected
                assert len(prepared.snapshot.receiver_offered) == len(receivers) * len(tools)
            assert retrieve.await_count == 1
        assert transport.creates == 1
    finally:
        await deps.anthropic.close()


async def test_fresh_personal_creation_records_verified_receivers(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.session_snapshot import (
        fingerprint_identity,
        fingerprint_mutable,
    )
    from daimon.core.stores import watches
    from daimon.core.stores.mcp_tokens import get_mcp_token

    deps, create, transport, vaults, watch_id = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    try:
        fresh = await create()
        assert fresh.snapshot.door_mount is None
        assert [receiver.name for receiver in fresh.snapshot.declared_receivers] == [
            "reports",
            "totals",
        ]
        assert fresh.snapshot.receiver_vault_id == "vlt_1" and fresh.snapshot.receiver_only
        assert fresh.snapshot.vault_id == "vlt_0"
        assert fresh.snapshot.tools_sha256 == hash_tools(create.args[1].agent.tools)
        assert fresh.snapshot.mcp_servers_sha256 == hash_mcp_servers(())
        assert fresh.snapshot.chat_session_id
        assert transport.creates == 1 and not vaults.archived
        async with committing_sessionmaker() as db:
            row = await get_thread_session_by_id(db, id=fresh.mapping_id)
            assert row is not None and row.effective_config == fresh.snapshot
            assert row.account_id == create.args[1].account_id
            assert row.tenant_id == create.keywords["tenant_id"]
            assert row.ma_session_id == fresh.ma_session_id
            assert row.identity_fingerprint == fingerprint_identity(fresh.snapshot)
            assert row.mutable_fingerprint == fingerprint_mutable(fresh.snapshot)
            watch = await watches.get_watch(db, watch_id)
            assert watch is not None and watch.session_id == fresh.ma_session_id
            for slot in vaults.credentials["vlt_1"]:
                token = await get_mcp_token(db, jti=uuid.UUID(slot["metadata"]["daimon_chat_jti"]))
                assert token is not None and token.revoked_at is None
                assert token.account_id == row.account_id
                assert token.tenant_id == row.tenant_id
    finally:
        await deps.anthropic.close()


class _MappingExitError(Exception):
    pass


@pytest.mark.parametrize("overrides", [False, True], ids=["bare-agent", "existing-overrides"])
async def test_receiver_overrides_preserve_all_ordinary_inputs(
    committing_sessionmaker, monkeypatch, overrides
):
    from daimon.core.platform_system import SHIPPED_PASSAGES
    from daimon.core.session_snapshot import session_mcp_url
    from daimon.core.turn.prepare import create_ma_session

    requests = []

    def observe(request):
        if (request.method, request.url.path) == ("POST", "/v1/sessions"):
            requests.append(json.loads(request.content))
        raise NotHandled

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, management=overrides, request_observer=observe
    )
    admitted = create.args[1]
    if overrides:
        agent = admitted.agent.model_copy(update={"system": SHIPPED_PASSAGES[0]})
        _register(transport.state, agent)
        admitted = replace(
            admitted,
            agent=agent,
            channel_skills=(
                BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_example", version="1"),
            ),
            model_override=agent.model.id,
            model_effort="high",
        )
    try:
        ordinary = await create_ma_session(
            deps, admitted, tenant_id=create.keywords["tenant_id"], platform="discord"
        )
        mounted = await create.func(deps, admitted, **create.keywords)
        assert not ordinary.snapshot.declared_receivers and mounted.snapshot.declared_receivers
        assert len(requests) == 2
        plain, combined = requests
        agent_options = combined["agent"]
        assert agent_options["id"] == admitted.agent.id
        assert agent_options["type"] == "agent_with_overrides"
        assert [server["name"] for server in agent_options["mcp_servers"]][-2:] == [
            "reports",
            "totals",
        ]
        assert [tool["mcp_server_name"] for tool in agent_options["tools"][-2:]] == [
            "reports",
            "totals",
        ]
        assert plain["vault_ids"] == (["vlt_1", "vlt_0"] if overrides else ["vlt_0"])
        assert combined["vault_ids"] == (["vlt_2", "vlt_0"] if overrides else ["vlt_1", "vlt_0"])
        assert combined["resources"] == plain["resources"]
        assert combined["environment_id"] == plain["environment_id"]
        for key in plain["metadata"].keys() - {"daimon_chat_session_id"}:
            assert combined["metadata"][key] == plain["metadata"][key]
        assert mounted.snapshot.tools_sha256 == ordinary.snapshot.tools_sha256
        if overrides:
            overrides_sent = plain["agent"]
            for name in ("skills", "system", "model"):
                assert agent_options[name] == overrides_sent[name]
            assert agent_options["tools"][:-2] == overrides_sent.get(
                "tools",
                [tool.model_dump(mode="json", exclude_none=True) for tool in admitted.agent.tools],
            )
            for body, snapshot in (
                (overrides_sent, ordinary.snapshot),
                (agent_options, mounted.snapshot),
            ):
                assert snapshot.chat_session_id is not None
                assert body["mcp_servers"][0] == {
                    "type": "url",
                    "name": "daimon-mcp",
                    "url": session_mcp_url(_PUBLIC_URL, snapshot.chat_session_id),
                }
            native = transport.state.sessions[mounted.ma_session_id]
            assert mounted.snapshot.mcp_servers_sha256 == hash_mcp_servers(
                native.agent.mcp_servers[:1]
            )
        else:
            assert plain["agent"] == admitted.agent.id
            assert [tool["name"] for tool in agent_options["tools"][:-2]] == ["ordinary"]
            assert agent_options["mcp_servers"][:-2] == []
            assert mounted.snapshot.mcp_servers_sha256 == ordinary.snapshot.mcp_servers_sha256
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    "case",
    [
        "unchanged",
        "changed-registration",
        "first-tool-removed",
        "write-tool-removed",
        "agent-removed",
        "unregistered",
        "own-server",
    ],
)
async def test_receiver_snapshot_survives_real_preparation_refresh(
    committing_sessionmaker, monkeypatch, case
):
    """An ordinary tool change keeps each installed receiver that is still declared for
    the agent, and never adds one or lets it stand in for a server the agent now has."""
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        reads=("summary", "detail"),
        writes=("revise",) if case == "write-tool-removed" else (),
    )
    try:
        fresh = await create()
        assert fresh.snapshot.declared_receivers
        admitted = create.args[1]
        installed = transport.state.sessions[fresh.ma_session_id].agent
        kept = (
            []
            if case == "unregistered"
            else ["totals"]
            if case in ("agent-removed", "own-server")
            else ["reports", "totals"]
        )
        servers = []
        if case in (
            "changed-registration",
            "agent-removed",
            "first-tool-removed",
            "write-tool-removed",
        ):
            doors = [door.model_dump() for door in deps.settings.mcp_identity.doors]
            assert doors[0]["name"] == "reports"
            if case == "first-tool-removed":
                doors[0]["door"]["tools"] = [["detail", "read"]]
            elif case == "write-tool-removed":
                assert [slot.writes for slot in fresh.snapshot.declared_receivers] == [
                    ("revise",),
                    ("revise",),
                ]
                doors[0]["door"]["tools"] = [["summary", "read"], ["detail", "read"]]
                doors[0]["door"].pop("cards")
            else:
                doors[0].update(
                    {"agents": ["another"]} if case == "agent-removed" else {"issuer": "other"}
                )
            identity = McpIdentitySettings.model_validate({"servers": doors})
            deps = replace(
                deps, settings=deps.settings.model_copy(update={"mcp_identity": identity})
            )
        elif case == "unregistered":
            deps = replace(deps, settings=None)
        elif case == "own-server":
            servers = [
                BetaManagedAgentsMCPServerURLDefinition(
                    type="url", name="reports", url="https://own.example/mcp"
                )
            ]
        extra_tool = BetaManagedAgentsCustomTool(
            type="custom",
            name="lookup",
            description="Look up an item",
            input_schema=BetaManagedAgentsCustomToolInputSchema(type="object"),
        )
        agent = admitted.agent.model_copy(
            update={"tools": [*admitted.agent.tools, extra_tool], "mcp_servers": servers}
        )
        _register(transport.state, agent)
        result = await prepare_session_for_turn(
            deps,
            replace(admitted, agent=agent),
            ops=_OPS,
            tenant_id=create.keywords["tenant_id"],
            platform="discord",
            external_user_id=_RECEIVER_USER,
            thread_id=_RECEIVER_THREAD,
            session_account_id=create.keywords["session_account_id"],
            reuse_existing=True,
            now=lambda: _NOW,
        )
        assert isinstance(result, PreparedTurn) and result.mapping_id == fresh.mapping_id
        assert result.continuity.applied == (("tools", "mcp_servers") if servers else ("tools",))
        assert transport.creates == 1 and not vaults.archived
        (update,) = transport.updates
        tools = update["agent"]["tools"]
        assert [tool["name"] for tool in tools[:2]] == ["ordinary", "lookup"]
        expected_toolsets = [
            tool.model_dump(mode="json")
            for tool in installed.tools
            if tool.type == "mcp_toolset" and tool.mcp_server_name in kept
        ]
        if case == "first-tool-removed":
            reports = expected_toolsets[0]
            assert reports["mcp_server_name"] == "reports"
            assert reports["configs"].pop(0)["name"] == "summary"
        elif case == "write-tool-removed":
            reports = expected_toolsets[0]
            assert reports["mcp_server_name"] == "reports"
            assert reports["configs"].pop()["name"] == "revise"
        assert tools[2:] == expected_toolsets
        assert update["agent"]["mcp_servers"] == [
            server.model_dump(mode="json")
            for server in (*servers, *(s for s in installed.mcp_servers if s.name in kept))
        ]
        assert "vault_ids" not in update
        async with committing_sessionmaker() as db:
            row = await get_thread_session_by_id(db, id=fresh.mapping_id)
        assert row is not None and row.effective_config is not None
        assert [slot.name for slot in row.effective_config.declared_receivers] == kept
        if case == "write-tool-removed":
            assert row.effective_config.declared_receivers == (
                fresh.snapshot.declared_receivers[0].model_copy(update={"writes": ()}),
                fresh.snapshot.declared_receivers[1],
            )
        assert row.effective_config.chat_session_id == fresh.snapshot.chat_session_id
        assert row.effective_config.vault_id == "vlt_0"
        assert row.effective_config.tools_sha256 == hash_tools(agent.tools)
        assert row.effective_config.mcp_servers_sha256 == hash_mcp_servers(servers)
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("mounted", [True, False], ids=["mounted", "ordinary"])
@pytest.mark.parametrize(
    "resolution", ["commit-reply-lost", "rollback-reply-lost", "acknowledged-close-failed"]
)
async def test_mounted_commit_failure_preserves_both_outcomes(
    committing_sessionmaker, monkeypatch, resolution, mounted
):
    from daimon.core._models import ThreadSession
    from daimon.core.session_exit import ReleaseFailed
    from daimon.core.stores import watches
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.testing.db import sibling_nullpool_engine
    from sqlalchemy.orm import Session

    deps, create, transport, vaults, watch_id = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    if not mounted:
        create.keywords.pop("door_candidates")
    observer = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])
    fault = _MappingExitError(resolution)
    mapping_ids = []
    attempts = []
    original_commit = AsyncSession.commit
    original_close = AsyncSession.close

    def before_flush(db, *_):
        for row in db.new:
            if isinstance(row, ThreadSession):
                assert row.id is not None
                db.info["created_mapping"] = row.id
                mapping_ids.append(row.id)

    async def commit(db):
        if not db.info.get("created_mapping"):
            await original_commit(db)
            return
        attempts.append("commit")
        if resolution == "rollback-reply-lost":
            await db.rollback()
        else:
            await original_commit(db)
        if resolution != "acknowledged-close-failed":
            raise fault

    async def close(db):
        mapping = db.info.get("created_mapping")
        await original_close(db)
        if mapping is not None and resolution == "acknowledged-close-failed":
            attempts.append("close")
            raise fault

    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "commit", commit)
            patch.setattr(AsyncSession, "close", close)
            event.listen(Session, "before_flush", before_flush)
            try:
                with pytest.raises(_MappingExitError) as caught:
                    await create()
            finally:
                event.remove(Session, "before_flush", before_flush)
        assert caught.value is fault
        assert isinstance(fault.__cause__, ReleaseFailed) == mounted
        assert len(mapping_ids) == 1
        assert attempts == (
            ["commit", "close"] if resolution == "acknowledged-close-failed" else ["commit"]
        )
        assert transport.creates == 1
        assert not transport.paths("POST", "/archive") and not vaults.archived
        session_id = next(iter(transport.state.sessions))
        credential_ids = [
            slot["metadata"]["daimon_chat_jti"] for slot in vaults.credentials.get("vlt_1", ())
        ]
        assert len(credential_ids) == (2 if mounted else 0)
        async with AsyncSession(observer) as db:
            row = await get_thread_session_by_id(db, id=mapping_ids[0])
            watch = await watches.get_watch(db, watch_id)
            assert watch is not None
            if resolution == "rollback-reply-lost":
                assert row is None and watch.session_id == "sess_previous"
            else:
                assert row is not None and row.ma_session_id == watch.session_id == session_id
                assert row.effective_config is not None
                assert bool(row.effective_config.declared_receivers) == mounted
            for jti in credential_ids:
                token = await get_mcp_token(db, jti=uuid.UUID(jti))
                assert token is not None and token.revoked_at is None
    finally:
        await deps.anthropic.close()
        await observer.dispose()


@pytest.mark.parametrize("management", [False, True])
async def test_receiver_grant_does_not_enable_management(
    committing_sessionmaker, monkeypatch, management
):
    def reverse_vaults(response):
        response["vault_ids"].reverse()

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, management=management, response_edit=reverse_vaults
    )
    try:
        fresh = await create()
        assert fresh.snapshot.declared_receivers
        native = transport.state.sessions[fresh.ma_session_id]
        assert fresh.snapshot.vault_id == "vlt_0"
        assert (
            native.metadata["daimon_chat_session_id"] == fresh.snapshot.chat_session_id
            and fresh.snapshot.chat_session_id
        )
        management_servers = [
            server for server in native.agent.mcp_servers if server.name == "daimon-mcp"
        ]
        if management:
            assert not fresh.snapshot.receiver_only
            assert fresh.snapshot.receiver_vault_id == "vlt_1"
            assert native.vault_ids == ["vlt_1", "vlt_0"]
            assert len(management_servers) == 1
            assert fresh.snapshot.chat_session_id in management_servers[0].url
        else:
            assert fresh.snapshot.receiver_only
            assert native.vault_ids == ["vlt_1", "vlt_0"]
            assert not management_servers
    finally:
        await deps.anthropic.close()


async def test_receiver_uncertain_mapping_commit_preserves_winner(
    committing_sessionmaker, monkeypatch
):
    from daimon.core import session_exit
    from daimon.core._models import ThreadSession
    from daimon.core.session_exit import ReleaseFailed
    from daimon.core.stores import watches
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.core.turn import prepare
    from daimon.testing.db import sibling_nullpool_engine
    from sqlalchemy.orm import Session

    deps, create, transport, vaults, watch_id = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    observer = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])
    fault = _MappingExitError("mapping acknowledgement lost")
    mapping_ids = []
    intervening_actions = []
    commit_started = asyncio.Event()
    release_commit = asyncio.Event()
    original_commit = AsyncSession.commit
    read_mapping = AsyncMock(wraps=prepare.get_thread_session_by_id)
    insert_mapping = AsyncMock(wraps=prepare.insert_mapping)
    original_call = session_exit._Factory.__call__

    def call(factory, **kwargs):
        if commit_started.is_set():
            intervening_actions.append("requested session")
        return original_call(factory, **kwargs)

    def before_flush(db, *_):
        for row in db.new:
            if isinstance(row, ThreadSession):
                db.info["created_mapping"] = row.id
                mapping_ids.append(row.id)

    async def commit(db):
        if not db.info.get("created_mapping"):
            await original_commit(db)
            return
        intervening_actions.append("commit")
        commit_started.set()
        async with asyncio.timeout(2):
            await release_commit.wait()
        await original_commit(db)
        raise fault

    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSession, "commit", commit)
            patch.setattr(session_exit._Factory, "__call__", call)
            patch.setattr(prepare, "get_thread_session_by_id", read_mapping)
            patch.setattr(prepare, "insert_mapping", insert_mapping)
            event.listen(Session, "before_flush", before_flush)
            try:
                operation = asyncio.create_task(create())
                async with asyncio.timeout(2):
                    try:
                        await commit_started.wait()
                        async with AsyncSession(observer) as db:
                            assert await get_thread_session_by_id(db, id=mapping_ids[0]) is None
                            watch = await watches.get_watch(db, watch_id)
                            assert watch is not None and watch.session_id == "sess_previous"
                        assert not transport.paths("POST", "/archive") and not vaults.archived
                    finally:
                        release_commit.set()
                    with pytest.raises(_MappingExitError) as caught:
                        await operation
            finally:
                event.remove(Session, "before_flush", before_flush)
        assert caught.value is fault and isinstance(fault.__cause__, ReleaseFailed)
        read_mapping.assert_not_called()
        assert insert_mapping.call_count == 1
        assert intervening_actions == ["commit"] and len(mapping_ids) == 1
        assert transport.creates == 1
        assert not transport.paths("POST", "/archive") and not vaults.archived
        async with AsyncSession(observer) as db:
            row = await get_thread_session_by_id(db, id=mapping_ids[0])
            assert row is not None and row.effective_config is not None
            assert row.effective_config.declared_receivers
            watch = await watches.get_watch(db, watch_id)
            assert watch is not None and watch.session_id == row.ma_session_id
            for slot in vaults.credentials["vlt_1"]:
                token = await get_mcp_token(db, jti=uuid.UUID(slot["metadata"]["daimon_chat_jti"]))
                assert token is not None and token.revoked_at is None
    finally:
        await deps.anthropic.close()
        await observer.dispose()


@pytest.mark.parametrize("identity", ["missing", "foreign", "padded"])
async def test_receiver_archive_requires_attempt_ownership(
    committing_sessionmaker, monkeypatch, identity
):
    def edit(response):
        if identity == "missing":
            response["metadata"].pop("daimon_account")
        elif identity == "foreign":
            response["metadata"]["daimon_tenant"] = "foreign"
        else:
            response["id"] = " sess_padded"

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, response_edit=edit
    )
    try:
        with (
            capture_logs() as logs,
            pytest.raises(ValueError, match="receiver session ownership uncertain"),
        ):
            await create()
        assert transport.creates == 1
        assert not transport.paths("POST", "/sessions/") and vaults.archived == ["vlt_1"]
        assert sum(event["event"] == "session.door_creation_uncertain" for event in logs) == 1
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize(
    "evidence",
    [
        "ordinary-tool",
        "generated-default",
        "unsupplied-default",
        "environment",
        "projection",
        "projected-id",
        "reordered",
    ],
)
async def test_receiver_create_requires_complete_provider_evidence(
    committing_sessionmaker, monkeypatch, evidence
):
    def edit(response):
        agent = response["agent"]
        if evidence == "ordinary-tool":
            agent["tools"] = [tool for tool in agent["tools"] if tool.get("name") != "ordinary"]
        elif evidence == "generated-default":
            del agent["tools"][-1]["default_config"]
        elif evidence == "environment":
            response["environment_id"] = "env_other"
        elif evidence == "projection":
            response["metadata"]["daimon_origin_thread"] = ["invalid"]
            agent["version"] = -1
        elif evidence == "reordered":
            agent["tools"].reverse()
            agent["mcp_servers"].reverse()
            response["vault_ids"].reverse()

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, response_edit=edit
    )
    if evidence in {"projected-id", "unsupplied-default"}:
        from daimon.core import session_ports_compat

        reconstruct = session_ports_compat.sdk_session

        def altered_projection(record):
            projected = reconstruct(record)
            if transport.creates != 1:
                return projected
            if evidence == "projected-id":
                return projected.model_copy(update={"id": "sess_other"})
            projected.agent.tools[-1].model_fields_set.remove("default_config")
            return projected

        monkeypatch.setattr(session_ports_compat, "sdk_session", altered_projection)

    try:
        with capture_logs() as logs:
            fresh = await create()
        if evidence == "reordered":
            assert fresh.snapshot.declared_receivers and fresh.snapshot.vault_id == "vlt_0"
            assert transport.creates == 1 and not vaults.archived
        else:
            assert fresh.snapshot.door_mount is None and transport.creates == 2
            original_id = next(iter(transport.state.sessions))
            assert transport.paths("POST", "/sessions/") == [f"/v1/sessions/{original_id}/archive"]
            assert vaults.archived == ["vlt_1"]
            assert [
                event["stage"] for event in logs if event["event"] == "session.door_fallback"
            ] == ["verify"]
    finally:
        await deps.anthropic.close()


async def test_receiver_connection_budget(committing_sessionmaker, monkeypatch):
    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    engine = committing_sessionmaker.kw["bind"]
    observed = []

    async def mounted_create(deps, admission, **kwargs):
        return await create_fresh_session(
            deps, admission, **kwargs, door_candidates=create.keywords["door_candidates"]
        )

    def checkout(*_):
        active = engine.pool.checkedout()
        observed.append(active)
        assert active <= 2, "creation attempted a third checkout"

    event.listen(engine.pool, "checkout", checkout)
    try:
        prepared = await prepare_session_for_turn(
            deps,
            create.args[1],
            ops=replace(_OPS, create_fresh=mounted_create),
            tenant_id=create.keywords["tenant_id"],
            platform="discord",
            external_user_id=_RECEIVER_USER,
            thread_id=_RECEIVER_THREAD,
            session_account_id=create.keywords["session_account_id"],
            reuse_existing=True,
            now=lambda: _NOW,
        )
        assert isinstance(prepared, PreparedTurn)
        assert prepared.snapshot.declared_receivers and transport.creates == 1
        assert max(observed) == 2 and engine.pool.checkedout() == 0
    finally:
        event.remove(engine.pool, "checkout", checkout)
        await deps.anthropic.close()


@pytest.mark.parametrize("change", ["grant", "rule-tools", "budget", "agent-version"])
async def test_creation_rechecks_restrictions_after_install(
    committing_sessionmaker, monkeypatch, change
):
    from daimon.core.turn import prepare

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    reauthorize = prepare.reauthorize

    async def current(deps, admission):
        admitted = await reauthorize(deps, admission)
        if not transport.paths("POST", "/vlt_1/credentials"):
            return admitted
        if change == "grant":
            grant = admitted.grant
            assert grant is not None
            return replace(admitted, grant=replace(grant, narrow_room=not grant.narrow_room))
        if change == "rule-tools":
            return replace(admitted, daimon_rule_tools=frozenset({"ordinary"}))
        if change == "budget":
            return replace(admitted, budget_channel_id="other-room")
        return replace(admitted, agent=admitted.agent.model_copy(update={"version": 2}))

    monkeypatch.setattr(prepare, "reauthorize", current)
    try:
        with pytest.raises(SessionBusyError):
            await create()
        assert transport.creates == 0
        assert vaults.archived == ["vlt_1"]
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("status", [307, 408, 409, 429, 500, 503])
async def test_receiver_create_unknown_delivery_never_reposts(
    committing_sessionmaker, monkeypatch, status
):
    import anthropic
    from daimon.core import sessions

    provider_message = "offline fault"
    provider_request_id = "request-example-private"

    def reject(request):
        if request.method != "POST" or request.url.path != "/v1/sessions":
            raise NotHandled
        if status == 307:
            return httpx.Response(307, headers={"Location": "https://service.example/follow"})
        return httpx.Response(
            status,
            headers={"request-id": provider_request_id},
            json={"error": {"type": "api_error", "message": provider_message}},
        )

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, request_observer=reject
    )
    if status == 503:
        create_record = sessions.create_session_record

        async def create_with_read_cause(*args, **kwargs):
            try:
                return await create_record(*args, **kwargs)
            except anthropic.InternalServerError as error:
                raise error from httpx.ReadError("response read interrupted", request=error.request)

        monkeypatch.setattr(sessions, "create_session_record", create_with_read_cause)
    try:
        with capture_logs() as logs, pytest.raises(anthropic.APIError) as raised:
            await create()
        assert transport.creates == 1 and vaults.archived == ["vlt_1"]
        assert not transport.paths("GET", "/follow") and not transport.paths("POST", "/follow")
        assert not transport.paths("POST", "/sessions/")
        warnings = [entry for entry in logs if entry["event"] == "session.door_creation_uncertain"]
        assert len(warnings) == (0 if status in {409, 429} else 1)
        if status == 503:
            assert warnings[0]["causes"] == [
                {"class": "anthropic.InternalServerError"},
                {"class": "httpx.ReadError"},
            ], "the warning carries both exception classes"
            for detail in (provider_message, str(raised.value.request.url), provider_request_id):
                assert detail not in repr(warnings[0]), "provider details stay out of the warning"
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("point", ["personal-lookup", "mapping-flush"])
async def test_receiver_abandonment_after_provider_return(
    committing_sessionmaker, monkeypatch, point
):
    from daimon.core._models import ThreadSession
    from daimon.core.turn import prepare
    from sqlalchemy.orm import Session

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    original = prepare.get_personal_memory_store_id
    fault = _MappingExitError("personal lookup failed")

    async def fail_lookup(db, **kwargs):
        await original(db, **kwargs)
        raise fault

    def fail_insert(db, *_):
        if any(isinstance(row, ThreadSession) for row in db.new):
            raise fault

    if point == "personal-lookup":
        monkeypatch.setattr(prepare, "get_personal_memory_store_id", fail_lookup)
    else:
        event.listen(Session, "before_flush", fail_insert)
    try:
        with pytest.raises(_MappingExitError) as caught:
            await create()
        assert caught.value is fault
        assert transport.creates == 1 and vaults.archived == ["vlt_1"]
        session_id = next(iter(transport.state.sessions))
        assert transport.paths("POST", "/sessions/") == [f"/v1/sessions/{session_id}/archive"]
        async with committing_sessionmaker() as db:
            assert (
                await get_live_thread_session(
                    db,
                    tenant_id=create.keywords["tenant_id"],
                    platform="discord",
                    thread_id=_RECEIVER_THREAD,
                    account_id=create.keywords["session_account_id"],
                )
                is None
            )
    finally:
        if point == "mapping-flush":
            event.remove(Session, "before_flush", fail_insert)
        await deps.anthropic.close()


async def test_receiver_creation_keeps_ordinary_wire_and_sql(
    committing_sessionmaker, monkeypatch, record_property
):
    from itertools import count
    from types import SimpleNamespace

    from daimon.core import mcp_auth
    from daimon.core.session_snapshot import fingerprint_identity, fingerprint_mutable
    from daimon.testing import ma_sessions
    from mux.testing.drivers.anthropic import ma as provider_testing

    sequence = count(1)

    def fake_id(prefix):
        return f"{prefix}_{next(sequence):024d}"

    monkeypatch.setattr(provider_testing, "ma_id", fake_id)
    monkeypatch.setattr(ma_sessions, "ma_id", fake_id)
    monkeypatch.setattr(
        mcp_auth, "uuid", SimpleNamespace(**{**vars(uuid), "uuid4": lambda: uuid.UUID(int=1024)})
    )

    wire = []

    def redact(value):
        if isinstance(value, dict):
            return {
                name: (None if name in {"token", "authorization_token"} else redact(item))
                for name, item in value.items()
                if name != "daimon_chat_expires_at"
            }
        if isinstance(value, list):
            return [redact(item) for item in value]
        return value

    def observe_request(request):
        wire.append(
            (
                request.method,
                request.url.path,
                tuple(request.url.params.multi_items()),
                redact(json.loads(request.content)) if request.content else None,
            )
        )
        raise NotHandled

    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker,
        monkeypatch,
        request_observer=observe_request,
        account_id=uuid.UUID(int=42),
    )
    create.keywords.pop("door_candidates")
    engine = committing_sessionmaker.kw["bind"]
    events = []
    peak = 0

    def observe_sql(_connection, _cursor, statement, *_):
        events.append(("sql", statement))

    def marker(kind):
        def observe(*_):
            nonlocal peak
            pool = engine.pool.checkedout()
            peak = max(peak, pool)
            events.append((kind, pool))

        return observe

    listeners = [
        (engine.sync_engine, "before_cursor_execute", observe_sql),
        *((engine.sync_engine, name, marker(name)) for name in ("begin", "commit", "rollback")),
        *((engine.pool, name, marker(name)) for name in ("checkout", "checkin")),
    ]
    try:
        for host, name, callback in listeners:
            event.listen(host, name, callback)
        try:
            fresh = await create()
        finally:
            for host, name, callback in reversed(listeners):
                event.remove(host, name, callback)
        assert fresh.snapshot.door_mount is None and transport.creates == 1
        assert peak == 1 and engine.pool.checkedout() == 0
        record_property(
            "ordinary_creation",
            json.dumps(
                {
                    "wire": wire,
                    "database": events,
                    "snapshot": fresh.snapshot.model_dump(mode="json"),
                    "identity": fingerprint_identity(fresh.snapshot),
                    "mutable": fingerprint_mutable(fresh.snapshot),
                    "peak": peak,
                    "outstanding": engine.pool.checkedout(),
                },
                sort_keys=True,
            ),
        )
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("competing", [False, True])
async def test_receiver_selection_checks_competing_vault_connections(
    committing_sessionmaker, monkeypatch, competing
):
    touched = []

    def add_connection(request):
        if (
            request.method == "GET"
            and request.url.path == "/v1/vaults/vlt_0/credentials"
            and not touched
        ):
            slot = vaults._slot(
                "vlt_0",
                "new",
                {
                    "auth": {
                        "mcp_server_url": (
                            "https://service.example/reports"
                            if competing
                            else "https://service.example/other"
                        )
                    }
                },
            )
            vaults.credentials["vlt_0"].append(slot)
            touched.append(slot["id"])
        raise NotHandled

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, request_observer=add_connection
    )
    try:
        fresh = await create()
        assert touched == ["vlt_0_new"] and transport.creates == 1
        assert [slot.name for slot in fresh.snapshot.declared_receivers] == (
            ["totals"] if competing else ["reports", "totals"]
        )
        assert not vaults.archived
    finally:
        await deps.anthropic.close()


async def test_receiver_repeated_cancellation_finishes_recovery(
    committing_sessionmaker, monkeypatch
):
    from daimon.core.turn import prepare

    from .creation_exit_checks.evidence import wait_for_event_or_caller

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    read, cleanup, proceed, deferred = (asyncio.Event() for _ in range(4))
    calls = []
    held_cancelled = asyncio.Event()
    original_read = prepare.get_personal_memory_store_id
    original_close = prepare.close_for_ma_session
    original_shield = asyncio.shield
    task = None

    async def lookup(db, **kwargs):
        await original_read(db, **kwargs)
        read.set()
        async with asyncio.timeout(2):
            await asyncio.Event().wait()

    async def close_router(db, **kwargs):
        await original_close(db, **kwargs)
        calls.append("router")
        cleanup.set()
        try:
            async with asyncio.timeout(2):
                await proceed.wait()
        except asyncio.CancelledError:
            held_cancelled.set()
            raise

    async def shield(awaitable):
        try:
            return await original_shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is task:
                calls.append(error)
                deferred.set()
            raise

    monkeypatch.setattr(prepare, "get_personal_memory_store_id", lookup)
    monkeypatch.setattr(prepare, "close_for_ma_session", close_router)
    monkeypatch.setattr(asyncio, "shield", shield)
    try:
        task = asyncio.create_task(create())
        async with asyncio.timeout(3):
            try:
                await read.wait()
                assert task.cancel("first")
                await cleanup.wait()
                assert task.cancel("second")
                assert await wait_for_event_or_caller(deferred, task), (
                    "the caller interrupted router-close SQL"
                )
                assert not held_cancelled.is_set()
                assert not task.done()
                assert not transport.paths("POST", "/archive") and not vaults.archived
            finally:
                proceed.set()
            with pytest.raises(asyncio.CancelledError) as caught:
                await task
        assert caught.value.args == ("first",) and calls[0] == "router"
        assert isinstance(calls[1], asyncio.CancelledError) and calls[1].args == ("second",)
        assert transport.creates == 1 and vaults.archived == ["vlt_1"]
        session_id = next(iter(transport.state.sessions))
        assert transport.paths("POST", "/sessions/") == [f"/v1/sessions/{session_id}/archive"]
        async with committing_sessionmaker() as db:
            assert (
                await get_live_thread_session(
                    db,
                    tenant_id=create.keywords["tenant_id"],
                    platform="discord",
                    thread_id=_RECEIVER_THREAD,
                    account_id=create.keywords["session_account_id"],
                )
                is None
            )
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("point", ["client_exit", "stale_delivery"])
async def test_protected_app_mint_cancellation_finishes_known_tokens(
    committing_sessionmaker, monkeypatch, point
):
    from daimon.core import github_app_session, sessions
    from daimon.core._models import GitHubAppSessionVault, GitHubIssuedToken, TenantGitHubRepo
    from daimon.core.config import GithubAppSettings
    from daimon.core.stores import github_access, github_app_installations
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.testing.crypto import make_fernet
    from daimon.testing.db import sibling_nullpool_engine
    from pydantic import SecretStr
    from sqlalchemy import update

    from .creation_exit_checks.evidence import HeldOperation, join, wait_for_event_or_caller

    primary, delete, archive = HeldOperation(), HeldOperation(), HeldOperation()
    started, completed = [], []
    deferred = asyncio.Event()
    shield = asyncio.shield
    caller = None

    async def hold_archive(request):
        if (
            request.method == "POST"
            and request.url.path == "/v1/vaults/vlt_0/archive"
            and point == "client_exit"
            and delete.entered.is_set()
        ):
            await archive.hold()

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, before_request=hold_archive
    )
    tenant = create.keywords["tenant_id"]
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id=_AGENT_ID)
    config = GithubAppSettings(app_id="123", private_key=SecretStr("fixture"))
    deps = replace(deps, fernet=make_fernet(), agent_github_app=config)
    async with committing_sessionmaker.begin() as db:
        db.add(
            TenantGitHubRepo(
                tenant_id=tenant,
                repo_id=101,
                owner_id=1,
                installation_id=771,
                repo_full_name="example/repo",
                max_access="write",
                authorized_by_github_user_id=2,
                status="active",
                version=1,
            )
        )
        await db.flush()
        await github_app_installations.upsert_github_app(
            db,
            installation_id=771,
            account_id=1,
            account_login="example",
            account_type="Organization",
            repository_selection="selected",
            suspended_at=None,
        )
        await github_access.stage_grant(
            db,
            tenant_id=tenant,
            agent_id=agent,
            repo_id=101,
            baseline_access="write",
            ceiling_access="write",
            granted_by_account_id=None,
            is_working_repo=False,
        )

    observer = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])
    sibling = async_sessionmaker(observer)
    original_delivery = github_app_session.set_session_id
    original_stale = github_app_session.select_stale_tokens
    slot_from_request = vaults._slot
    delivery_started = False
    grant_changed = False

    def slot(vault_id, credential_id, body):
        auth = body["auth"]
        if auth["type"] == "environment_variable":
            return {
                "id": f"{vault_id}_{credential_id}",
                "type": "vault_credential",
                "vault_id": vault_id,
                "metadata": {},
                "auth": {
                    "type": "environment_variable",
                    "injection_location": {"body": False, "header": False},
                    "secret_name": auth["secret_name"],
                    "networking": auth["networking"],
                },
                "created_at": _NOW.isoformat(),
                "archived_at": None,
            }
        return slot_from_request(vault_id, credential_id, body)

    async def deliver(db, **kwargs):
        nonlocal delivery_started
        await original_delivery(db, **kwargs)
        delivery_started = True

    async def stale(db, **kwargs):
        nonlocal grant_changed
        if point == "stale_delivery" and delivery_started and not grant_changed:
            async with sibling.begin() as writer:
                await writer.execute(
                    update(TenantGitHubRepo)
                    .where(TenantGitHubRepo.tenant_id == tenant, TenantGitHubRepo.repo_id == 101)
                    .values(version=2)
                )
            grant_changed = True
        return await original_stale(db, **kwargs)

    class AppClient(httpx.AsyncClient):
        def __init__(self):
            super().__init__(transport=httpx.MockTransport(self.respond))
            self.minted = False

        async def respond(self, request):
            if request.method == "POST":
                assert request.url.path == "/app/installations/771/access_tokens"
                assert not self.minted
                self.minted = True
                started.append("mint")
                completed.append("mint")
                return httpx.Response(201, json={"token": "token-1"})
            assert (request.method, request.url.path) == ("DELETE", "/installation/token")
            assert request.headers["Authorization"] == "Bearer token-1"
            started.append("delete")
            if point == "client_exit":
                await delete.hold()
            completed.append("delete")
            return httpx.Response(204)

        async def __aexit__(self, *triple):
            await super().__aexit__(*triple)
            if point == "client_exit" and self.minted:
                await primary.hold()

    async def intercept(awaitable):
        try:
            return await shield(awaitable)
        except asyncio.CancelledError:
            if asyncio.current_task() is caller:
                deferred.set()
            raise

    monkeypatch.setattr(sessions, "httpx", SimpleNamespace(AsyncClient=AppClient))
    monkeypatch.setattr(github_app_session, "build_app_jwt", lambda *args, **kwargs: "fixture")
    monkeypatch.setattr(github_app_session, "set_session_id", deliver)
    monkeypatch.setattr(github_app_session, "select_stale_tokens", stale)
    monkeypatch.setattr(vaults, "_slot", slot)
    monkeypatch.setattr(asyncio, "shield", intercept)

    async def invoke():
        try:
            await create.func(deps, *create.args[1:], **create.keywords)
        except (ValueError, asyncio.CancelledError) as error:
            return error
        pytest.fail("creation returned")

    async def interrupt_cleanup(held, message):
        assert await wait_for_event_or_caller(held.entered, caller), "App cleanup never started"
        deferred.clear()
        assert caller.cancel(message)
        assert await wait_for_event_or_caller(deferred, caller)
        assert not held.cancelled.is_set() and not caller.done()
        held.release.set()

    try:
        caller = asyncio.create_task(invoke())
        try:
            if point == "client_exit":
                assert await wait_for_event_or_caller(primary.entered, caller)
                assert caller.cancel("client exit")
                if await wait_for_event_or_caller(delete.entered, caller):
                    await interrupt_cleanup(delete, "deleting token")
                    await interrupt_cleanup(archive, "archiving vault")
        finally:
            primary.release.set()
            delete.release.set()
            archive.release.set()
            error = await join(caller)
        if point == "client_exit":
            assert error is primary.interruption
            assert transport.creates == 0
            assert vaults.archived == ["vlt_0"]
        else:
            assert (
                isinstance(error, ValueError)
                and str(error) == "GitHub access changed during session delivery"
            )
            assert grant_changed and transport.creates == 1
            assert vaults.archived == ["vlt_0", "vlt_2"]
        assert started == completed == ["mint", "delete"], "the minted token must be deleted once"
        (slot,) = [
            slot for slot in vaults.credentials["vlt_0"] if "daimon_chat_jti" in slot["metadata"]
        ]
        async with sibling() as db:
            (issued,) = await db.scalars(select(GitHubIssuedToken))
            assert issued.status == "revoked"
            if point == "stale_delivery":
                registered = await db.get(GitHubAppSessionVault, issued.session_id)
                assert registered is not None and registered.closed_at is None
            else:
                assert issued.session_id.startswith("pending:")
            chat = await get_mcp_token(db, jti=uuid.UUID(slot["metadata"]["daimon_chat_jti"]))
            assert chat is not None and chat.revoked_at is not None
    finally:
        await deps.anthropic.close()
        await observer.dispose()


@pytest.mark.parametrize("phase", ["registration", "delivery"])
@pytest.mark.parametrize("healthy", [False, True], ids=["raised", "interrupted"])
async def test_mounted_app_exit_failure_preserves_received_session(
    committing_sessionmaker, monkeypatch, phase, healthy
):
    from daimon.core import github_app_session, sessions
    from daimon.core._models import GitHubAppSessionVault
    from daimon.core.github_app_session import AppSessionAccess
    from daimon.core.session_exit import ReleaseFailed
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.testing.db import sibling_nullpool_engine
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction
    from sqlalchemy.orm import Session

    async def grants(*_args, **_kwargs):
        return (("grant",), None, None, ())

    async def empty_access(*_args, **_kwargs):
        return AppSessionAccess((), (), None)

    original_set = github_app_session.set_session_id
    original_exit = AsyncSessionTransaction.__aexit__
    reached = []
    held, proceed = asyncio.Event(), asyncio.Event()
    fault = _MappingExitError(f"{phase} lost its exit acknowledgement")

    def record_registration(db, *_):
        if any(isinstance(row, GitHubAppSessionVault) for row in db.new):
            db.info["app_phase"] = "registration"

    async def record_delivery(db, **kwargs):
        await original_set(db, **kwargs)
        db.info["app_phase"] = "delivery"

    async def fail_exit(transaction, *triple):
        await original_exit(transaction, *triple)
        if transaction.session.info.get("app_phase") == phase:
            reached.append(phase)
            if healthy:
                held.set()
                await proceed.wait()
            else:
                raise fault

    monkeypatch.setattr(sessions, "effective_app_grant_view", grants)
    monkeypatch.setattr(sessions, "prepare_app_access", empty_access)
    monkeypatch.setattr(github_app_session, "set_session_id", record_delivery)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    observer = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])
    try:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncSessionTransaction, "__aexit__", fail_exit)
            event.listen(Session, "before_flush", record_registration)
            try:
                if healthy:
                    caller = asyncio.create_task(create())
                    try:
                        async with asyncio.timeout(2):
                            await held.wait()
                        assert caller.cancel(phase)
                    finally:
                        proceed.set()
                    with pytest.raises(asyncio.CancelledError, match=phase):
                        await caller
                else:
                    with pytest.raises(_MappingExitError) as caught:
                        await create()
                    assert caught.value is fault and isinstance(fault.__cause__, ReleaseFailed)
            finally:
                event.remove(Session, "before_flush", record_registration)
        assert reached == [phase] and transport.creates == 1
        assert vaults.archived == (["vlt_0", "vlt_2"] if healthy else [])
        assert len(transport.paths("POST", "/sessions/")) == int(healthy)
        (created,) = transport.state.sessions.values()
        assert created.vault_ids == ["vlt_2", "vlt_1", "vlt_0"]
        async with AsyncSession(observer) as db:
            registered = await db.get(GitHubAppSessionVault, created.id)
            assert registered is not None and registered.vault_id == "vlt_0"
            assert (
                await get_live_thread_session(
                    db,
                    tenant_id=create.keywords["tenant_id"],
                    platform="discord",
                    thread_id=_RECEIVER_THREAD,
                    account_id=create.keywords["session_account_id"],
                )
                is None
            )
            for slot in vaults.credentials["vlt_2"]:
                row = await get_mcp_token(db, jti=uuid.UUID(slot["metadata"]["daimon_chat_jti"]))
                assert row is not None and row.revoked_at is None
    finally:
        await deps.anthropic.close()
        await observer.dispose()


@pytest.mark.parametrize(
    "point",
    [
        "before_registration",
        "registration",
        "delivery",
        "memory",
        "mapping",
        "lost_commit",
        "lost_rollback",
        "failed_close",
        "failed_exit",
        "mapped",
    ],
)
async def test_disposable_app_chat_follows_creation_ownership(
    committing_sessionmaker, monkeypatch, point
):
    from daimon.core import github_app_session, sessions
    from daimon.core._models import GitHubAppSessionVault, ThreadSession
    from daimon.core.github_app_session import AppSessionAccess
    from daimon.core.stores import watches
    from daimon.core.stores.github_issued_tokens import closed_app_session_for_id
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.core.turn import prepare
    from daimon.testing.db import sibling_nullpool_engine
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction
    from sqlalchemy.orm import Session

    async def grants(*_args, **_kwargs):
        return (("grant",), None, None, ())

    async def empty_access(*_args, **_kwargs):
        return AppSessionAccess((), (), None)

    fault = _MappingExitError(point)
    entered, finish = asyncio.Event(), asyncio.Event()
    mapping_id = None
    original_register = sessions.register_app_session_vault
    original_delivery = github_app_session.set_session_id
    original_exit = AsyncSessionTransaction.__aexit__
    original_commit = AsyncSession.commit
    original_close = AsyncSession.close

    async def register(db, **kwargs):
        if point == "before_registration":
            raise fault
        await original_register(db, **kwargs)
        db.info["app_phase"] = "registration"

    async def deliver(db, **kwargs):
        await original_delivery(db, **kwargs)
        db.info["app_phase"] = "delivery"

    async def exit_transaction(transaction, *triple):
        await original_exit(transaction, *triple)
        phase = transaction.session.info.get("app_phase")
        if point == "failed_exit" and phase == "registration":
            raise fault
        if phase in {"registration", "delivery"} and point == phase:
            entered.set()
            await finish.wait()

    def before_flush(db, *_):
        nonlocal mapping_id
        for row in db.new:
            if isinstance(row, ThreadSession):
                mapping_id = row.id
                db.info["mapping_in_progress"] = True

    async def commit(db):
        if db.info.get("mapping_in_progress") and point in {"lost_commit", "lost_rollback"}:
            if point == "lost_rollback":
                await db.rollback()
            else:
                await original_commit(db)
            raise fault
        await original_commit(db)

    async def close(db):
        await original_close(db)
        if db.info.get("mapping_in_progress") and point == "failed_close":
            raise fault

    async def fail(*args, **kwargs):
        raise fault

    monkeypatch.setattr(sessions, "effective_app_grant_view", grants)
    monkeypatch.setattr(sessions, "prepare_app_access", empty_access)
    deps, create, transport, vaults, watch_id = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, management=True
    )
    observer = sibling_nullpool_engine(committing_sessionmaker.kw["bind"])

    async def invoke():
        try:
            return await create()
        except asyncio.CancelledError as error:
            return error

    try:
        with monkeypatch.context() as patch:
            patch.setattr(sessions, "register_app_session_vault", register)
            patch.setattr(github_app_session, "set_session_id", deliver)
            patch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
            patch.setattr(AsyncSession, "commit", commit)
            patch.setattr(AsyncSession, "close", close)
            if point == "memory":
                patch.setattr(prepare, "get_personal_memory_store_id", fail)
            if point == "mapping":
                patch.setattr(prepare, "insert_mapping", fail)
            event.listen(Session, "before_flush", before_flush)
            try:
                if point in {"registration", "delivery"}:
                    caller = asyncio.create_task(invoke())
                    try:
                        async with asyncio.timeout(2):
                            await entered.wait()
                        assert caller.cancel(point)
                    finally:
                        finish.set()
                        async with asyncio.timeout(2):
                            error = await caller
                    assert isinstance(error, asyncio.CancelledError) and error.args == (point,)
                elif point == "mapped":
                    fresh = await create()
                else:
                    with pytest.raises(_MappingExitError) as caught:
                        await create()
                    assert caught.value is fault
            finally:
                event.remove(Session, "before_flush", before_flush)
        assert transport.creates == 1
        (provider_id,) = transport.state.sessions
        app_vault = next(
            vault for vault, name in vaults.names.items() if name.startswith("github-session:")
        )
        chat_vault = next(
            vault for vault, name in vaults.names.items() if name.startswith("daimon-mcp:")
        )
        (app_slot,) = vaults.credentials[app_vault]
        app_jti = uuid.UUID(app_slot["metadata"]["daimon_chat_jti"])
        creator_recovery = point in {"before_registration", "registration", "delivery"}
        mapping_recovery = point in {"memory", "mapping"}
        recovered = creator_recovery or mapping_recovery
        mapping_committed = point in {"lost_commit", "failed_close", "mapped"}
        assert vaults.archived == ([app_vault] if creator_recovery else [])
        assert transport.paths("POST", "/sessions/") == (
            [f"/v1/sessions/{provider_id}/archive"] if recovered else []
        )
        async with AsyncSession(observer) as db:
            registered = await db.get(GitHubAppSessionVault, provider_id)
            if point == "before_registration":
                assert registered is None
            else:
                assert registered is not None and registered.closed_at is None
                threshold = registered.created_at + timedelta(minutes=1)
                assert (
                    await closed_app_session_for_id(
                        db, session_id=provider_id, now=threshold - timedelta(microseconds=1)
                    )
                    is None
                )
                eligible = await closed_app_session_for_id(
                    db, session_id=provider_id, now=threshold
                )
                assert (eligible is None) is mapping_committed
            token = await get_mcp_token(db, jti=app_jti)
            assert token is not None and (token.revoked_at is not None) is recovered
            other_jtis = {
                jti: vault
                for vault, slots in vaults.credentials.items()
                if vault != app_vault
                for slot in slots
                if (jti := slot["metadata"].get("daimon_chat_jti")) is not None
            }
            assert other_jtis.keys().isdisjoint({str(app_jti)})
            assert chat_vault in other_jtis.values() and len(other_jtis) == 2
            for jti in other_jtis:
                token = await get_mcp_token(db, jti=uuid.UUID(jti))
                assert token is not None and token.revoked_at is None
            watch = await watches.get_watch(db, watch_id)
            assert watch is not None
            assert watch.session_id == (provider_id if mapping_committed else "sess_previous")
            mapped = (
                await get_thread_session_by_id(db, id=mapping_id)
                if mapping_id is not None
                else None
            )
            assert (mapped is not None) is mapping_committed
            if point == "mapped":
                assert mapped is not None and mapped.effective_config == fresh.snapshot
                assert str(app_jti) not in fresh.snapshot.model_dump_json()
    finally:
        await deps.anthropic.close()
        await observer.dispose()


@pytest.mark.parametrize(
    ("enabled", "expected_mount"),
    [(False, True), ("false", True), (0, True), (True, False), ("true", False), (1, False)],
)
async def test_receiver_unchecked_response_is_validated_before_hashing(
    committing_sessionmaker, monkeypatch, enabled, expected_mount
):
    from daimon.core import door_creation, session_ports_compat

    validated = []
    provider_tools = []
    actual_hash = door_creation.hash_tools
    reconstruct = session_ports_compat.sdk_session

    def remember_tools(record):
        session = reconstruct(record)
        if transport.creates == 1:
            provider_tools.extend(session.agent.tools)
        return session

    def hash_checked(tools):
        for tool in tools:
            if getattr(tool, "mcp_server_name", None) in {"totals", "reports"}:
                assert all(tool is not original for original in provider_tools)
                validated.append(tool.default_config.enabled)
                assert type(tool.default_config.enabled) is bool
        return actual_hash(tools)

    def wire_value(response):
        response["agent"]["tools"][-1]["default_config"]["enabled"] = enabled

    monkeypatch.setattr(door_creation, "hash_tools", hash_checked)
    monkeypatch.setattr(session_ports_compat, "sdk_session", remember_tools)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, response_edit=wire_value
    )
    try:
        fresh = await create()
        assert bool(fresh.snapshot.declared_receivers) == expected_mount
        assert transport.creates == (1 if expected_mount else 2)
        assert not vaults.archived if expected_mount else vaults.archived == ["vlt_1"]
        assert bool(validated)
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("kind", ["numeric-enable", "boolean-version", "valid-mapping"])
async def test_receiver_typed_evidence_is_rebuilt_from_supplied_fields(
    committing_sessionmaker, monkeypatch, kind
):
    from daimon.core import door_creation, session_ports_compat

    reconstruct = session_ports_compat.sdk_session
    real_hash = door_creation.hash_tools
    consumed = []

    def hash_tools(tools):
        consumed.extend(tools)
        return real_hash(tools)

    def typed_value(record):
        session = reconstruct(record)
        if transport.creates != 1:
            return session
        if kind == "boolean-version":
            agent = session.agent.model_copy(update={"version": True})
        else:
            tools = list(session.agent.tools)
            receiver = tools[-1].model_dump(mode="python", exclude_unset=True)
            if kind == "numeric-enable":
                receiver["default_config"]["enabled"] = 0
            tools[-1] = receiver
            agent = session.agent.model_copy(update={"tools": tools})
        return session.model_copy(update={"agent": agent})

    monkeypatch.setattr(door_creation, "hash_tools", hash_tools)
    monkeypatch.setattr(session_ports_compat, "sdk_session", typed_value)
    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    try:
        fresh = await create()
        if kind == "valid-mapping":
            assert fresh.snapshot.declared_receivers and transport.creates == 1
            assert consumed and all(not isinstance(tool, dict) for tool in consumed)
        else:
            assert fresh.snapshot.door_mount is None and transport.creates == 2
            assert not consumed
    finally:
        await deps.anthropic.close()


@pytest.mark.parametrize("status", [400, 422])
async def test_receiver_failure_uses_one_clean_ordinary_attempt(
    committing_sessionmaker, monkeypatch, status, first_attempt_app_access
):
    from daimon.core import sessions
    from daimon.core.turn import prepare

    requests = []
    router_id = uuid.UUID(int=42)
    close_router = AsyncMock()
    archive_app = AsyncMock(wraps=sessions.archive_app_vault)
    delivered = Mock(wraps=prepare._delivered_app_snapshot_state)
    monkeypatch.setattr(sessions, "_needs_github_router", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(sessions, "_open_github_router", AsyncMock(return_value=router_id))
    monkeypatch.setattr(sessions, "_close_github_router_session", close_router)
    monkeypatch.setattr(sessions, "archive_app_vault", archive_app)
    monkeypatch.setattr(prepare, "_delivered_app_snapshot_state", delivered)

    def reject_first(request):
        if request.method == "POST" and request.url.path == "/v1/sessions":
            body = json.loads(request.content)
            requests.append(body)
            if len(requests) == 1:
                return httpx.Response(
                    status, json={"error": {"type": "invalid_request_error", "message": "refused"}}
                )
        raise NotHandled

    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, request_observer=reject_first
    )
    try:
        with capture_logs() as logs:
            fresh = await create()
        assert transport.creates == 2 and fresh.snapshot.door_mount is None
        assert len(first_attempt_app_access) == 1
        assert fresh.snapshot.unavailable_notice_pending == ()
        assert fresh.snapshot.unavailable_repos == ()
        delivered.assert_called_once_with(None)
        assert close_router.await_count == 1 and close_router.await_args.args[1] == router_id
        assert archive_app.await_count == 1 and archive_app.await_args.kwargs["vault_id"] == "vlt_0"
        assert vaults.archived == ["vlt_0", "vlt_2"]
        assert requests[0]["vault_ids"] == ["vlt_2", "vlt_1", "vlt_0"]
        assert requests[1]["vault_ids"] == ["vlt_1"]
        assert "daimon_chat_session_id" not in requests[1]["metadata"]
        assert [event["stage"] for event in logs if event["event"] == "session.door_fallback"] == [
            "create"
        ]
    finally:
        await deps.anthropic.close()


_UNAVAILABLE_REPO_URL = "https://github.com/example/unavailable"


@pytest.fixture
def first_attempt_app_access(monkeypatch):
    from daimon.core import sessions
    from daimon.core.github_app_session import AppSessionAccess

    views = iter(
        [
            (("grant",), None, None, ()),
            ((), None, None, ()),
        ]
    )
    captures = []

    async def grants(*_args, **_kwargs):
        return next(views)

    async def access(*_args, **_kwargs):
        result = AppSessionAccess((), (), None, excluded_repo_urls=(_UNAVAILABLE_REPO_URL,))
        captures.append(result)
        return result

    monkeypatch.setattr(sessions, "effective_app_grant_view", grants)
    monkeypatch.setattr(sessions, "prepare_app_access", access)
    return captures


async def test_ordinary_skill_retry_preserves_unavailable_repo_notice(
    committing_sessionmaker, monkeypatch, record_property, first_attempt_app_access
):
    from itertools import count

    from daimon.core.turn import prepare
    from mux.testing.drivers.anthropic import ma as provider_testing

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return _NOW.astimezone(tz) if tz is not None else _NOW.replace(tzinfo=None)

    monkeypatch.setattr(prepare, "dt", SimpleNamespace(datetime=FixedDatetime, UTC=UTC))
    ids = count(1)
    monkeypatch.setattr(provider_testing, "ma_id", lambda prefix: f"{prefix}_{next(ids):024d}")
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    skill_id = "skill_unavailable"
    transport.refuse_skill = skill_id
    admitted = replace(
        create.args[1],
        channel_skills=(
            BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version="1"),
        ),
        platform_skill_ids=frozenset({skill_id}),
    )
    create.keywords.pop("door_candidates")
    try:
        fresh = await create.func(deps, admitted, **create.keywords)
        assert transport.creates == 2
        assert len(first_attempt_app_access) == 1
        assert vaults.archived == ["vlt_0"]
        assert fresh.snapshot.door_mount is None
        assert fresh.snapshot.unavailable_notice_pending == (_UNAVAILABLE_REPO_URL,)
        assert tuple(u for u, _ in fresh.snapshot.unavailable_repos) == (_UNAVAILABLE_REPO_URL,)
        async with committing_sessionmaker() as db:
            row = await get_thread_session_by_id(db, id=fresh.mapping_id)
        assert row is not None and row.effective_config == fresh.snapshot
        assert row.effective_config.unavailable_repos == ((_UNAVAILABLE_REPO_URL, _NOW),)
        record_property("persisted_snapshot", row.effective_config.model_dump_json())
    finally:
        await deps.anthropic.close()


async def test_receiver_skill_retry_has_fresh_evidence(
    committing_sessionmaker, monkeypatch, first_attempt_app_access
):
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from daimon.core.turn import prepare

    delivered = []
    snapshot_state = prepare._delivered_app_snapshot_state

    def observe_delivered(access):
        delivered.append(access)
        return snapshot_state(access)

    monkeypatch.setattr(prepare, "_delivered_app_snapshot_state", observe_delivered)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch
    )
    skill_id = "skill_unavailable"
    skill = BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version="1")
    transport.refuse_skill = skill_id
    admitted = replace(
        create.args[1], channel_skills=(skill,), platform_skill_ids=frozenset({skill_id})
    )
    try:
        fresh = await create.func(deps, admitted, **create.keywords)
        assert transport.creates == 2 and vaults.archived == ["vlt_0", "vlt_2"]
        assert len(first_attempt_app_access) == 1
        assert fresh.snapshot.unavailable_notice_pending == ()
        assert fresh.snapshot.unavailable_repos == ()
        assert delivered == [None]
        assert fresh.snapshot.declared_receivers
        assert fresh.snapshot.receiver_vault_id == "vlt_3"
        first, second = (vaults.credentials[vault_id] for vault_id in ("vlt_2", "vlt_3"))
        assert first[0]["metadata"]["daimon_chat_session"] != fresh.snapshot.chat_session_id
        for slot in second:
            assert slot["metadata"]["daimon_chat_session"] == fresh.snapshot.chat_session_id
        first_jtis = {slot["metadata"]["daimon_chat_jti"] for slot in first}
        second_jtis = {slot["metadata"]["daimon_chat_jti"] for slot in second}
        assert first_jtis and second_jtis and first_jtis.isdisjoint(second_jtis)
        async with committing_sessionmaker() as db:
            for jti in second_jtis:
                token = await get_mcp_token(db, jti=uuid.UUID(jti))
                assert token is not None and token.revoked_at is None
    finally:
        await deps.anthropic.close()


async def test_receiver_sdk_reconstructs_boolean_agent_version(
    committing_sessionmaker, monkeypatch
):
    from daimon.core import sessions

    observed = []
    verify = sessions.verify_session_mount

    def remember_version(session, **kwargs):
        observed.append((type(session.agent.version), session.agent.version))
        return verify(session, **kwargs)

    def wire_version(response):
        response["agent"]["version"] = True

    monkeypatch.setattr(sessions, "verify_session_mount", remember_version)
    deps, create, transport, _, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, response_edit=wire_version
    )
    try:
        fresh = await create()
        assert observed == [(int, 1)]
        assert fresh.snapshot.declared_receivers and transport.creates == 1
    finally:
        await deps.anthropic.close()
