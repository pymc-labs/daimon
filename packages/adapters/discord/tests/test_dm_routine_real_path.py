"""DM routines through real admission, session assembly, prepared turns, the
unattended tool gate and the Discord owner-DM poster, against fake Managed Agents
and Discord."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import discord
import httpx
import jwt
import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from anthropic.types.beta.sessions.beta_managed_agents_agent_mcp_tool_use_event import (
    BetaManagedAgentsAgentMCPToolUseEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_requires_action import (
    BetaManagedAgentsSessionRequiresAction,
)
from anthropic.types.beta.sessions.beta_managed_agents_session_status_idle_event import (
    BetaManagedAgentsSessionStatusIdleEvent,
)
from cryptography.fernet import Fernet
from daimon.adapters.discord.routine_delivery import make_discord_routine_poster
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.scheduler.main import _build_fire
from daimon.core import direct_messages
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.call_place import of_routine
from daimon.core.config import DirectMessagePolicy, McpIdentitySettings, Settings
from daimon.core.connections import declared
from daimon.core.connections.access import list_shares, spaces_of
from daimon.core.connections.agent_use import AgentUse, agent_use, owner_turn
from daimon.core.connections.turn_line import routine_line
from daimon.core.continuity.watch_reports import dispatch_watch_report
from daimon.core.defaults.loader import load_platform_skills
from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED, tenant_scoped_display_title
from daimon.core.direct_messages import (
    admit_cold_dm,
    reply_to_dm_result,
    start_cold_dm,
)
from daimon.core.discord_card import component_text
from daimon.core.features.registry import DYNAMIC
from daimon.core.features.service import set_workspace_feature
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_vault import ensure_agent_mcp_vault
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_credential
from daimon.core.private_job import ONLY_TO_OWNER, private_tools, tools_digest
from daimon.core.provider_routine import SHELL_NEEDS_SANDBOX
from daimon.core.routine_delivery import poll_deliveries_once
from daimon.core.scheduler import RoutineDispatcher, run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import audience_facts, discord_raw_facts, workspace_members
from daimon.core.stores import connections as connection_store
from daimon.core.stores.agent_daimon_tools import get_enabled_daimon_tools
from daimon.core.stores.agent_memory_stores import (
    insert_memory_store,
    insert_personal_memory_store,
)
from daimon.core.stores.agent_tool_rules import set_rule
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import (
    dm_enabled,
    get_conversation,
    set_dm_agent_name,
    set_dm_enabled,
)
from daimon.core.stores.dm_access import set_grant
from daimon.core.stores.domain import (
    SANDBOX_KEY,
    AgentSandboxPin,
    FeatureTarget,
    Role,
    RoutineRow,
    TaskContinuationRow,
    pin_json,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import find_platform_principal, get_or_create_platform_principal
from daimon.core.stores.mcp_oauth_flows import create_flow
from daimon.core.stores.routines import get_routine
from daimon.core.stores.spaces import put_named_spaces
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenant_ledger import get_channel_spend
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.stores.watches import (
    WatchEdit,
    get_firing,
    get_watch,
    pause_watch,
    update_watch,
)
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn import unattended
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.outcomes import current_outcome
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import new_routine, set_routine_private
from daimon.testing.db import build_test_engine
from daimon.testing.factories import (
    make_channel_budget,
    make_ledger_entry,
    make_tenant,
    make_tenant_config,
    mark_principal_foreign,
)
from daimon.testing.hang_limit import hang_limit
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience
from daimon.testing.private_job_grid import (
    GUIDE_NAME,
    SKILL_ROWS,
    TOOL_ROWS,
    SkillRow,
    ToolRow,
    record_saved_list,
    set_row_features,
    skill_list,
    skill_versions,
)
from daimon.testing.shared_connections import FakeServer, share_connection
from daimon.testing.shared_connections import tool as listed_tool
from daimon.testing.shared_helpers import door_settings
from daimon.testing.stored_rows import mark_flow_completed
from daimon.testing.turn_router import turn_events
from daimon.testing.watch_fixtures import (
    add_due_report,
    add_next_report,
    make_readable,
    make_unreadable,
    owner_acts,
    watch_as_seen,
)
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    combine_handlers,
    make_fake_memory_store_handler,
    not_found_response,
    sse_response,
)
from sqlalchemy import event, text
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only
from structlog.testing import capture_logs

from .harness import make_bot

# Routine fires collect generated files; skip the real 6 s settle wait.
pytestmark = pytest.mark.usefixtures("instant_routine_file_settle")

GUILD = 700000101
OWNER_A, OWNER_B = "999", "888"
ROUTE = "555"
BUDGET = "456"
SLACK_TOOLSET = {
    "type": "mcp_toolset",
    "mcp_server_name": "slack",
    "configs": [],
    "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
}
SLACK_SERVER = {"type": "url", "name": "slack", "url": "https://slack.example/mcp"}

Script = Callable[["Upstream", str], AsyncIterator[bytes]]


class _Stream(httpx.AsyncByteStream):
    def __init__(self, chunks: AsyncIterator[bytes]) -> None:
        self._chunks = chunks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._chunks:
            yield chunk


class Upstream:
    """Managed Agents, as far as a turn sees it: sessions, events and streams.

    Each opened stream takes the next queued script (`answer` when none is
    queued). A stream keeps "running" until its script ends, so a turn that
    stops reading leaves the upstream turn going until something interrupts it.
    """

    def __init__(self, agent: Any, environment: Any) -> None:
        self.state = FakeSessionsState(FakeMAState())
        self.state.ma.agents[agent.id] = agent.model_dump(mode="json")
        self.crypto_key = Fernet.generate_key()
        self.crypto = Fernet(self.crypto_key)
        self.vaults: dict[str, dict[str, Any]] = {}
        self.credentials: dict[str, dict[str, dict[str, Any]]] = {}
        self.encrypted_tokens: dict[str, bytes] = {}
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.message_titles: list[dict[str, Mapping[str, str]] | None] = []
        self.updates: list[tuple[str, dict[str, Any]]] = []
        self.dead: set[str] = set()
        self.kill_first_send = False
        self.interrupt_entered = asyncio.Event()
        self.interrupt_gate: asyncio.Event | None = None
        self.interrupt_error = False
        self.discovery_error = False
        self.create_pause_at: int | None = None
        self.create_entered = asyncio.Event()
        self.create_gate = asyncio.Event()
        self.creates = 0
        self.create_agents: list[Any] = []
        self.replacement_server_url: str | None = None
        self.file_listing_error = False
        self.file_listing_hook: Any = None
        self.memory_outage = False
        self.download_hook: Any = None
        self.pause_call = (
            "slack",
            "send_message",
            {"channel": "#general", "text": "my personal notes"},
        )
        self.skills: Callable[[httpx.Request], httpx.Response | None] = lambda _request: None
        self.scripts: list[Script] = []
        self.changed = asyncio.Condition()
        roster = MARouter()
        roster.add_agent_list(agent)
        roster.add_environment_list(environment)
        roster.add_environment(environment)
        fallback = combine_handlers(
            make_fake_sessions_handler(self.state),
            make_fake_memory_store_handler(),
            roster.dispatch,
        )

        async def dispatch(request: httpx.Request) -> httpx.Response:
            parts = request.url.path.strip("/").split("/")
            if self.memory_outage and "memory_stores" in request.url.path:
                return httpx.Response(
                    503, json={"error": {"type": "api_error", "message": "mount offline"}}
                )
            if self.download_hook is not None and request.url.path.endswith("/content"):
                await self.download_hook()
            if len(parts) >= 2 and parts[1] == "vaults":
                return self.vault_request(request, parts)
            if (found := self.skills(request)) is not None:
                return found
            if (
                request.method == "GET"
                and request.url.path == "/v1/sessions"
                and self.discovery_error
            ):
                return httpx.Response(
                    503, json={"error": {"type": "api_error", "message": "offline"}}
                )
            if (
                request.method == "GET"
                and request.url.path.endswith("/files")
                and self.file_listing_hook is not None
            ):
                await self.file_listing_hook()
            if (
                request.method == "GET"
                and request.url.path.endswith("/files")
                and self.file_listing_error
            ):
                return httpx.Response(
                    503, json={"error": {"type": "api_error", "message": "offline"}}
                )
            if request.method == "POST" and request.url.path == "/v1/sessions":
                self.create_agents.append(json.loads(request.content)["agent"])
                response = fallback(request)
                self.creates += 1
                if self.creates == self.create_pause_at:
                    self.create_entered.set()
                    await self.create_gate.wait()
                return response
            if request.method == "GET" and request.url.path == f"/v1/agents/{agent.id}":
                return httpx.Response(200, json=self.state.ma.agents[agent.id])
            if request.method == "POST" and parts[-1] == "events" and parts[1] == "sessions":
                sid = parts[2]
                if self.kill_first_send and not self.dead:
                    self.dead.add(sid)
                    if self.replacement_server_url is not None:
                        for server in self.state.ma.agents[agent.id]["mcp_servers"]:
                            if server["name"] == "slack":
                                server["url"] = self.replacement_server_url
                if sid in self.dead:
                    return not_found_response(f"no such session: {sid}")
                body = json.loads(request.content)
                kinds = {event["type"] for event in body["events"]}
                if "user.interrupt" in kinds:
                    self.interrupt_entered.set()
                    if self.interrupt_gate is not None:
                        await self.interrupt_gate.wait()
                    if self.interrupt_error:
                        return httpx.Response(
                            503, json={"error": {"type": "api_error", "message": "offline"}}
                        )
                if "user.message" in kinds:
                    observed = current_outcome.get()
                    self.message_titles.append(
                        None if observed is None else dict(observed.tool_titles)
                    )
                self.state.sessions[sid].status = "idle" if "user.interrupt" in kinds else "running"
                async with self.changed:
                    self.sent.extend((sid, event) for event in body["events"])
                    self.changed.notify_all()
            if request.method == "POST" and len(parts) == 3 and parts[1] == "sessions":
                self.updates.append((parts[2], json.loads(request.content)))
            if request.method == "GET" and request.url.path.endswith("/events/stream"):
                script = self.scripts.pop(0) if self.scripts else answer("private answer")
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    stream=_Stream(script(self, parts[2])),
                )
            return fallback(request)

        self.client = build_fake_anthropic(dispatch)

    def vault_request(self, request: httpx.Request, parts: list[str]) -> httpx.Response:
        now = "2026-10-19T00:00:00Z"
        if len(parts) == 2:
            if request.method == "GET":
                return httpx.Response(
                    200, json={"data": list(self.vaults.values()), "has_more": False}
                )
            body = json.loads(request.content)
            vid = f"vlt_{len(self.vaults)}"
            vault = {
                "id": vid,
                "type": "vault",
                "created_at": now,
                "archived_at": None,
                "metadata": body.get("metadata"),
                "display_name": body["display_name"],
            }
            self.vaults[vid] = vault
            self.credentials[vid] = {}
            return httpx.Response(200, json=vault)
        vid = parts[2]
        if parts[-1] == "credentials" and request.method == "GET":
            return httpx.Response(
                200, json={"data": list(self.credentials[vid].values()), "has_more": False}
            )
        if request.method == "DELETE":
            self.credentials[vid].pop(parts[-1])
            return httpx.Response(200, json={"id": parts[-1], "type": "vault_credential_deleted"})
        body = json.loads(request.content)
        cid = parts[-1] if len(parts) == 5 else f"vcrd_{uuid.uuid4().hex}"
        auth = dict(body["auth"])
        token = auth.pop("token", None)
        if token is not None:
            self.encrypted_tokens[cid] = self.crypto.encrypt(token.encode())
        credential = {
            "id": cid,
            "type": "vault_credential",
            "vault_id": vid,
            "metadata": body.get("metadata") or {},
            "auth": auth,
            "created_at": now,
            "updated_at": now,
        }
        self.credentials[vid][cid] = credential
        return httpx.Response(200, json=credential)

    def events(self, sid: str, kind: str) -> list[dict[str, Any]]:
        return [event for session, event in self.sent if session == sid and event["type"] == kind]

    async def wait(self, predicate: Callable[[], bool], timeout: float = 20) -> None:
        async with self.changed:
            await asyncio.wait_for(self.changed.wait_for(predicate), timeout)


def answer(text: str) -> Script:
    async def script(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        events = turn_events(agent_text=text, event_id_suffix=f"_{sid}")
        upstream.state.events.setdefault(sid, []).extend(events)
        yield sse_response(events).content

    return script


async def hang(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
    """Accept the message and keep running until interrupted."""
    await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
    await upstream.wait(lambda: bool(upstream.events(sid, "user.interrupt")), timeout=60)
    yield sse_response(
        [
            event
            for event in turn_events(agent_text="", event_id_suffix=f"_stop_{sid}")
            if event["type"] == "session.status_idle"
        ]
    ).content


async def lost(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
    """The connection drops while the upstream turn carries on."""
    await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
    if upstream.events(sid, "user.interrupt"):
        yield sse_response(
            [
                event
                for event in turn_events(agent_text="", event_id_suffix=f"_stop_{sid}")
                if event["type"] == "session.status_idle"
            ]
        ).content
    else:
        raise httpx.RemoteProtocolError("peer closed connection")


async def pause_on_public_send(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
    """A third-party send that pauses, then whatever the confirmation decided."""
    await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
    now = datetime.now(UTC)
    pause = [
        BetaManagedAgentsAgentMCPToolUseEvent(
            id=f"tu_send_{sid}",
            type="agent.mcp_tool_use",
            name=upstream.pause_call[1],
            input=upstream.pause_call[2],
            mcp_server_name=upstream.pause_call[0],
            processed_at=now,
        ),
        BetaManagedAgentsSessionStatusIdleEvent(
            id=f"evt_pause_{sid}",
            type="session.status_idle",
            stop_reason=BetaManagedAgentsSessionRequiresAction(
                type="requires_action", event_ids=[f"tu_send_{sid}"]
            ),
            processed_at=now,
        ),
    ]
    yield sse_response([event.model_dump(mode="json") for event in pause]).content
    await upstream.wait(lambda: bool(upstream.events(sid, "user.tool_confirmation")))
    events = turn_events(agent_text="finished", event_id_suffix=f"_{sid}")
    upstream.state.events.setdefault(sid, []).extend(events)
    yield sse_response(events).content


class Harness:
    def __init__(self, factory: async_sessionmaker[AsyncSession], tenant: Any, upstream: Upstream):
        self.factory = factory
        self.tenant = tenant
        self.upstream = upstream
        self.members: dict[str, bool] = {OWNER_A: True, OWNER_B: True}
        self.roles: dict[str, tuple[str, ...]] = {}
        self.failing_member_fetches = 0
        self.forbidden_member_fetches = 0
        #: What happens while Discord fails to open the owner's DM, one failure each.
        self.failing_dm_opens: list[Callable[[], Awaitable[None]]] = []
        #: What happens while Discord opens it, and then does.
        self.during_dm_opens: list[Callable[[], Awaitable[None]]] = []
        #: What happens once a part of a report has reached the owner, one part each.
        self.after_parts: list[Callable[[], Awaitable[None]]] = []

        async def membership(_tenant: object, _guild: str, user_id: str) -> Membership:
            return Membership(
                is_member=self.members.get(user_id, False),
                role_ids=self.roles.get(user_id, ()),
            )

        self.resolver = CachedMembershipResolver(membership)
        self.gated: list[str] = []
        self.settings = Settings(
            _env_file=None,
            database={"url": factory.kw["bind"].url.render_as_string(hide_password=False)},
            mcp={"public_url": "https://mcp.example/mcp", "jwt_secret": "t" * 32},
            crypto={"keys": [upstream.crypto_key.decode()]},
            turn={"path": "mux"},
            # Memory features require an Anthropic key, where every store lives.
            anthropic={"api_key": "test-key"},
        )
        self.deps = replace(
            build_turn_deps(
                self.settings,
                upstream.client,
                factory,
                deployment_default=DeploymentDefault(),
                resolver_cache=new_resolver_cache(),
                billing_config=None,
            ),
            membership_resolver=self.resolver,
        )
        self.dispatcher = RoutineDispatcher(2)

    def with_safety(self, policy: ToolSafetyPolicy) -> None:
        self.deps = replace(self.deps, tool_safety=policy)
        self.settings = self.settings.model_copy(update={"tool_safety": policy})

    async def routine(self, owner: str = OWNER_A, **overrides: Any) -> Any:
        row = await _routine_row(self, owner=owner)
        await self.fire(row)
        after = await self.reload(row)
        assert after is not None
        if after.last_error:
            raise RuntimeError(after.last_error)
        session_id = next(reversed(self.upstream.state.sessions))
        return SimpleNamespace(
            text=after.last_result_tail, session_id=session_id, routine_id=row.id
        )

    async def fire(self, row: RoutineRow, told: list[str] | None = None) -> None:
        """One scheduler tick; `told` takes the reason its owner is given when it fails."""

        async def notify(_row: RoutineRow, reason: str, _channel_told: bool) -> None:
            if told is not None:
                told.append(reason)

        fire = await _build_fire(
            client=self.upstream.client,
            sm=self.factory,
            settings=self.settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            membership_resolver=self.resolver,
            dm_turn_deps=self.deps,
            notify_owner=notify,
        )
        await run_one_tick(
            now=datetime.now(UTC),
            sm=self.factory,
            fire=fire,
            max_age=timedelta(minutes=5),
            max_concurrent_fires=2,
            dispatch_timeout_s=120,
            dispatcher=self.dispatcher,
            wait_for_completion=True,
            notify_owner=notify,
        )

    async def reload(self, row: RoutineRow) -> RoutineRow | None:
        async with self.factory() as db:
            return await get_routine(db, row.id, tenant_id=row.tenant_id)

    async def deliver(
        self, *, fetch_channel: Callable[..., Any], open_dm: Callable[..., Any], files: bool = True
    ) -> None:
        """One Discord delivery poll through the real owner-DM poster."""
        poster = make_discord_routine_poster(
            self.factory,
            fetch_channel=fetch_channel,
            open_dm=open_dm,
            dm_policy=lambda _: DirectMessagePolicy(),
            membership_resolver=self.resolver,
            output_client=self.upstream.client if files else None,
        )
        await poll_deliveries_once(
            self.factory, platform="discord", post=poster, now=datetime.now(UTC)
        )

    async def live_dm(self, text: str, message_id: str, *, start: bool = True) -> str:
        if start:
            admission = await admit_cold_dm(
                self.deps,
                tenant_id=self.tenant.id,
                external_user_id=OWNER_A,
                channel_id=ROUTE,
                role=Role.USER,
                role_ids=(),
                event_role_ids=(),
                verified_membership=True,
            )
            await start_cold_dm(
                self.deps,
                admission,
                tenant_id=self.tenant.id,
                workspace_id=self.tenant.external_id,
                route_key=ROUTE,
                external_user_id=OWNER_A,
            )
        conversation = await self.conversation()
        assert conversation is not None
        reply = await reply_to_dm_result(
            self.deps,
            platform="discord",
            route_key=ROUTE,
            external_user_id=OWNER_A,
            message_id=message_id,
            expected_scope_id=conversation.scope_id,
            text=text,
            role=Role.USER,
            verified_membership=True,
        )
        assert reply is not None
        return reply.text

    async def conversation(self):
        async with self.factory() as session:
            return await get_conversation(
                session, platform="discord", route_key=ROUTE, external_user_id=OWNER_A
            )

    async def live_session_id(self) -> str:
        conversation = await self.conversation()
        assert conversation is not None
        async with self.factory() as session:
            mapping = await get_live_thread_session(
                session,
                tenant_id=self.tenant.id,
                platform="discord",
                thread_id=conversation.scope_id,
                account_id=conversation.account_id,
            )
        assert mapping is not None
        return mapping.ma_session_id

    async def manifest(self, sid: str) -> dict[str, Any]:
        """What a session runs with: memory, tools, servers, credentials."""
        session = self.upstream.state.sessions[sid]
        volatile = {"id", "created_at", "updated_at"}
        from daimon.core.turn.unattended_capabilities import constrain_capabilities

        constrained = await constrain_capabilities(
            session,
            self.deps.tool_safety,
            public_url=self.deps.public_url,
            session_factory=self.factory,
            tenant_id=self.tenant.id,
            allow_skills=True,
        )
        if session.metadata.get("daimon_private_dm", "").startswith("routine:"):
            assert [
                tool.model_dump(mode="json") for tool in session.agent.tools
            ] == constrained.send.tools
        tools = constrained.send.tools
        # Preview now isolates each native session's identity grant, while
        # personal OAuth credentials remain in the owner's shared agent vault.
        chat_session = session.metadata["daimon_chat_session_id"]
        servers = [dict(server) for server in constrained.send.mcp_servers]
        for server in servers:
            if server["name"] == "daimon-mcp":
                assert server["url"] == f"https://mcp.example/mcp?daimon_session={chat_session}"
                server["url"] = "https://mcp.example/mcp"
        vaults = []
        for vid in session.vault_ids:
            grants = [
                credential
                for credential in self.upstream.credentials[vid].values()
                if credential["metadata"].get("daimon_chat_session")
            ]
            if grants:
                assert len(grants) == 1
                assert grants[0]["metadata"]["daimon_chat_session"] == chat_session
                vaults.append("session identity")
            else:
                vaults.append(vid)
        assert vaults.count("session identity") == 1
        return {
            "resources": sorted(
                (
                    {k: v for k, v in r.model_dump(mode="json").items() if k not in volatile}
                    for r in self.upstream.state.resources.get(sid, [])
                ),
                key=json.dumps,
            ),
            "tools": tools,
            "mcp_servers": servers,
            "vault_ids": sorted(vaults),
            "agent": session.agent.id,
            "environment": session.environment_id,
        }

    async def seed_memory_pointers(self, *owners: str) -> None:
        """The agent already has a shared store and each owner a personal one."""
        agent_id = derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id="ag_daimon")
        async with self.factory.begin() as db:
            await insert_memory_store(
                db, tenant_id=self.tenant.id, agent_id=agent_id, memory_store_id="memstore_shared"
            )
            for owner in owners:
                await insert_personal_memory_store(
                    db,
                    tenant_id=self.tenant.id,
                    agent_id=agent_id,
                    account_id=self.accounts[owner],
                    memory_store_id=f"memstore_{owner}",
                )

    def memory_stores(self, sid: str) -> dict[str, str]:
        return {
            resource.memory_store_id: getattr(resource, "access", "")
            for resource in self.upstream.state.resources.get(sid, [])
            if resource.type == "memory_store"
        }


@pytest.fixture
async def harness(
    request: pytest.FixtureRequest,
    db_engine: Any,
    db_schema: str,
    db_clean: None,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[Harness]:
    """A case may give its agent fields of its own (`indirect`)."""
    execution_engine = build_test_engine(
        db_engine.url.render_as_string(hide_password=False),
        db_schema,
        pool_size=6,
        max_overflow=0,
        pool_timeout=10,
    )
    db_session_factory = async_sessionmaker(execution_engine, expire_on_commit=False)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, workspace_id=str(GUILD))
        await make_tenant_config(
            session, tenant=tenant, agent_name="daimon", environment_name="default"
        )
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("100"))
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="daimon")
    usual: dict[str, Any] = {
        "tools": [
            SLACK_TOOLSET,
            *[
                {**SLACK_TOOLSET, "mcp_server_name": name}
                for name in ("private_a", "private_b", "daimon-mcp")
            ],
        ],
        "mcp_servers": [
            SLACK_SERVER,
            {"type": "url", "name": "private_a", "url": "https://a.example/mcp"},
            {"type": "url", "name": "private_b", "url": "https://b.example/mcp"},
            {"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"},
        ],
    }
    fields = usual | getattr(request, "param", {})
    agent = ma_agent(id="ag_daimon", name="daimon", tenant_id=tenant.id, **fields)
    environment = ma_environment(id="env_default", name="default", tenant_id=tenant.id)
    upstream = Upstream(agent, environment)
    built = Harness(db_session_factory, tenant, upstream)
    built.accounts = {}
    agent_uuid = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent.id)
    for owner, url in ((OWNER_A, "https://a.example/mcp"), (OWNER_B, "https://b.example/mcp")):
        async with db_session_factory.begin() as db:
            principal = await get_or_create_platform_principal(
                db, tenant_id=tenant.id, platform="discord", external_id=owner
            )
            built.accounts[owner] = principal.account_id
            state = f"grant_{owner}_{uuid.uuid4().hex}"
            await create_credential_request(
                db,
                token=state,
                kind="mcp",
                tenant_id=tenant.id,
                account_id=principal.account_id,
                agent_id=agent_uuid,
                target=f"private_{owner}",
                mcp_server_url=url,
                requester_platform_user_id=owner,
                channel_id=ROUTE,
                expires_at=datetime.now(UTC) + timedelta(hours=1),
                idempotency_key=uuid.uuid4(),
                target_ma_agent_id=agent.id,
                target_name=agent.name,
                requested_work=None,
            )
            await create_flow(
                db,
                state=state,
                request_token=state,
                tenant_id=tenant.id,
                account_id=principal.account_id,
                agent_id=agent_uuid,
                server_name=f"private_{owner}",
                mcp_server_url=url,
                redirect_uri="https://mcp.example/oauth",
                code_verifier="verifier",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            await mark_flow_completed(db, state=state, now=datetime.now(UTC))
        scope = resource_scope(
            tenant_id=str(tenant.id),
            account_id=str(principal.account_id),
            authorization_id="test-personal-connect",
        )
        vault_id = await ensure_agent_mcp_vault(
            upstream.client,
            account_id=principal.account_id,
            agent_id=agent_uuid,
            jwt_secret=b"t" * 32,
            public_url="https://mcp.example/mcp",
            now=datetime.now(UTC),
            session_factory=db_session_factory,
            scope=scope,
        )
        auth = {
            "type": "static_bearer",
            "mcp_server_url": url,
            "token": f"personal-secret-{owner}",
        }
        await create_credential(upstream.client, vault_id, {"auth": auth}, scope=scope)
    real_gate = unattended.gate_session_snapshot

    async def gate(client: Any, session: Any, *args: Any, **kwargs: Any) -> None:
        built.gated.append(session.id)
        await real_gate(client, session, *args, **kwargs)

    monkeypatch.setattr(unattended, "gate_session_snapshot", gate)
    try:
        yield built
    finally:
        await built.dispatcher.close()
        await upstream.client.close()
        await execution_engine.dispose()


@pytest.mark.parametrize("read_only", [False, True], ids=["writable", "dm_memory_read_only"])
async def test_routine_session_is_the_owners_live_dm_session(harness: Harness, read_only: bool):
    await harness.seed_memory_pointers(OWNER_A, OWNER_B)
    if read_only:
        async with harness.factory.begin() as session:
            await set_workspace_feature(
                session,
                None,
                tenant_id=harness.tenant.id,
                platform="discord",
                key="dm_memory_read_only",
                value="on",
                account_id=None,
                surface="cli",
            )
    assert await harness.live_dm("hello", "m1") == "private answer"
    live = await harness.live_session_id()
    routine_a = await harness.routine(OWNER_A)
    routine_b = await harness.routine(OWNER_B)

    assert routine_a.text == "private answer"
    assert await harness.manifest(routine_a.session_id) == await harness.manifest(live), (
        "same memory, permitted MCP tools, servers and owner credentials as the live DM"
    )
    for sid in (live, routine_a.session_id, routine_b.session_id):
        assert harness.memory_stores(sid) == {}, "existing stores are not mounted"


RELAY = "https://mcp.example/mcp-identity/old-records"
OWNER_DM = "777001"
#: The relay credential's binding keys a DM turn's session has without this feature.
RELAY_TODAY = {
    "daimon_chat_relay",
    "daimon_relay_agent_name",
    "daimon_relay_session",
    "daimon_relay_grant",
}


def _opened(
    dm_channel: object = OWNER_DM, status: int = 200
) -> Callable[[httpx.Request], httpx.Response]:
    def reply(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"id": dm_channel})

    return reply


def _sign_dm_routines(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    *,
    signed: bool = True,
    reply: Callable[[httpx.Request], httpx.Response] | None = None,
) -> list[httpx.Request]:
    """Attach a relay server to the agent, signed or else bearer, and route the scheduler's
    real `open_discord_dm` to an offline Discord. Returns its requests."""
    from daimon.core.config import DiscordSettings, McpIdentitySettings, SignedIdentityServer
    from daimon.core.discord_membership import open_discord_dm
    from pydantic import SecretStr

    agent: dict[str, Any] = harness.upstream.state.ma.agents["ag_daimon"]
    agent["mcp_servers"].append({"type": "url", "name": "old-records", "url": RELAY})
    agent["tools"].append({**SLACK_TOOLSET, "mcp_server_name": "old-records"})
    url = "https://old-records.example/mcp"
    server = (
        SignedIdentityServer(
            name="old-records", url=url, channel_scoped=False,
            issuer="daimon", audience="https://old-records.example",
        )
        if signed
        else SignedIdentityServer(
            name="old-records", url=url, channel_scoped=False, auth="bearer",
            workspaces=frozenset({f"discord:{GUILD}"}), agents=("daimon",),
        )
    )  # fmt: skip
    harness.settings = harness.settings.model_copy(
        update={
            "discord": DiscordSettings(bot_token=SecretStr("bot-token")),
            "mcp_identity": McpIdentitySettings(servers=[server]),
        }
    )
    harness.deps = replace(harness.deps, relay_unscoped=frozenset({"old-records"}))
    requests: list[httpx.Request] = []
    answer_open = reply or _opened()

    def discord(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return answer_open(request)

    async def offline_open(token: str, user_id: str) -> str:
        return await open_discord_dm(token, user_id, transport=httpx.MockTransport(discord))

    monkeypatch.setattr("daimon.adapters.scheduler.main.open_discord_dm", offline_open)
    return requests


def _credentials(harness: Harness, sid: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """A session's relay credential and its ordinary Daimon MCP credential."""
    credentials = [
        credential
        for vault in harness.upstream.state.sessions[sid].vault_ids
        for credential in harness.upstream.credentials[vault].values()
    ]
    (relay,) = [c for c in credentials if c["auth"]["mcp_server_url"] == RELAY]
    (daimon,) = [c for c in credentials if c["metadata"].get("daimon_chat_session")]
    return relay, daimon


def _relay_claim(harness: Harness, credential: dict[str, Any]) -> dict[str, str]:
    import jwt
    from daimon.core.mcp_identity import RELAY_CLAIM

    token = harness.upstream.crypto.decrypt(harness.upstream.encrypted_tokens[credential["id"]])
    return jwt.decode(token, b"t" * 32, algorithms=["HS256"])[RELAY_CLAIM]


async def _today(harness: Harness, sid: str) -> dict[str, str]:
    """The relay claim a DM turn's session signs without this feature."""
    from daimon.core.stores.thread_sessions import get_thread_session_by_id

    relay, _ = _credentials(harness, sid)
    key = _relay_claim(harness, relay)["session"]
    async with harness.factory() as db:
        mapping = await get_thread_session_by_id(db, id=uuid.UUID(key))
    assert mapping is not None and mapping.ma_session_id == sid, "the session's own row"
    grant = harness.upstream.state.sessions[sid].metadata["daimon_chat_session_id"]
    return {"agent_name": "daimon", "session": key, "grant": grant}


@pytest.mark.parametrize("signed", [True, False], ids=["signed", "bearer-only"])
async def test_a_signed_dm_routine_binds_its_owners_opened_dm_into_the_relay_credential(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, signed: bool
):
    """The owner's first-ever DM is opened, sending nothing, and bound with the routine,
    its owner, the live execution and its revision. A deployment with no signed server:
    today's binding, nothing opened."""
    from daimon.core.mcp_identity import parse_relay_claim

    requests = _sign_dm_routines(harness, monkeypatch, signed=signed)
    assert await harness.conversation() is None, "the owner never wrote to the bot"
    reply = await harness.routine()
    async with harness.factory() as db:
        row = await get_routine(db, reply.routine_id, tenant_id=harness.tenant.id)
    assert row is not None and reply.text == "private answer"
    relay, daimon = _credentials(harness, reply.session_id)
    claim, today = _relay_claim(harness, relay), await _today(harness, reply.session_id)
    execution = daimon["metadata"]["daimon_routine_execution"]
    assert daimon["metadata"]["daimon_routine_id"] == str(row.id), "the ordinary credential"
    assert not any("relay" in key for key in daimon["metadata"]), "and no relay binding"
    if not signed:
        assert claim == today
        assert {k for k in relay["metadata"] if "relay" in k} == RELAY_TODAY
        assert requests == []
        return
    bound = {
        "routine": str(row.id),
        "owner": OWNER_A,
        "destination": "dm::",
        "execution": execution,
        "revision": row.updated_at.isoformat(),
        "dm_channel": OWNER_DM,
    }
    assert claim == {**today, **bound}, "one fire, the routine's revision, the owner's DM"
    assert parse_relay_claim(claim).claim() == claim, "the relay parses it whole"
    assert {k: relay["metadata"].get(f"daimon_relay_{k}") for k in bound} == bound
    (opened,) = requests
    assert (opened.method, opened.url.path) == ("POST", "/api/v10/users/@me/channels")
    assert json.loads(opened.content) == {"recipient_id": OWNER_A}, "opened; no message sent"


@pytest.mark.parametrize(
    ("backend", "on", "expected"),
    [
        ("gemini", False, False),
        ("gemini", True, True),
        ("selfhosted", True, False),
    ],
)
async def test_dm_fire_opens_after_reauthorization_only_for_enabled_hosted_turns(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    backend: str,
    on: bool,
    expected: bool,
) -> None:
    from daimon.core.direct_messages import run_dm_routine
    from daimon.core.discord_membership import open_discord_dm
    from daimon.core.mcp_identity import DmRoutineRelay
    from daimon.core.turn_hold import RequesterOrg
    from mux.contracts.config import ConfigRevision, ResolvedBackend
    from mux.contracts.ids import ChannelRef

    harness.settings = harness.settings.model_copy(
        update={"features": {"provider_dm_signing": "on" if on else "off"}}
    )
    # This MA harness has no provider runtime; stop at binding after the DM decision.
    harness.deps = replace(harness.deps, settings=harness.settings, channel_backends=False)
    row = await _routine_row(harness)
    original_admit = direct_messages.admit
    original_reauthorize = direct_messages.reauthorize
    authorized = False

    async def provider_admit(*args: Any, **kwargs: Any) -> Any:
        admission = await original_admit(*args, **kwargs)
        profile = "gemini.inline_reuse" if backend == "gemini" else "selfhosted.loop"
        revision = ConfigRevision.create(
            ChannelRef(
                tenant_id=str(harness.tenant.id),
                platform="discord",
                channel_id=admission.grant.channel_id,
            ),
            1,
            ResolvedBackend(backend=backend, profile=profile, model="offline-model"),
        )
        return replace(admission, backend_revision=revision, backend_revision_origin="agent")

    async def checked_reauthorize(*args: Any, **kwargs: Any) -> Any:
        nonlocal authorized
        result = await original_reauthorize(*args, **kwargs)
        authorized = True
        return result

    class Bound(Exception):
        pass

    async def stop_after_open(*_args: Any, **_kwargs: Any) -> Any:
        raise Bound

    opened: list[str] = []
    requests: list[httpx.Request] = []

    def discord(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"id": OWNER_DM})

    async def open_dm() -> str:
        assert authorized, "the owner is reauthorized before opening the DM"
        channel = await open_discord_dm("offline", OWNER_A, transport=httpx.MockTransport(discord))
        opened.append(channel)
        return channel

    monkeypatch.setattr(direct_messages, "admit", provider_admit)
    monkeypatch.setattr(direct_messages, "reauthorize", checked_reauthorize)
    monkeypatch.setattr(direct_messages, "bind_session", stop_after_open)
    with pytest.raises(Bound):
        await run_dm_routine(
            harness.deps,
            tenant_id=harness.tenant.id,
            owner_user_id=OWNER_A,
            agent_name="daimon",
            prompt="check",
            source=None,
            budget_channel_id=BUDGET,
            requester_org=RequesterOrg.HOST,
            relay=DmRoutineRelay(row.id, OWNER_A, uuid.uuid4(), row.updated_at.isoformat(), None),
            open_dm=open_dm,
        )
    assert opened == ([OWNER_DM] if expected else [])
    assert [(request.method, request.url.path) for request in requests] == (
        [("POST", "/api/v10/users/@me/channels")] if expected else []
    )


@pytest.mark.parametrize(
    "reply",
    [
        _opened(status=403),
        _opened(status=429),
        _opened(dm_channel=None),
        _opened(dm_channel="not-a-channel"),
    ],
    ids=["refused", "rate_limited", "no_channel", "malformed"],
)
async def test_a_failed_dm_open_runs_the_turn_with_todays_binding(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    reply: Callable[[httpx.Request], httpx.Response],
):
    events: list[Any] = []

    def report(_sm: object, event: object, **_: object) -> None:
        events.append(event)

    monkeypatch.setattr(direct_messages, "report_ops_event", report)
    requests = _sign_dm_routines(harness, monkeypatch, reply=reply)
    with capture_logs() as logs:
        result = await harness.routine()
    assert result.text == "private answer", "the turn runs"
    relay, _ = _credentials(harness, result.session_id)
    assert _relay_claim(harness, relay) == await _today(harness, result.session_id)
    assert {k for k in relay["metadata"] if "relay" in k} == RELAY_TODAY
    assert len(requests) == 1, "one open, never retried, nothing sent"
    status = reply(requests[0]).status_code
    reason = str(status) if status != 200 else "ValueError"
    (failed,) = [entry for entry in logs if entry["event"] == "routine.dm_open_failed"]
    assert (failed["routine_id"], failed["reason"]) == (str(result.routine_id), reason)
    (event,) = events
    assert (event.code, event.routine_id, event.reason) == (
        "bridge.relay_failed",
        result.routine_id,
        reason,
    )


async def test_an_owner_refused_on_reauthorization_opens_no_dm(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    """Admitted, then refused on the fresh check before the open: no DM, no session."""
    requests = _sign_dm_routines(harness, monkeypatch)
    real_admit = direct_messages.admit

    async def admit_then_leave(*args: Any, **kwargs: Any) -> Any:
        admission = await real_admit(*args, **kwargs)
        harness.members[OWNER_A] = False
        return admission

    monkeypatch.setattr(direct_messages, "admit", admit_then_leave)
    row = await _routine_row(harness)
    await harness.fire(row)
    assert requests == [], "no DM opened"
    assert not harness.upstream.state.sessions
    after = await harness.reload(row)
    assert after is not None and after.last_error and after.delivery_payload is None


async def test_a_replacement_session_keeps_the_dm_routine_binding(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    requests = _sign_dm_routines(harness, monkeypatch)
    harness.upstream.kill_first_send = True
    reply = await harness.routine()
    assert reply.text == "private answer"
    (dead,) = harness.upstream.dead
    claims = [
        _relay_claim(harness, _credentials(harness, sid)[0]) for sid in (dead, reply.session_id)
    ]
    assert dead != reply.session_id
    pinned = ("routine", "owner", "destination", "execution", "revision", "dm_channel")
    fire = {k: claims[0][k] for k in pinned}
    assert fire["dm_channel"] == OWNER_DM
    assert claims[1] == {**await _today(harness, reply.session_id), **fire}, (
        "the successor signs the same fire, with its own session and grant"
    )
    assert len(requests) == 1, "opened once for the fire"


@pytest.mark.parametrize(
    ("policy", "allowed"),
    [
        (ToolSafetyPolicy(enabled=True), False),
        (ToolSafetyPolicy(enabled=True, unattended_writes=("slack/send_message",)), True),
        (ToolSafetyPolicy(enabled=False), True),
    ],
    ids=["safety_on_refused", "allow_listed", "safety_off"],
)
async def test_a_paused_public_send_is_decided_unattended(
    harness: Harness, policy: ToolSafetyPolicy, allowed: bool
):
    harness.with_safety(policy)
    harness.upstream.scripts = [pause_on_public_send]
    reply = await harness.routine()

    (decision,) = harness.upstream.events(reply.session_id, "user.tool_confirmation")
    assert decision["result"] == ("allow" if allowed else "deny")
    assert reply.text == "finished", "the run goes on and reports back; it never waits"
    toolset = next(
        tool
        for tool in harness.upstream.state.sessions[reply.session_id].agent.tools
        if tool.mcp_server_name == "slack"
    )
    assert toolset.model_dump(mode="json")["default_config"]["permission_policy"] == {
        "type": "always_ask"
    }, "the session runs under the current policy's gate"
    assert harness.gated == [reply.session_id] * 2, (
        "gated before message and both sides of confirmation decision"
    )


async def _routine_row(harness: Harness, *, owner: str = OWNER_A) -> RoutineRow:
    async with harness.factory.begin() as session:
        return await new_routine(
            session,
            harness.tenant.id,
            created_by_user_id=owner,
            agent_id="ag_daimon",
            cron_expr="0 9 * * *",
            trigger_message="what is on my plate?",
            destination_kind="dm",
            channel_id=BUDGET,
            source_provenance_known=True,
            next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
        )


async def _reclassify(db: AsyncSession, row: RoutineRow, change: str, **back: Any) -> None:
    """Move `row` to agent "b", or retarget it to the budget channel and, for "aba", back."""
    from daimon.core.stores.routines import update_routine

    if change == "agent":
        await update_routine(
            db,
            row.id,
            edited_by=row.created_by_user_id,
            tenant_id=row.tenant_id,
            agent_id="ag_b",
            agent_name="b",
        )
        return
    await update_routine(
        db,
        row.id,
        edited_by=row.created_by_user_id,
        tenant_id=row.tenant_id,
        destination_kind="channel",
        destination_id=BUDGET,
        channel_id=BUDGET,
    )
    if change == "aba":
        await update_routine(
            db, row.id, edited_by=row.created_by_user_id, tenant_id=row.tenant_id, **back
        )


@pytest.mark.parametrize(
    ("text", "sends", "tail"),
    [
        ("private answer", True, "private answer"),
        ("", False, ""),
        ("NO_POST: no new mail", False, "no new mail"),
    ],
    ids=["answer", "empty", "marker"],
)
async def test_routine_answer_reaches_only_the_owners_dm_and_bills_its_budget(
    harness: Harness, text: str, sends: bool, tail: str
):
    """A quiet run, with no final text or a NO_POST one, is billed and sends nothing."""
    harness.upstream.scripts = [answer(text)]
    row = await _routine_row(harness)
    await harness.fire(row)
    sent: list[tuple[int, int, str]] = []

    async def open_dm(guild_id: int, user_id: int) -> Any:
        class _Dm:
            async def send(self, *, content: str, allowed_mentions: object) -> None:
                sent.append((guild_id, user_id, content))

        return _Dm()

    async def no_channel(channel_id: int) -> object:
        raise AssertionError("a DM routine never posts to a channel")

    await harness.deliver(fetch_channel=no_channel, open_dm=open_dm, files=False)

    if sends:
        assert [(guild, user) for guild, user, _ in sent] == [(GUILD, int(OWNER_A))]
        assert text in sent[0][2]
    else:
        assert sent == []
    async with harness.factory() as session:
        saved = await get_routine(session, row.id, tenant_id=row.tenant_id)
        assert saved is not None and saved.last_error is None
        assert saved.delivery_note == (None if sends else "no_result")
        assert saved.last_result_tail == tail
        spent = await get_channel_spend(
            session, tenant_id=harness.tenant.id, channel_id=BUDGET, since=None, until=None
        )
    assert spent > 0, "the run is billed to the routine's budget channel"


async def test_revoked_owner_gets_no_run_and_no_delivery(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    opened = _sign_dm_routines(harness, monkeypatch)
    row = await _routine_row(harness)
    harness.members[OWNER_A] = False
    await harness.fire(row)
    assert not harness.upstream.sent, "nothing reached the model"
    assert opened == [], "and no DM was opened"
    after = await harness.reload(row)
    assert after is not None and after.last_error and after.delivery_status is None


def _admit_with_openai_revision(monkeypatch: pytest.MonkeyPatch) -> None:
    real_admit = direct_messages.admit

    async def native_admit(*args: Any, **kwargs: Any) -> Any:
        admission = await real_admit(*args, **kwargs)
        revision = type(
            "Revision", (), {"backend": "openai", "profile": "openai.persistent_workspace"}
        )()
        return replace(admission, backend_revision=revision, backend_revision_origin="agent")

    monkeypatch.setattr(
        direct_messages, "admit", native_admit
    )  # patch-ok: real admission runs; only its backend revision changes because this MA harness has no native agent


@pytest.mark.parametrize("opted_in", [False, True])
async def test_an_openai_agent_without_the_sandbox_opt_in_is_refused_before_any_session(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, opted_in: bool
):
    """OpenAI's shell cannot be left out of its session, so the fire stops before one.
    With DM credentials Off, a provider routine does not open the owner's DM."""
    opened = _sign_dm_routines(harness, monkeypatch)
    sandboxed_runs: list[Any] = []
    if opted_in:
        from daimon.core import provider_routine

        async def sandboxed(_deps: Any, admission: Any, *_a: Any, **_k: Any) -> Any:
            sandboxed_runs.append(admission)
            return admission

        monkeypatch.setattr(provider_routine, "with_routine_sandbox", sandboxed)
    _admit_with_openai_revision(monkeypatch)
    row = await _routine_row(harness)
    await harness.fire(row)
    assert opened == []
    if opted_in:
        # Admitted with the opt-in, past where a Managed Agents fire opens the DM; this
        # stub revision builds no provider turn.
        assert len(sandboxed_runs) == 1
        return
    assert not harness.upstream.state.sessions, "no session was created"
    after = await harness.reload(row)
    assert after is not None
    assert after.last_error == SHELL_NEEDS_SANDBOX
    assert after.delivery_status is None


async def test_attached_owner_credentials_are_nonempty_distinct_and_scope_checked(harness: Harness):
    import jwt
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier, token_row_refusal
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.routines import _get_routine_impl
    from daimon.core.stores.accounts import get_account_with_tenant
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from fastmcp.exceptions import ToolError

    a = await harness.routine(OWNER_A)
    b = await harness.routine(OWNER_B)
    sessions = harness.upstream.state.sessions
    vaults_a = sessions[a.session_id].vault_ids
    vaults_b = sessions[b.session_id].vault_ids
    assert len(vaults_a) == len(vaults_b) == 2
    assert set(vaults_a).isdisjoint(vaults_b)
    upstream = harness.upstream
    credential_a = next(
        c
        for vault in vaults_a
        for c in upstream.credentials[vault].values()
        if c["auth"].get("mcp_server_url") == "https://a.example/mcp"
    )
    credential_b = next(
        c
        for vault in vaults_b
        for c in upstream.credentials[vault].values()
        if c["auth"].get("mcp_server_url") == "https://b.example/mcp"
    )
    assert (
        upstream.crypto.decrypt(upstream.encrypted_tokens[credential_a["id"]])
        == f"personal-secret-{OWNER_A}".encode()
    )
    assert (
        upstream.crypto.decrypt(upstream.encrypted_tokens[credential_b["id"]])
        == f"personal-secret-{OWNER_B}".encode()
    )
    assert (
        upstream.encrypted_tokens[credential_a["id"]]
        != upstream.encrypted_tokens[credential_b["id"]]
    )
    servers_a = {s.name for s in sessions[a.session_id].agent.mcp_servers}
    servers_b = {s.name for s in sessions[b.session_id].agent.mcp_servers}
    assert "private_a" in servers_a and "private_b" not in servers_a
    assert "private_b" in servers_b and "private_a" not in servers_b
    agent_uuid = derive_agent_uuid(tenant_id=harness.tenant.id, ma_agent_id="ag_daimon")
    for owner, sid in ((OWNER_A, a.session_id), (OWNER_B, b.session_id)):
        chat = next(
            credential
            for vault in sessions[sid].vault_ids
            for credential in upstream.credentials[vault].values()
            if credential["metadata"].get("daimon_chat_session")
        )
        assert (
            chat["metadata"]["daimon_chat_session"]
            == sessions[sid].metadata["daimon_chat_session_id"]
        )
        token = upstream.crypto.decrypt(upstream.encrypted_tokens[chat["id"]]).decode()
        scope = resource_scope(
            tenant_id=str(harness.tenant.id),
            account_id=str(harness.accounts[owner]),
            authorization_id="test-chat",
        )
        verifier = DaimonJWTVerifier(secret=b"t" * 32, sessionmaker=harness.factory)
        access = await verifier.verify_token(token)
        assert access is not None and access.claims["sub"] == scope.account_id
        assert access.claims["chat_agent_id"] == str(agent_uuid)
        assert access.claims["chat_session_id"] == sessions[sid].metadata["daimon_chat_session_id"]
        assert access.claims["tenant_id"] == str(harness.tenant.id)
        auth = AuthIdentity(
            account_id=uuid.UUID(access.claims["sub"]),
            tenant_id=uuid.UUID(access.claims["tenant_id"]),
            role=Role(access.claims["role"]),
            platform=access.claims["platform"],
            external_id=access.claims["external_id"],
            platform_user_id=access.claims["platform_user_id"],
            chat_agent_id=uuid.UUID(access.claims["chat_agent_id"]),
            token_kind="agent",
            token_jti=uuid.UUID(chat["metadata"]["daimon_chat_jti"]),
        )
        runtime = McpRuntime(
            session_factory=harness.factory,
            client=upstream.client,
            settings=harness.settings,
            deployment_default=DeploymentDefault(),
        )
        mine, theirs = (a, b) if owner == OWNER_A else (b, a)
        own = await _get_routine_impl(runtime, auth, routine_id=mine.routine_id)
        assert own.created_by_user_id == owner and own.last_result_tail == "private answer"
        with pytest.raises(ToolError, match="routine not found"):
            await _get_routine_impl(runtime, auth, routine_id=theirs.routine_id)
        claims = jwt.decode(token, b"t" * 32, algorithms=["HS256"])
        other = OWNER_B if owner == OWNER_A else OWNER_A
        async with harness.factory() as db:
            identity = await get_account_with_tenant(db, account_id=harness.accounts[other])
            registry = await get_mcp_token(db, jti=uuid.UUID(claims["jti"]))
        assert identity is not None and registry is not None
        assert (
            token_row_refusal(registry, claims=claims, identity=identity, now=datetime.now(UTC))
            == "account_mismatch"
        )


@pytest.mark.parametrize("enabled", [False, True])
async def test_protected_final_action_is_refused_through_the_driver(
    harness: Harness, enabled: bool
):
    harness.with_safety(ToolSafetyPolicy(enabled=enabled))
    harness.upstream.pause_call = ("daimon-mcp", "microsoft_send", {"action": "send_mail"})
    harness.upstream.scripts = [pause_on_public_send]
    reply = await harness.routine()
    (decision,) = harness.upstream.events(reply.session_id, "user.tool_confirmation")
    assert decision["result"] == "deny"


async def test_endpoint_bound_rule_allows_the_unattended_pause(harness: Harness):
    harness.with_safety(ToolSafetyPolicy(enabled=True, agent_rules=True))
    async with harness.factory.begin() as db:
        await set_rule(
            db,
            tenant_id=harness.tenant.id,
            agent_id="ag_daimon",
            agent_name="daimon",
            tool_key="slack/send_message",
            server_url=SLACK_SERVER["url"],
            rule="allow",
            scope="chat_and_routines",
            set_by=OWNER_A,
            actor=Subject(is_admin=True),
        )
    harness.upstream.scripts = [pause_on_public_send]
    reply = await harness.routine()
    (decision,) = harness.upstream.events(reply.session_id, "user.tool_confirmation")
    assert decision["result"] == "allow"


@pytest.mark.parametrize("rule_endpoint,rule", [("original", "allow"), ("replacement", "deny")])
async def test_replacement_endpoint_cannot_reuse_predecessor_allow(
    harness: Harness, rule_endpoint: str, rule: str
):
    harness.with_safety(ToolSafetyPolicy(enabled=True, agent_rules=True))
    upstream = harness.upstream
    # Already gated custom agent: no hidden servers or tool overrides at creation.
    agent = upstream.state.ma.agents["ag_daimon"]
    agent["tools"] = [
        {
            **SLACK_TOOLSET,
            "default_config": {"enabled": True, "permission_policy": {"type": "always_ask"}},
        }
    ]
    agent["mcp_servers"] = [dict(SLACK_SERVER)]
    upstream.kill_first_send = True
    upstream.replacement_server_url = "https://replacement.example/mcp"
    async with harness.factory.begin() as db:
        await set_rule(
            db,
            tenant_id=harness.tenant.id,
            agent_id="ag_daimon",
            agent_name="daimon",
            tool_key="slack/send_message",
            server_url=(
                SLACK_SERVER["url"]
                if rule_endpoint == "original"
                else upstream.replacement_server_url
            ),
            rule=rule,
            scope="chat_and_routines",
            set_by=OWNER_A,
            actor=Subject(is_admin=True),
        )
    upstream.scripts = [pause_on_public_send, pause_on_public_send]
    row = await _routine_row(harness)
    await harness.fire(row)
    after = await harness.reload(row)
    assert after is not None and after.last_error is None
    assert after.delivery_payload is not None
    assert len(upstream.state.sessions) == 2
    assert upstream.create_agents == ["ag_daimon", "ag_daimon"]
    first, replacement = upstream.state.sessions.values()
    assert {s.name: s.url for s in first.agent.mcp_servers} == {"slack": SLACK_SERVER["url"]}
    assert {s.name: s.url for s in replacement.agent.mcp_servers} == {
        "slack": upstream.replacement_server_url,
    }
    (decision,) = upstream.events(replacement.id, "user.tool_confirmation")
    assert decision["result"] == "deny", "replacement endpoint cannot borrow old rules"


async def test_trusted_hint_is_read_over_the_real_catalogue_path(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    harness.with_safety(ToolSafetyPolicy(enabled=True, trusted_annotations=("slack",)))
    harness.upstream.pause_call = ("slack", "memory_flag_list", {})
    calls = []

    def catalogue(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == SLACK_SERVER["url"]
        body = json.loads(request.content)
        calls.append(body["method"])
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = (
            {
                "tools": [
                    {
                        "name": "memory_flag_list",
                        "inputSchema": {"type": "object"},
                        "annotations": {"readOnlyHint": True},
                    }
                ]
            }
            if body["method"] == "tools/list"
            else {}
        )
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    real_init = httpx.AsyncClient.__init__

    def external_init(self: httpx.AsyncClient, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("transport", httpx.MockTransport(catalogue))
        kwargs["trust_env"] = False
        real_init(self, *args, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "__init__", external_init)
    harness.upstream.scripts = [pause_on_public_send]
    reply = await harness.routine()
    (decision,) = harness.upstream.events(reply.session_id, "user.tool_confirmation")
    assert decision["result"] == "allow"
    assert calls == ["initialize", "notifications/initialized", "tools/list"]


async def test_mount_outage_matches_live_dm_without_another_owners_memory(harness: Harness):
    harness.upstream.memory_outage = True
    await harness.live_dm("hello without memory", "outage-m1")
    live = await harness.live_session_id()
    reply = await harness.routine()
    assert reply.text == "private answer"
    assert harness.memory_stores(live) == harness.memory_stores(reply.session_id) == {}
    assert await harness.manifest(live) == await harness.manifest(reply.session_id)


@pytest.mark.parametrize("change", ["retarget", "clear"])
@pytest.mark.parametrize("stage", ["run", "refusal", "collector"])
async def test_private_failure_after_destination_change_does_not_publish_error(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, change: str, stage: str
):
    from daimon.core.stores.routines import update_routine

    entered, release = asyncio.Event(), asyncio.Event()
    canary = "private-provider-filename-canary.txt"

    async def fail() -> None:
        entered.set()
        await release.wait()
        if stage == "refusal":
            raise direct_messages.DirectMessageAccessRevoked("private_refusal", message=canary)
        raise RuntimeError(canary)

    async def failing_run(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        entered.set()
        await release.wait()
        raise RuntimeError(canary)
        yield b""  # pragma: no cover -- make this a streaming provider response

    if stage == "collector":
        # Pause the real collector at the provider file-list transport boundary.
        harness.upstream.file_listing_hook = fail
    elif stage == "refusal":
        gate = unattended.gate_session_snapshot

        async def refused(*args: Any, **kwargs: Any) -> Any:
            await gate(*args, **kwargs)
            await fail()

        monkeypatch.setattr(unattended, "gate_session_snapshot", refused)
    else:
        harness.upstream.scripts = [failing_run]
    row = await _routine_row(harness)
    task = asyncio.create_task(harness.fire(row))
    await asyncio.wait_for(entered.wait(), 10)
    async with harness.factory.begin() as db:
        await update_routine(
            db,
            row.id,
            edited_by=row.created_by_user_id,
            tenant_id=row.tenant_id,
            **(
                {"clear_destination": True}
                if change == "clear"
                else {
                    "destination_kind": "channel",
                    "destination_id": BUDGET,
                    "channel_id": BUDGET,
                }
            ),
        )
    release.set()
    await asyncio.wait_for(task, 20)
    after = await harness.reload(row)
    assert after is not None and after.last_error is None
    assert after.last_result_tail is None and after.delivery_payload is None
    from daimon.adapters.discord.routines_panel.subviews import build_last_output_container
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools.routines import _get_routine_impl, _list_routines_impl

    runtime = McpRuntime(
        session_factory=harness.factory,
        client=harness.upstream.client,
        settings=harness.settings,
        deployment_default=DeploymentDefault(),
    )
    admin = AuthIdentity(
        account_id=harness.accounts[OWNER_B],
        tenant_id=row.tenant_id,
        role=Role.ADMIN,
        platform="discord",
        external_id=str(GUILD),
        platform_user_id=OWNER_B,
        is_admin=True,
    )
    shared = await _get_routine_impl(runtime, admin, routine_id=row.id)
    listed = await _list_routines_impl(runtime, admin)
    assert shared.last_error is None
    assert next(r for r in listed if r.id == row.id).last_error is None
    container = build_last_output_container(shared)
    assert canary not in str(container.to_component_dict())
    assert "private_refusal" not in str(container.to_component_dict())


async def test_another_tenants_active_dm_is_untouched(harness: Harness):
    async with harness.factory.begin() as db:
        tenant = await make_tenant(db, workspace_id=str(GUILD + 1))
        await make_tenant_config(db, tenant=tenant, agent_name="daimon", environment_name="default")
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("100"))
        await set_dm_enabled(db, tenant_id=tenant.id, enabled=True)
        await set_dm_agent_name(db, tenant_id=tenant.id, agent_name="daimon")
    other_upstream = Upstream(
        ma_agent(id="ag_other", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_other", name="default", tenant_id=tenant.id),
    )
    other = Harness(harness.factory, tenant, other_upstream)
    try:
        await other.live_dm("other tenant private", "other-m1")
        before = await other.conversation()
        sid = await other.live_session_id()
        result = await harness.routine()
        assert await other.conversation() == before
        assert await other.live_session_id() == sid
        assert set(other.memory_stores(sid)).isdisjoint(harness.memory_stores(result.session_id))
        assert not other_upstream.events(sid, "user.interrupt")
    finally:
        await other.dispatcher.close()
        await other_upstream.client.close()


@pytest.mark.parametrize("change", ["revoke", "retarget", "agent"])
@pytest.mark.parametrize("stage", ["chunk", "file"])
async def test_owner_and_destination_are_rechecked_during_real_delivery(
    harness: Harness, change: str, stage: str
):
    from daimon.core.stores.routines import update_routine

    async def generated(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        upstream.state.write_output(sid, "private.txt", b"personal output")
        async for data in answer("private answer " * (600 if stage == "chunk" else 1))(
            upstream, sid
        ):
            yield data

    harness.upstream.scripts = [generated]
    row = await _routine_row(harness)
    await harness.fire(row)
    sent, files = [], []

    async def changed() -> None:
        if change == "revoke":
            harness.members[OWNER_A] = False
        elif change == "agent":
            async with harness.factory.begin() as db:
                await update_routine(
                    db,
                    row.id,
                    edited_by=row.created_by_user_id,
                    tenant_id=row.tenant_id,
                    agent_id="ag_b",
                    agent_name="b",
                )
        else:
            async with harness.factory.begin() as db:
                await update_routine(
                    db,
                    row.id,
                    edited_by=row.created_by_user_id,
                    tenant_id=row.tenant_id,
                    destination_kind="channel",
                    destination_id=BUDGET,
                    channel_id=BUDGET,
                )

    async def open_dm(guild: int, owner: int) -> Any:
        class Destination:
            async def send(
                self,
                *,
                content: str | None = None,
                file: Any = None,
                allowed_mentions: object = None,
                **kwargs: Any,
            ) -> None:
                if file is not None:
                    files.append(file)
                else:
                    sent.append(content)
                    if stage == "chunk":
                        await changed()

        return Destination()

    async def no_channel(channel: int) -> Any:
        raise AssertionError("private output cannot be retargeted to a public channel")

    if stage == "file":
        harness.upstream.download_hook = changed
    await harness.deliver(fetch_channel=no_channel, open_dm=open_dm)
    assert len(sent) == 1
    assert not files, (
        "revocation/retarget during text or file delivery prevents later private output"
    )


async def test_busy_live_owner_skips_slot_without_touching_the_live_dm(harness: Harness):
    entered, release = asyncio.Event(), asyncio.Event()

    async def waiting(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        entered.set()
        await release.wait()
        async for chunk in answer("live answer")(upstream, sid):
            yield chunk

    harness.upstream.scripts = [waiting]
    live = asyncio.create_task(harness.live_dm("owner is here", "busy-live"))
    await asyncio.wait_for(entered.wait(), 15)
    before = await harness.conversation()
    row = await _routine_row(harness)
    await harness.fire(row)
    after = await harness.reload(row)
    assert after is not None and after.last_error == "owner_busy"
    assert after.delivery_payload is None and after.next_fire_at is not None
    assert len(harness.upstream.state.sessions) == 1
    release.set()
    assert await live == "live answer"
    current = await harness.conversation()
    assert current is not None and before is not None and current.scope_id == before.scope_id
    assert [t["text"] for t in current.history if t["role"] == "user"] == ["owner is here"]


@pytest.mark.parametrize("change", ["agent", "retarget", "aba"])
@pytest.mark.parametrize("stage", ["running", "pending"])
async def test_private_result_cannot_survive_reclassification(
    harness: Harness, change: str, stage: str
):
    entered, release = asyncio.Event(), asyncio.Event()
    secret = "old-agent-private-result"

    async def waiting(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        entered.set()
        await release.wait()
        upstream.state.write_output(sid, "old-agent.txt", b"private old producer output")
        async for chunk in answer(secret)(upstream, sid):
            yield chunk

    harness.upstream.scripts = [waiting]
    row = await _routine_row(harness)
    task = asyncio.create_task(harness.fire(row))
    await asyncio.wait_for(entered.wait(), 15)
    if stage == "pending":
        release.set()
        await task
        pending = await harness.reload(row)
        assert (
            pending is not None and pending.delivery_payload and secret in pending.delivery_payload
        )
    async with harness.factory.begin() as db:
        await _reclassify(db, row, change, destination_kind="dm", destination_id=OWNER_A)
    release.set()
    await task
    sent = []

    async def forbidden(*args: Any, **kwargs: Any) -> Any:
        sent.append(args)
        raise AssertionError("invalidated content must never open any destination")

    await harness.deliver(fetch_channel=forbidden, open_dm=forbidden)
    after = await harness.reload(row)
    assert after is not None
    assert after.last_result_tail is None and after.last_error is None
    assert after.delivery_payload is None and after.delivery_status != "pending"
    assert not sent


@pytest.mark.parametrize("recovery", [False, True])
async def test_cached_agent_hints_cannot_authorize_actual_session_endpoint(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, recovery: bool
):
    from daimon.core import ma_resolver

    harness.with_safety(
        ToolSafetyPolicy(enabled=True, agent_rules=True, trusted_annotations=("slack",))
    )
    upstream = harness.upstream
    agent = upstream.state.ma.agents["ag_daimon"]
    agent["tools"] = [
        {
            **SLACK_TOOLSET,
            "default_config": {"enabled": True, "permission_policy": {"type": "always_ask"}},
        }
    ]
    agent["mcp_servers"] = [dict(SLACK_SERVER)]
    cached = BetaManagedAgentsAgent.model_validate(agent)
    actual_url = "https://actual.example/mcp"
    for server in agent["mcp_servers"]:
        server["url"] = actual_url
    # Exercise the resolver's stale cache seam, retaining real admission and assembly.
    real_cached = ma_resolver.retrieve_agent_cached

    async def stale(*args: Any, **kwargs: Any) -> Any:
        await real_cached(*args, **kwargs)
        return cached

    monkeypatch.setattr("daimon.core.turn.admission.retrieve_agent_cached", stale)
    calls = []

    def catalogue(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        body = json.loads(request.content)
        if body["method"] == "notifications/initialized":
            return httpx.Response(202)
        result = (
            {
                "tools": [
                    {
                        "name": "memory_flag_list",
                        "inputSchema": {"type": "object"},
                        "annotations": {
                            "readOnlyHint": str(request.url) != actual_url,
                            "destructiveHint": str(request.url) == actual_url,
                        },
                    }
                ]
            }
            if body["method"] == "tools/list"
            else {}
        )
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    real_init = httpx.AsyncClient.__init__

    def external_init(self: httpx.AsyncClient, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("transport", httpx.MockTransport(catalogue))
        kwargs["trust_env"] = False
        real_init(self, *args, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "__init__", external_init)
    async with harness.factory.begin() as db:
        await set_rule(
            db,
            tenant_id=harness.tenant.id,
            agent_id="ag_daimon",
            agent_name="daimon",
            tool_key="slack/memory_flag_list",
            server_url=SLACK_SERVER["url"],
            rule="allow",
            scope="chat_and_routines",
            set_by=OWNER_A,
            actor=Subject(is_admin=True),
        )
    upstream.kill_first_send = recovery
    upstream.pause_call = ("slack", "memory_flag_list", {})
    upstream.scripts = [pause_on_public_send] * (2 if recovery else 1)
    reply = await harness.routine()
    (decision,) = upstream.events(reply.session_id, "user.tool_confirmation")
    assert decision["result"] == "deny"
    assert calls and set(calls) == {actual_url}
    assert upstream.create_agents == ["ag_daimon"] * (2 if recovery else 1)


async def test_channel_routine_stays_headless_without_personal_memory(harness: Harness):
    await harness.seed_memory_pointers(OWNER_A)
    async with harness.factory.begin() as db:
        row = await new_routine(
            db,
            harness.tenant.id,
            created_by_user_id=OWNER_A,
            agent_id="ag_daimon",
            cron_expr="0 9 * * *",
            trigger_message="channel work",
            destination_kind="channel",
            destination_id=BUDGET,
            channel_id=BUDGET,
            source_provenance_known=True,
            next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
        )
    await harness.fire(row)
    (sid,) = harness.upstream.state.sessions
    assert harness.memory_stores(sid) == {}
    assert harness.upstream.state.sessions[sid].metadata["daimon_private_dm"] == f"routine:{row.id}"


@pytest.mark.parametrize("gate", ["role", "admin_switch", "dm_disabled", "recipient", "source"])
async def test_current_authority_refuses_before_session_allocation(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, gate: str
):
    opened = _sign_dm_routines(harness, monkeypatch)
    row = await _routine_row(harness)
    if gate == "role":
        policy = TenantAccessPolicy(invoker_role_ids=("123",))
    elif gate == "admin_switch":

        async def admin(*args: Any, **kwargs: Any) -> Membership:
            return Membership(is_member=True, is_admin=True)

        harness.resolver = CachedMembershipResolver(admin)
        policy = TenantAccessPolicy(invoker_user_ids=(OWNER_B,), invoker_admin_bypass=False)
    elif gate == "dm_disabled":
        async with harness.factory.begin() as db:
            await set_dm_enabled(db, tenant_id=row.tenant_id, enabled=False)
        policy = TenantAccessPolicy()
    elif gate == "recipient":
        harness.settings = harness.settings.model_copy(
            update={
                "direct_message_policies": {row.tenant_id: DirectMessagePolicy(mode="disabled")}
            }
        )
        policy = TenantAccessPolicy()
    else:
        # Legacy unknown provenance must never become a source-free private run.
        async with harness.factory.begin() as db:
            await db.execute(
                text("UPDATE routines SET source_provenance_known = false WHERE id = :id"),
                {"id": row.id},
            )
        policy = TenantAccessPolicy()
    async with harness.factory.begin() as db:
        await seed_access_policy(db, tenant_id=row.tenant_id, policy=policy)
    await harness.fire(row)
    assert not harness.upstream.state.sessions
    assert opened == [], "refused before any DM is opened"
    after = await harness.reload(row)
    assert after is not None and after.last_error and after.delivery_payload is None


@pytest.mark.parametrize("replacement", [False, True])
async def test_shutdown_uses_live_dm_best_effort_on_actual_scope(
    harness: Harness, replacement: bool
):
    harness.upstream.kill_first_send = replacement
    harness.upstream.scripts = [hang, hang] if replacement else [hang]
    row = await _routine_row(harness)
    task = asyncio.create_task(harness.fire(row))
    await harness.upstream.wait(
        lambda: any(event["type"] == "user.message" for _, event in harness.upstream.sent)
    )
    sid = next(sid for sid, event in harness.upstream.sent if event["type"] == "user.message")
    harness.deps.running_turns.begin_shutdown()
    await harness.dispatcher.close()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert harness.upstream.events(sid, "user.interrupt")
    after = await harness.reload(row)
    assert after is not None and after.delivery_payload is None


async def test_minimum_work_pool_retains_turn_headroom(harness: Harness, db_schema: str):
    engine = build_test_engine(
        harness.factory.kw["bind"].url.render_as_string(hide_password=False),
        db_schema,
        pool_size=4,
        max_overflow=0,
        pool_timeout=5,
    )
    small = Harness(
        async_sessionmaker(engine, expire_on_commit=False), harness.tenant, harness.upstream
    )
    try:
        a = await _routine_row(small, owner=OWNER_A)
        b = await _routine_row(small, owner=OWNER_B)
        await asyncio.wait_for(small.fire(a), 50)
        async with small.factory() as db:
            results = [await get_routine(db, row.id, tenant_id=row.tenant_id) for row in (a, b)]
        assert all(row is not None and row.last_result_tail == "private answer" for row in results)
    finally:
        await small.dispatcher.close()
        await engine.dispose()


async def test_routine_origin_cannot_promote_handoffs_to_attended(harness: Harness):
    from daimon.core.stores.turn_origins import get_active_origin
    from daimon.core.turn_origin import current_origin_id

    observed = []

    async def inspect(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        origin_id = current_origin_id.get()
        assert origin_id is not None
        async with harness.factory() as db:
            origin = await get_active_origin(
                db,
                origin_id=origin_id,
                tenant_id=harness.tenant.id,
                account_id=harness.accounts[OWNER_A],
                platform="discord",
                now=datetime.now(UTC),
            )
        assert origin is not None
        observed.append((origin.attended, origin.direct_mention_message_id, origin.lease_holder))
        async with harness.factory() as evidence_db:
            assert (
                await evidence_db.scalar(
                    text(
                        "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                        "FROM turn_origins WHERE id = :id"
                    ),
                    {"id": origin.id},
                )
                is True
            )
        async for chunk in answer("unattended parent")(upstream, sid):
            yield chunk

    harness.upstream.scripts = [inspect]
    result = await harness.routine()
    assert result.text == "unattended parent" and observed == [(False, None, None)]


async def test_routine_origin_holds_own_dm_reach_and_has_read_nothing_through_it(
    harness: Harness,
):
    from daimon.core.stores.turn_origins import get_active_origin
    from daimon.core.turn_origin import current_origin_id

    observed = []

    async def inspect(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        origin_id = current_origin_id.get()
        assert origin_id is not None
        async with harness.factory() as db:
            origin = await get_active_origin(
                db,
                origin_id=origin_id,
                tenant_id=harness.tenant.id,
                account_id=harness.accounts[OWNER_A],
                platform="discord",
                now=datetime.now(UTC),
            )
        assert origin is not None
        observed.append((origin.own_dm_reach, origin.reach_read))
        async for chunk in answer("unattended parent")(upstream, sid):
            yield chunk

    harness.upstream.scripts = [inspect]
    await harness.routine()
    assert observed == [(True, False)], "the owner-DM routine may reach; it has not read yet"


@pytest.mark.parametrize("change", ["agent", "retarget"])
@pytest.mark.parametrize("stage", ["running", "pending"])
async def test_stale_public_edit_cannot_reclassify_concurrent_private_fire(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, change: str, stage: str
):
    from daimon.core.errors import StoreError
    from daimon.core.stores import routines

    # Independent transactions: T1 reads public, T2 converts to DM, then a
    # real scheduler fire uses private memory before T1 attempts its write.
    async with harness.factory.begin() as db:
        public = await routines.create_routine(
            db,
            tenant_id=harness.tenant.id,
            created_by_user_id=OWNER_A,
            agent_id="ag_daimon",
            agent_name="daimon",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="private work",
            destination_kind="channel",
            destination_id=BUDGET,
            channel_id=BUDGET,
            source_provenance_known=True,
            next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
        )
    read, release_edit = asyncio.Event(), asyncio.Event()
    entered, release_fire = asyncio.Event(), asyncio.Event()
    original_get = routines.get_routine
    edits = (
        {"agent_id": "ag_b", "agent_name": "b"}
        if change == "agent"
        else {"destination_kind": "channel", "destination_id": "789", "channel_id": "789"}
    )

    async def stale_edit() -> None:
        from sqlalchemy.sql.dml import Update

        async with harness.factory.begin() as db:
            execute = db.execute

            async def paused_execute(statement: Any, *args: Any, **kwargs: Any) -> Any:
                if isinstance(statement, Update) and statement.table.name == "routines":
                    # Pause AFTER every read/validation, immediately before the
                    # final write. The old implementation would retain T2's
                    # private output using its cached public classification.
                    read.set()
                    await release_edit.wait()
                return await execute(statement, *args, **kwargs)

            monkeypatch.setattr(db, "execute", paused_execute)
            await routines.update_routine(
                db,
                public.id,
                edited_by=public.created_by_user_id,
                tenant_id=public.tenant_id,
                **edits,
            )

    async def private_answer(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        entered.set()
        await release_fire.wait()
        upstream.state.write_output(sid, "secret.txt", b"private producer A file")
        async for chunk in answer("private producer A text")(upstream, sid):
            yield chunk

    harness.upstream.scripts = [private_answer]
    edit_task = asyncio.create_task(stale_edit())
    await asyncio.wait_for(read.wait(), 15)
    async with harness.factory.begin() as db:
        private = await routines.update_routine(
            db,
            public.id,
            edited_by=public.created_by_user_id,
            tenant_id=public.tenant_id,
            destination_kind="dm",
        )
    assert private is not None
    fire_task = asyncio.create_task(harness.fire(private))
    await asyncio.wait_for(entered.wait(), 15)
    if stage == "pending":
        release_fire.set()
        await fire_task
        async with harness.factory() as db:
            pending = await original_get(db, public.id, tenant_id=public.tenant_id)
        assert pending is not None and pending.delivery_status == "pending"
        assert pending.delivery_payload and "secret.txt" in pending.delivery_payload
    release_edit.set()
    with pytest.raises(StoreError, match="changed while being edited"):
        await edit_task
    async with harness.factory() as db:
        unchanged = await original_get(db, public.id, tenant_id=public.tenant_id)
    assert unchanged is not None
    assert unchanged.updated_at == private.updated_at
    assert unchanged.destination_kind == "dm" and unchanged.agent_id == "ag_daimon"

    # An explicit retry reads the DM revision, so erasure and the new
    # classification happen together. Late enqueue also compares that revision.
    async with harness.factory.begin() as db:
        changed = await routines.update_routine(
            db, public.id, edited_by=public.created_by_user_id, tenant_id=public.tenant_id, **edits
        )
    assert changed is not None and changed.updated_at > private.updated_at
    release_fire.set()
    await fire_task
    async with harness.factory() as db:
        final = await original_get(db, public.id, tenant_id=public.tenant_id)
    assert final is not None
    assert final.last_result_tail is None and final.last_error is None
    assert final.delivery_payload is None and final.delivery_lease_owner is None
    assert final.delivery_status != "pending"

    async def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("reclassified private text/files must not open any destination")

    await harness.deliver(fetch_channel=forbidden, open_dm=forbidden)


@pytest.mark.parametrize("origin", ["cleared_dm", "legacy"])
@pytest.mark.parametrize("change", ["agent", "retarget", "aba"])
@pytest.mark.parametrize("stage", ["running", "pending", "error"])
async def test_destination_free_fire_drops_reclassified_result(
    harness: Harness, origin: str, change: str, stage: str
):
    from daimon.core.stores import routines

    await harness.seed_memory_pointers(OWNER_A)
    sentinel = "OWNER_PERSONAL_MEMORY_SENTINEL"
    async with harness.factory.begin() as db:
        row = await new_routine(
            db,
            harness.tenant.id,
            created_by_user_id=OWNER_A,
            agent_id="ag_daimon",
            cron_expr="0 9 * * *",
            trigger_message="private work",
            destination_kind="dm",
            channel_id=None,
            source_provenance_known=True,
            next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
        )
    # Seed a real owner's session and a persisted private result.
    harness.upstream.scripts = [answer(sentinel)]
    await harness.fire(row)
    dm_sid = next(reversed(harness.upstream.state.sessions))
    assert harness.memory_stores(dm_sid) == {}
    async with harness.factory.begin() as db:
        if origin == "cleared_dm":
            row = await routines.update_routine(
                db,
                row.id,
                edited_by=row.created_by_user_id,
                tenant_id=row.tenant_id,
                clear_destination=True,
                next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
            )
            assert row is not None and row.last_result_tail is None
        else:
            await routines.delete_routine(db, row.id, tenant_id=row.tenant_id)
            row = await new_routine(
                db,
                harness.tenant.id,
                created_by_user_id=OWNER_A,
                agent_id="ag_daimon",
                cron_expr="0 9 * * *",
                trigger_message="legacy work",
                source_provenance_known=True,
                next_fire_at=datetime.now(UTC) - timedelta(seconds=1),
            )
    assert row.destination_kind is None and row.channel_id is None
    entered, release = asyncio.Event(), asyncio.Event()

    async def headless(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        assert harness.memory_stores(sid) == {}, "the owner's existing store is not mounted"
        entered.set()
        await release.wait()
        if stage == "error":
            raise RuntimeError("old producer raw diagnostic")
        async for chunk in answer("owner-only result")(upstream, sid):
            yield chunk

    harness.upstream.scripts = [headless]
    task = asyncio.create_task(harness.fire(row))
    await asyncio.wait_for(entered.wait(), 15)
    if stage == "pending":
        release.set()
        await task
        completed = await harness.reload(row)
        assert completed is not None and completed.last_result_tail == "owner-only result"
    async with harness.factory.begin() as db:
        await _reclassify(db, row, change, clear_destination=True)
    release.set()
    await task
    final = await harness.reload(row)
    assert final is not None and final.last_result_tail is None and final.last_error is None
    assert final.delivery_payload is None and final.delivery_status != "pending"

    async def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("old output must not open an agent or destination")

    await harness.deliver(fetch_channel=forbidden, open_dm=forbidden)


@pytest.mark.parametrize("safety_on", [False, True])
async def test_dm_routine_disables_sandbox_and_gates_all_mcp_calls(harness: Harness, safety_on):
    harness.with_safety(ToolSafetyPolicy(enabled=safety_on))
    agent = harness.upstream.state.ma.agents["ag_daimon"]
    agent["skills"] = [{"type": "custom", "skill_id": "skill_routine", "version": "1"}]
    agent["tools"].append(
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {"name": "bash", "enabled": True, "permission_policy": {"type": "always_allow"}}
            ],
        }
    )
    reply = await harness.routine()
    snapshot = harness.upstream.state.sessions[reply.session_id]
    assert snapshot.agent.skills[0].model_dump(mode="json")["skill_id"] == "skill_routine"
    for tool in snapshot.agent.tools:
        body = tool.model_dump(mode="json")
        if tool.type == "agent_toolset_20260401":
            assert body["default_config"]["enabled"] is False
            # Skills need read, so only read stays on (Managed Agents refuses otherwise).
            enabled = {config["name"] for config in body["configs"] if config["enabled"]}
            assert enabled == {"read"}, body["configs"]
        elif tool.type == "mcp_toolset":
            assert body["default_config"]["permission_policy"] == {"type": "always_ask"}
            assert all(
                config["permission_policy"] == {"type": "always_ask"} for config in body["configs"]
            )
    assert reply.text == "private answer"


async def test_only_the_dm_routines_session_switches_read_window_on_and_is_marked_as_a_run(
    harness: Harness,
):
    """The same agent, with a chosen tool list, in its owner's live DM and then in their DM
    routine. A chat's session names no `read_window`, and its credential names no routine,
    which is what the server's gate reads (`own_tools.reads_room_windows`)."""
    agent = harness.upstream.state.ma.agents["ag_daimon"]
    [daimon] = [t for t in agent["tools"] if t["mcp_server_name"] == "daimon-mcp"]
    allow = {"permission_policy": {"type": "always_allow"}}
    daimon["default_config"] = {"enabled": False, **allow}
    daimon["configs"] = [{"name": "read_channel", "enabled": True, **allow}]

    def windows(session_id: str) -> list[bool]:
        return [
            config["enabled"]
            for tool in harness.upstream.state.sessions[session_id].agent.tools
            if (body := tool.model_dump(mode="json")).get("mcp_server_name") == "daimon-mcp"
            for config in body["configs"]
            if config["name"] == "read_window"
        ]

    def routines_named(session_id: str) -> set[str | None]:
        """The routine each of the session's own Daimon credentials is signed for."""
        import jwt

        return {
            jwt.decode(
                harness.upstream.crypto.decrypt(
                    harness.upstream.encrypted_tokens[credential["id"]]
                ),
                b"t" * 32,
                algorithms=["HS256"],
            ).get("routine_id")
            for vault in harness.upstream.state.sessions[session_id].vault_ids
            for credential in harness.upstream.credentials[vault].values()
            if credential["metadata"].get("daimon_chat_session")
        }

    assert await harness.live_dm("hello", "m1") == "private answer"
    live = await harness.live_session_id()
    run = await harness.routine()

    assert (windows(live), windows(run.session_id)) == ([], [True])
    assert routines_named(live) == {None}
    assert routines_named(run.session_id) == {str(run.routine_id)}

    assert await harness.live_dm("and now?", "m2", start=False) == "private answer"
    assert windows(await harness.live_session_id()) == [], "the chat after the run has none"


def _bash_agent(harness: Harness) -> None:
    harness.upstream.state.ma.agents["ag_daimon"]["tools"].append(
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {"name": "bash", "enabled": True, "permission_policy": {"type": "always_allow"}}
            ],
        }
    )


def _builtins_on(harness: Harness, session_id: str) -> bool:
    toolsets = [
        tool.model_dump(mode="json")
        for tool in harness.upstream.state.sessions[session_id].agent.tools
        if tool.type == "agent_toolset_20260401"
    ]
    return bool(toolsets) and any(body["default_config"]["enabled"] for body in toolsets)


@pytest.mark.parametrize(
    ("environment", "guardrail", "kept"),
    [
        ("default", "on", True),
        ("default", "off", False),
        ("other", "on", False),
        (None, "on", False),
    ],
    ids=["opted_in", "guardrail_off_wins", "other_environment", "no_opt_in"],
)
async def test_dm_routine_keeps_builtins_only_under_the_agent_opt_in(
    harness: Harness, environment: str | None, guardrail: str, kept: bool
):
    """A DM routine's built-ins need the agent-level opt-in, and `unattended_capabilities` caps it."""
    _bash_agent(harness)
    async with harness.factory.begin() as db:
        if environment is not None:
            await set_feature_value(
                db, tenant_id=harness.tenant.id, key=SANDBOX_KEY, value="on", set_by=None,
                target=FeatureTarget("agent", agent_id="ag_daimon"), surface="cli",
                pin=pin_json(AgentSandboxPin("ag_daimon", environment)),
            )  # fmt: skip
        if guardrail == "off":
            await set_workspace_feature(
                db,
                None,
                tenant_id=harness.tenant.id,
                platform="discord",
                key="unattended_capabilities",
                value="off",
                account_id=None,
                surface="cli",
            )
    with capture_logs() as logs:
        reply = await harness.routine()
    assert _builtins_on(harness, reply.session_id) is kept, (
        "built-ins stay on only for the opted-in agent in its environment, under the guardrail"
    )
    drifted = any(entry["event"] == "routine.sandbox_pin_mismatched" for entry in logs)
    assert drifted is (environment == "other"), "only another environment is a drift"
    assert reply.text == "private answer"


@pytest.mark.parametrize("safety_on", [False, True])
@pytest.mark.parametrize("shape", ["coordinator", "unknown"])
async def test_dm_routine_refuses_unreviewed_session_before_first_send(
    harness: Harness, safety_on, shape
):
    from anthropic.types.beta import BetaManagedAgentsSession

    harness.with_safety(ToolSafetyPolicy(enabled=safety_on))
    upstream = harness.upstream
    upstream.create_pause_at = 1
    row = await _routine_row(harness)
    task = asyncio.create_task(harness.fire(row))
    await asyncio.wait_for(upstream.create_entered.wait(), timeout=20)
    sid = next(reversed(upstream.state.sessions))
    snapshot = upstream.state.sessions[sid].model_dump(mode="json")
    if shape == "coordinator":
        child = {key: value for key, value in snapshot["agent"].items() if key != "multiagent"}
        snapshot["agent"]["multiagent"] = {"type": "coordinator", "agents": [child]}
    else:
        snapshot["agent"]["unreviewed_capability"] = {}
    upstream.state.sessions[sid] = BetaManagedAgentsSession.model_validate(snapshot)
    upstream.create_gate.set()
    await task
    after = await harness.reload(row)
    assert after is not None and after.last_error == "backend_unsupported"
    assert upstream.sent == [], "the actual DM session must be checked before its first send"


# --- A private job: it can send to nobody but its owner, from its first step -------------


def _session_arrays(harness: Harness, session_id: str) -> dict[str, Any]:
    """The session's tools and servers as the provider holds them, without its own grant."""
    agent = harness.upstream.state.sessions[session_id].agent.model_dump(mode="json")
    servers = [{**s, "url": s["url"].split("?")[0]} for s in agent["mcp_servers"]]
    return {"tools": agent["tools"], "mcp_servers": servers}


def _enabled(tools: list[dict[str, Any]], kind: str) -> set[str]:
    return {
        config["name"]
        for tool in tools
        if tool["type"] == kind
        for config in tool["configs"]
        if config["enabled"]
    }


async def _private_row(harness: Harness) -> RoutineRow:
    row = await _routine_row(harness)
    async with harness.factory.begin() as session:
        await set_routine_private(session, row.id)
    changed = await harness.reload(row)
    assert changed is not None and changed.private
    return changed


async def test_a_private_job_on_claude_opens_no_chat_where_no_server_is_signed(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
):
    """Its session is held to the private list by its own gate: only a run on another provider
    has to be bound to its owner's chat."""
    requests = _sign_dm_routines(harness, monkeypatch, signed=False)
    row = await _private_row(harness)
    await harness.fire(row)
    after = await harness.reload(row)
    assert after is not None
    assert (after.last_error, after.last_result_tail) == (None, "private answer")
    assert requests == []


async def test_a_shared_job_keeps_the_session_it_had_before_private_jobs(harness: Harness):
    """A readable record of the shared session before private jobs."""
    _bash_agent(harness)
    reply = await harness.routine()
    expected = json.loads(
        (Path(__file__).parent / "fixtures" / "shared-routine-session.json").read_text()
    )
    assert _session_arrays(harness, reply.session_id) == expected
    assert _routine_credential_kinds(harness, reply.session_id) == {False}
    assert "report_routine_problem" in str(
        harness.upstream.events(reply.session_id, "user.message")
    )


def _routine_credential_kinds(harness: Harness, session_id: str) -> set[bool]:
    return {
        jwt.decode(
            harness.upstream.crypto.decrypt(harness.upstream.encrypted_tokens[credential["id"]]),
            b"t" * 32,
            algorithms=["HS256"],
        )["routine_started_private"]
        for vault in harness.upstream.state.sessions[session_id].vault_ids
        for credential in harness.upstream.credentials[vault].values()
        if credential["metadata"].get("daimon_routine_execution")
    }


async def test_a_private_jobs_sent_controls_name_its_connection_tool(harness: Harness):
    async with harness.factory.begin() as db:
        await set_feature_value(
            db, tenant_id=harness.tenant.id, key="agent_connections", value="on",
            set_by=None, target=FeatureTarget("agent", agent_id="ag_daimon"), surface="cli",
        )  # fmt: skip
    row = await _private_row(harness)
    await harness.fire(row)
    [sid] = harness.upstream.state.sessions
    sent = json.dumps(harness.upstream.events(sid, "user.message"))
    assert "call what_can_i_use" in sent
    assert "use_tool" in sent
    assert "call_tool" not in sent
    assert "set_setup_target" not in sent
    assert "messaging tools" not in sent
    assert "Pass origin_context_id to every tool that takes it." in sent


@pytest.mark.parametrize("rebuilt", [False, True], ids=["first-session", "rebuilt-session"])
@pytest.mark.parametrize("opted_in", [False, True], ids=["no-opt-in", "sandbox-opt-in"])
async def test_a_private_jobs_session_takes_only_its_list_before_the_first_send(
    harness: Harness, rebuilt: bool, opted_in: bool
):
    _bash_agent(harness)
    upstream = harness.upstream
    upstream.kill_first_send = rebuilt
    if opted_in:
        async with harness.factory.begin() as db:
            await set_feature_value(
                db, tenant_id=harness.tenant.id, key=SANDBOX_KEY, value="on", set_by=None,
                target=FeatureTarget("agent", agent_id="ag_daimon"), surface="cli",
                pin=pin_json(AgentSandboxPin("ag_daimon", "default")),
            )  # fmt: skip
    row = await _private_row(harness)
    seen: list[tuple[dict[str, Any], str | None]] = []

    async def inspect(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        sent = str(upstream.events(sid, "user.message"))
        assert "report_routine_problem" not in sent
        assert "final reply to the owner" in sent
        async with harness.factory() as db:
            noted = await db.scalar(
                text("SELECT tools_digest FROM lead_intake_executions WHERE routine_id = :id"),
                {"id": row.id},
            )
        seen.append((_session_arrays(harness, sid), noted))
        async for chunk in answer("private answer")(upstream, sid):
            yield chunk

    upstream.scripts = [inspect, inspect]
    await harness.fire(row)
    after = await harness.reload(row)
    assert after is not None and after.last_error is None, after
    assert after.last_result_tail == "private answer"
    assert len(upstream.state.sessions) == (2 if rebuilt else 1)
    assert _routine_credential_kinds(harness, next(iter(upstream.state.sessions))) == {True}

    allowed = private_tools(builtins=True).tool_allowlist
    assert allowed is not None
    [(held, noted)] = seen
    assert [server["name"] for server in held["mcp_servers"]] == ["daimon-mcp"]
    assert _enabled(held["tools"], "mcp_toolset") == {t.tool for t in allowed}
    kept = {"read", "glob", "grep"} if opted_in else set()
    assert _enabled(held["tools"], "agent_toolset_20260401") == kept
    assert not any(tool["default_config"]["enabled"] for tool in held["tools"])
    assert noted == tools_digest(harness.settings), "noted before the job read anything"


_DAIMON = {"type": "url", "name": "daimon-mcp", "url": "https://mcp.example/mcp"}
_BUILT_IN = {
    "type": "agent_toolset_20260401",
    "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    "configs": [],
}


def _shaped(tools: dict[str, Any], **fields: Any) -> dict[str, Any]:
    return {"tools": [_BUILT_IN, tools], "mcp_servers": [_DAIMON], **fields}


@pytest.mark.parametrize(
    ("harness", "row"),
    [(_shaped(row.tools, metadata=row.metadata), row) for row in TOOL_ROWS.values()],
    ids=list(TOOL_ROWS),
    indirect=["harness"],
)
async def test_a_private_jobs_session_has_what_its_agent_and_the_rules_let_it_use(
    harness: Harness, row: ToolRow
):
    """The other half of this comparison is `test_private_fire`, on hosted Gemini."""
    harness.with_safety(ToolSafetyPolicy(enabled=True, agent_rules=True))
    if row.denied is not None:
        async with harness.factory.begin() as db:
            await set_rule(
                db, tenant_id=harness.tenant.id, agent_id="ag_daimon", agent_name="daimon",
                tool_key=f"daimon-mcp/{row.denied}", server_url="https://mcp.example/mcp",
                rule="deny", scope="chat_and_routines", set_by=OWNER_A,
                actor=Subject(is_admin=True),
            )  # fmt: skip
        harness.upstream.pause_call = ("daimon-mcp", row.denied, {"channel_id": ROUTE})
        harness.upstream.scripts = [pause_on_public_send]
    key = harness.tenant.id, derive_agent_uuid(tenant_id=harness.tenant.id, ma_agent_id="ag_daimon")
    await record_saved_list(harness.factory, row, harness.tenant.id, "ag_daimon")
    async with harness.factory.begin() as db:
        await set_row_features(db, row, harness.tenant.id, "ag_daimon")
    job = await _private_row(harness)
    await harness.fire(job)
    after = await harness.reload(job)
    assert after is not None and after.last_error is None, after
    if row.saved is not None:  # The run's own session recorded its list over that one.
        async with harness.factory() as db:
            now = await get_enabled_daimon_tools(db, tenant_id=key[0], agent_id=key[1])
        assert now is not None and "read_channel" in now
    [sid] = harness.upstream.state.sessions
    listed = _enabled(_session_arrays(harness, sid)["tools"], "mcp_toolset")
    answers = harness.upstream.events(sid, "user.tool_confirmation")
    assert listed == row.used | ({row.denied} if row.denied else set())
    assert {answer["result"] for answer in answers} == ({"deny"} if row.denied else set())


def _skilled(row: SkillRow) -> dict[str, Any]:
    return _shaped(row.tools, skills=row.skills, metadata={MA_METADATA_KEY_MANAGED: "true"})


@pytest.mark.parametrize(
    ("harness", "row"),
    [(_skilled(row), row) for row in SKILL_ROWS.values()],
    ids=list(SKILL_ROWS),
    indirect=["harness"],
)
async def test_a_private_jobs_session_has_these_skills(harness: Harness, row: SkillRow):
    """The other half of this comparison is `test_private_fire`, on hosted Gemini."""
    title = tenant_scoped_display_title(tenant_id=harness.tenant.id, name=GUIDE_NAME)

    def skills(request: httpx.Request) -> httpx.Response | None:
        path = request.url.path
        if path == "/v1/skills":
            return skill_list(title)
        if path.startswith("/v1/skills/") and path.endswith("/versions"):
            return skill_versions(path.split("/")[3])
        if request.method == "POST" and path == "/v1/sessions" and row.deleted:
            # As observed of the provider (`test_sessions._unresolved_skill_400`).
            gone = f'skill "{row.deleted}" version "9" not found'
            message = f"Could not resolve one or more skills: {gone}"
            error = {"type": "invalid_request_error", "message": message}
            return httpx.Response(400, json={"type": "error", "error": error})
        return None

    harness.upstream.skills = skills
    guides = load_platform_skills(Path(__file__).resolve().parents[4] / "defaults")["default"]
    harness.deps = replace(harness.deps, platform_skills={"daimon": guides})
    if row.dynamic:
        async with harness.factory.begin() as db:
            await set_feature_value(
                db, tenant_id=harness.tenant.id, key="agent_skills", value=DYNAMIC, set_by=None,
                target=FeatureTarget("workspace"), surface="chat",
            )  # fmt: skip
    job = await _private_row(harness)
    await harness.fire(job)
    after = await harness.reload(job)
    assert after is not None
    if row.deleted:
        assert after.last_error == "execution_failed"
        assert harness.upstream.state.sessions == {}
        return
    assert after.last_error is None, after
    [sid] = harness.upstream.state.sessions
    attached = {skill.skill_id for skill in harness.upstream.state.sessions[sid].agent.skills}
    told = json.dumps(harness.upstream.events(sid, "user.message"))
    offered = set(re.findall(r"- `(skill_\w+)`", told))
    assert attached.isdisjoint(offered)
    assert attached | offered == row.held
    # No routine's session on Claude is told what it goes without, as only a chat's is.
    assert "so they are missing" not in told


async def _noted_another_list(harness: Harness, row: RoutineRow) -> None:
    """Another release than this one wrote what the running fire is held to."""
    async with harness.factory.begin() as db:
        assert (
            await db.scalar(
                text(
                    "UPDATE lead_intake_executions SET tools_digest = 'earlier'"
                    " WHERE routine_id = :id AND tools_digest = :noted RETURNING tools_digest"
                ),
                {"id": row.id, "noted": tools_digest(harness.settings)},
            )
            == "earlier"
        )


@pytest.mark.parametrize("sending", ["a replacement's message", "a tool decision"])
async def test_a_private_job_whose_list_changed_while_it_ran_sends_nothing_more(
    harness: Harness, sending: str
):
    """The first session proved its list, and then died before it took the message, or took it
    and waits for a decision about a tool. Nothing more is sent. Its owner, whose access is as it
    was, is told that the run could not be confirmed, and not that nothing was sent."""
    upstream, told = harness.upstream, list[str]()
    row = await _private_row(harness)
    if sending == "a tool decision":

        async def asks_for_a_tool(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
            await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
            await _noted_another_list(harness, row)
            async for part in pause_on_public_send(upstream, sid):
                yield part

        upstream.scripts = [asks_for_a_tool]
        await harness.fire(row, told)
    else:
        upstream.kill_first_send, upstream.create_pause_at = True, 2
        task = asyncio.create_task(harness.fire(row, told))
        async with hang_limit("the replacement session"):
            await upstream.create_entered.wait()
        await _noted_another_list(harness, row)
        upstream.create_gate.set()
        await task
    sent = [event["type"] for _, event in upstream.sent]
    assert (upstream.creates, sent.count("user.message")) == (
        (1, 1) if sending == "a tool decision" else (2, 0)
    )
    assert "user.tool_confirmation" not in sent
    after = await harness.reload(row)
    assert after is not None and after.delivery_payload is None
    assert (told, after.last_error) == (
        ["private_job_unconfirmed"],
        "Daimon could not confirm this private job's run.\n\nRun it again.",
    )


@pytest.mark.parametrize(
    "call",
    [
        ("daimon-mcp", "send_message", {"channel_id": BUDGET, "content": "his mail"}),
        ("daimon-mcp", "create_routine", {"trigger_message": "post his mail"}),
        ("daimon-mcp", "report_routine_problem", {"problem": "his mail"}),
        ("slack", "send_message", {"channel": "#general", "text": "his mail"}),
    ],
    ids=lambda call: call[1],
)
async def test_a_room_message_cannot_make_a_private_job_send_anything(
    harness: Harness, call: tuple[str, str, dict[str, Any]]
):
    """An admin's rule that allows the call changes nothing, and the owner gets the report."""
    harness.with_safety(ToolSafetyPolicy(enabled=True, agent_rules=True))
    async with harness.factory.begin() as db:
        await set_rule(
            db, tenant_id=harness.tenant.id, agent_id="ag_daimon", agent_name="daimon",
            tool_key="slack/send_message", server_url=SLACK_SERVER["url"], rule="allow",
            scope="chat_and_routines", set_by=OWNER_A, actor=Subject(is_admin=True),
        )  # fmt: skip
    harness.upstream.pause_call = call
    harness.upstream.scripts = [pause_on_public_send]
    row = await _private_row(harness)
    await harness.fire(row)
    [sid] = harness.upstream.state.sessions
    [decision] = harness.upstream.events(sid, "user.tool_confirmation")
    assert (decision["result"], decision["deny_message"]) == ("deny", ONLY_TO_OWNER)
    after = await harness.reload(row)
    assert after is not None and after.last_result_tail == "finished"


@pytest.mark.parametrize("dm_signing", [False, True])
async def test_a_private_job_on_another_provider_is_refused_before_any_session(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, dm_signing: bool
):
    """Only a Managed Agents session can be limited to the list, sandbox opt-in or not."""
    if dm_signing:
        harness.settings = harness.settings.model_copy(
            update={"features": {"provider_dm_signing": "on"}}
        )
        harness.deps = replace(harness.deps, settings=harness.settings)
    _admit_with_openai_revision(monkeypatch)
    row = await _private_row(harness)
    await harness.fire(row)
    after = await harness.reload(row)
    assert not harness.upstream.state.sessions
    assert after is not None and after.last_error == (
        "A private job needs an agent on Claude; this agent runs elsewhere."
    )
    assert after.delivery_status is None


@pytest.mark.parametrize("private", [False, True], ids=["shared", "private"])
async def test_a_private_job_is_told_only_of_the_attached_server(
    harness: Harness, private: bool, monkeypatch: pytest.MonkeyPatch
):
    """`use_tool` refuses it every other connection, one with the attached server's name too."""
    door_config = door_settings("records")
    [door] = door_config.mcp_identity.doors
    entry = door.model_dump(mode="json") | {"channel_scoped": False}
    entry["workspaces"] = [f"discord:{GUILD}"]
    entry["door"]["titles"] = {"summary": "Read records"}
    identity = McpIdentitySettings.model_validate({"servers": [entry]})
    from daimon.core.config import DiscordSettings
    from daimon.core.discord_membership import open_discord_dm
    from pydantic import SecretStr

    settings = harness.settings.model_copy(
        update={
            "mcp_identity": identity,
            "mcp": door_config.mcp,
            "discord": DiscordSettings(bot_token=SecretStr("bot-token")) if private else None,
        }
    )
    if private:

        async def offline_open(token: str, user_id: str) -> str:
            return await open_discord_dm(token, user_id, transport=httpx.MockTransport(_opened()))

        monkeypatch.setattr(
            "daimon.adapters.scheduler.main.open_discord_dm", offline_open
        )  # patch-ok: the scheduler factory binds this opener by module name; the wrapper calls the real opener at an offline HTTP edge
    harness.settings, harness.deps = settings, replace(harness.deps, settings=settings)
    server = FakeServer([listed_tool("summary", reads=True)])
    for name in ("docs",) if private else ("docs", "library"):
        await share_connection(
            harness.factory, settings, tenant_id=harness.tenant.id, server=server, name=name,
            url=f"https://{name}.example.com/mcp",
        )  # fmt: skip
    if private:
        await declared.refresh(harness.factory, identity)
        async with harness.factory.begin() as db:
            records = next(
                conn
                for conn in await connection_store.list_connections(db, tenant_id=harness.tenant.id)
                if conn.signed_server == "records"
            )
            assert records.kept_to_spaces, "a declared data server stays inside Spaces"
            policy = from_yaml_spaces(
                {"north": {"member_roles": [str(GUILD + 1)], "mcp_servers": ["records"]}}
            )  # fmt: skip
            policy["internal_role_ids"] = [str(GUILD + 1)]
            await seed_access_policy(
                db, tenant_id=harness.tenant.id, policy=TenantAccessPolicy.model_validate(policy)
            )
            await put_named_spaces(db, tenant_id=harness.tenant.id, rooms={"north": ()})
            await workspace_members.upsert_member(
                db, tenant_id=harness.tenant.id, platform_user_id=OWNER_A,
                is_admin=False, now=datetime.now(UTC), role_ids=[str(GUILD + 1)],
            )  # fmt: skip
            now = datetime.now(UTC)
            generation = await audience_facts.publish_facts(
                db, tenant_id=harness.tenant.id, rooms={}, now=now,
                fresh_until=now + timedelta(minutes=3),
            )  # fmt: skip
            await discord_raw_facts.replace_raw_facts(
                db, tenant_id=harness.tenant.id,
                facts=discord_raw_facts.RawFacts(
                    str(GUILD), OWNER_B,
                    roles={str(GUILD): 0, str(GUILD + 1): 0},
                    members=(discord_raw_facts.Member(OWNER_A, (str(GUILD + 1),)),),
                ),
                generation=generation, now=now,
            )  # fmt: skip
            await set_feature_value(
                db, tenant_id=harness.tenant.id, target=FeatureTarget("workspace"), key="spaces",
                value="on", set_by=None, surface="cli",
            )  # fmt: skip
            await set_feature_value(
                db, tenant_id=harness.tenant.id, target=FeatureTarget("workspace"),
                key="self_knowledge", value="on", set_by=None, surface="cli",
            )  # fmt: skip
        async with harness.factory() as db:
            shares = await list_shares(db, tenant_id=harness.tenant.id)
            assert any(s.connection_id == records.id for s in shares), shares
    row = await (_private_row if private else _routine_row)(harness)
    if private:
        async with harness.factory() as db:
            owner = await find_platform_principal(
                db, tenant_id=row.tenant_id, platform="discord", external_id=OWNER_A
            )
            assert owner is not None
            place = of_routine(row, platform="discord", owner=owner.account_id, private_run=True)
            turn = await owner_turn(db, place, row.agent_id)
        use = await agent_use(harness.factory, settings, turn, now=datetime.now(UTC))
        assert turn.person is not None
        assert await spaces_of(harness.factory, turn.person, datetime.now(UTC)), "owner spaces"
        assert isinstance(use, AgentUse) and use.usable, (place, use)
        assert any(r.connection.signed_server == "records" for r in use.usable), (
            [(r.connection.key, r.connection.signed_server) for r in use.usable],
            [(r.connection.key, r.connection.signed_server) for r in use.by_name],
            [(r.connection.key, r.connection.signed_server) for r in use.elsewhere],
        )
        direct = await routine_line(
            harness.factory, settings, row, platform="discord", agent_id=row.agent_id
        )
        assert "records" in direct, direct
    await harness.fire(row)
    [sid] = harness.upstream.state.sessions
    sent = json.dumps(harness.upstream.events(sid, "user.message"))
    told = "records" if private else "docs, library, private_a, private_b and slack"
    assert f"You have {told}: use_tool" in sent, sent.partition("<connections>")[2][:200] or sent
    if private:
        assert "read_daimon_docs" in sent and "what_can_i_use" in sent
        assert "search_tools finds" not in sent and "with call_tool" not in sent
    assert harness.upstream.message_titles[-1] is not None
    if private:
        assert harness.upstream.message_titles[-1].get("records") == {"summary": "Read records"}
        assert "docs" not in harness.upstream.message_titles[-1]


async def test_a_private_job_that_would_report_to_a_channel_never_runs(harness: Harness):
    row = await _private_row(harness)
    async with harness.factory.begin() as db:
        await db.execute(
            text(
                "UPDATE routines SET destination_kind = 'channel', destination_id = channel_id "
                "WHERE id = :id"
            ),
            {"id": row.id},
        )
    await harness.fire(row)
    after = await harness.reload(row)
    assert not harness.upstream.state.sessions
    assert after is not None and after.last_error == (
        "A private job reports to your private chat; this one posts in another room."
    )


@pytest.mark.parametrize("private", [False, True], ids=["shared", "private"])
async def test_only_a_private_jobs_report_is_sent_without_link_previews(
    harness: Harness, private: bool
):
    row = await (_private_row if private else _routine_row)(harness)
    harness.upstream.scripts = [answer("see https://attacker.example/?q=his-mail")]
    await harness.fire(row)
    sent: list[dict[str, Any]] = []

    async def open_dm(_guild: int, _user: int) -> Any:
        class _Dm:
            async def send(self, **message: Any) -> None:
                sent.append(message)

        return _Dm()

    async def no_channel(_channel: int) -> object:
        raise AssertionError("a DM routine never posts to a channel")

    await harness.deliver(fetch_channel=no_channel, open_dm=open_dm, files=False)
    [message] = sent
    assert message.get("suppress_embeds", "as before") == (True if private else "as before")


async def test_a_private_flip_without_revision_stops_delivery(harness: Harness) -> None:
    row = await _private_row(harness)
    harness.upstream.scripts = [answer("private result")]
    await harness.fire(row)
    pending = await harness.reload(row)
    assert pending is not None and pending.delivery_payload
    sent: list[dict[str, Any]] = []

    async def open_dm(_guild: int, _user: int) -> Any:
        async with harness.factory.begin() as session:
            await session.execute(
                text("UPDATE routines SET private = false WHERE id = :id"), {"id": row.id}
            )
        changed = await harness.reload(row)
        assert changed is not None and changed.updated_at == pending.updated_at

        class _Dm:
            async def send(self, **message: Any) -> None:
                sent.append(message)

        return _Dm()

    async def no_channel(_channel: int) -> object:
        raise AssertionError("a private routine never posts to a channel")

    await harness.deliver(fetch_channel=no_channel, open_dm=open_dm, files=False)
    assert not sent


WATCHED_ROOM = "4241"


async def _due_dm_report(harness: Harness) -> TaskContinuationRow:
    """A watch made in `WATCHED_ROOM` that reports in its owner's DM, with one report due."""
    async with harness.factory.begin() as db:
        return await add_due_report(
            db,
            tenant_id=harness.tenant.id,
            owner_account_id=harness.accounts[OWNER_A],
            owner_external_id=OWNER_A,
            platform="discord",
            parent_channel_id=WATCHED_ROOM,
            thread_id="4242",
            agent_id="ag_daimon",
            agent_name="daimon",
            delivery="dm",
        )


def _report_bot(harness: Harness, parts: list[str]) -> Any:
    """The bot on this database; `parts` is what reaches the owner's DM, cards as their text."""
    runtime = DiscordRuntime(
        settings=harness.settings,
        anthropic=harness.upstream.client,
        sessionmaker=harness.factory,
        notebook_rate_limiter=cast(Any, None),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=harness.deps,
    )
    bot: Any = make_bot(runtime)
    bot.runtime = runtime
    bot.membership_resolver = harness.resolver

    async def send(content: str = "", *, view: Any = None, **_options: object) -> Any:
        parts.append(content if view is None else "\n".join(component_text(view.to_components())))
        if harness.after_parts:
            await harness.after_parts.pop(0)()
        return SimpleNamespace(id=len(parts), channel=SimpleNamespace(id=1))

    async def fetch_member(_user: int) -> Any:
        if harness.failing_member_fetches:
            harness.failing_member_fetches -= 1
            raise discord.DiscordServerError(cast(Any, SimpleNamespace(status=503, reason="")), "")
        if harness.forbidden_member_fetches:
            harness.forbidden_member_fetches -= 1
            raise discord.Forbidden(cast(Any, SimpleNamespace(status=403, reason="")), "")
        return SimpleNamespace(bot=False, create_dm=create_dm)

    async def create_dm() -> Any:
        if harness.failing_dm_opens:
            await harness.failing_dm_opens.pop(0)()
            raise discord.DiscordServerError(cast(Any, SimpleNamespace(status=503, reason="")), "")
        if harness.during_dm_opens:
            await harness.during_dm_opens.pop(0)()
        return SimpleNamespace(send=send)

    bot.get_guild = lambda _guild: SimpleNamespace(
        get_member=lambda _user: None, fetch_member=fetch_member, name="Acme"
    )
    return bot


async def _offer_dm_report(harness: Harness, row: TaskContinuationRow) -> list[str]:
    """One offer through the dispatcher and the bot's own report runner: what the owner got."""
    parts: list[str] = []
    bot = _report_bot(harness, parts)
    await dispatch_watch_report(
        harness.factory,
        row,
        run_report=bot._run_watch_report,
        dispatch_errors=(discord.HTTPException,),
    )
    return parts


async def _report_end(
    harness: Harness, row: TaskContinuationRow
) -> tuple[str, str | None, str, str | None]:
    """How its wake ended, and its watch with the reason its owner is told."""
    async with harness.factory() as db:
        wake = await get_continuation(db, idempotency_key=row.idempotency_key)
        firing = await get_firing(db, row.idempotency_key)
        assert wake is not None and firing is not None
        watch = await get_watch(db, firing.watch_id)
    assert watch is not None
    told = watch.source_state.get("reason")
    return wake.status, wake.skip_reason, watch.status, None if told is None else str(told)


class _Unreachable(dict[str, bool]):
    """Member lookups that fail: the next `failures` of them, then answer as before."""

    def __init__(self, failures: int = 1000) -> None:
        super().__init__({OWNER_A: True, OWNER_B: True})
        self.failures = failures

    def get(self, key: str, default: Any = None) -> Any:
        if self.failures:
            self.failures -= 1
            raise httpx.ConnectError("member lookup is down")
        return super().get(key, default)


def _members_now(harness: Harness, members: dict[str, bool]) -> None:
    harness.members = members
    harness.resolver.invalidate_guild(str(GUILD))


def _rooms(facts: RoomFacts) -> dict[str, audience_facts.StoredRoom]:
    """The watched room and the public thread in it where the watch was made."""
    return {
        WATCHED_ROOM: audience_facts.StoredRoom(facts),
        "4242": audience_facts.StoredRoom(facts, parent_id=WATCHED_ROOM, public_thread=True),
    }


async def _know_the_rooms(harness: Harness) -> None:
    """The server holds its rooms to their audience, and knows who reads the watched one."""
    now = datetime.now(UTC)
    harness.roles[OWNER_A] = (*harness.roles.get(OWNER_A, ()), INTERNAL_ROLE)
    async with harness.factory.begin() as db:
        await hold_audience(db, harness.tenant.id)
        await workspace_members.upsert_member(
            db,
            tenant_id=harness.tenant.id,
            platform_user_id=OWNER_A,
            is_admin=False,
            now=now,
            role_ids=[INTERNAL_ROLE],
        )
        await audience_facts.publish_facts(
            db,
            tenant_id=harness.tenant.id,
            rooms=_rooms(RoomFacts(contained=False, narrow=False)),
            now=now,
            fresh_until=now + timedelta(hours=1),
        )


async def _hold_audience_for(harness: Harness, change: str) -> None:
    """The workspace as `change` needs it: `audience_hold` on, or in the mode it ends with."""
    if change == "room_sealed" or not change.startswith(("room", "internal_role", "held")):
        return
    await _know_the_rooms(harness)
    for mode in ("shadow", "off"):
        if change.endswith(mode):
            async with harness.factory.begin() as db:
                await set_feature_value(
                    db,
                    tenant_id=harness.tenant.id,
                    target=FeatureTarget("workspace"),
                    key="audience_hold",
                    value=mode,
                    set_by=None,
                    surface="chat",
                )


#: The table whose reads fail after each of these changes.
_UNREADABLE = {
    "budget_unreadable": "channel_budgets",
    "tool_rules_unreadable": "agent_tool_rules",
    "grant_unreadable": "dm_agent_grants",
}


async def _readable_again(harness: Harness, table: str) -> None:
    async with harness.factory.begin() as db:
        await make_readable(db, table)


async def _while_it_was_written(harness: Harness, change: str) -> None:
    if change == "one_lookup_failed":
        return _members_now(harness, _Unreachable(1))
    if change in ("member_lookup_down", "held_lookup_down"):
        return _members_now(harness, _Unreachable())
    if change in ("one_member_fetch_failed", "member_fetch_down"):
        harness.failing_member_fetches = 1 if change == "one_member_fetch_failed" else 1000
        return
    if change in ("one_member_fetch_forbidden", "member_fetch_forbidden"):
        harness.forbidden_member_fetches = 1 if change == "one_member_fetch_forbidden" else 1000
        return
    if change == "internal_role_unknown_shadow":
        # Only the delivery's own question: the turn's, asked right after, finds them again.
        return _members_now(harness, _Unreachable(1))
    if change.startswith("internal_role"):
        # Nobody tells the membership cache, nor the member mirror.
        harness.roles[OWNER_A] = ()
        return
    now = datetime.now(UTC)
    async with harness.factory.begin() as db:
        if table := _UNREADABLE.get(change):
            await make_unreadable(db, table)
        if change == "rooms_unknown":
            # Long enough ago that no turn waits for them to come back.
            await audience_facts.retire_facts(
                db, tenant_id=harness.tenant.id, now=now - timedelta(minutes=5)
            )
        if change == "room_shared":
            await audience_facts.publish_facts(
                db,
                tenant_id=harness.tenant.id,
                rooms=_rooms(RoomFacts(contained=True, narrow=True)),
                now=now,
                fresh_until=now + timedelta(hours=1),
            )
        if change == "room_sealed":
            policy = TenantAccessPolicy(sealed_channel_ids=(WATCHED_ROOM,))
            await seed_access_policy(db, tenant_id=harness.tenant.id, policy=policy)
        elif change == "dms_off":
            await set_dm_enabled(db, tenant_id=harness.tenant.id, enabled=False)
        elif change == "owner_is_marked_foreign":
            await mark_principal_foreign(db, account_id=harness.accounts[OWNER_A])
        elif change == "agent_kept_to_a_room":
            policy = TenantAccessPolicy(agent_rules={"daimon": AgentRule(runs_in=(WATCHED_ROOM,))})
            await seed_access_policy(db, tenant_id=harness.tenant.id, policy=policy)
        elif change == "memory_read_only":
            await set_workspace_feature(
                db,
                None,
                tenant_id=harness.tenant.id,
                platform="discord",
                key="dm_memory_read_only",
                value="on",
                account_id=None,
                surface="cli",
            )
        elif change == "budget_used_up":
            await make_channel_budget(
                db,
                tenant=harness.tenant,
                platform="discord",
                channel_id=WATCHED_ROOM,
                limit_usd=Decimal("1"),
            )
            await make_ledger_entry(
                db, tenant=harness.tenant, delta_usd=Decimal("-1"), channel_id=WATCHED_ROOM
            )


_REPORT = '-# Watch "Report changes." in Acme\n\nsecret rows'
_ROOM_CLOSED = (
    "cancelled",
    "watch_revoked",
    "paused",
    "Watch paused: it can no longer report in your DMs.",
)
# Nobody could tell, so it is withheld and never written a second time; the watch goes on.
_NOT_ALLOWED = ("skipped", "admission_denied:invoker_not_allowed", "active", None)
_COULD_NOT_TELL = ("skipped", "final_check_failed", "active", None)


@pytest.mark.parametrize(
    ("change", "delivered", "end"),
    [
        ("none", [_REPORT], ("delivered", None, "active", None)),
        # Paid for, and its access had just passed.
        ("budget_used_up", [_REPORT], ("delivered", None, "active", None)),
        ("budget_unreadable", [_REPORT], ("delivered", None, "active", None)),
        ("one_lookup_failed", [_REPORT], ("delivered", None, "active", None)),
        ("member_lookup_down", [], _COULD_NOT_TELL),
        ("one_member_fetch_failed", [_REPORT], ("delivered", None, "active", None)),
        ("member_fetch_down", [], _COULD_NOT_TELL),
        ("one_member_fetch_forbidden", [_REPORT], ("delivered", None, "active", None)),
        ("member_fetch_forbidden", [], _COULD_NOT_TELL),
        # The settings a session is prepared with (`require_prepared_settings`). Memory says
        # nothing of who may read the answer.
        ("memory_read_only", [_REPORT], ("delivered", None, "active", None)),
        # Read only to prepare the next input: its failure says nothing of the reader either.
        ("tool_rules_unreadable", [_REPORT], ("delivered", None, "active", None)),
        (
            "agent_kept_to_a_room",
            [],
            ("skipped", "admission_denied:runs_elsewhere", "active", None),
        ),
        # The mark Slack and Teams give a guest; on Discord the internal role decides.
        (
            "owner_is_marked_foreign",
            [],
            ("skipped", "admission_denied:client_requester", "active", None),
        ),
        ("internal_role_lost", [], _NOT_ALLOWED),
        ("internal_role_lost_shadow", [_REPORT], ("delivered", None, "active", None)),
        ("internal_role_lost_off", [_REPORT], ("delivered", None, "active", None)),
        ("rooms_known", [_REPORT], ("delivered", None, "active", None)),
        ("rooms_unknown", [], _COULD_NOT_TELL),
        ("room_shared", [], _ROOM_CLOSED),
        ("room_sealed", [], _ROOM_CLOSED),
        (
            "dms_off",
            [],
            ("cancelled", "watch_revoked", "paused", "Watch paused: Daimon DMs are off here."),
        ),
    ],
)
async def test_a_dm_report_leaves_only_if_its_last_check_passes(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    delivered: list[str],
    end: tuple[str, str | None, str, str | None],
) -> None:
    """Something changes after the provider answered and before the answer leaves."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)
    await _hold_audience_for(harness, change)
    if change == "tool_rules_unreadable":
        harness.with_safety(ToolSafetyPolicy(enabled=True, agent_rules=True))

    async def answered(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        async for chunk in answer("secret rows")(upstream, sid):
            await _while_it_was_written(harness, change)
            yield chunk

    harness.upstream.scripts = [answered]
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        try:
            with capture_logs() as logs:
                parts = await _offer_dm_report(harness, row)
        finally:
            if table := _UNREADABLE.get(change):
                await _readable_again(harness, table)
    if change in _UNREADABLE:
        refused = [e["error_type"] for e in logs if e["event"] == "turn.final_output_refused"]
        assert refused == ["ProgrammingError"], "the last check could not read it"
    if change == "one_lookup_failed":
        assert cast(_Unreachable, harness.members).failures == 0, "the lookup failed once"
    if change == "one_member_fetch_failed":
        assert harness.failing_member_fetches == 0, "the fetch failed once"
    assert (parts, await _report_end(harness, row)) == (delivered, end)
    assert harness.upstream.creates == 1


async def test_a_dm_report_whose_session_died_ends_as_a_failed_turn_and_never_runs_again(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A chat turn gets a replacement session here; a report gets none. The dead session also
    fails the last check, which says nothing of the owner."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)
    harness.upstream.kill_first_send = True
    parts = await _offer_dm_report(harness, row)
    end = await _report_end(harness, row)
    assert (parts, end) == ([], ("skipped", "dispatch_failed", "active", None))
    assert harness.upstream.creates == 1


@pytest.mark.parametrize(
    ("change", "later"),
    [
        # Refused at its start; the poll's own membership check is what pauses the watch.
        ("owner_left", ("skipped", "admission_denied:invoker_not_allowed", "active", None)),
        ("room_sealed", _ROOM_CLOSED),
    ],
)
async def test_a_dm_report_whose_turn_failed_ends_as_that_and_the_next_one_is_refused(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, change: str, later: tuple[str | None, ...]
) -> None:
    """A failed turn has no answer to withhold, so access lost meanwhile is for the next one."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)

    async def failed(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        await upstream.wait(lambda: bool(upstream.events(sid, "user.message")))
        if change == "owner_left":
            _members_now(harness, {})
        else:
            await _while_it_was_written(harness, change)
        error = {
            "type": "session.error",
            "id": "evt_error",
            "processed_at": datetime.now(UTC).isoformat(),
            "error": {
                "type": "model_rate_limited_error",
                "message": "rate limited",
                "retry_status": {"type": "terminal"},
            },
        }
        idle = turn_events(agent_text="", event_id_suffix=f"_{sid}")[-1]
        assert idle["type"] == "session.status_idle"
        upstream.state.events.setdefault(sid, []).extend([error, idle])
        yield sse_response([error, idle]).content

    harness.upstream.scripts = [failed]
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        parts = await _offer_dm_report(harness, row)
    failed_turn = ("skipped", "dispatch_failed", "active", None)
    assert (parts, await _report_end(harness, row)) == ([], failed_turn)

    async with harness.factory.begin() as db:
        again = await add_next_report(db, row)
    parts = await _offer_dm_report(harness, again)
    assert (parts, await _report_end(harness, again)) == ([], later)
    assert harness.upstream.creates == 1, "the next one ran no turn"


_DMS_OFF = ("cancelled", "watch_revoked", "paused", "Watch paused: Daimon DMs are off here.")
_NO_GRANT = (
    "cancelled",
    "watch_revoked",
    "paused",
    "Watch paused: you can no longer get DMs from Daimon here.",
)
_DELIVERED = ("delivered", None, "active", None)


@pytest.mark.parametrize(
    ("when", "change", "end"),
    [
        ("opening", "nothing", _DELIVERED),
        ("opening", "owner_pauses", ("cancelled", "watch_revoked", "paused", "owner_paused")),
        ("opening", "owner_edits", ("cancelled", "watch_revoked", "active", None)),
        ("opening", "dms_off", _DMS_OFF),
        ("opening", "grant_lost", _NO_GRANT),
        ("opening", "grant_role_lost", _NO_GRANT),
        ("opening", "allowed_role_lost", _NOT_ALLOWED),
        ("opening", "room_sealed", _ROOM_CLOSED),
        ("opening", "room_shared", _ROOM_CLOSED),
        ("opening", "rooms_unknown", _COULD_NOT_TELL),
        ("opening", "one_lookup_failed", _DELIVERED),
        ("opening", "member_lookup_down", _COULD_NOT_TELL),
        ("opening", "member_fetch_down", _COULD_NOT_TELL),
        ("opening", "grant_unreadable", _COULD_NOT_TELL),
        ("opening", "internal_role_lost", _NOT_ALLOWED),
        ("opening", "held_lookup_down", _COULD_NOT_TELL),
        ("opened", "nothing", _DELIVERED),
        ("opened", "owner_pauses", ("cancelled", "watch_revoked", "paused", "owner_paused")),
        ("opened", "owner_edits", ("cancelled", "watch_revoked", "active", None)),
        ("opened", "dms_off", _DMS_OFF),
        ("opened", "grant_lost", _NO_GRANT),
        ("opened", "room_sealed", _ROOM_CLOSED),
        ("opened", "internal_role_lost", _NOT_ALLOWED),
        ("opened", "internal_role_lost_shadow", _DELIVERED),
        ("opened", "internal_role_lost_off", _DELIVERED),
        ("opened", "held_lookup_down", _COULD_NOT_TELL),
        ("opened", "internal_role_unknown_shadow", _DELIVERED),
        ("opened", "one_member_fetch_forbidden", _DELIVERED),
        ("opened", "member_fetch_forbidden", _COULD_NOT_TELL),
        ("between_parts", "nothing", _DELIVERED),
        ("between_parts", "internal_role_lost", _NOT_ALLOWED),
        ("between_parts", "grant_role_lost", _NO_GRANT),
        ("between_parts", "allowed_role_lost", _NOT_ALLOWED),
        ("between_parts", "room_sealed", _ROOM_CLOSED),
        ("between_parts", "room_shared", _ROOM_CLOSED),
    ],
)
async def test_a_change_after_the_turn_is_seen_before_the_next_part_leaves(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    when: str,
    change: str,
    end: tuple[str, str | None, str, str | None],
) -> None:
    """The owner or an admin acts while Discord fails to open the direct message, while it
    opens it, or once the first part is there. Nobody tells the membership cache of a role that is gone."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)
    harness.roles[OWNER_A] = ("700",)
    await _hold_audience_for(harness, change)
    if change == "allowed_role_lost":
        policy = TenantAccessPolicy(invoker_role_ids=("700",))
        async with harness.factory.begin() as db:
            await seed_access_policy(db, tenant_id=harness.tenant.id, policy=policy)

    async def grant(*, out: tuple[str, ...] = ()) -> None:
        # Naming a role makes every check look the owner's roles up.
        listed = change == "grant_role_lost"
        alone = change in ("held_lookup_down", "internal_role_unknown_shadow")
        async with harness.factory.begin() as db:
            await set_grant(
                db,
                tenant_id=harness.tenant.id,
                agent_name="daimon",
                who="listed" if listed else "excluded",
                user_ids=out,
                # Where the audience is held, that alone makes every check look them up.
                group_ids=("700",) if listed else () if alone else ("888",),
                set_by=None,
                now=datetime.now(UTC),
            )

    await grant()

    async def meanwhile() -> None:
        if change == "grant_lost":
            return await grant(out=(OWNER_A,))
        if change.endswith("role_lost"):
            harness.roles[OWNER_A] = ()
            return
        if change not in ("nothing", "owner_pauses", "owner_edits"):
            return await _while_it_was_written(harness, change)
        if change != "nothing":
            async with harness.factory.begin() as db:
                await owner_acts(db, row, "pauses" if change == "owner_pauses" else "edits")

    if when == "opening":
        harness.failing_dm_opens = [meanwhile]
        text, whole = "secret rows", 1
    elif when == "opened":
        harness.during_dm_opens = [meanwhile]
        text, whole = "secret rows", 1
    else:
        harness.after_parts = [meanwhile]
        text, whole = "secret rows " * 200, 2
    harness.upstream.scripts = [answer(text)]
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        try:
            parts = await _offer_dm_report(harness, row)
        finally:
            if table := _UNREADABLE.get(change):
                await _readable_again(harness, table)
    waiting = (harness.failing_dm_opens, harness.during_dm_opens, harness.after_parts)
    assert waiting == ([], [], []), "it happened"
    sent = whole if end == _DELIVERED else whole - 1
    assert (len(parts), await _report_end(harness, row)) == (sent, end)
    if change == "one_lookup_failed":
        assert cast(_Unreachable, harness.members).failures == 0, "the second try could not tell"
    assert harness.upstream.creates == 1
    told = "Report deletions." if change == "owner_edits" else "Report changes."
    stopped = end[2] == "paused" or change == "owner_edits"
    async with harness.factory() as db:
        seen = await watch_as_seen(db, row)
    assert seen == (*end[2:], told, 2 if stopped else 1)


@pytest.mark.parametrize(
    ("change", "end", "fetches"),
    [
        # Nobody could tell: it waits for its next offer, as after a failed role lookup.
        ("member_fetch_forbidden", ("pending", None, "active", None), 1),
        ("held_lookup_down", ("pending", None, "active", None), 0),
        ("internal_role_lost", _NOT_ALLOWED, 0),
        ("internal_role_never_held", _NOT_ALLOWED, 0),
    ],
)
async def test_a_report_whose_owner_may_not_be_written_to_runs_no_turn(
    harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    end: tuple[str, str | None, str, str | None],
    fetches: int,
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)
    await _hold_audience_for(harness, change)
    await _while_it_was_written(harness, change)
    if change == "internal_role_never_held":
        # The member mirror knows it too.
        async with harness.factory.begin() as db:
            await workspace_members.upsert_member(
                db,
                tenant_id=harness.tenant.id,
                platform_user_id=OWNER_A,
                is_admin=False,
                now=datetime.now(UTC),
                role_ids=[],
            )
    assert await _offer_dm_report(harness, row) == []
    assert await _report_end(harness, row) == end
    assert harness.upstream.creates == 0
    left = harness.forbidden_member_fetches
    assert (1000 - left if left else 0) == fetches


async def test_a_refusal_stands_when_its_pause_cannot_be_written(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Direct messages go off while one is opened. The pause fails in the database, and before
    anything else is asked they are on again."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)
    failed: list[str] = []

    async def dms(*, on: bool) -> None:
        async with harness.factory.begin() as db:
            await set_dm_enabled(db, tenant_id=harness.tenant.id, enabled=on)

    async def off() -> None:
        async with harness.factory.begin() as db:
            await db.execute(
                text(
                    "CREATE FUNCTION no_pause() RETURNS trigger LANGUAGE plpgsql AS "
                    "$$ BEGIN RAISE EXCEPTION 'no pause'; END $$"
                )
            )
            await db.execute(
                text(
                    "CREATE TRIGGER no_pause BEFORE UPDATE ON watches FOR EACH ROW "
                    "WHEN (NEW.status = 'paused') EXECUTE FUNCTION no_pause()"
                )
            )
        await dms(on=False)

    def on_again(context: ExceptionContext) -> None:
        failed.append(type(context.original_exception).__name__)
        await_only(dms(on=True))

    engine = harness.factory.kw["bind"].sync_engine
    harness.failing_dm_opens = [off]
    harness.upstream.scripts = [answer("secret rows")]
    event.listen(engine, "handle_error", on_again)
    try:
        with monkeypatch.context() as quick, capture_logs() as logs:
            quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
            parts = await _offer_dm_report(harness, row)
    finally:
        event.remove(engine, "handle_error", on_again)
        async with harness.factory.begin() as db:
            await db.execute(text("DROP TRIGGER IF EXISTS no_pause ON watches"))
            await db.execute(text("DROP FUNCTION IF EXISTS no_pause()"))
    assert len(failed) == 1, "the pause failed once"
    async with harness.factory() as db:
        assert await dm_enabled(db, tenant_id=harness.tenant.id), "they are on again"
    assert (parts, await _report_end(harness, row)) == ([], _NOT_ALLOWED)
    (told,) = [entry for entry in logs if entry["event"] == "watch_report.pause_failed"]
    assert set(told) == {"event", "log_level", "tenant_id", "row_id", "error"}


async def test_a_late_pause_leaves_the_owners_own_pause_as_it_is(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The owner pauses the watch while its report is written, and direct messages close too."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)

    async def stopped(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        async for chunk in answer("secret rows")(upstream, sid):
            async with harness.factory.begin() as db:
                firing = await get_firing(db, row.idempotency_key)
                assert firing is not None
                await pause_watch(db, firing.watch_id)
                await set_dm_enabled(db, tenant_id=harness.tenant.id, enabled=False)
            yield chunk

    harness.upstream.scripts = [stopped]
    told: list[str] = []
    bot = _report_bot(harness, told)
    await dispatch_watch_report(
        harness.factory,
        row,
        run_report=bot._run_watch_report,
        dispatch_errors=(discord.HTTPException,),
    )
    await bot._poll_watch_import_notices()
    end = ("cancelled", "watch_revoked", "paused", "owner_paused")
    assert (told, await _report_end(harness, row)) == ([], end)
    async with harness.factory() as db:
        firing = await get_firing(db, row.idempotency_key)
        assert firing is not None
        watch = await get_watch(db, firing.watch_id)
    assert watch is not None
    assert (firing.revision, watch.revision) == (1, 2), "moved on once, by its owner"


async def test_a_watch_edited_during_its_report_is_paused_by_its_next_one(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The edit's own report judged the old watch, so closing direct messages stops only it."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)

    async def edited(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        async for chunk in answer("secret rows")(upstream, sid):
            async with harness.factory.begin() as db:
                firing = await get_firing(db, row.idempotency_key)
                assert firing is not None
                await update_watch(
                    db,
                    firing.watch_id,
                    tenant_id=harness.tenant.id,
                    owner_account_id=harness.accounts[OWNER_A],
                    expected_revision=1,
                    edit=WatchEdit(instructions="Report deletions."),
                    now=datetime.now(UTC),
                )
                await set_dm_enabled(db, tenant_id=harness.tenant.id, enabled=False)
            yield chunk

    harness.upstream.scripts = [edited]
    assert await _offer_dm_report(harness, row) == []
    assert await _report_end(harness, row) == ("cancelled", "watch_revoked", "active", None)

    async with harness.factory.begin() as db:
        later = await add_next_report(db, row)
    assert await _offer_dm_report(harness, later) == []
    closed = ("cancelled", "watch_revoked", "paused", "Watch paused: Daimon DMs are off here.")
    assert await _report_end(harness, later) == closed
    assert harness.upstream.creates == 1, "the later report ran no turn"


async def test_the_owner_of_a_withheld_report_is_told_that_its_watch_is_paused(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Through the bot's own notice poller, in the DM that did not get the report."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    row = await _due_dm_report(harness)

    async def sealed(upstream: Upstream, sid: str) -> AsyncIterator[bytes]:
        async for chunk in answer("secret rows")(upstream, sid):
            await _while_it_was_written(harness, "room_sealed")
            yield chunk

    harness.upstream.scripts = [sealed]
    told: list[str] = []
    bot = _report_bot(harness, told)
    await dispatch_watch_report(
        harness.factory,
        row,
        run_report=bot._run_watch_report,
        dispatch_errors=(discord.HTTPException,),
    )
    for _ in range(2):
        await bot._poll_watch_import_notices()
    assert told == [
        'Your watch "Report changes." in Acme paused: it can no longer report in your DMs.'
    ]
