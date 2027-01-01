"""The check on a contained run's provider calls: real rows, the SDK, and the HTTP stand-in."""

from __future__ import annotations

import ast
import asyncio
import copy
import json
import os
import traceback
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import httpx
import jwt as pyjwt
import pytest
from daimon.core._models import (
    Account,
    ContainedSession,
    ExecutionGrant,
    GeminiRecord,
    McpToken,
    PlatformPrincipal,
    ProviderBindingSlot,
    Tenant,
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.contained_run import (
    ContainedGrant,
    KindRules,
    RunIdentity,
    authority,
    prove_checked,
)
from daimon.core.errors import DaimonError
from daimon.core.execution_grant import current_execution, current_routine_start_private
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import mint_agent_mcp_token, token_jti
from daimon.core.membership import Membership
from daimon.core.routine_approval import private_run, revision_now
from daimon.core.session_mutation import session_mutation_fence
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.stores import contained_sessions
from daimon.core.stores.execution_grants import (
    read_routine_execution,
    record_tools_digest,
    retire_routine_execution,
)
from daimon.core.stores.gemini_runtime_state import delete_records_for_account
from daimon.core.stores.mux_state import PostgresStateStore, get_binding, put_binding
from daimon.core.stores.routines import get_routine
from daimon.core.turn import contained_dispatch
from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
from daimon.core.turn.contained_dispatch import ContainedDispatch, contained_environment
from daimon.core.turn.errors import AdmissionDenied, DmSourceSealedError
from daimon.core.turn.gemini import GeminiTurnIO
from daimon.core.turn.gemini_state import PostgresGeminiStorage
from daimon.core.turn.mutation_gate import SharedGate, initial_send_check, unattended_gate
from daimon.core.turn.persistence import TurnPersistence
from daimon.core.turn.unattended import native_owner_gate
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.coordination import wait_parked
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.settings_mock import bare_settings
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, Scope, SkillRef, ThreadRef
from mux.contracts.resources import AgentSpec, MCPConnection, ProviderBinding, SessionSpec
from mux.drivers.gemini import BASE_AGENT, DispatchFacts, GeminiManagedAgents, SDKTransport
from mux.drivers.gemini.flash import FLASH_PRIMARY
from mux.drivers.gemini.mcp_auth import Binding, BoundCredential
from mux.drivers.gemini.transport import dispatching
from mux.errors import ContainmentRefused, ProviderError, UnsupportedCapability
from mux.profiles.gemini import CONTAINED_TOOLS, SESSION_NAMESPACE
from mux.state.lease import Slot
from mux.testing.drivers.gemini.edge import Edge, setup_failed
from mux.testing.isolated_sdk import build_gemini_client
from pydantic import JsonValue
from sqlalchemy import Insert, delete, event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import QueuePool
from structlog.testing import capture_logs
from structlog.typing import EventDict

from ..conftest import wait_for_pg_blocker
from ..test_contained_run import WATCH_SESSION, watch_run
from ..test_private_job import attached_settings

SECRET = b"s" * 32
OWN, RECORDS = "https://mcp.invalid/mcp", "https://mcp.invalid/mcp/connectors/case-records"
FACTS = DispatchFacts("first", "env-1", None)
OFFLINE: dict[str, JsonValue] = {"sources": [], "network": "disabled"}
STAND_IN = {
    "type": "function",
    "name": "daimon_no_tools",
    "description": "No tools are available. Never call this; answer directly.",
    "parameters": {"type": "object", "properties": {}},
}
_RECORDS: dict[str, Any] = {
    "servers": (("case-records", RECORDS),),
    "connector_reads": (("case-records", frozenset({"read"})),),
    "definition_urls": (("case-records", "https://records.example.test/mcp"),),
}
"""A server the run dials itself, which only a kind other than a private job may have."""
PRIVATE_JOB = KindRules(dispatched=True)
ONE_REQUEST = KindRules(continued=False, dispatched=True)


@dataclass
class Rig:
    sessions: async_sessionmaker[AsyncSession]
    run: RunIdentity
    routine: uuid.UUID
    grant: ContainedGrant
    token: str
    other_token: str
    transport: Callable[[ContainedDispatch], SDKTransport]
    owner_gate: SharedGate
    edge: Edge
    settings: Settings | None = field(default_factory=bare_settings)
    arrived: Callable[[], Awaitable[None]] | None = None
    """Runs when a request reaches the provider, before it answers."""

    @property
    def posts(self) -> list[tuple[str, dict[str, Any]]]:
        """What reached the provider: each kind of call, in the order it came."""
        edge = self.edge
        calls = (("environments", edge.environments), ("interactions", edge.posts))
        assert edge.uploads == []
        return [(kind, json.loads(body)) for kind, bodies in calls for body in bodies]

    def check(
        self,
        rules: KindRules | None = None,
        grant: ContainedGrant | None = None,
        made: type[ContainedDispatch] = ContainedDispatch,
        listed: frozenset[str] | None = frozenset({"now", "convert"}),
    ) -> ContainedDispatch:
        """A new check object, as another worker would build for this run."""
        return made(
            self.sessions,
            self.settings,
            rules=rules,
            hold=ContainedHold(self.run, VerifiedGrant(grant or self.grant), listed),
            secret=SECRET,
            owner_gate=self.owner_gate,
            slot=self.slot,
        )

    @property
    def slot(self) -> Slot:
        channel = ChannelRef(
            tenant_id=str(self.run.tenant_id),
            platform=self.run.platform or "",
            channel_id=self.run.channel_id or "",
        )
        return Slot(
            thread=ThreadRef(channel=channel, thread_id="thread"),
            account_id=str(self.run.account_id),
        )

    async def start(self, check: ContainedDispatch, session_id: str = "first") -> None:
        """Make the run's session and bind the run to it, as preparation does."""
        await check.session(session_id)
        await self.bind(session_id)

    async def bind(self, session_id: str) -> None:
        async with self.sessions.begin() as db:
            prior = await get_binding(db, self.slot)
            generation = 0 if prior is None else prior.generation
            bound = ProviderBinding(
                id=f"binding-{self.run.id}",
                thread=self.slot.thread,
                provider="gemini",
                profile="gemini.interactions",
                native_refs={"session": session_id},
                generation=generation + 1,
                config_revision=1,
                legacy_account_id=self.slot.account_id,
            )
            await put_binding(db, bound, expected_generation=generation)

    def body(self, token: str | None = None) -> dict[str, Any]:
        headers = {"Authorization": f"Bearer {token or self.token}"}
        servers = [("daimon_mcp", OWN, sorted(self.grant.daimon_tools, reverse=True))]
        servers += [("case_records", url, ["read"]) for _, url in self.grant.servers]
        return {
            "agent": "antigravity-preview-09-2026",
            "agent_config": {"type": "antigravity", "model": FLASH_PRIMARY},
            "environment": "env-1",
            "input": [{"type": "text", "text": "private words"}],
            "tools": [
                {
                    "type": "mcp_server",
                    "name": name,
                    "url": url,
                    "allowed_tools": [{"mode": "auto", "tools": tools}],
                    "headers": dict(headers),
                }
                for name, url, tools in servers
            ],
        }

    async def given(self, grant: ContainedGrant) -> Rig:
        """This run with another grant, and a credential signed for exactly that one."""
        async with self.sessions.begin() as db:
            token = await _credential(db, self.run, self.routine, grant)
        return replace(self, grant=grant, token=token)

    async def send(
        self,
        check: ContainedDispatch,
        body: dict[str, Any],
        facts: DispatchFacts = FACTS,
        *,
        status: int | None = None,
        gate: Callable[[], Awaitable[None]] | None | Literal["owner's"] = "owner's",
    ) -> None:
        """Post `body` as the driver does: its server headers are the driver's own. The
        runner's gate is the owner's, as in an unattended turn, or the test's."""
        final = copy.deepcopy(body)
        servers = [tool for tool in final.get("tools", []) if "headers" in tool]
        secrets = {
            tool["url"]: tool.pop("headers")["Authorization"].removeprefix("Bearer ")
            for tool in servers
        }

        async def resolve(_scope: Scope, _reference: str, url: str) -> str:
            return secrets[url]

        binding = Binding(
            Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z"),
            tuple(
                MCPConnection(name=tool["name"], url=tool["url"], credential_ref="caller")
                for tool in servers
            ),
            resolve,
            json.dumps(final, sort_keys=True),
        )
        for tool in servers:
            bearer = BoundCredential("Bearer " + secrets[tool["url"]], binding)
            tool["headers"] = {"Authorization": bearer}
        number = len(self.edge.posts) + 1
        reply = {"id": f"i-{number}", "status": "completed", "environment_id": "env-1"}
        self.edge.responses = deque([status or reply])
        token = unattended_gate.set(self.owner_gate if gate == "owner's" else gate)
        try:
            with dispatching(facts):
                await self.transport(check).create(final)
        finally:
            unattended_gate.reset(token)

    async def withdraw(self) -> None:
        async with self.sessions.begin() as db:
            await set_routine_private(db, self.routine, private=False)

    async def proven(self) -> bool:
        """Whether a call with this run's credential would read as its owner now."""
        async with self.sessions() as db:
            live = await get_routine(db, self.routine, tenant_id=self.run.tenant_id)
            assert live is not None
            return await private_run(db, self.settings, live, self.run.id, started_private=True)

    async def digest(self) -> str | None:
        async with self.sessions() as db:
            fire = await read_routine_execution(db, self.run.tenant_id, self.routine, self.run.id)
        assert fire is not None
        return fire.tools_digest


async def _credential(
    db: AsyncSession, run: RunIdentity, routine: uuid.UUID | None, grant: ContainedGrant
) -> str:
    """The credential of a contained run, signed for `grant`: a private job's names its fire."""
    fire = None if routine is None else (routine, run.id)
    held = current_execution.set(fire)
    private = current_routine_start_private.set(None if fire is None else True)
    try:
        return await mint_agent_mcp_token(
            db,
            account_id=run.account_id,
            tenant_id=run.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=run.tenant_id, ma_agent_id=run.agent_id),
            label="turn",
            secret=SECRET,
            now=datetime.now(UTC),
            ttl_days=120 / 86400,  # pyright: ignore[reportArgumentType]
            chat_execution=True,
            surface="provider_turn",
            platform=run.platform,
            channel_id=run.channel_id,
            routine_fire=fire,
            contained_grant=grant,
            contained_id=run.id,
        )
    finally:
        current_routine_start_private.reset(private)
        current_execution.reset(held)


@asynccontextmanager
async def _rig(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[Rig]:
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        routine = await new_routine(
            db, tenant, agent_id="agent_one", created_by_user_id="42", destination_kind="dm"
        )
        await set_routine_private(db, routine.id)
        live = await get_routine(db, routine.id, tenant_id=tenant.id)
        assert live is not None
        now = datetime.now(UTC)
        executions = [
            await new_routine_execution(
                db,
                tenant_id=tenant.id,
                routine_id=routine.id,
                revision=await revision_now(db, live),
                expires_at=now + timedelta(minutes=5),
            )
            for _ in range(2)
        ]
        run = RunIdentity(
            "private_job",
            executions[0],
            tenant.id,
            account.id,
            "agent_one",
            "dm:private",
            tenant.platform,
        )
        grant = ContainedGrant(
            "private_job", frozenset({"now", "convert"}), frozenset(), (), (), (), "agent_one", OWN
        )
        tokens = [
            await _credential(db, replace(run, id=execution), routine.id, grant)
            for execution in executions
        ]

    async with _provider(sessions, run, routine.id, grant, tokens) as made:
        yield made


@asynccontextmanager
async def _provider(
    sessions: async_sessionmaker[AsyncSession],
    run: RunIdentity,
    routine: uuid.UUID,
    grant: ContainedGrant,
    tokens: list[str],
) -> AsyncIterator[Rig]:
    """The SDK on a fake HTTP edge, for one stored run."""

    async def handle(call: httpx.Request) -> httpx.Response:
        if made.arrived is not None:
            await made.arrived()
        return await edge.handle(call)

    edge = Edge()
    edge.environment = {"id": "e-1", "environment_key": "key-1"}
    with build_gemini_client(transport=httpx.MockTransport(handle), api_key="offline") as client:
        async with client.aio:
            made = Rig(
                sessions,
                run,
                routine,
                grant,
                tokens[0],
                tokens[-1],
                lambda check: SDKTransport(client, dispatch_check=check),
                _gate_of(sessions, run, _Members(("71",))),
                edge,
            )
            yield made


@pytest.fixture
async def rig(db_session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[Rig]:
    async with _rig(db_session_factory) as made:
        yield made


@pytest.fixture
async def workers(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Rig]:
    """The rig on real connections of its own, as several workers have."""
    async with _rig(async_sessionmaker(db_committing_engine, expire_on_commit=False)) as made:
        yield made


async def test_the_checked_request_is_the_one_that_leaves(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    await rig.send(check, rig.body())
    assert rig.posts == [("interactions", {**rig.body(), "background": True, "store": True})]


@pytest.mark.parametrize(
    ("listed", "noted"),
    [
        ({"now", "convert"}, ["convert", "now"]),
        ({"convert"}, ["convert"]),
        (set[str](), list[str]()),
    ],
    ids=["all", "one-closed", "all-closed"],
)
async def test_a_request_is_noted_with_the_tools_its_run_was_listed(
    rig: Rig, listed: set[str], noted: list[str]
) -> None:
    check = rig.check(listed=frozenset(listed))
    await rig.start(check)
    await rig.send(check, rig.body())
    async with rig.sessions() as db:
        (row,) = await contained_sessions.of_run(db, rig.run)
    assert row.surface == [("daimon_mcp", noted)]
    assert len(rig.posts) == 1


async def test_a_request_is_noted_with_each_server_its_kind_may_dial(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A private job dials only ours. A watch report may dial both, and is not sent yet
    (`KindRules.dispatched`): this check sends it, as the watch's own change will."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")

    class Opened(ContainedDispatch):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self._rules = PRIVATE_JOB

    grant = ContainedGrant(
        "watch_report",
        frozenset({"now", "convert"}),
        frozenset(),
        (),
        agent_id="agent_bound",
        own_url=OWN,
        **_RECORDS,
    )
    async with db_session_factory.begin() as db:
        run = await watch_run(db, "dm")
        token = await _credential(db, run, None, grant)
    async with _provider(db_session_factory, run, uuid.uuid4(), grant, [token]) as rig:
        check = rig.check(made=Opened)
        await rig.start(check, WATCH_SESSION)
        await rig.send(check, rig.body(), replace(FACTS, session_id=WATCH_SESSION))
        assert len(rig.posts) == 1
    async with db_session_factory() as db:
        (row,) = await contained_sessions.of_run(db, run)
    assert row.surface == [("case_records", ["read"]), ("daimon_mcp", ["convert", "now"])]


async def test_a_request_whose_tools_were_never_listed_is_refused(rig: Rig) -> None:
    check = rig.check(listed=None)
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="private_job: credential"):
        await rig.send(check, rig.body())
    assert rig.posts == []


async def test_what_a_request_rests_on_is_committed_before_it_is_posted(
    workers: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The provider asks our server before it answers the create, so another connection must
    see the run's session, its noted request and its credential's grant by then."""
    check = workers.check()
    await workers.start(check)
    jti = token_jti(workers.token)
    original, seen = httpx.MockTransport.handle_async_request, list[object]()

    async def early(self: httpx.MockTransport, call: httpx.Request) -> httpx.Response:
        async with workers.sessions() as db:
            (row,) = await contained_sessions.of_run(db, workers.run)
            token = await db.get(McpToken, jti)
        assert token is not None
        seen.append((row.session_id, row.surface, row.request_posted_at is None, token.contained))
        return await original(self, call)

    monkeypatch.setattr(httpx.MockTransport, "handle_async_request", early)
    await workers.send(check, workers.body())
    surface = [("daimon_mcp", ["convert", "now"])]
    assert seen == [("first", surface, False, workers.grant.to_record())]


def _tools(change: Callable[[list[Any]], object]) -> Callable[[dict[str, Any]], object]:
    return lambda body: change(body["tools"])


EXTRA = {"type": "mcp_server", "name": "other", "url": "https://mcp.invalid/mcp/connectors/other"}
ALTERED: dict[str, tuple[Callable[[dict[str, Any]], object], str]] = {
    "extra-tool": (
        _tools(lambda t: t[0]["allowed_tools"][0]["tools"].append("write_page")),
        "tools",
    ),
    "missing-tool": (_tools(lambda t: t[0]["allowed_tools"][0]["tools"].pop()), "tools"),
    "repeated-tool": (
        _tools(lambda t: t[0]["allowed_tools"][0]["tools"].append("now")),
        "tools",
    ),
    "no-allowlist": (_tools(lambda t: t[0].pop("allowed_tools")), "tools"),
    "extra-server": (_tools(lambda t: t.append(EXTRA)), "tools"),
    "missing-server": (_tools(lambda t: t.pop()), "tools"),
    "repeated-server": (_tools(lambda t: t.__setitem__(1, copy.deepcopy(t[0]))), "tools"),
    "built-in": (_tools(lambda t: t.append({"type": "google_search"})), "tools"),
    "built-in-instead": (_tools(lambda t: t.__setitem__(1, {"type": "code_execution"})), "tools"),
    "stand-in-beside": (_tools(lambda t: t.append(STAND_IN)), "tools"),
    "stand-in-alone": (_tools(lambda t: t.__setitem__(slice(None), [STAND_IN])), "tools"),
    "empty": (_tools(lambda t: t.clear()), "tools"),
    "none": (lambda b: b.pop("tools"), "tools"),
    "own-elsewhere": (
        _tools(lambda t: t[0].__setitem__("url", "https://elsewhere.invalid/mcp")),
        "tools",
    ),
    "connector-elsewhere": (_tools(lambda t: t[1].__setitem__("url", OWN)), "tools"),
    "no-header": (_tools(lambda t: t[1].pop("headers")), "tools"),
    "other-header": (_tools(lambda t: t[1]["headers"].__setitem__("X-Extra", "1")), "credential"),
    "not-a-token": (
        _tools(lambda t: t[1].__setitem__("headers", {"Authorization": "Bearer words"})),
        "credential",
    ),
    "named-agent": (lambda b: b.__setitem__("agent", "agents/other"), "agent"),
    "inline-environment": (
        lambda b: b.__setitem__("environment", {"type": "remote", "sources": []}),
        "environment",
    ),
    "foreign-environment": (lambda b: b.__setitem__("environment", "env-2"), "environment"),
    "no-environment": (lambda b: b.pop("environment"), "environment"),
    "foreign-previous": (
        lambda b: b.__setitem__("previous_interaction_id", "elsewhere"),
        "continuation",
    ),
}


@pytest.mark.parametrize("case", list(ALTERED))
async def test_any_other_request_is_refused(rig: Rig, case: str) -> None:
    rig = await rig.given(replace(rig.grant, **_RECORDS))
    check, body = rig.check(), rig.body()
    change, reason = ALTERED[case]
    change(body)
    await rig.start(check)
    with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
        await check.request(body)
    assert (refused.value.resource_id, refused.value.reason) == ("first", f"private_job: {reason}")
    async with rig.sessions() as db:
        row = await contained_sessions.get(db, rig.run, session_id="first")
    assert row is not None and row.request_posted_at is None
    if case == "other-header":
        return  # The driver writes the headers, so no caller can add one.
    # The driver refuses some of these shapes itself, before the check.
    with pytest.raises((ContainmentRefused, UnsupportedCapability, ProviderError)):
        await rig.send(check, body)
    assert rig.posts == []


@pytest.mark.parametrize("wrong", ["another-run", "another-key"])
async def test_a_credential_that_is_not_the_runs_own_is_not_sent(rig: Rig, wrong: str) -> None:
    """The run's own claim does not help where another key signed it."""
    token = rig.other_token
    if wrong == "another-key":
        claims = pyjwt.decode(rig.token, options={"verify_signature": False})
        token = pyjwt.encode(claims, "another-key-of-the-right-length-for-hs256", algorithm="HS256")
        assert pyjwt.decode(token, options={"verify_signature": False}) == claims
    check = rig.check()
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="private_job: credential"):
        await rig.send(check, rig.body(token))
    assert rig.posts == []
    async with rig.sessions() as db:
        (row,) = await contained_sessions.of_run(db, rig.run)
    assert row.request_posted_at is None


async def test_a_named_agent_is_the_verified_one(rig: Rig) -> None:
    check = rig.check()
    check.verified(rig.grant, "agents/verified")
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="private_job: agent"):
        await rig.send(check, rig.body())
    await rig.send(check, {**rig.body(), "agent": "agents/verified"})
    assert [body["agent"] for _, body in rig.posts] == ["agents/verified"]


@pytest.mark.parametrize("stand_in", [True, False])
async def test_an_empty_grant_sends_the_stand_in_alone_where_the_kind_may(
    rig: Rig, stand_in: bool
) -> None:
    empty = ContainedGrant("private_job", frozenset(), frozenset(), (), (), (), "agent_one", OWN)
    check = rig.check(KindRules(stand_in=stand_in, dispatched=True), empty)
    await rig.start(check)
    body = {**rig.body(), "tools": [STAND_IN]}
    with nullcontext() if stand_in else pytest.raises(ContainmentRefused, match="tools"):
        await rig.send(check, body)
    with pytest.raises(ContainmentRefused, match="tools"):
        await rig.send(check, rig.body())
    with pytest.raises(ContainmentRefused, match="tools"):
        await rig.send(check, {**rig.body(), "tools": []})
    assert [body["tools"] for _, body in rig.posts] == ([[STAND_IN]] if stand_in else [])


async def test_nothing_passes_before_a_grant_is_verified(rig: Rig) -> None:
    check = rig.check()
    check.hold.clear()
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
        await rig.send(check, rig.body())
    assert rig.posts == []


async def test_only_an_empty_offline_environment_is_made(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    facts = replace(FACTS, environment_id=None)
    for config in (
        {"sources": []},
        {"sources": [], "network": {"allowlist": [{"domain": "example.test"}]}},
        {
            "sources": [{"type": "inline", "target": "a", "content": "private"}],
            "network": "disabled",
        },
        {**OFFLINE, "setup": "private"},
    ):
        with (
            dispatching(facts),
            pytest.raises(ContainmentRefused, match="private_job: environment"),
        ):
            await rig.transport(check).create_environment(config)
    assert rig.posts == []
    with dispatching(facts):
        await rig.transport(check).create_environment(OFFLINE)
    assert rig.posts == [("environments", OFFLINE)]


def _driver(rig: Rig, check: ContainedDispatch) -> tuple[GeminiManagedAgents, Scope]:
    """The driver as the host builds it for the run, with its stored records and journal."""
    scope = Scope(
        tenant_id=str(rig.run.tenant_id),
        account_id=str(rig.run.account_id),
        principal_id="p",
        authorization_id="z",
    )
    driver = GeminiManagedAgents(
        rig.transport(check),
        storage=PostgresGeminiStorage(rig.sessions, scope=scope, project="project"),
        state_store=PostgresStateStore(rig.sessions),
        account_scope_id="project",
    )
    return driver, scope


async def _create(driver: GeminiManagedAgents, scope: Scope, key: str = "session") -> ResourceRef:
    """Make the run's session, held to a grant without tools."""
    agent = await driver.agents.create(
        scope,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id=FLASH_PRIMARY)),
        key="agent",
    )
    environment = await driver.environments.create(
        scope, contained_environment("run"), key="environment"
    )
    channel = ChannelRef(tenant_id=scope.tenant_id, platform="discord", channel_id="dm:private")
    thread = ThreadRef(channel=channel, thread_id="thread")
    settings = {
        "thread": thread.model_dump(mode="json"),
        "binding_id": "binding",
        CONTAINED_TOOLS: {},
    }
    extension = ExtensionConfig(namespace=SESSION_NAMESPACE, version=1, value=settings)
    spec = SessionSpec(
        agent=agent.ref,
        agent_revision=agent.revision,
        environment=environment.ref,
        config_revision=1,
        extensions={SESSION_NAMESPACE: extension},
    )
    return (await driver.sessions.create(scope, spec, key=key)).ref


async def test_the_driver_makes_the_environment_the_check_allows(workers: Rig) -> None:
    created = await _create(*_driver(workers, workers.check()))
    async with workers.sessions() as db:
        rows = await contained_sessions.of_run(db, workers.run)
    assert [row.session_id for row in rows] == [created.id]
    assert workers.posts == [("environments", OFFLINE)]


@pytest.mark.parametrize("parent", ["account", "workspace"])
async def test_a_deletion_that_waits_for_the_drivers_record_goes_on(
    workers: Rig, parent: str
) -> None:
    """The driver asks for a session while it holds its account's record. The deletion holds
    the account or the workspace by then, and waits for that record."""
    run = workers.run
    model, id_ = (Account, run.account_id) if parent == "account" else (Tenant, run.tenant_id)
    deleting: list[asyncio.Task[None]] = []
    async with workers.sessions() as deletion:
        waiter = (await deletion.scalars(text("SELECT pg_backend_pid()"))).one()

        async def delete_the_rest() -> None:
            if parent == "account":
                await delete_records_for_account(deletion, account_id=run.account_id)
                person = PlatformPrincipal.account_id == run.account_id
                await deletion.execute(delete(PlatformPrincipal).where(person))
            await deletion.execute(delete(model).where(model.id == id_))
            await deletion.commit()

        class Interrupted(ContainedDispatch):
            async def session(self, session_id: str) -> None:
                await deletion.execute(select(model.id).where(model.id == id_).with_for_update())
                async with workers.sessions() as db:
                    holder = await db.scalars(
                        text(
                            "SELECT DISTINCT pid FROM pg_locks WHERE mode = 'RowShareLock' "
                            "AND relation = 'gemini_records'::regclass"
                        )
                    )
                    blocker = holder.one()
                deleting.append(asyncio.create_task(delete_the_rest()))
                await wait_for_pg_blocker(
                    workers.sessions,
                    blocker=blocker,
                    waiter=waiter,
                    work=deleting[0],
                    boundary="the deletion waits for the driver's record",
                )
                await super().session(session_id)

        with pytest.raises(ContainmentRefused) as refused:
            async with hang_limit("the run's session to be refused"):
                await _create(*_driver(workers, workers.check(made=Interrupted)))
        async with hang_limit("the deletion"):
            await deleting[0]
    assert refused.value.reason == "private_job: check failed (DBAPIError)"
    async with workers.sessions() as db:
        assert await contained_sessions.of_run(db, run) == []
        assert await db.scalar(select(func.count()).select_from(GeminiRecord)) == 0
        assert await db.get(model, id_) is None
    assert workers.posts == []


async def test_an_environment_made_outside_any_session_is_not_an_error(rig: Rig) -> None:
    """A self-hosted environment is created before a session exists: no dispatch facts. This
    check refuses it; one already made is no error to be told of."""
    check = rig.check()
    with pytest.raises(ContainmentRefused, match="private_job: no session"):
        await rig.transport(check).create_self_hosted_environment()
    assert rig.posts == []
    await check.made("environment", "e-1", "digest")


async def test_no_file_is_uploaded(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    for facts in (FACTS, replace(FACTS, pin=SkillRef(id="guide", version="1"))):
        with dispatching(facts), pytest.raises(ContainmentRefused, match="private_job: upload"):
            await rig.transport(check).upload_archive("env-1", "x", b"bytes", overwrite=True)
    assert rig.posts == []


async def test_no_environment_is_made_after_the_run_lost_its_authority(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    await rig.withdraw()
    with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
        await rig.transport(check).create_environment(OFFLINE)
    assert refused.value.reason == "private_job: the run's authority ended"
    assert rig.posts == []


@pytest.mark.parametrize("asked", ["session", "environment", "request"])
@pytest.mark.parametrize("rules", [None, PRIVATE_JOB], ids=["its-own", "a-private-job's"])
@pytest.mark.parametrize(
    "case", ["new_thread", "thread", "own_channel", "unregistered", "narrowed"]
)
async def test_a_kind_that_is_not_sent_here_is_refused_before_anything_is_asked(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, case: str, rules: KindRules | None, asked: str
) -> None:
    """A live watch report with its authority, wherever it is delivered; a kind without rules;
    and a private job whose caller allows less. No rules that a caller gives open a kind: the
    watch's own change turns its one rule round."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    run = rig.run
    async with rig.sessions.begin() as db:
        if case == "narrowed":
            rules = KindRules()
        elif case == "unregistered":
            run = replace(run, kind="other")
        else:
            run, chat = await watch_run(db, "thread" if case == "thread" else "new_thread"), None
            if case == "own_channel":
                run = replace(run, channel_id="4241")
            else:
                chat = WATCH_SESSION
            assert await authority(db, None, run, session_id=chat)
        if asked != "session":
            assert await contained_sessions.register(db, run, session_id="first")
    kept = replace(rig, run=run)
    if asked != "session":
        await kept.bind("first")
    gate = unattended_gate.set(rig.owner_gate)
    try:
        # The second one has no database to ask.
        for sessions in (rig.sessions, async_sessionmaker[AsyncSession]()):
            check = replace(kept, sessions=sessions).check(rules)
            with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
                if asked == "session":
                    await check.session("first")
                elif asked == "environment":
                    await kept.transport(check).create_environment(OFFLINE)
                else:
                    await kept.send(check, kept.body())
            assert refused.value.reason == f"{run.kind}: this kind is not sent here yet"
    finally:
        unattended_gate.reset(gate)
    assert rig.posts == []
    async with rig.sessions() as db:
        rows = await contained_sessions.of_run(db, run)
    assert [(row.session_id, row.request_posted_at) for row in rows] == (
        [] if asked == "session" else [("first", None)]
    )


async def _refusing(_db: AsyncSession | None = None) -> None:
    raise RuntimeError("private words")


@pytest.mark.parametrize(
    ("gate", "reason"),
    [
        (SharedGate(_refusing), "check failed (RuntimeError)"),
        (_refusing, "the turn's gate needs its own connection"),
    ],
    ids=["refuses", "opens-its-own-connection"],
)
async def test_a_refusing_gate_is_a_refusal_before_the_post(
    rig: Rig, gate: Callable[[], Awaitable[None]], reason: str
) -> None:
    check = rig.check()
    await rig.start(check)
    token = unattended_gate.set(gate)
    try:
        with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
            await rig.transport(check).create_environment(OFFLINE)
    finally:
        unattended_gate.reset(token)
    assert refused.value.reason == f"private_job: {reason}"
    assert "private words" not in "".join(traceback.format_exception(refused.value))
    assert rig.posts == []


async def test_a_second_session_needs_its_announcement(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    with pytest.raises(ContainmentRefused) as refused:
        await check.session("second")
    assert refused.value.resource_id == "second"
    with (
        dispatching(replace(FACTS, session_id="second")),
        pytest.raises(ContainmentRefused, match="not a session of the run"),
    ):
        await rig.transport(check).create_environment(OFFLINE)
    with check.replacing("unknown"), pytest.raises(ContainmentRefused):
        await check.session("second")
    with check.replacing("first"):
        await check.session("second")
    with pytest.raises(ContainmentRefused):
        await check.session("third")
    async with rig.sessions() as db:
        rows = await contained_sessions.of_run(db, rig.run)
    assert [(row.session_id, row.replaces) for row in rows] == [
        ("first", None),
        ("second", "first"),
    ]


class _ArchivedMeanwhile(AsyncSession):
    """A real session; another connection archives every workspace right after an insert."""

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        done = await super().execute(statement, *args, **kwargs)
        if isinstance(statement, Insert):
            async with AsyncSession(self.bind) as other:
                await other.execute(update(Tenant).values(archived_at=datetime.now(UTC)))
                await other.commit()
        return done


async def test_a_refused_registration_leaves_no_session(
    workers: Rig, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, class_=_ArchivedMeanwhile)
    with pytest.raises(ContainmentRefused, match="the run has another session"):
        await replace(workers, sessions=sessions).check().session("first")
    async with workers.sessions() as db:
        assert await contained_sessions.of_run(db, workers.run) == []


async def test_only_the_session_the_run_goes_on_in_sends(rig: Rig) -> None:
    """A replacement may not send before the run is bound to it, nor its predecessor after."""
    check, second = rig.check(), replace(FACTS, session_id="second")
    await rig.start(check)
    await rig.send(check, rig.body())
    with check.replacing("first"):
        await check.session("second")
    with pytest.raises(ContainmentRefused, match="the run goes on in another session"):
        await rig.send(check, rig.body(), second)
    await rig.send(check, rig.body())
    await rig.bind("second")
    with pytest.raises(ContainmentRefused, match="the run goes on in another session"):
        await rig.send(check, rig.body())
    await rig.send(check, rig.body(), second)
    assert [path for path, _ in rig.posts] == ["interactions"] * 3
    async with rig.sessions() as db:
        rows = await contained_sessions.of_run(db, rig.run)
    assert {row.session_id for row in rows if row.request_posted_at} == {"first", "second"}


async def test_an_abandoned_replacement_does_not_stop_the_run(rig: Rig) -> None:
    """Its worker stopped before the run was bound to `second`; another one replaces again."""
    check = rig.check()
    await rig.start(check)
    with check.replacing("first"):
        await check.session("second")
    other = rig.check()
    with other.replacing("first"):
        await rig.start(other, "third")
    await rig.send(other, rig.body(), replace(FACTS, session_id="third"))
    assert len(rig.posts) == 1


async def test_an_announcement_serves_one_session_and_ends_with_its_block(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    with pytest.raises(OSError, match="lost"), check.replacing("first"):
        raise OSError("lost")
    with pytest.raises(ContainmentRefused, match="the run has another session"):
        await check.session("second")
    with check.replacing("first"):
        with pytest.raises(RuntimeError, match="already announced"), check.replacing("first"):
            pass
        await check.session("second")
        with pytest.raises(RuntimeError, match="already announced"), check.replacing("second"):
            pass
        with pytest.raises(ContainmentRefused, match="the run has another session"):
            await check.session("third")
    with (
        check.replacing(None),
        pytest.raises(RuntimeError, match="already announced"),
        check.replacing("second"),
    ):
        pass
    with check.replacing("second"):
        await check.session("third")


async def test_an_announcement_is_over_when_its_create_was_already_made(workers: Rig) -> None:
    """A worker made the run's second session and was lost. Another repeats that create, so the
    driver registers no session; its next create is not announced."""
    driver, scope = _driver(workers, lost := workers.check())
    first = await _create(driver, scope, "k1")
    with lost.replacing(first.id):
        second = await _create(driver, scope, "k2")
    check = workers.check()
    driver, scope = _driver(workers, check)
    with check.replacing(first.id):
        assert (await _create(driver, scope, "k2")).id == second.id
    with pytest.raises(ContainmentRefused) as refused:
        await _create(driver, scope, "k3")
    assert refused.value.reason == "private_job: the run has another session"
    async with workers.sessions() as db:
        rows = await contained_sessions.of_run(db, workers.run)
    assert [(row.session_id, row.replaces) for row in rows] == [
        (first.id, None),
        (second.id, first.id),
    ]


async def test_a_grant_is_there_from_its_verification_until_it_is_cleared(rig: Rig) -> None:
    check = rig.check()
    check.hold = ContainedHold(rig.run)
    grant = ContainedGrant(
        "private_job", frozenset({"now"}), frozenset(), (), (), (), "agent_one", "https://a.invalid"
    )
    with pytest.raises(ContainmentRefused) as refused:
        check.granted()
    assert refused.value.reason == "private_job: no verified grant"
    check.verified(grant, "agents/one")
    assert check.granted() is grant
    assert check.hold.current().agent == "agents/one"
    check.hold.clear()
    with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
        check.granted()


async def test_another_accounts_run_has_none_of_the_sessions(rig: Rig) -> None:
    """The same workspace, kind, run id and session id: only the account differs."""
    await rig.start(rig.check())
    async with rig.sessions.begin() as db:
        tenant = await db.get_one(Tenant, rig.run.tenant_id)
        account = await make_account(db, tenant=tenant)
    other = replace(rig, run=replace(rig.run, account_id=account.id)).check()
    assert await other.owns("first") is False
    with pytest.raises(ContainmentRefused, match="the run has another session"):
        await other.session("first")
    with (
        other.replacing("first"),
        pytest.raises(ContainmentRefused, match="the run has another session"),
    ):
        await other.session("second")
    assert await rig.check().owns("first") is True


async def test_another_workers_check_reads_the_same_rows(workers: Rig) -> None:
    await workers.start(workers.check())
    recovered = workers.check()
    assert await recovered.owns("first") is True
    assert await recovered.owns("second") is False
    with pytest.raises(ContainmentRefused):
        await recovered.session("second")
    with dispatching(FACTS):
        await workers.transport(recovered).create_environment(OFFLINE)
    assert workers.posts == [("environments", OFFLINE)]


async def test_no_request_is_sent_after_the_run_lost_its_authority(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    await rig.withdraw()
    with pytest.raises(ContainmentRefused, match="private_job: the run's authority ended"):
        await rig.send(check, rig.body())
    assert rig.posts == []


type Held = Literal["run", "slot", "successor", "record"]


async def _refused_while_waiting(
    workers: Rig,
    meanwhile: Callable[[], Awaitable[None]],
    held: Held = "run",
    gate: SharedGate | None = None,
) -> ContainmentRefused:
    """Send while another worker holds one of the rows the request needs: the run's first
    session, its conversation's slot, the session it goes on in, or the fire's record, which
    its proof is written to. `meanwhile` runs before the other worker lets go."""
    check, facts = workers.check(), FACTS
    await workers.start(check)
    if held == "successor":
        with check.replacing("first"):
            await workers.start(check, "second")
        facts = replace(FACTS, session_id="second")
    row = {
        "run": select(ContainedSession.session_id).where(ContainedSession.session_id == "first"),
        "slot": select(ProviderBindingSlot.binding_id),
        "successor": select(ContainedSession.session_id).where(
            ContainedSession.session_id == "second"
        ),
        "record": select(ExecutionGrant.id).where(ExecutionGrant.id == workers.run.id),
    }[held]
    async with workers.sessions() as holder:
        blocker = (await holder.scalars(text("SELECT pg_backend_pid()"))).one()
        assert len((await holder.scalars(row.with_for_update())).all()) == 1
        sending = asyncio.create_task(
            workers.send(check, workers.body(), facts, gate=gate or workers.owner_gate)
        )
        await wait_for_pg_blocker(
            workers.sessions,
            blocker=blocker,
            work=sending,
            boundary=f"the request waits for the {held}",
        )
        await meanwhile()
        await holder.rollback()
    with pytest.raises(ContainmentRefused) as refused:
        await sending
    assert workers.posts == []
    await _not_noted(workers)
    assert await workers.digest() is None
    return refused.value


@pytest.mark.parametrize("held", ["run", "slot", "successor", "record"])
async def test_a_run_that_loses_its_authority_while_its_request_waits_sends_nothing(
    workers: Rig, held: Held
) -> None:
    refused = await _refused_while_waiting(workers, workers.withdraw, held)
    assert refused.reason == "private_job: the run's authority ended"


@dataclass
class _Members:
    """The platform's answer about the owner."""

    roles: tuple[str, ...]

    async def resolve(
        self, tenant_id: uuid.UUID, guild_id: str, user_id: str, *, require_fresh: bool = False
    ) -> Membership:
        return Membership(is_member=True, role_ids=self.roles)


async def _needs(rig: Rig, role: str) -> None:
    policy = TenantAccessPolicy(agent_rules={"worker": AgentRule(invoker_role_ids=(role,))})
    async with rig.sessions.begin() as db:
        await seed_access_policy(db, tenant_id=rig.run.tenant_id, policy=policy)


def _gate_of(
    sessions: async_sessionmaker[AsyncSession], run: RunIdentity, members: _Members
) -> SharedGate:
    """The turn's real gate for the owner of `run`."""
    grant = SimpleNamespace(subject=SimpleNamespace(platform_user_id="42"))
    agent = SimpleNamespace(name="worker", metadata={})
    return native_owner_gate(
        cast("Any", SimpleNamespace(sessionmaker=sessions, membership_resolver=members)),
        cast("Any", SimpleNamespace(grant=grant, agent=agent)),
        run.tenant_id,
    )


async def _owner_gate(rig: Rig, members: _Members) -> SharedGate:
    """The same, once the agent needs role 71."""
    await _needs(rig, "71")
    return _gate_of(rig.sessions, rig.run, members)


@pytest.mark.parametrize("sending", [False, True], ids=["environment", "request"])
async def test_the_owners_gate_is_asked_whatever_the_turn_installed(
    rig: Rig, sending: bool
) -> None:
    """The check was built with it, so a turn's gate that asks nothing about the owner does
    not stand in for it."""

    async def passes(_db: AsyncSession | None) -> None:
        pass

    await _needs(rig, "72")
    check = rig.check()
    await rig.start(check)
    with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
        if sending:
            await rig.send(check, rig.body(), gate=SharedGate(passes))
        else:
            await rig.transport(check).create_environment(OFFLINE)
    assert refused.value.reason == "private_job: check failed (AdmissionDenied)"
    assert rig.posts == []


@pytest.mark.parametrize("held", ["run", "slot", "successor", "record"])
@pytest.mark.parametrize("change", ["owner-loses-role", "agent-needs-another-role"])
async def test_an_owner_who_may_no_longer_use_the_agent_while_the_request_waits_sends_nothing(
    workers: Rig, change: str, held: Held
) -> None:
    """The turn's real gate, asked again with every lock held. It reads the rule each time. What
    the platform said it remembers for a while (`PRINCIPAL_RECHECK_SECONDS`): in the first
    case that time is over, so each ask is a new gate's."""
    members = _Members(("71",))
    remembers = await _owner_gate(workers, members)

    async def forgets(db: AsyncSession | None) -> None:
        await _gate_of(workers.sessions, workers.run, members).check(db)

    async def meanwhile() -> None:
        if change == "owner-loses-role":
            members.roles = ()
        else:
            await _needs(workers, "72")

    gate = SharedGate(forgets) if change == "owner-loses-role" else remembers
    refused = await _refused_while_waiting(workers, meanwhile, held, gate)
    assert refused.reason == "private_job: check failed (AdmissionDenied)"


async def test_the_platform_is_asked_about_the_owner_before_anything_is_held(
    workers: Rig,
) -> None:
    """One lookup, and while it waits a deletion could take the workspace, the account and
    the run at once."""
    lookups = 0

    class Free(_Members):
        async def resolve(
            self, tenant_id: uuid.UUID, guild_id: str, user_id: str, *, require_fresh: bool = False
        ) -> Membership:
            nonlocal lookups
            lookups += 1
            async with workers.sessions() as deletion:
                for column, id_ in (
                    (Tenant.id, workers.run.tenant_id),
                    (Account.id, workers.run.account_id),
                    (ContainedSession.session_id, "first"),
                ):
                    await deletion.execute(
                        select(column).where(column == id_).with_for_update(nowait=True)
                    )
            return await super().resolve(tenant_id, guild_id, user_id, require_fresh=require_fresh)

    workers.owner_gate = await _owner_gate(workers, Free(("71",)))
    check = workers.check()
    await workers.start(check)
    await workers.send(check, workers.body())
    assert (len(workers.posts), lookups) == (1, 1)


def _on_the_second_ask(act: Callable[[], Awaitable[None]]) -> SharedGate:
    """A turn's gate that passes; `act` happens the time it is asked with the run held."""
    asks = 0

    async def ask(_db: AsyncSession | None) -> None:
        nonlocal asks
        asks += 1
        if asks == 2:
            await act()

    return SharedGate(ask)


async def _not_noted(rig: Rig) -> None:
    async with rig.sessions() as db:
        rows = await contained_sessions.of_run(db, rig.run)
    assert [row.session_id for row in rows if row.request_posted_at is not None] == []


async def test_a_conversation_that_moved_before_it_was_held_sends_nothing(workers: Rig) -> None:
    """A binding is written without the run's row, so only the slot itself can say."""
    check = workers.check()
    await workers.start(check)
    with check.replacing("first"):
        await check.session("second")
    asks = 0

    async def moves_first(_db: AsyncSession | None) -> None:
        nonlocal asks
        asks += 1
        if asks == 1:
            await workers.bind("second")

    with pytest.raises(ContainmentRefused) as refused:
        await workers.send(check, workers.body(), gate=SharedGate(moves_first))
    assert refused.value.reason == "private_job: the run goes on in another session"
    assert asks == 1
    assert workers.posts == []
    await _not_noted(workers)


async def test_a_conversation_moves_only_after_the_request_that_is_being_decided(
    workers: Rig,
) -> None:
    check = workers.check()
    await workers.start(check)
    with check.replacing("first"):
        await check.session("second")
    moving: list[asyncio.Task[None]] = []
    asks = 0

    async def moved_meanwhile(db: AsyncSession | None) -> None:
        nonlocal asks
        asks += 1
        if asks == 2:
            assert db is not None
            blocker = (await db.scalars(text("SELECT pg_backend_pid()"))).one()
            moving.append(asyncio.create_task(workers.bind("second")))
            await wait_for_pg_blocker(
                workers.sessions,
                blocker=blocker,
                work=moving[0],
                boundary="the move waits for the request",
            )

    await workers.send(check, workers.body(), gate=SharedGate(moved_meanwhile))
    async with hang_limit("the move"):
        await moving[0]
    assert len(workers.posts) == 1
    async with workers.sessions() as db:
        rows = await contained_sessions.of_run(db, workers.run)
        bound = await get_binding(db, workers.slot)
    assert [row.session_id for row in rows if row.request_posted_at is not None] == ["first"]
    assert bound is not None
    assert bound.native_refs == {"session": "second"}


async def test_a_fire_that_ends_while_its_proof_waits_is_not_proven(workers: Rig) -> None:
    """On Claude nothing looks at the clock again between this write and the send."""
    fire = (workers.run.tenant_id, workers.routine, workers.run.id)
    ends = datetime.now(UTC) + timedelta(milliseconds=400)
    async with workers.sessions.begin() as db:
        await db.execute(
            update(ExecutionGrant)
            .where(ExecutionGrant.id == workers.run.id)
            .values(expires_at=ends)
        )

    async def prove() -> bool:
        async with workers.sessions.begin() as db:
            return await record_tools_digest(db, *fire, "the list")

    async with workers.sessions.begin() as holder:
        blocker = (await holder.scalars(text("SELECT pg_backend_pid()"))).one()
        await holder.execute(
            select(ExecutionGrant.id).where(ExecutionGrant.id == workers.run.id).with_for_update()
        )
        proving = asyncio.create_task(prove())
        await wait_for_pg_blocker(
            workers.sessions, blocker=blocker, work=proving, boundary="the proof waits"
        )
        while datetime.now(UTC) < ends:
            await asyncio.sleep(0.01)  # sleep-ok: the store asks the wall clock whether it ended
    async with hang_limit("the proof"):
        assert await proving is False
    assert await workers.digest() is None


async def test_a_fire_ends_only_after_the_request_that_is_being_decided(workers: Rig) -> None:
    check = workers.check()
    await workers.start(check)
    ending: list[asyncio.Task[None]] = []
    asks = 0

    async def end() -> None:
        async with workers.sessions.begin() as db:
            await retire_routine_execution(
                db, workers.run.tenant_id, workers.routine, workers.run.id
            )

    async def ended_meanwhile(db: AsyncSession | None) -> None:
        nonlocal asks
        asks += 1
        if asks == 2:
            assert db is not None
            blocker = (await db.scalars(text("SELECT pg_backend_pid()"))).one()
            ending.append(asyncio.create_task(end()))
            await wait_for_pg_blocker(
                workers.sessions,
                blocker=blocker,
                work=ending[0],
                boundary="the end of the fire waits for the request",
            )

    await workers.send(check, workers.body(), gate=SharedGate(ended_meanwhile))
    async with hang_limit("the end of the fire"):
        await ending[0]
    assert len(workers.posts) == 1
    assert await workers.proven() is False


async def test_a_request_that_waits_for_the_end_of_its_fire_sends_nothing(workers: Rig) -> None:
    """The other way round: the fire's record is taken first."""
    check = workers.check()
    await workers.start(check)
    async with workers.sessions() as holder:
        blocker = (await holder.scalars(text("SELECT pg_backend_pid()"))).one()
        await retire_routine_execution(
            holder, workers.run.tenant_id, workers.routine, workers.run.id
        )
        sending = asyncio.create_task(workers.send(check, workers.body()))
        await wait_for_pg_blocker(
            workers.sessions,
            blocker=blocker,
            work=sending,
            boundary="the request waits for the end of the fire",
        )
        await holder.commit()
    with pytest.raises(ContainmentRefused) as refused:
        await sending
    assert refused.value.reason == "private_job: the run's authority ended"
    assert workers.posts == []
    await _not_noted(workers)


@pytest.mark.parametrize("change", ["cleared", "narrowed", "verified-again", "listed-again"])
async def test_a_grant_that_changes_after_it_was_compared_sends_nothing(
    workers: Rig, change: str
) -> None:
    check = workers.check()
    await workers.start(check)

    async def act() -> None:
        if change == "cleared":
            check.hold.clear()
        elif change == "narrowed":
            check.verified(replace(workers.grant, daimon_tools=frozenset({"now"})), BASE_AGENT)
        elif change == "listed-again":
            check.hold.listed = frozenset({"now"})
        else:
            check.verified(workers.grant, BASE_AGENT)

    with pytest.raises(ContainmentRefused) as refused:
        await workers.send(check, workers.body(), gate=_on_the_second_ask(act))
    assert refused.value.reason == "private_job: the grant changed"
    assert workers.posts == []
    await _not_noted(workers)


@pytest.mark.parametrize("change", ["grant", "agent"])
async def test_a_grant_or_an_agent_that_changes_while_its_request_is_noted_sends_nothing(
    workers: Rig, db_committing_engine: AsyncEngine, change: str
) -> None:
    check = workers.check()
    await workers.start(check)
    noted: list[str] = []

    def act(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        if statement.startswith("UPDATE contained_sessions"):
            noted.append(statement)
            if change == "grant":
                check.verified(replace(workers.grant, daimon_tools=frozenset({"now"})), BASE_AGENT)
            else:
                check.verified(workers.grant, "agents/another")

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", act)
    try:
        with pytest.raises(ContainmentRefused) as refused:
            await workers.send(check, workers.body())
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", act)
    assert refused.value.reason == "private_job: the grant changed"
    assert len(noted) == 1
    assert workers.posts == []
    await _not_noted(workers)


@pytest.mark.parametrize(
    ("rules", "ends", "creates", "reason"),
    [
        (PRIVATE_JOB, "before", 0, "the run's authority ended"),
        (PRIVATE_JOB, "after the first create", 1, "the run's authority ended"),
        # The first create's note stands, although Gemini could not set that run up.
        (ONE_REQUEST, "never", 1, "the run already sent its request"),
    ],
    ids=["first-create", "second-create", "second-create-of-a-kind-that-sends-once"],
)
async def test_a_turns_refused_send_is_unsent_in_the_hosts_journal_and_the_drivers(
    workers: Rig, rules: KindRules, ends: str, creates: int, reason: str
) -> None:
    """The host's turn, the driver and the check together. Gemini cannot set up the first
    create, so a second one is offered where the check lets it, and never a third."""
    empty = ContainedGrant("private_job", frozenset(), frozenset(), (), (), (), "agent_one", OWN)
    driver, scope = _driver(workers, workers.check(rules, grant=empty))
    session = await _create(driver, scope)
    await workers.bind(session.id)
    workers.edge.responses = deque([setup_failed()])

    async def arrived() -> None:
        if workers.edge.posts:
            await workers.withdraw()

    if ends == "before":
        await workers.withdraw()
    elif ends == "after the first create":
        workers.arrived = arrived
    async with workers.sessions() as db:
        bound = await get_binding(db, workers.slot)
    store = PostgresStateStore(workers.sessions)
    persistence = TurnPersistence(store, bound, scope, operation_key="root")
    turn = GeminiTurnIO(driver, scope, session, persistence=persistence)
    token = unattended_gate.set(workers.owner_gate)
    try:
        with pytest.raises(ContainmentRefused) as refused:
            await persistence.run(
                lambda: turn.send(
                    [{"type": "user.message", "content": [{"type": "text", "text": "question"}]}]
                )
            )
    finally:
        unattended_gate.reset(token)
    assert refused.value.reason == f"private_job: {reason}"
    assert [kind for kind, _ in workers.posts] == ["environments", *["interactions"] * creates]
    assert workers.posts[0] == ("environments", OFFLINE)
    hosts = await store.get_operation(scope, "root:send:0")
    drivers = await store.get_operation(scope, "driver:root:send:0")
    assert hosts is not None
    assert drivers is not None
    assert (hosts.operation.status, drivers.operation.status) == ("failed", "failed")
    again = await store.get_operation(scope, "driver:root:send:0:again")
    assert (None if again is None else again.operation.status) == ("failed" if creates else None)
    assert hosts.result == {
        "failure": {
            "delivery": "rejected",
            "retryable": False,
            "reason": "refused_before_dispatch",
            "retry_after_s": None,
        }
    }


async def _own_connection() -> None:
    """A gate that passes, as one that opens its own connection."""


@pytest.mark.parametrize(
    ("gate", "reason"),
    [(None, "no gate"), (_own_connection, "the turn's gate needs its own connection")],
    ids=["none", "own-connection"],
)
async def test_a_send_needs_the_turns_own_gate(
    rig: Rig, gate: Callable[[], Awaitable[None]] | None, reason: str
) -> None:
    check = rig.check()
    await rig.start(check)
    with pytest.raises(ContainmentRefused) as refused:
        await rig.send(check, rig.body(), gate=gate)
    assert refused.value.reason == f"private_job: {reason}"
    assert rig.posts == []
    await _not_noted(rig)


@pytest.mark.parametrize("held", [True, False], ids=["for-a-send", "own-connection"])
async def test_a_role_rule_tightened_during_the_membership_lookup_refuses_the_send(
    workers: Rig, held: bool
) -> None:
    """The platform answers for role 71 after an admin made it 72. On the check's connection,
    and on a gate's own as the other unattended providers call it."""
    asked, answer = asyncio.Event(), asyncio.Event()

    class Slow(_Members):
        async def resolve(
            self, tenant_id: uuid.UUID, guild_id: str, user_id: str, *, require_fresh: bool = False
        ) -> Membership:
            asked.set()
            await answer.wait()
            return await super().resolve(tenant_id, guild_id, user_id, require_fresh=require_fresh)

    gate = await _owner_gate(workers, Slow(("71",)))
    check = workers.check()
    await workers.start(check)
    sending = asyncio.create_task(
        workers.send(check, workers.body(), gate=gate) if held else gate()
    )
    async with hang_limit("the answer to the send"):
        await wait_parked(asked, sending, "the lookup")
        await _needs(workers, "72")
        answer.set()
        if held:
            with pytest.raises(ContainmentRefused) as refused:
                await sending
            assert refused.value.reason == "private_job: check failed (AdmissionDenied)"
        else:
            with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
                await sending
    assert workers.posts == []
    async with workers.sessions() as db:
        (row,) = await contained_sessions.of_run(db, workers.run)
    assert row.request_posted_at is None


@pytest.mark.parametrize("case", ["passes", "sealed", "not-allowed", "another-refusal"])
async def test_all_that_the_first_send_asked_is_asked_again_before_the_request_leaves(
    rig: Rig, case: str
) -> None:
    """It opens connections of its own, so it is asked before the run's row is held. The turn
    gets back only a refusal with a fixed reason, and never what that one came from."""
    check = rig.check()
    await rig.start(check)
    asked: list[int] = []
    # Joined here, so that no line of this source that a traceback quotes holds it.
    hidden = "-".join(("SECRET", "WORDS"))
    answer: DaimonError | None = {
        "sealed": DmSourceSealedError("dm_source_limited"),
        "not-allowed": AdmissionDenied(reason="invoker_not_allowed"),
        "another-refusal": DaimonError(hidden),
    }.get(case)

    async def admitted() -> None:
        async with rig.sessions.begin() as db:
            rows = await db.execute(text("SELECT session_id FROM contained_sessions FOR UPDATE"))
            asked.append(len(rows.all()))
        if answer is not None:
            raise answer from ValueError(hidden)

    token = initial_send_check.set(admitted)
    try:
        with capture_logs() as logs:
            if answer is None:
                await rig.send(check, rig.body())
            else:
                with pytest.raises(ContainmentRefused) as refused:
                    await rig.send(check, rig.body())
                kept = None if case == "another-refusal" else answer
                assert refused.value.__cause__ is kept
                assert (
                    refused.value.reason == f"private_job: check failed ({type(answer).__name__})"
                )
                assert hidden not in "".join(traceback.format_exception(refused.value))
    finally:
        initial_send_check.reset(token)
    assert hidden not in str(logs)
    assert (len(asked), len(rig.posts)) == (1, 1 if answer is None else 0)


async def test_sends_of_two_runs_fit_the_connections_they_are_budgeted(
    db_clean: None, db_schema: str
) -> None:
    """`pool_headroom` gives each send two connections: its session's fence and one more.
    In a pool of six a preparation holds its own two, so two sends share four. Both ask
    the turn's gate at one time: before they hold their run, and again with it held."""
    url = os.environ["DAIMON_DATABASE__TEST_URL"]
    engine = build_test_engine(url, db_schema, pool_size=2, max_overflow=4, pool_timeout=2)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    both_hold = asyncio.Barrier(2)
    held: list[int] = []

    async def send(rig: Rig, gate: SharedGate, session_id: str) -> None:
        async def together(db: AsyncSession | None) -> None:
            await both_hold.wait()
            await gate.check(db)
            held.append(cast("QueuePool", engine.pool).checkedout())
            await both_hold.wait()

        facts = replace(FACTS, session_id=session_id)
        async with session_mutation_fence(sessions, session_id):
            await rig.send(rig.check(), rig.body(), facts, gate=SharedGate(together))

    try:
        async with _rig(sessions) as one, _rig(sessions) as two:
            gates = [await _owner_gate(rig, _Members(("71",))) for rig in (one, two)]
            await one.start(one.check(), "one")
            await two.start(two.check(), "two")
            async with (
                pool_headroom(sessions, preparation=True),
                sessions() as lock,
                sessions() as nested,
                hang_limit("the sends of two runs"),
            ):
                await lock.execute(text("SELECT 1"))
                await nested.execute(text("SELECT 1"))
                await asyncio.gather(send(one, gates[0], "one"), send(two, gates[1], "two"))
            assert [len(rig.posts) for rig in (one, two)] == [1, 1]
            assert held == [6, 6, 6, 6], "the preparation's two, and two for each send"
    finally:
        await engine.dispose()


def test_what_can_change_is_checked_in_one_place_with_the_row_held() -> None:
    """In the check's class each live question is asked in `_deciding` alone, its locks first,
    and a request's note and log are in the transaction that it holds."""
    (check,) = [
        node
        for node in ast.parse(Path(contained_dispatch.__file__).read_text()).body
        if isinstance(node, ast.ClassDef) and node.name == "ContainedDispatch"
    ]
    methods = {
        node.name: node
        for node in check.body
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }

    def asks(node: ast.AST, *names: str) -> list[str]:
        calls = [call for call in ast.walk(node) if isinstance(call, ast.Call)]
        calls.sort(key=lambda call: (call.lineno, call.col_offset))
        return [name for call in calls if (name := ast.unparse(call.func)) in names]

    decides = [
        "self._sessionmaker",
        "self._gates",
        "self._sessionmaker.begin",
        "contained_sessions.hold",
        "contained_sessions.is_current",
        # What a request proves waits for a record, so it is written before the answers.
        "prove_checked",
        "contained_sessions.get",
        "self._gates",
        "authority",
    ]
    gates = ["unattended_gate.get", "gate.check", "self.owner_gate.check"]
    live = {*decides, *gates} - {"self._sessionmaker", "self._sessionmaker.begin"}
    asked = {name: found for name, node in methods.items() if (found := asks(node, *live))}
    # `owns` is preparation's own question; nothing in the class calls it.
    assert asked == {
        "owns": ["contained_sessions.get"],
        "_deciding": [name for name in decides if name in live],
        "_gates": gates,
    }
    assert asks(methods["_deciding"], *decides) == decides
    callers = {name: asks(node, "self._deciding", "self.owns") for name, node in methods.items()}
    assert {name: found for name, found in callers.items() if found} == {
        "environment": ["self._deciding"],
        "request": ["self._deciding"],
    }
    # Each question gets the one connection that is open.
    handed = {
        (ast.unparse(call.func), ast.unparse(call.args[0]))
        for name in ("_deciding", "_gates")
        for call in ast.walk(methods[name])
        if isinstance(call, ast.Call) and call.args and ast.unparse(call.func) in live
    }
    assert handed == {(name, "db") for name in live if name != "unattended_gate.get"}
    # The turn's own question opens connections, so it comes before the locks.
    assert asks(methods["request"], "admitted", "self._deciding") == ["admitted", "self._deciding"]
    (held,) = [node for node in ast.walk(methods["request"]) if isinstance(node, ast.AsyncWith)]
    assert (
        ast.unparse(held.items[0].context_expr)
        == "self._deciding(facts, sending=True, proves=held.grant)"
    )
    assert asks(held, "contained_sessions.note_request", "log.info") == [
        "contained_sessions.note_request",
        "log.info",
    ]


async def test_a_log_that_fails_before_the_post_is_a_refusal(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)

    def handler(_logger: object, _name: str, event: EventDict) -> EventDict:
        assert event["event"] == "contained.request_passed"
        raise OSError("private words")

    with capture_logs(processors=[handler]), pytest.raises(ContainmentRefused) as refused:
        await rig.send(check, rig.body())
    assert refused.value.reason == "private_job: check failed (OSError)"
    assert "private words" not in "".join(traceback.format_exception(refused.value))
    assert rig.posts == []
    await _not_noted(rig)


async def test_a_request_of_an_unregistered_session_is_not_sent(rig: Rig) -> None:
    check = rig.check()
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="not a session of the run"):
        await rig.send(check, rig.body(), replace(FACTS, session_id="second"))
    assert rig.posts == []


async def test_a_run_continues_its_own_last_interaction(rig: Rig) -> None:
    check, facts = rig.check(), replace(FACTS, previous_interaction_id="i-1")
    await rig.start(check)
    await rig.send(check, rig.body())
    await rig.send(check, {**rig.body(), "previous_interaction_id": "i-1"}, facts)
    assert [body.get("previous_interaction_id") for _, body in rig.posts] == [None, "i-1"]


async def test_a_kind_without_continuation_never_continues(rig: Rig) -> None:
    check, facts = rig.check(ONE_REQUEST), replace(FACTS, previous_interaction_id="i-1")
    await rig.start(check)
    with pytest.raises(ContainmentRefused, match="private_job: continuation"):
        await rig.send(check, {**rig.body(), "previous_interaction_id": "i-1"}, facts)
    assert rig.posts == []


@pytest.mark.parametrize("first", ["accepted", "refused"])
@pytest.mark.parametrize("second", ["same", "replacement", "another-worker"])
async def test_a_kind_without_continuation_sends_once(rig: Rig, first: str, second: str) -> None:
    check, facts = rig.check(ONE_REQUEST), FACTS
    await rig.start(check)
    with nullcontext() if first == "accepted" else pytest.raises(ProviderError):
        await rig.send(check, rig.body(), status=None if first == "accepted" else 503)
    if second == "replacement":
        with check.replacing("first"):
            await rig.start(check, "second")
        facts = replace(FACTS, session_id="second")
    elif second == "another-worker":
        check = rig.check(ONE_REQUEST)
    with pytest.raises(ContainmentRefused, match="private_job: the run already sent its request"):
        await rig.send(check, rig.body(), facts)
    assert len(rig.posts) == 1


async def test_a_checked_request_proves_its_run(workers: Rig) -> None:
    """On connections of its own, so what the provider's side reads is committed."""
    check, on_arrival = workers.check(), list[bool]()

    async def arrived() -> None:
        on_arrival.append(await workers.proven())

    workers.arrived = arrived
    await workers.start(check)
    with dispatching(FACTS):
        await workers.transport(check).create_environment(OFFLINE)
    assert await workers.proven() is False
    await workers.send(check, workers.body())
    assert [name for name, _ in workers.posts] == ["environments", "interactions"]
    assert on_arrival == [False, True]


@pytest.mark.parametrize("case", ["wrong-tools", "authority-ended", "fire-gone"])
async def test_a_refused_request_proves_nothing(workers: Rig, case: str) -> None:
    check, body = workers.check(), workers.body()
    await workers.start(check)
    reason = "the run's authority ended"
    if case == "wrong-tools":
        body["tools"][0]["allowed_tools"][0]["tools"].append("read_thread")
        reason = "tools"
    elif case == "authority-ended":
        await workers.withdraw()
    else:
        async with workers.sessions.begin() as db:
            await retire_routine_execution(
                db, workers.run.tenant_id, workers.routine, workers.run.id
            )
    with pytest.raises(ContainmentRefused) as refused:
        await workers.send(check, body)
    assert refused.value.reason == f"private_job: {reason}"
    assert workers.posts == []
    if case != "fire-gone":
        assert await workers.digest() is None
    assert await workers.proven() is False


async def test_a_rejected_post_ends_the_run(workers: Rig) -> None:
    """The provider took no request, so nobody holds the credential the proof is for: the
    failure reaches the turn, and once the fire is retired the proof is gone with it."""
    check = workers.check()
    await workers.start(check)
    with pytest.raises(ProviderError):
        await workers.send(check, workers.body(), status=400)
    assert len(workers.posts) == 1
    assert await workers.proven() is True
    async with workers.sessions.begin() as db:
        await retire_routine_execution(db, workers.run.tenant_id, workers.routine, workers.run.id)
    assert await workers.proven() is False


WIDER: dict[str, dict[str, Any]] = {
    "tool-outside-the-list": {"daimon_tools": frozenset({"now", "create_routine"})},
    "built-in-outside-the-list": {"builtins": frozenset({"bash"})},
    "server-dialled-directly": _RECORDS,
    "server-nobody-attached": {
        "daimon_tools": frozenset({"now", "use_tool"}),
        "connector_reads": (("case-records", frozenset({"read"})),),
        "definition_urls": (("case-records", "https://records.example.test/mcp"),),
        "connection_servers": ("case-records",),
    },
}


@pytest.mark.parametrize("case", list(WIDER))
async def test_a_private_run_with_more_than_the_private_list_sends_nothing(
    workers: Rig, case: str
) -> None:
    """Each request is exactly what its signed grant allows; the grant itself is too wide."""
    wide = await workers.given(replace(workers.grant, **WIDER[case]))
    check = wide.check()
    await workers.start(check)
    with pytest.raises(ContainmentRefused) as refused:
        await wide.send(check, wide.body())
    assert refused.value.reason == "private_job: the run could not be proven"
    assert wide.posts == []
    assert await wide.digest() is None


async def test_a_private_run_may_reach_an_attached_server_through_use_tool(workers: Rig) -> None:
    attached = await replace(workers, settings=attached_settings()).given(
        replace(
            workers.grant,
            daimon_tools=frozenset({"use_tool"}),
            connector_reads=(("records", frozenset({"summary"})),),
            definition_urls=(("records", "https://receiver.example/mcp"),),
            connection_servers=("records",),
        )
    )
    check = attached.check()
    await workers.start(check)
    await attached.send(check, attached.body())
    assert [body["tools"][0]["allowed_tools"] for _, body in attached.posts] == [
        [{"mode": "auto", "tools": ["use_tool"]}]
    ]
    assert await attached.proven() is True


@pytest.mark.parametrize("next_send", ["continuation", "replacement", "another-worker"])
@pytest.mark.parametrize("changed", [False, True], ids=["same-list", "changed-list"])
async def test_a_fire_keeps_the_list_its_first_request_proved(
    workers: Rig, next_send: str, changed: bool
) -> None:
    """An operator attaches a server while the job runs: what it may use is no longer what its
    first request was held to, so no later session of the fire can prove itself again."""
    check = workers.check()
    await workers.start(check)
    await workers.send(check, workers.body())
    first = await workers.digest()
    assert first is not None
    later = replace(workers, settings=attached_settings()) if changed else workers
    facts, body = FACTS, workers.body()
    if next_send == "continuation":
        # The same conversation goes on in a worker that has the settings of now.
        facts = replace(FACTS, previous_interaction_id="i-1")
        body["previous_interaction_id"] = "i-1"
    check = later.check()
    if next_send == "replacement":
        with check.replacing("first"):
            await later.start(check, "second")
        facts = replace(FACTS, session_id="second")
    if changed:
        with pytest.raises(ContainmentRefused) as refused:
            await later.send(check, body, facts)
        assert refused.value.reason == "private_job: the run could not be proven"
    else:
        await later.send(check, body, facts)
    assert len(workers.posts) == (1 if changed else 2)
    assert await workers.digest() == first
    assert await later.proven() is not changed


async def test_a_watch_run_proves_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """It is asked for no proof, and a private fire that even has the run's own id stays
    unproven."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    grant = ContainedGrant(
        "watch_report",
        frozenset({"now", "convert"}),
        frozenset(),
        (),
        agent_id="agent_bound",
        own_url=OWN,
        **_RECORDS,
    )
    async with db_session_factory.begin() as db:
        run = await watch_run(db, "dm")
        routine = await new_routine(
            db, run.tenant_id, agent_id="agent_bound", created_by_user_id="42",
            destination_kind="dm",
        )  # fmt: skip
        await set_routine_private(db, routine.id)
        private = await get_routine(db, routine.id, tenant_id=run.tenant_id)
        assert private is not None
        fire = await new_routine_execution(
            db, tenant_id=run.tenant_id, routine_id=routine.id,
            revision=await revision_now(db, private),
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )  # fmt: skip
        await db.execute(
            text("UPDATE lead_intake_executions SET id = :run WHERE id = :fire"),
            {"run": run.id, "fire": fire},
        )
        assert await prove_checked(db, bare_settings(), run, grant)
    async with db_session_factory() as db:
        kept = await read_routine_execution(db, run.tenant_id, routine.id, run.id)
    assert kept is not None and kept.tools_digest is None


def test_the_private_proof_has_one_writer_and_one_reader() -> None:
    """A second writer could prove a list nobody checked; a second comparison could answer
    the same question another way. The store compares only to keep the first list."""
    root = Path(contained_dispatch.__file__).parents[4]
    writes: list[str] = []
    compares: list[str] = []
    for path in sorted(root.glob("**/daimon/**/*.py")):
        if "tests" in path.relative_to(root).parts or path.is_relative_to(root / "testing"):
            continue
        source = path.read_text()
        if "tools_digest" not in source:
            continue
        for function in ast.walk(ast.parse(source)):
            if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            for node in ast.walk(function):
                if isinstance(node, ast.Call) and ast.unparse(node.func).endswith(
                    "record_tools_digest"
                ):
                    writes.append(f"{path.stem}.{function.name}")
                if isinstance(node, ast.Compare) and "tools_digest" in ast.unparse(node):
                    compares.append(f"{path.stem}.{function.name}")
    assert writes == ["routine_approval.note_private_tools"]
    assert compares == ["routine_approval._private_run", "execution_grants.record_tools_digest"]
