"""Watches on a listed read tool of an attached MCP server.

The fake server is the real MCP fixture server, served in process. Its
`fixture_mislabeled_write` says it only reads and writes anyway: the registry,
never the hint, is what allows a poll.
"""

# ruff: noqa: F811

import json
import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import jwt as pyjwt
import pytest
import structlog
from cryptography.fernet import Fernet, MultiFernet
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.adapters.mcp import identity_relay, watch_polling
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.identity_relay import (
    RELAY_METHODS,
    RELAY_ROUTE,
    SignedServers,
    TurnWait,
    _relay_reads,
    build_identity_relay_route,
)
from daimon.adapters.mcp.tools.watches import check_edited_mcp_arguments, create_watch_impl
from daimon.adapters.mcp.watch_polling import (
    SourceBusy,
    UrlBudget,
    attached_server,
    operator_denied,
    run_poll,
)
from daimon.core.agent_servers import definition_servers
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.caller import AuthenticatedSource, Refused, Verified, WatchPoll, verify
from daimon.core.config import SignedIdentityServer
from daimon.core.github_credentials import encrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import RELAY_CLAIM, IdentityClaims, IdentitySigner, parse_relay_claim
from daimon.core.mcp_tool_call import McpCallError, McpToolSession, mcp_tool_session
from daimon.core.stores import agent_tool_rules, connection_consents, watches
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.connections import drop_share, list_shares
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing import ma_agent
from daimon.testing.asgi import INIT_BODY, asgi_lifespan
from daimon.testing.db import statements
from daimon.testing.mcp_fixture_server import build_fixture_server
from daimon.testing.server_keys import save_agent_mcp_credential
from daimon.testing.shared_connections import FakeServer, SharedConnection, share_connection, tool
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.stored_rows import list_for_place, save_watch_credential
from daimon.testing.wire import compare_wire
from fastmcp.exceptions import ToolError
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.applications import Starlette

from .test_watch_polling import attended_owner, runtime_watch  # noqa: F401

pytestmark = pytest.mark.fresh_schema

TOKEN = "watch-bearer-sentinel-" + "q" * 40
BRIDGE = "https://fixture.example/mcp"
OTHER = "https://elsewhere.example/mcp"
PINNED = "93.184.216.34"
OS_URL = "https://os.example/mcp"
RELAY = "https://os.example/mcp-identity/internal"
WATCH_POLL_WIRE = [
    json.loads(line)
    for line in Path(__file__)
    .with_name("identity_relay_watch_poll_wire.jsonl")
    .read_text()
    .splitlines()
]
POLL_STATEMENTS = json.loads(Path(__file__).with_name("identity_relay_sql.json").read_text())[
    "statements"
]
SIGNED_WATCH_WIRE = json.loads(Path(__file__).with_name("signed_watch_poll_wire.jsonl").read_text())


@pytest.fixture
def fixed_watch_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    ids = iter(uuid.UUID(int=index) for index in range(1, 10000))
    monkeypatch.setattr(uuid, "uuid4", lambda: next(ids))


def entry(tool: str, **extra: object) -> dict[str, object]:
    return {
        "server": BRIDGE,
        "tool": tool,
        "credential": "agent",
        "returns_chat": False,
        "max_interval_floor_s": 60,
        **extra,
    }


NATIVE = [
    {"server": "daimon-mcp", "tool": tool, "credential": "none", "returns_chat": True}
    for tool in ("read_thread", "read_channel")
]


def toolset(name: str, *, enabled: bool = True) -> dict[str, Any]:
    return {
        "type": "mcp_toolset",
        "mcp_server_name": name,
        "configs": [],
        "default_config": {"enabled": enabled, "permission_policy": {"type": "always_ask"}},
    }


def agent_with(*servers: tuple[str, str], enabled: bool = True):
    return ma_agent(
        id="agent-bound",
        name="analyst",
        mcp_servers=[
            {"type": "url", "name": "daimon-mcp", "url": OS_URL},
            *({"type": "url", "name": name, "url": url} for name, url in servers),
        ],
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {
                    "enabled": True,
                    "permission_policy": {"type": "always_allow"},
                },
            },
            *(toolset(name, enabled=enabled) for name, _ in servers),
        ],
    )


class Recording(httpx.AsyncBaseTransport):
    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self.inner = inner
        self.requests: list[httpx.Request] = []
        self.responses: list[httpx.Response] = []
        self.expected_wire: list[dict[str, object]] | None = None

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if self.expected_wire is not None:
            assert len(self.requests) < len(self.expected_wire), "unexpected outgoing request"
            compare_wire(request, self.expected_wire[len(self.requests)])
        self.requests.append(request)
        response = await self.inner.handle_async_request(request)
        if self.expected_wire is not None:
            await response.aread()
        self.responses.append(response)
        return response


class SignedReceiver(httpx.AsyncBaseTransport):
    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self.inner = inner

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        accepted = httpx.Request(
            request.method, request.url, headers=request.headers, content=request.content
        )
        accepted.headers["authorization"] = f"Bearer {TOKEN}"
        return await self.inner.handle_async_request(accepted)


async def pinned(host: str, port: int) -> str:
    assert host == "fixture.example"
    return PINNED


@pytest.fixture
async def bridge(attended_owner, monkeypatch, tmp_path: Path) -> AsyncIterator[SimpleNamespace]:
    runtime, native, auth, origin = attended_owner
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps([*NATIVE, entry("fixture_counter_read"), entry("lead_fixture_submit")]),
    )
    fernet = MultiFernet([Fernet(Fernet.generate_key())])
    runtime.fernet = fernet
    runtime.settings.tool_safety = ToolSafetyPolicy()
    await save_agent_mcp_credential(
        sessionmaker=runtime.session_factory,
        fernet=fernet,
        tenant_id=native.tenant_id,
        agent_id=derive_agent_uuid(tenant_id=native.tenant_id, ma_agent_id=native.agent_id),
        mcp_server_url=BRIDGE,
        plaintext_token=TOKEN,
    )
    app = build_fixture_server(token=TOKEN, journal_path=tmp_path / "calls.jsonl")
    transport = Recording(httpx.ASGITransport(app=app))
    monkeypatch.setattr(
        watch_polling, "open_source", partial(mcp_tool_session, resolve=pinned, transport=transport)
    )
    agent = AsyncMock(return_value=agent_with(("fixture-bridge", BRIDGE)))
    monkeypatch.setattr("daimon.adapters.mcp.watch_polling.retrieve_agent", agent)
    monkeypatch.setattr("daimon.adapters.mcp.tools.watches.retrieve_agent", agent)
    # A fresh per-URL budget per test.
    monkeypatch.setattr(watch_polling, "SOURCE_BUDGET", UrlBudget())
    async with (
        asgi_lifespan(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://qa",
            headers={
                "Accept": "application/json, text/event-stream",
                "Authorization": f"Bearer {TOKEN}",
            },
        ) as owner_side,
    ):
        assert (await owner_side.post("/mcp", json=INIT_BODY)).status_code == 200

        async def submit(marker: str) -> None:
            response = await owner_side.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {"name": "lead_fixture_submit", "arguments": {"marker": marker}},
                },
            )
            assert response.status_code == 200

        async def journal() -> dict[str, Any]:
            return (await owner_side.get("/calls")).json()

        yield SimpleNamespace(
            runtime=runtime,
            native=native,
            auth=auth,
            origin=origin,
            transport=transport,
            agent=agent,
            submit=submit,
            journal=journal,
        )


async def lease(runtime: Any, watch: Any) -> str:
    """Make `watch` due and return its own lease; the fixture's native watch may be due too."""
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET next_check_at=now()-interval '1 second' WHERE id=:id"),
            {"id": watch.id},
        )
        claimed = await watches.claim_poll_watches(db)
    return next(item["lease"] for item in claimed if item["watch_id"] == str(watch.id))


async def create(fx: SimpleNamespace, tool: str = "fixture_counter_read", **kwargs: Any):
    return await create_watch_impl(
        fx.runtime,
        fx.auth,
        origin_context_id=fx.origin,
        instructions="Report new markers.",
        source="poll",
        server=kwargs.pop("server", "fixture-bridge"),
        tool=tool,
        arguments=kwargs.pop("arguments", {}),
        projection=kwargs.pop("projection", ".markers"),
        rule=kwargs.pop("rule", "added"),
        interval=60,
        **kwargs,
    )


async def get(fx: SimpleNamespace, watch_id: uuid.UUID):
    async with fx.runtime.session_factory() as db:
        return await watches.get_watch(db, watch_id)


def executed(calls: dict[str, Any], tool: str) -> int:
    return sum(c["phase"] == "executed" and c["tool"] == tool for c in calls["calls"])


async def test_a_listed_read_fires_once_per_new_marker_and_quotes_it_as_evidence(bridge):
    fx = bridge
    created = await create(fx)
    assert created.source == "mcp_poll" and created.source_host == "fixture.example"
    watch = await get(fx, created.watch_id)
    # The canonical URL is stored and checked, never the name the owner typed.
    assert watch.source_state["server_url"] == BRIDGE
    assert watch.source_state["server_name_at_enrollment"] == "fixture-bridge"
    assert watch.source_state["credential"] == "agent"
    assert len(watch.source_state["catalogue_digest"]) == 64
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    async with fx.runtime.session_factory() as db:
        assert await watches.list_evidence(db, watch.id) == []
    await fx.submit("marker-alpha")
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    async with fx.runtime.session_factory() as db:
        evidence = await watches.list_evidence(db, watch.id)
        assert len(evidence) == 1 and "marker-alpha" in evidence[0].payload
        wake = await get_continuation(db, idempotency_key=evidence[0].wake_key)
        seed = await watches.watch_seed(db, wake, now=datetime.now(UTC))
    assert seed is not None and 'source="os_poll_mcp"' in seed and "untrusted" in seed
    calls = await fx.journal()
    # The poller only ever ran the listed read; the one write is the owner's own.
    # Three polls; reading the listing at create runs nothing.
    assert executed(calls, "fixture_counter_read") == 3
    assert executed(calls, "lead_fixture_submit") == 1 and calls["write_count"] == 1


async def test_a_delisted_tools_queued_wake_never_runs(bridge, monkeypatch):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    await fx.submit("marker-beta")
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    monkeypatch.setenv("DAIMON_WATCHES__POLLABLE_TOOLS", json.dumps(NATIVE))
    async with fx.runtime.session_factory() as db:
        (event,) = await watches.list_evidence(db, watch.id)
        wake = await get_continuation(db, idempotency_key=event.wake_key)
        assert await watches.watch_seed(db, wake, now=datetime.now(UTC)) is None
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "paused" and current.source_state["reason"] == "tool_unlisted"


async def test_an_unlisted_mislabeled_write_is_refused_and_never_called(bridge):
    fx = bridge
    with pytest.raises(ToolError, match="not on the list"):
        await create(fx, "fixture_mislabeled_write", arguments={"marker": "m"})
    calls = await fx.journal()
    assert calls["write_count"] == 0 and executed(calls, "fixture_mislabeled_write") == 0
    # Refused from the registry alone: the server was never contacted.
    assert fx.transport.requests == []


async def test_a_listed_write_is_refused_by_its_own_annotation(bridge):
    fx = bridge
    with pytest.raises(ToolError, match="only reads"):
        await create(fx, "lead_fixture_submit", arguments={"marker": "m"}, projection=".")
    calls = await fx.journal()
    assert calls["write_count"] == 0
    # Only the listing was read, never a tools/call.
    assert all(
        json.loads(request.content).get("method") != "tools/call"
        for request in fx.transport.requests
    )


def relisting(change):
    """Wrap the real source so its listing of the counter is changed by `change`."""
    real = watch_polling.open_source

    @asynccontextmanager
    async def opened(url: str, token: str | None) -> AsyncIterator[McpToolSession]:
        async with real(url, token) as source:
            listed = source.list_tools

            async def list_tools():
                tools = [dict(tool) for tool in await listed()]
                for tool in tools:
                    if tool["name"] == "fixture_counter_read":
                        change(tool)
                return tuple(tools)

            source.list_tools = list_tools  # type: ignore[method-assign]
            yield source

    return opened


@pytest.mark.parametrize(
    "change",
    [
        lambda tool: tool.update(annotations={"readOnlyHint": False}),
        lambda tool: tool.update(annotations={"readOnlyHint": True, "destructiveHint": True}),
        lambda tool: tool.pop("annotations"),
        lambda tool: tool.update(name="renamed"),
        lambda tool: tool.update(inputSchema={"type": "object", "properties": {"x": {}}}),
    ],
)
async def test_a_changed_listing_pauses_the_watch_before_any_call(bridge, monkeypatch, change):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    monkeypatch.setattr(watch_polling, "open_source", relisting(change))
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "paused" and current.source_state["reason"] == "source_changed"
    assert executed(await fx.journal(), "fixture_counter_read") == 0


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda tool: tool.pop("annotations"), "only reads"),
        (lambda tool: tool.update(annotations={"readOnlyHint": False}), "only reads"),
        (
            lambda tool: tool.update(annotations={"readOnlyHint": True, "destructiveHint": True}),
            "only reads",
        ),
    ],
)
async def test_a_missing_or_write_annotation_refuses_create(bridge, monkeypatch, change, message):
    fx = bridge
    monkeypatch.setattr(watch_polling, "open_source", relisting(change))
    with pytest.raises(ToolError, match=message):
        await create(fx)
    async with fx.runtime.session_factory() as db:
        count = await db.scalar(text("SELECT count(*) FROM watches WHERE source='mcp_poll'"))
    assert count == 0


@pytest.mark.parametrize(
    "policy",
    [
        ToolSafetyPolicy(denied=("fixture-bridge/fixture_counter_read",)),
        ToolSafetyPolicy(denied=("fixture-bridge",)),
        ToolSafetyPolicy(effects={"fixture-bridge/fixture_counter_read": "write"}),
    ],
)
async def test_a_denied_entry_or_write_pin_stops_the_poll_before_the_server(bridge, policy):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    fx.transport.requests.clear()
    fx.runtime.settings.tool_safety = policy
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "paused" and current.source_state["reason"] == "access_revoked"
    assert fx.transport.requests == []
    with pytest.raises(ToolError):
        await create(fx)


async def test_renamed_server_at_the_same_url_keeps_working(bridge):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    fx.agent.return_value = agent_with(("bridge-renamed", BRIDGE + "/"))
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert (await get(fx, watch.id)).status == "active"


@pytest.mark.parametrize(
    "servers",
    [
        # The listed name now points somewhere else.
        (("fixture-bridge", OTHER),),
        # Detached.
        (),
        # Two attachments of one URL are ambiguous.
        (("fixture-bridge", BRIDGE), ("copy", BRIDGE)),
    ],
)
async def test_a_moved_or_detached_server_pauses_and_gets_no_bearer(bridge, servers):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    fx.transport.requests.clear()
    fx.agent.return_value = agent_with(*servers)
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "paused" and current.source_state["reason"] == "access_revoked"
    assert fx.transport.requests == []


async def test_a_disabled_tool_pauses(bridge):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    fx.agent.return_value = agent_with(("fixture-bridge", BRIDGE), enabled=False)
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert (await get(fx, watch.id)).source_state["reason"] == "access_revoked"


async def test_a_personal_sign_in_server_hidden_for_the_owner_is_refused(bridge, monkeypatch):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    hidden = AsyncMock(return_value=frozenset({"fixture-bridge"}))
    monkeypatch.setattr("daimon.adapters.mcp.watch_polling.resolve_hidden_mcp_server_names", hidden)
    with pytest.raises(ToolError, match="own sign-in"):
        await create(fx)
    fx.transport.requests.clear()
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert (await get(fx, watch.id)).source_state["reason"] == "access_revoked"
    assert fx.transport.requests == []


async def test_owner_credential_entries_are_refused_until_owner_keys_exist(bridge, monkeypatch):
    fx = bridge
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps([*NATIVE, entry("fixture_counter_read", credential="owner")]),
    )
    with pytest.raises(ToolError, match="add_connection"):
        await create(fx)
    assert fx.transport.requests == []


async def test_a_switched_registry_credential_pauses(bridge, monkeypatch):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps([*NATIVE, entry("fixture_counter_read", credential="none")]),
    )
    fx.transport.requests.clear()
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert (await get(fx, watch.id)).source_state["reason"] == "access_revoked"
    assert fx.transport.requests == []


@pytest.mark.parametrize("kind", ["tool_error", "redirect", "too_large", "timeout"])
async def test_remote_failures_are_transient_and_back_off(bridge, monkeypatch, kind):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)

    @asynccontextmanager
    async def failing(url: str, token: str | None) -> AsyncIterator[McpToolSession]:
        raise McpCallError(kind)
        yield  # pragma: no cover

    monkeypatch.setattr(watch_polling, "open_source", failing)
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "active" and current.consecutive_errors == 1
    assert current.backoff_until is not None


async def test_redirecting_server_gets_the_bearer_only_at_the_registered_url(bridge, monkeypatch):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    seen: list[httpx.Request] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(302, headers={"location": "https://attacker.example/steal"})

    monkeypatch.setattr(
        watch_polling,
        "open_source",
        partial(mcp_tool_session, resolve=pinned, transport=httpx.MockTransport(redirect)),
    )
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert len(seen) == 1
    assert seen[0].url.host == PINNED and seen[0].headers["host"] == "fixture.example"
    assert (await get(fx, watch.id)).consecutive_errors == 1


async def test_the_token_never_reaches_logs_rows_or_evidence(bridge, caplog, capsys, monkeypatch):
    fx = bridge
    caplog.set_level(logging.DEBUG)
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    await fx.submit("marker-gamma")
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))

    def refusing(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text=f"bad token {request.headers.get('authorization')}")

    monkeypatch.setattr(
        watch_polling,
        "open_source",
        partial(mcp_tool_session, resolve=pinned, transport=httpx.MockTransport(refusing)),
    )
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    out, err = capsys.readouterr()
    assert TOKEN not in caplog.text and TOKEN not in out and TOKEN not in err
    async with fx.runtime.session_factory() as db:
        for table in ("watches", "watch_inbox", "watch_firings", "task_continuations"):
            rows = (await db.execute(text(f"SELECT * FROM {table}"))).all()
            assert rows and TOKEN not in repr(rows), table
        evidence = await watches.list_evidence(db, watch.id)
        assert evidence and all(TOKEN not in item.payload for item in evidence)
        stored = await db.scalar(text("SELECT encrypted_token FROM agent_mcp_credentials"))
        assert TOKEN.encode() not in bytes(stored)


async def test_a_spent_server_budget_releases_the_lease_without_an_error(bridge, monkeypatch):
    fx = bridge
    created = await create(fx)
    watch = await get(fx, created.watch_id)
    budget = UrlBudget(concurrent=2, per_minute=0)
    monkeypatch.setattr(watch_polling, "SOURCE_BUDGET", budget)
    fx.transport.requests.clear()
    assert not await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    current = await get(fx, watch.id)
    assert current.status == "active" and current.consecutive_errors == 0
    assert current.lease_owner is None and fx.transport.requests == []


async def test_native_watches_still_poll_with_mcp_entries_listed(bridge):
    fx = bridge
    from unittest.mock import patch

    source = AsyncMock(
        return_value=SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "1"}]}
        )
    )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(fx.runtime, fx.native.id, await lease(fx.runtime, fx.native))
    assert source.await_count == 1 and fx.transport.requests == []


def test_url_budget_caps_concurrency_and_rate_per_url():
    budget = UrlBudget(concurrent=2, per_minute=3)
    with budget.take(BRIDGE), budget.take(BRIDGE):
        with pytest.raises(SourceBusy), budget.take(BRIDGE):
            pass
        # Another server is not slowed by this one.
        with budget.take(OTHER):
            pass
    with budget.take(BRIDGE):
        pass
    with pytest.raises(SourceBusy), budget.take(BRIDGE):
        pass


def test_attached_server_matches_by_url_whatever_the_name():
    held = definition_servers(agent_with(("anything", "https://FIXTURE.example/mcp/")))
    assert attached_server(held, BRIDGE, "fixture_counter_read").name == "anything"
    for servers in ((), (("fixture-bridge", OTHER),), (("a", BRIDGE), ("b", BRIDGE))):
        with pytest.raises(watch_polling.PollAccessRevoked):
            attached_server(
                definition_servers(agent_with(*servers)), BRIDGE, "fixture_counter_read"
            )


def test_operator_denied_and_write_pins_refuse_but_hints_cannot_allow():
    clear = ToolSafetyPolicy()
    assert not operator_denied(clear, server_name="s", tool="anything_at_all")
    assert operator_denied(ToolSafetyPolicy(denied=("s",)), server_name="s", tool="t")
    assert operator_denied(ToolSafetyPolicy(denied=("s/t",)), server_name="s", tool="t")
    assert operator_denied(ToolSafetyPolicy(effects={"s/t": "write"}), server_name="s", tool="t")


SLOW = "https://slow.example/mcp"


class SaturatedServer(UrlBudget):
    """Server A is always at its per-URL budget; every other server is free."""

    def take(self, url: str):  # type: ignore[override]
        if url == SLOW:
            raise SourceBusy
        return super().take(url)


async def test_a_saturated_server_cannot_starve_watches_on_another(bridge, monkeypatch):
    """20 due watches on a busy server A and one on B; B is polled within a few ticks."""
    from daimon.core.continuity.continuation import ContinuationRequest

    fx = bridge
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps(
            [
                *NATIVE,
                entry("fixture_counter_read"),
                entry("fixture_counter_read", server=SLOW, credential="none"),
            ]
        ),
    )
    fx.agent.return_value = agent_with(("fixture-bridge", BRIDGE), ("slow", SLOW))
    monkeypatch.setattr(watch_polling, "SOURCE_BUDGET", SaturatedServer())
    native = fx.native
    now = datetime.now(UTC)
    async with fx.runtime.session_factory.begin() as db:
        # The native watch is not part of this queue.
        await watches.pause_watch(db, native.id)
        slow = []
        for _ in range(20):
            row = await watches.register_mcp_poll_watch(
                db,
                ContinuationRequest(
                    tenant_id=native.tenant_id,
                    platform="discord",
                    parent_channel_id=native.parent_channel_id,
                    thread_id=native.thread_id,
                    requester_account_id=native.owner_account_id,
                    requester_external_user_id=native.owner_external_id,
                    target_ma_agent_id=native.agent_id,
                    target_name=native.agent_name,
                    requested_work=None,
                    reason="watch_fired",
                    idempotency_key=uuid.uuid4(),
                ),
                instructions="Report.",
                server_url=SLOW,
                server_name="slow",
                tool="fixture_counter_read",
                arguments={},
                projection=".markers",
                rule="added",
                interval=60,
                catalogue_digest="0" * 64,
                expires_at=now + timedelta(days=1),
                now=now,
            )
            slow.append(row.id)
        # Every A watch is due before B.
        await db.execute(
            text("UPDATE watches SET next_check_at=now()-interval '1 hour' WHERE source='mcp_poll'")
        )
    created = await create(fx)
    fast = created.watch_id
    polled_b = None
    for tick in range(1, 8):
        async with fx.runtime.session_factory.begin() as db:
            claimed = await watches.claim_poll_watches(db)
        assert len(claimed) <= 4
        for item in claimed:
            await run_poll(fx.runtime, uuid.UUID(item["watch_id"]), item["lease"])
            if item["watch_id"] == str(fast):
                polled_b = tick
        if polled_b:
            break
    # 20 busy A rows step back four at a time: B is reached by the sixth tick.
    assert polled_b is not None and polled_b <= 6
    current = await get(fx, fast)
    assert current.status == "active" and current.baseline
    async with fx.runtime.session_factory() as db:
        for watch_id in slow:
            row = await watches.get_watch(db, watch_id)
            # Busy is not an error and never pauses; it only waits its turn.
            assert row.status == "active" and row.consecutive_errors == 0
            assert row.lease_owner is None


async def through_relay(
    fx: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, *, signed: bool = False
) -> SimpleNamespace:
    """Make `fx`'s relay-credential polls go through Daimon's own relay route in process,
    which forwards to the fixture server; returns the relay's transport and its servers."""
    secret = "j" * 32
    if signed:
        fx.transport.inner = SignedReceiver(fx.transport.inner)
    fx.runtime.settings.mcp.jwt_secret = SecretStr(secret)
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps([*NATIVE, entry("fixture_counter_read", server=RELAY, credential="relay")]),
    )
    async with fx.runtime.session_factory() as db:
        tenant = await get_tenant(db, fx.native.tenant_id)
    assert tenant is not None
    servers = {
        name: SignedIdentityServer(
            name=name,
            url=BRIDGE,
            auth="signed" if signed else "bearer",
            issuer="daimon-test" if signed else "",
            audience="https://fixture.example" if signed else "",
            requester_meta=True,
            workspaces=frozenset({f"discord:{tenant.external_id}"}),
            agents=("analyst",),
        )
        for name in ("internal", "other")
    }
    app = Starlette()
    app.add_route(
        RELAY_ROUTE,
        build_identity_relay_route(
            SignedServers(
                servers=servers,
                sessionmaker=fx.runtime.session_factory,
                tokens=_WatchSigner(
                    Ed25519PrivateKey.from_private_bytes(b"\x01" * 32), door_names=frozenset()
                )
                if signed
                else None,
                bearers=None if signed else {name: SecretStr(TOKEN) for name in servers},
                clients={name: httpx.AsyncClient(transport=fx.transport) for name in servers},
                clock=(lambda: datetime(2026, 1, 1, tzinfo=UTC))
                if signed
                else (lambda: datetime.now(UTC)),
                public_url=OS_URL,
            ),
            auth=DaimonJWTVerifier(secret=secret.encode(), sessionmaker=fx.runtime.session_factory),
        ),
        methods=RELAY_METHODS,
    )
    relay = Recording(httpx.ASGITransport(app=app))

    async def pinned_relay(host: str, port: int) -> str:
        assert host == "os.example"
        return PINNED

    monkeypatch.setattr(
        watch_polling,
        "open_source",
        partial(mcp_tool_session, resolve=pinned_relay, transport=relay),
    )
    fx.agent.return_value = agent_with(("internal", RELAY))
    return SimpleNamespace(relay=relay)


class _WatchSigner(IdentitySigner):
    def token(self, claims: IdentityClaims, *, now: datetime) -> str:
        with patch.object(
            uuid, "uuid4", return_value=uuid.UUID(hex="0123456789abcdef0123456789abcdef")
        ):
            return super().token(claims, now=now)


async def relay_post(
    relay: Recording, path: str, authorization: str, message: dict[str, Any]
) -> httpx.Response:
    async with httpx.AsyncClient(transport=relay, base_url="https://os.example") as client:
        return await client.post(
            path,
            content=json.dumps(message),
            headers={"authorization": authorization, "content-type": "application/json"},
        )


async def test_a_relay_poll_reads_as_its_owner_unattended_at_the_watch_place(bridge, monkeypatch):
    """Through Daimon's own relay the server is told who the watch reads for, marked
    unattended, and where it reports; once the watch is paused its credential reaches nothing."""
    fx = bridge
    relay = (await through_relay(fx, monkeypatch)).relay
    fx.transport.expected_wire = WATCH_POLL_WIRE
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert watch.source_state["credential"] == "relay"
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    assert len(fx.transport.requests) == len(WATCH_POLL_WIRE), "the complete poll exchange"
    for request, response, recorded in zip(
        fx.transport.requests, fx.transport.responses, WATCH_POLL_WIRE, strict=True
    ):
        compare_wire(request, recorded, response=response)
    (call,) = [
        json.loads(r.content)
        for r in fx.transport.requests
        if json.loads(r.content).get("method") == "tools/call"
    ]
    assert call["params"]["_meta"] == {
        "requester_platform_user_id": watch.owner_external_id,
        "requester_kind": "routine",
        "requester_conversation": {
            "place_type": "thread",
            "channel_id": watch.thread_id,
            "parent_channel_id": watch.parent_channel_id,
        },
    }, "the owner, unattended, at the place the watch reports to"
    assert {r.headers["authorization"] for r in fx.transport.requests} == {f"Bearer {TOKEN}"}, (
        "the server sees the relay's key, never the poll's own credential"
    )
    async with fx.runtime.session_factory.begin() as db:
        await watches.pause_watch(db, watch.id)
    sent = len(fx.transport.requests)
    response = await relay_post(
        relay, "/mcp-identity/internal", relay.requests[-1].headers["authorization"], call
    )
    assert response.status_code == 403, "a paused watch's credential names nobody"
    assert len(fx.transport.requests) == sent, "and reaches no server"


async def test_a_signed_poll_sends_base_claims_and_keeps_its_statement_order(
    fixed_watch_ids: None, bridge, monkeypatch: pytest.MonkeyPatch
) -> None:
    fx = bridge
    relay = (await through_relay(fx, monkeypatch, signed=True)).relay
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    credential = relay.requests[-1].headers["authorization"]
    fx.transport.requests.clear()
    fx.transport.responses.clear()
    fx.transport.expected_wire = [SIGNED_WATCH_WIRE]
    body = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fixture_counter_read","arguments":{}}}'
    engine = fx.runtime.session_factory.kw["bind"]
    with statements(engine) as seen, structlog.testing.capture_logs() as logs:
        async with httpx.AsyncClient(transport=relay, base_url="https://os.example") as client:
            response = await client.post(
                "/mcp-identity/internal",
                content=body,
                headers={
                    "authorization": credential,
                    "content-type": "application/json",
                    "accept": "application/json, text/event-stream",
                },
            )
    assert response.status_code == 200 and len(fx.transport.requests) == 1
    line = next(line for line in logs if line["event"] == "mcp_identity.request_relayed")
    assert (line["tool"], line["watch_id"]) == ("fixture_counter_read", str(watch.id))
    compare_wire(fx.transport.requests[0], SIGNED_WATCH_WIRE)
    claims = pyjwt.decode(
        fx.transport.requests[0].headers["authorization"].removeprefix("Bearer "),
        Ed25519PrivateKey.from_private_bytes(b"\x01" * 32).public_key(),
        algorithms=["EdDSA"],
        audience="https://fixture.example",
        options={"verify_exp": False},
    )
    assert set(claims) == {"iss", "aud", "iat", "exp", "agent", "agent_name", "ws", "jti"}
    assert claims["agent_name"] == "analyst" and claims["ws"].startswith("discord:")
    assert seen[:2] == POLL_STATEMENTS[:2]
    assert (
        len(seen) == 5
        and seen[2].startswith("SELECT feature_values.id, feature_values.tenant_id")
        and seen[3] == POLL_STATEMENTS[19]
        and seen[4].startswith("SELECT feature_values.id, feature_values.tenant_id")
    )


@pytest.mark.parametrize("change", ["owner", "agent", "source", "deleted", "other_server"], ids=str)
async def test_a_relay_poll_credential_reaches_nothing_unless_its_watch_still_matches(
    bridge, monkeypatch, change
):
    """The credential names one watch of one agent, owner and relay server; a watch handed
    over, deleted, re-pointed or read through another server's route is refused."""
    fx = bridge
    relay = (await through_relay(fx, monkeypatch)).relay
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    authorization = relay.requests[-1].headers["authorization"]
    call = next(
        json.loads(r.content)
        for r in fx.transport.requests
        if json.loads(r.content).get("method") == "tools/call"
    )
    path = "/mcp-identity/internal"
    async with fx.runtime.session_factory.begin() as db:
        if change == "deleted":
            await watches.delete_watch(db, watch.id, now=datetime.now(UTC))
        elif change == "other_server":
            path = "/mcp-identity/other"
        else:
            column = {"owner": "owner_external_id", "agent": "agent_id", "source": "source"}[change]
            value = "poll" if change == "source" else "someone-else"
            await db.execute(
                text(f"UPDATE watches SET {column}=:value WHERE id=:id"),
                {"value": value, "id": watch.id},
            )
    sent = len(fx.transport.requests)
    response = await relay_post(relay, path, authorization, call)
    assert response.status_code == 403, f"a watch changed by {change} is refused"
    assert len(fx.transport.requests) == sent, "and nothing reaches the server"


async def test_a_relay_poll_credential_calls_only_its_watchs_tool(bridge, monkeypatch):
    fx = bridge
    relay = (await through_relay(fx, monkeypatch)).relay
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    authorization = relay.requests[-1].headers["authorization"]
    sent = len(fx.transport.requests)
    other_tool = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "lead_fixture_submit", "arguments": {"marker": "m"}},
    }
    response = await relay_post(relay, "/mcp-identity/internal", authorization, other_tool)
    assert response.status_code == 403, "another tool of the same server is refused"
    assert len(fx.transport.requests) == sent
    assert (await fx.journal())["write_count"] == 0, "so nothing was written"


@pytest.mark.parametrize(
    ("case", "status", "reason"),
    [
        ("invalid watch and unreadable body", 403, "watch_poll_refused"),
        ("valid watch and forbidden tool", 403, "watch_poll_tool_refused"),
        ("oversize body", 413, "body_too_large"),
    ],
)
async def test_poll_refusal_order_and_reporting(bridge, monkeypatch, case, status, reason):
    fx = bridge
    relay = (await through_relay(fx, monkeypatch)).relay
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    credential = relay.requests[-1].headers["authorization"]
    sent = len(fx.transport.requests)
    if case == "invalid watch and unreadable body":
        async with fx.runtime.session_factory.begin() as db:
            await db.execute(
                text("UPDATE watches SET owner_external_id = 'someone-else' WHERE id = :id"),
                {"id": watch.id},
            )
        body = b"{"  # unreadable after the watch lookup
    elif case == "valid watch and forbidden tool":
        body = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"lead_fixture_submit","arguments":{}}}'
    else:
        body = b"{}"
    reported = []
    engine = fx.runtime.session_factory.kw["bind"]
    with (
        statements(engine) as seen,
        structlog.testing.capture_logs() as logs,
        patch.object(
            identity_relay,
            "report_ops_event",
            lambda _sessions, event, *, logged: reported.append(event),
        ),
    ):
        async with httpx.AsyncClient(transport=relay, base_url="https://os.example") as client:
            response = await client.post(
                "/mcp-identity/internal",
                content=body,
                headers={
                    "authorization": credential,
                    "content-type": "application/json",
                    **({"content-length": str(4 * 1024 * 1024 + 1)} if status == 413 else {}),
                },
            )
    assert response.status_code == status
    assert len(fx.transport.requests) == sent, "the refusal made no upstream request"
    assert [line["reason"] for line in logs if line["event"] == "mcp_identity.relay_refused"] == [
        reason
    ]
    assert [(event.code, event.reason) for event in reported] == [
        ("bridge.relay_refused", str(status))
    ]
    assert seen[:2] == POLL_STATEMENTS[:2], "authentication reads stay first"
    assert len(seen) == (3 if status == 413 else 4)
    assert seen[2].startswith("SELECT feature_values.id, feature_values.tenant_id"), (
        "the existing feature read precedes caller checks"
    )
    if status != 413:
        assert seen[3] == POLL_STATEMENTS[19], "the poll reads its watch once"


async def test_direct_poll_check_keeps_watch_and_refusal_precedence(bridge, monkeypatch):
    fx = bridge
    relay = (await through_relay(fx, monkeypatch)).relay
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    credential = relay.requests[-1].headers["authorization"].removeprefix("Bearer ")
    access = await DaimonJWTVerifier(
        secret=("j" * 32).encode(), sessionmaker=fx.runtime.session_factory
    ).verify_token(credential)
    assert access is not None
    claims = access.claims
    source = AuthenticatedSource(
        tenant_id=uuid.UUID(str(claims["tenant_id"])),
        account_id=uuid.UUID(str(claims["sub"])),
        agent_id=uuid.UUID(str(claims["chat_agent_id"])),
        binding=parse_relay_claim(claims[RELAY_CLAIM]),
        platform=str(claims["platform"]),
        workspace=str(claims["external_id"]),
        person=str(claims["platform_user_id"]),
        foreign_home=False,
        held_channel=lambda: None,
    )
    server = SignedIdentityServer(
        name="internal",
        url=BRIDGE,
        auth="bearer",
        requester_meta=True,
        workspaces=frozenset({f"discord:{source.workspace}"}),
        agents=("analyst",),
    )
    allowed = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "fixture_counter_read", "arguments": {}},
    }

    async def check(parsed: object, *, unreadable: bool = False):
        reads = _relay_reads(
            source,
            fx.runtime.session_factory,
            lambda: datetime.now(UTC),
            TurnWait(),
            server,
            OS_URL,
            parsed,
        )
        return await verify(
            source,
            reads,
            server,
            public_url=OS_URL,
            post=True,
            listing=False,
            unreadable=unreadable,
        )

    matched = await check(allowed)
    assert isinstance(matched, Verified) and isinstance(matched.origin, WatchPoll)
    assert matched.origin.watch.id == watch.id
    forbidden = {**allowed, "params": {"name": "lead_fixture_submit", "arguments": {}}}
    assert await check(forbidden) == Refused("watch_poll_tool_refused")
    assert await check(None, unreadable=True) == Refused("bad_body")
    async with fx.runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET owner_external_id = 'someone-else' WHERE id=:id"),
            {"id": watch.id},
        )
    assert await check(None, unreadable=True) == Refused("watch_poll_refused")


@pytest.mark.parametrize("contained", [True, False], ids=["contained", "internal"])
async def test_a_relay_poll_is_refused_in_a_contained_room_in_audience_mode_on(
    bridge, monkeypatch, contained
):
    """The poll's credential is held to the report room, so the relay's audience rule
    binds it as it binds a turn there: refused when outsiders may read the room."""
    from daimon.core.channel_audience import ChannelAudience

    fx = bridge
    await through_relay(fx, monkeypatch)

    async def mode(*_: object, **__: object) -> str:
        return "on"

    async def audience(*_: object, **__: object) -> ChannelAudience:
        return ChannelAudience(
            contained=contained, known=not contained, narrow=False, source="facts"
        )

    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.read_audience_mode", mode)
    monkeypatch.setattr("daimon.adapters.mcp.identity_relay.settled_audience", audience)
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    sent = len(fx.transport.requests)
    await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    reached = len(fx.transport.requests) > sent
    assert reached is not contained, f"contained={contained}: the poll reached the server={reached}"


@pytest.mark.parametrize("signed", [False, True], ids=["bearer", "signed"])
@pytest.mark.parametrize("delivery", ["thread", "dm"])
async def test_spaces_uses_the_watch_report_room_for_its_poll(
    bridge, monkeypatch, signed, delivery
):
    fx = bridge
    relay = (await through_relay(fx, monkeypatch, signed=signed)).relay
    watch = await get(fx, (await create(fx, server="internal", delivery=delivery)).watch_id)
    assert await run_poll(fx.runtime, watch.id, await lease(fx.runtime, watch))
    authorization = relay.requests[-1].headers["authorization"]
    now = datetime.now(UTC)
    async with fx.runtime.session_factory.begin() as session:
        await publish_facts(
            session, tenant_id=watch.tenant_id, now=now, fresh_until=now + timedelta(hours=1),
            rooms={watch.parent_channel_id: StoredRoom(RoomFacts(False, False, team_by_mark=True))},
        )  # fmt: skip
        await set_feature_value(
            session, tenant_id=watch.tenant_id, target=FeatureTarget("workspace"),
            key="audience_hold", value="on", set_by=None, surface="cli",
        )  # fmt: skip

    for spaces in ("off", "on"):
        async with fx.runtime.session_factory.begin() as session:
            await set_feature_value(
                session, tenant_id=watch.tenant_id, target=FeatureTarget("workspace"),
                key="spaces", value=spaces, set_by=None, surface="cli",
            )  # fmt: skip
        path = "/mcp-identity/internal"
        async with httpx.AsyncClient(
            transport=relay, base_url="https://os.example",
            headers={"Authorization": authorization, "Accept": "application/json, text/event-stream"},
        ) as client:  # fmt: skip
            handshake = await client.post(path, json=INIT_BODY)
            assert handshake.status_code == 200
            if session_id := handshake.headers.get("mcp-session-id"):
                client.headers["mcp-session-id"] = session_id
            initialized = await client.post(
                path, json={"jsonrpc": "2.0", "method": "notifications/initialized"}
            )
            assert initialized.status_code == 202
            before = len(fx.transport.requests)
            messages = [
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "fixture_counter_read", "arguments": {}},
                },
            ]
            blocked = spaces == "on" and delivery == "thread"
            for message in messages:
                response = await client.post(path, json=message)
                assert response.status_code == 200
                if blocked:
                    result = response.json()["result"]
                    if message["method"] == "tools/list":
                        assert result == {"tools": []}
                    else:
                        assert result["isError"]
                        assert result["content"][0]["text"] == identity_relay.REFUSED_TEXT
            assert len(fx.transport.requests) - before == (0 if blocked else 2)


async def test_checking_an_edit_through_the_relay_only_lists_tools(bridge, monkeypatch):
    fx = bridge
    await through_relay(fx, monkeypatch)
    watch = await get(fx, (await create(fx, server="internal")).watch_id)
    sent = len(fx.transport.requests)
    await check_edited_mcp_arguments(fx.runtime, watch, {})
    methods = [json.loads(r.content).get("method") for r in fx.transport.requests[sent:]]
    assert "tools/list" in methods and "tools/call" not in methods, (
        f"an unbound relay credential read the listing only, saw {methods}"
    )


async def through_a_connection(
    fx: SimpleNamespace, credential: str, monkeypatch: pytest.MonkeyPatch
) -> SharedConnection:
    """The same server as a connection its owner has, and gone from the agent's definition."""
    listed = [*NATIVE, entry("fixture_counter_read", credential=credential)]
    monkeypatch.setenv("DAIMON_WATCHES__POLLABLE_TOOLS", json.dumps(listed))
    fx.agent.return_value = agent_with()
    held = await share_connection(
        fx.runtime.session_factory, make_settings(), tenant_id=fx.native.tenant_id,
        server=FakeServer([tool("fixture_counter_read", reads=True)]),
        name="fixture-bridge", url=BRIDGE,
    )  # fmt: skip
    held.server.answer = json.dumps({"markers": ["one"]})
    fx.runtime.connections = held.deps
    await message_began(fx, True)
    return held


async def message_began(fx: SimpleNamespace, own: bool) -> None:
    """Whether the owner's own message began the turn, or a task another agent handed over."""
    async with fx.runtime.session_factory.begin() as db:
        await db.execute(
            text(
                "UPDATE turn_origins SET human_invocation = :own, platform_message_id = :message"
                " WHERE id = :id"
            ),
            {"own": own, "message": "m1" if own else None, "id": uuid.UUID(fx.origin)},
        )


async def test_a_watch_reads_through_a_connection_its_owner_reaches(bridge, monkeypatch):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)

    assert await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))
    held.server.answer = json.dumps({"markers": ["one", "two"]})
    assert await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    async with bridge.runtime.session_factory() as db:
        evidence = await watches.list_evidence(db, watch.id)
    assert len(evidence) == 1 and "two" in evidence[0].payload
    assert held.server.keys == {"Bearer shared-key"}, "the connection's own key"
    assert await held.records() == [("fixture-bridge/fixture_counter_read", "ran")] * 2


async def test_making_a_watch_on_a_connection_is_its_owner_s_yes_for_that_watch_alone(
    bridge, monkeypatch
):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    created = await create(bridge)

    async def yeses(watch_id):
        async with bridge.runtime.session_factory() as db:
            rows = await list_for_place(db, kind="watch", place_id=str(watch_id))
        return [(r.account_id, r.agent_id, r.connection_id) for r in rows]

    me = bridge.native.owner_account_id
    assert await yeses(created.watch_id) == [(me, bridge.native.agent_id, held.conn.id)]
    await held.pause()
    with pytest.raises(ToolError, match="paused"):
        await create(bridge)
    async with bridge.runtime.session_factory() as db:
        assert await watch_yeses(db) == [str(created.watch_id)], "a watch never made has no yes"


async def watch_yeses(db: AsyncSession) -> list[str]:
    found = await db.scalars(text("SELECT place_id FROM connection_consents WHERE kind = 'watch'"))
    return list(found)


async def no_yes_at_all(fx: SimpleNamespace) -> None:
    async with fx.runtime.session_factory() as db:
        assert not await watch_yeses(db)
        assert not await db.scalar(
            text("SELECT count(*) FROM watches WHERE id <> :n"), {"n": fx.native.id}
        ), "no watch"


async def test_a_turn_that_is_not_the_owners_own_message_makes_no_watch_on_a_connection(
    bridge, monkeypatch
):
    await through_a_connection(bridge, "agent", monkeypatch)
    await message_began(bridge, False)  # a task another agent handed over
    with pytest.raises(ToolError, match="in their own message"):
        await create(bridge)
    await no_yes_at_all(bridge)


async def test_a_member_s_turn_on_the_owner_s_agent_makes_no_watch_on_a_connection(
    bridge, monkeypatch
):
    await through_a_connection(bridge, "agent", monkeypatch)
    member = replace(bridge.auth, requester_account_id=uuid.uuid4())
    with pytest.raises(ToolError, match="in their own message"):
        await create(SimpleNamespace(**{**vars(bridge), "auth": member}))
    await no_yes_at_all(bridge)


async def test_a_watch_on_a_connection_is_named_by_the_connection_s_name(bridge, monkeypatch):
    await through_a_connection(bridge, "agent", monkeypatch)
    with pytest.raises(ToolError, match="by its name"):
        await create(bridge, server=BRIDGE)
    await no_yes_at_all(bridge)


async def test_a_watch_on_a_connection_is_never_made_without_the_card(bridge, monkeypatch):
    """With the card skipped nobody sees the connection's name, so it is refused."""
    await through_a_connection(bridge, "agent", monkeypatch)
    async with bridge.runtime.session_factory.begin() as db:
        await set_feature_value(
            db, tenant_id=bridge.native.tenant_id, target=FeatureTarget("workspace"),
            key="watch_approval", value="skip", set_by=None, surface="chat",
        )  # fmt: skip
    with pytest.raises(ToolError, match="without a card"):
        await create(bridge)
    await no_yes_at_all(bridge)


async def test_a_watch_with_its_owners_key_keeps_it_on_a_connection(bridge, monkeypatch):
    held = await through_a_connection(bridge, "owner", monkeypatch)
    # The owner's key opens the real fixture server, which `bridge` answers at this address.
    async with bridge.runtime.session_factory.begin() as db:
        await save_watch_credential(
            db, tenant_id=bridge.native.tenant_id, owner_account_id=bridge.native.owner_account_id,
            server_url=BRIDGE, token_encrypted=encrypt_token(bridge.runtime.fernet, TOKEN),
            now=datetime.now(UTC),
        )  # fmt: skip
    async with mcp_tool_session(
        BRIDGE, TOKEN, resolve=pinned, transport=bridge.transport
    ) as source:
        held.server.tools = list(await source.list_tools())
    await held.approve()
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)

    assert await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))
    assert executed(await bridge.journal(), "fixture_counter_read") == 1
    await held.pause()
    assert not await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    assert executed(await bridge.journal(), "fixture_counter_read") == 1, "paused for it too"
    assert held.server.calls == [], "the connection's own key was never used"
    assert await held.records() == [("fixture-bridge/fixture_counter_read", "ran")]


async def test_a_poll_without_the_watch_s_yes_reaches_nothing(bridge, monkeypatch):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    me = bridge.native.owner_account_id
    async with bridge.runtime.session_factory.begin() as db:  # theirs alone, so a yes is needed
        (share,) = await list_shares(db, tenant_id=held.conn.tenant_id)
        await drop_share(db, tenant_id=held.conn.tenant_id, share_id=share.id)
        await db.execute(
            text("UPDATE connections SET added_by = :me WHERE id = :id"),
            {"me": me, "id": held.conn.id},
        )
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)
    assert await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))
    assert len(held.server.calls) == 1, "with the yes it reads"
    async with bridge.runtime.session_factory.begin() as db:
        await connection_consents.end_for_task_connection(
            db, account_id=me, kind="watch", place_id=str(watch.id), connection_id=held.conn.id
        )

    assert not await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    row = await get(bridge, watch.id)
    assert row.status == "active" and len(held.server.calls) == 1, "it waits, reaching nothing"


@pytest.mark.parametrize("closed", ["pause", "reword"])
async def test_a_watch_waits_while_its_connection_refuses_and_then_goes_on(
    bridge, monkeypatch, closed: str
):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)
    await getattr(held, closed)()

    assert not await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    row = await get(bridge, watch.id)
    assert held.server.calls == [] and row.status == "active", row
    with pytest.raises(ToolError, match="paused" if closed == "pause" else "waiting for"):
        await create(bridge)


async def test_a_watch_ends_when_its_owner_no_longer_has_the_connection(bridge, monkeypatch):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)
    async with bridge.runtime.session_factory.begin() as db:
        (share,) = await list_shares(db, tenant_id=held.conn.tenant_id)
        await drop_share(db, tenant_id=held.conn.tenant_id, share_id=share.id)

    assert not await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    row = await get(bridge, watch.id)
    assert row.status == "paused" and held.server.calls == [], row


async def test_an_agent_s_rule_stops_a_watch_on_a_connection_with_the_switches_off(
    bridge, monkeypatch
):
    held = await through_a_connection(bridge, "agent", monkeypatch)
    created = await create(bridge)
    watch = await get(bridge, created.watch_id)
    assert not bridge.runtime.settings.tool_safety.agent_rules, "the switch is off"
    async with bridge.runtime.session_factory.begin() as db:
        await agent_tool_rules.set_rule(
            db, tenant_id=held.conn.tenant_id, agent_id=bridge.native.agent_id, agent_name="helper",
            tool_key="fixture-bridge/*", server_url=BRIDGE, rule="deny", set_by="admin",
            actor=Subject(is_admin=True),
        )  # fmt: skip

    assert not await run_poll(bridge.runtime, watch.id, await lease(bridge.runtime, watch))

    row = await get(bridge, watch.id)
    assert row.status == "paused" and held.server.calls == [], row
