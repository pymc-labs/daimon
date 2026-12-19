"""Receiver selection uses explicit registrations and positive evidence."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from daimon.core import mcp_vault
from daimon.core.agent_mcp_credentials import agent_mcp_write_lock
from daimon.core.call_place import CallPlace
from daimon.core.config import Settings
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.stores import (
    agent_mcp_credentials,
    connector_tokens,
    credential_requests,
    mcp_oauth_flows,
)
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker

NOW = datetime(2026, 12, 19, tzinfo=UTC)
TENANT, ACCOUNT, AGENT = (uuid.UUID(int=index) for index in (1, 2, 3))
CALLER = CallPlace(
    TENANT,
    "turn",
    "discord",
    "channel",
    ACCOUNT,
    "100",
    "200",
    "300",
    public_thread=True,
    attended=True,
)
REGISTRATION = DoorRegistration(
    "reports",
    "example",
    "https://host.example/mcp-identity/reports",
    "https://service.example/mcp",
)
SERVER = {"type": "url", "name": "reports", "url": "https://host.example/mcp-identity/reports"}
ORDINARY_SERVER = {"type": "url", "name": "other", "url": "https://service.example/other"}
TOOLSET = {
    "type": "mcp_toolset",
    "mcp_server_name": "reports",
    "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
    "configs": [{"name": "summary", "enabled": True, "permission_policy": {"type": "always_ask"}}],
}


def _settings(*, ordinary_collision: bool = False) -> Settings:
    servers = [
        {
            "name": "reports",
            "url": "https://service.example/mcp",
            "issuer": "example",
            "audience": "reports",
            "agents": ["reader"],
            "workspaces": ["discord:400"],
            "channel_scoped": False,
            "door": {"tools": [["summary", "read"]]},
        }
    ]
    if ordinary_collision:
        servers.append(
            {
                "name": "other",
                "url": "https://service.example/mcp",
                "issuer": "example",
                "audience": "other",
            }
        )
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://host.example/mcp"},
            "mcp_identity": {"servers": servers},
        }
    )


def _unexpected_io(*args, **kwargs):
    pytest.fail("unusable evidence must be refused before I/O")


class _NoSessions:
    __getattr__ = _unexpected_io
    __call__ = _unexpected_io


async def test_empty_selection_has_no_io(db_committing_engine) -> None:
    from daimon.core.door_selection import DoorRequest, placed_doors

    class UnreadableSettings:
        def __getattribute__(self, _name):
            _unexpected_io()

    pool = db_committing_engine.sync_engine.pool
    event.listen(pool, "checkout", _unexpected_io)
    try:
        assert (
            await placed_doors(
                _NoSessions(),
                DoorRequest(UnreadableSettings(), (), CALLER),
                agent=ma_agent(name="reader"),
                policy=ToolSafetyPolicy(),
                clock=_unexpected_io,
            )
            == ()
        ), "an empty request never reads settings or opens a transaction"
    finally:
        event.remove(pool, "checkout", _unexpected_io)


def test_selection_requires_explicit_current_registrations() -> None:
    from daimon.core.door_selection import door_declaration

    settings = _settings()
    (current,) = eligible_door_registrations(settings)
    assert door_declaration(settings, current) == settings.mcp_identity.doors[0], (
        "the exact current registration joins the declaration"
    )
    for change in (
        {"digest": "stale"},
        {"local_url": "https://host.example/other"},
        {"upstream_url": "https://service.example/other"},
    ):
        assert door_declaration(settings, replace(current, **change)) is None, change
    assert door_declaration(_settings(ordinary_collision=True), current) is None, (
        "an ordinary static address reserves the endpoint even without an explicit request"
    )


@pytest.mark.parametrize(
    "change",
    [
        {"entry": "handle"},
        {"platform": "slack"},
        {"kind": "dm"},
        {"person": None},
        {"person": "user-1"},
        {"asker_user_id": ""},
        {"room_id": " "},
        {"thread_id": None},
        {"thread_id": "200"},
        {"public_thread": False},
        {"attended": False},
        {"routine_id": AGENT},
        {"reach": True},
        {"held": "400"},
    ],
)
async def test_placement_refuses_ineligible_caller_before_io(change) -> None:
    from daimon.core.door_selection import DoorRequest, placed_doors

    settings = _settings()
    request = DoorRequest(
        settings, eligible_door_registrations(settings), replace(CALLER, **change)
    )
    assert (
        await placed_doors(
            _NoSessions(),
            request,
            agent=ma_agent(name="reader"),
            policy=ToolSafetyPolicy(),
            clock=_unexpected_io,
        )
        == ()
    ), "only an attended personal public thread qualifies"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("tools", None),
        ("mcp_servers", None),
        ("tools", {}),
        ("mcp_servers", ""),
        ("tools", [1]),
        ("mcp_servers", [False]),
        ("tools", [{**TOOLSET, "type": "unknown"}]),
        ("tools", [{**TOOLSET, "mcp_server_name": " reports"}]),
        ("enabled", "false"),
        (
            "tools",
            [
                {
                    **TOOLSET,
                    "default_config": {"enabled": False, "permission_policy": {"type": "unknown"}},
                }
            ],
        ),
        ("tools", [{**TOOLSET, "configs": TOOLSET["configs"] * 2}]),
        ("mcp_servers", [{**ORDINARY_SERVER, "name": ""}]),
        ("mcp_servers", [{**ORDINARY_SERVER, "url": "relative"}]),
        ("mcp_servers", [{**ORDINARY_SERVER, "extra": True}]),
    ],
)
async def test_selection_rejects_unchecked_agent_evidence(field, value) -> None:
    from daimon.core.door_selection import DoorRequest, placed_doors

    settings = _settings()
    request = DoorRequest(settings, eligible_door_registrations(settings), CALLER)
    payload = ma_agent_payload(name="reader", tools=[TOOLSET], mcp_servers=[ORDINARY_SERVER])
    if value is None:
        del payload[field]
    elif field != "enabled":
        payload[field] = value

    def reply(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    async with build_fake_anthropic(reply) as client:
        unchecked = await client.beta.agents.retrieve(payload["id"])
    if field == "enabled":
        (toolset,) = unchecked.tools
        defaults = toolset.default_config.model_copy(update={"enabled": value})
        unchecked = unchecked.model_copy(
            update={"tools": [toolset.model_copy(update={"default_config": defaults})]}
        )
    assert (
        await placed_doors(
            _NoSessions(),
            request,
            agent=unchecked,
            policy=ToolSafetyPolicy(),
            clock=_unexpected_io,
        )
        == ()
    ), "malformed SDK evidence must be refused before place reads"


@pytest.mark.parametrize(
    ("where", "address"),
    [
        ("saved", "https://service.example/mcp"),
        ("effective", "https://SERVICE.example:443/a/../mcp/"),
        ("effective", "https://host.example/mcp-identity/reports"),
        ("vault", "invalid address"),
        ("vault", "https://service.example/mcp"),
        ("hidden", None),
        ("saved-toolset", None),
        ("effective-toolset", None),
        ("ordinary", "https://service.example/other"),
    ],
)
def test_selection_checks_saved_hidden_and_effective_connections(where, address) -> None:
    from daimon.core.door_selection import DoorConnections, door_conflicts

    saved = ma_agent(
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}] if where == "saved" else [],
        tools=[{**TOOLSET, "configs": []}] if where == "saved-toolset" else [],
    )
    effective = ma_agent(
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}]
        if where in {"effective", "ordinary"}
        else [],
        tools=[{**TOOLSET, "configs": []}] if where == "effective-toolset" else [],
    )
    assert door_conflicts(
        REGISTRATION,
        saved=saved,
        servers=effective.mcp_servers,
        tools=effective.tools,
        connections=DoorConnections(frozenset(), frozenset()),
        hidden=frozenset({"reports"}) if where == "hidden" else frozenset(),
        vault_urls=(address,) if where == "vault" else (),
    ) is (where != "ordinary"), "names and both addresses must be proved distinct"


async def test_selection_checks_applicable_database_connections(db_session) -> None:
    from daimon.core.door_selection import DoorConnections, door_connections

    tenant = await make_tenant(db_session, workspace_id="400", id=TENANT)
    await make_account(db_session, tenant=tenant, id=ACCOUNT)
    other = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=4))
    other_agent = uuid.UUID(int=5)
    await agent_mcp_credentials.upsert_credential(
        db_session,
        tenant_id=TENANT,
        agent_id=AGENT,
        mcp_server_url="https://service.example/revision",
        encrypted_token=b"example",
    )
    for index, (name, account, agent, completed) in enumerate(
        (
            ("reports", ACCOUNT, AGENT, True),
            ("pending", ACCOUNT, AGENT, False),
            ("other-person", other.id, AGENT, True),
            ("other-agent", ACCOUNT, other_agent, True),
        ),
        start=10,
    ):
        url = f"https://service.example/{name}"
        await credential_requests.create_credential_request(
            db_session,
            token=name,
            kind="mcp_oauth",
            tenant_id=TENANT,
            agent_id=agent,
            account_id=account,
            target=name,
            mcp_server_url=url,
            requester_platform_user_id="100",
            channel_id="200",
            expires_at=NOW,
            idempotency_key=uuid.UUID(int=index),
            target_ma_agent_id="ag_test",
            target_name="reader",
            requested_work=None,
        )
        await mcp_oauth_flows.create_flow(
            db_session,
            state=name,
            request_token=name,
            tenant_id=TENANT,
            account_id=account,
            agent_id=agent,
            server_name=name,
            mcp_server_url=url,
            redirect_uri="https://host.example",
            code_verifier="example",
            expires_at=NOW,
        )
        if completed:
            await mcp_oauth_flows.mark_flow_completed(db_session, state=name, now=NOW)
    for name, account, agent, owner in (
        ("personal", ACCOUNT, AGENT, "ma"),
        ("shared", None, AGENT, "daimon"),
        ("other-person", other.id, AGENT, "daimon"),
        ("other-agent", None, other_agent, "ma"),
    ):
        await connector_tokens.upsert_connector_token(
            db_session,
            tenant_id=TENANT,
            account_id=account,
            agent_id=agent,
            server_url=f"https://service.example/{name}",
            access_token_encrypted=b"example",
            refresh_token_encrypted=None,
            token_endpoint="https://service.example/token",
            client_id="example",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=NOW - timedelta(days=1),
            refresh_owner=owner,
            now=NOW,
        )

    assert await door_connections(
        db_session,
        tenant_id=TENANT,
        account_id=ACCOUNT,
        agent_id=AGENT,
    ) == DoorConnections(
        frozenset({"reports"}),
        frozenset(
            {
                "https://service.example/revision",
                "https://service.example/reports",
                "https://service.example/personal",
                "https://service.example/shared",
            }
        ),
    ), "only this person's and this agent's applicable addresses are reserved"


@contextmanager
def _transactions(engine) -> Iterator[list[tuple[str, int, int]]]:
    pool, sync = engine.sync_engine.pool, engine.sync_engine
    active: dict[int, int] = {}
    seen: list[tuple[str, int, int]] = []
    checkouts = 0

    def checkout(_dbapi, record, _proxy) -> None:
        nonlocal checkouts
        checkouts += 1
        record.info["receiver_test_checkout"] = checkouts
        active[checkouts] = 0
        seen.append(("checkout", checkouts, len(active)))
        assert len(active) <= 2, "a third connection must never be attempted"

    def checkin(_dbapi, record) -> None:
        number = record.info.pop("receiver_test_checkout")
        del active[number]
        seen.append(("checkin", number, len(active)))

    def boundary(kind, conn) -> None:
        number = conn.info["receiver_test_checkout"]
        seen.append((kind, number, active[number]))

    def statement(conn, _cursor, sql, *_rest) -> None:
        number = conn.info["receiver_test_checkout"]
        active[number] += 1
        if "pg_advisory_xact_lock(" in sql:
            seen.append(("lock", number, active[number]))

    listeners = [
        (pool, "checkout", checkout),
        (pool, "checkin", checkin),
        (sync, "begin", lambda conn: boundary("begin", conn)),
        (sync, "commit", lambda conn: boundary("commit", conn)),
        (sync, "rollback", lambda conn: boundary("rollback", conn)),
        (sync, "before_cursor_execute", statement),
    ]
    for target, name, listener in listeners:
        event.listen(target, name, listener)
    try:
        yield seen
        assert active == {}, "all measured connections must return"
    finally:
        for target, name, listener in listeners:
            event.remove(target, name, listener)


@pytest.mark.parametrize("outer", [False, True])
async def test_agent_vault_lock_uses_the_callers_transaction(
    db_committing_engine,
    outer,
) -> None:
    committing_sessionmaker = async_sessionmaker(db_committing_engine)
    agent_id = uuid.UUID(int=4 if outer else 3)
    with _transactions(db_committing_engine) as seen:
        async with committing_sessionmaker.begin() if outer else nullcontext() as holder:
            if holder is not None:
                await holder.execute(text("SELECT 1"))
            async with agent_mcp_write_lock(
                committing_sessionmaker,
                tenant_id=TENANT,
                agent_id=agent_id,
            ) as session:
                await mcp_vault.lock_agent_vault(session, account_id=ACCOUNT, agent_id=agent_id)
    checkout = 2 if outer else 1
    assert [entry for entry in seen if entry[1] == checkout] == [
        ("checkout", checkout, checkout),
        ("begin", checkout, 0),
        ("lock", checkout, 1),
        ("lock", checkout, 2),
        ("commit", checkout, 2),
        ("checkin", checkout, checkout - 1),
    ], seen
    assert max(count for kind, _, count in seen if kind == "checkout") == checkout, seen
    assert seen[-1] == ("checkin", 1, 0), seen


async def test_agent_vault_lock_releases_on_cancellation(db_committing_engine, db_engine) -> None:
    committing_sessionmaker = async_sessionmaker(db_committing_engine)
    agent_id = uuid.UUID(int=6)
    agent_held = asyncio.Event()
    take_vault = asyncio.Event()
    held = asyncio.Event()
    release = asyncio.Event()

    async def holder() -> None:
        async with agent_mcp_write_lock(
            committing_sessionmaker, tenant_id=TENANT, agent_id=agent_id
        ) as session:
            agent_held.set()
            await take_vault.wait()
            await mcp_vault.lock_agent_vault(session, account_id=ACCOUNT, agent_id=agent_id)
            held.set()
            await release.wait()

    async def available(key: str) -> bool:
        async with db_engine.begin() as conn:
            return await conn.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
            )

    agent_key = f"agent_mcp_credentials:{TENANT}:{agent_id}"
    vault_key = f"mcp_vault:{ACCOUNT}:{agent_id}"
    with _transactions(db_committing_engine) as seen:
        task = asyncio.create_task(holder())
        waiting = asyncio.create_task(held.wait())
        try:
            async with asyncio.timeout(2):
                await agent_held.wait()
                assert not await available(agent_key), "the agent writer key is already held"
                assert await available(vault_key), "the vault key is still available"
                take_vault.set()
                await asyncio.wait((task, waiting), return_when=asyncio.FIRST_COMPLETED)
                if task.done():
                    task.result()
                assert not await available(agent_key), "the existing agent lock is held"
                assert not await available(vault_key), "the existing vault lock is held"
        finally:
            waiting.cancel()
            task.cancel()
            await asyncio.gather(waiting, return_exceptions=True)
            with pytest.raises(asyncio.CancelledError):
                await task
    assert seen[-2:] == [("rollback", 1, 2), ("checkin", 1, 0)], seen
    assert await available(agent_key) and await available(vault_key), "both keys were released"


def test_generated_pair_requires_exact_paused_read() -> None:
    from daimon.core.door_selection import (
        DoorChoice,
        DoorConnections,
        checked_door_arrays,
        door_conflicts,
        door_pair,
        door_pair_present,
    )

    choice = DoorChoice(REGISTRATION, ("summary", "totals"))
    server, toolset = door_pair(DoorChoice(REGISTRATION, ("summary",)))
    assert server.model_dump(exclude_unset=True) == SERVER, "use the raw local address"
    assert toolset.model_dump(exclude_unset=True) == TOOLSET, "only named paused reads are enabled"
    assert door_pair_present(choice, servers=[server], tools=[toolset], tool_name="summary"), (
        "a proved subset can keep the requested read"
    )
    assert not door_pair_present(choice, servers=[server], tools=[toolset], tool_name="totals"), (
        "a removed read cannot reappear"
    )
    for field, value in (
        ("name", "other"),
        ("url", SERVER["url"] + "/"),
        ("type", "other"),
        ("extra", True),
    ):
        assert not door_pair_present(
            choice,
            servers=[{**SERVER, field: value}],
            tools=[toolset],
            tool_name="summary",
        ), field
    for path, value in (
        (("type",), "custom"),
        (("mcp_server_name",), "other"),
        (("default_config", "enabled"), True),
        (("default_config", "enabled"), 0),
        (("default_config", "extra"), True),
        (("default_config", "permission_policy", "type"), "always_allow"),
        (("configs",), []),
        (("configs",), TOOLSET["configs"] * 2),
        (("configs", 0, "name"), "submit"),
        (("configs", 0, "enabled"), False),
        (("configs", 0, "enabled"), "true"),
        (("configs", 0, "extra"), True),
        (("configs", 0, "permission_policy", "type"), "always_allow"),
        (("configs", 0, "permission_policy", "extra"), True),
        (("extra",), True),
    ):
        mutated = deepcopy(TOOLSET)
        child = mutated
        for key in path[:-1]:
            child = child[key]
        child[path[-1]] = value
        assert not door_pair_present(
            choice, servers=[server], tools=[mutated], tool_name="summary"
        ), path
    assert not door_pair_present(
        choice, servers=[server, server], tools=[toolset], tool_name="summary"
    ), "even an identical named competitor makes the pair ambiguous"
    assert not door_pair_present(
        choice, servers=[server], tools=[toolset, toolset], tool_name="summary"
    ), "two matching toolsets are ambiguous"
    assert door_conflicts(
        REGISTRATION,
        saved=ma_agent(mcp_servers=[server], tools=[toolset]),
        servers=(),
        tools=(),
        connections=DoorConnections(frozenset(), frozenset()),
    ), "removing the effective pair still leaves the saved competitor"

    ordinary = {
        "type": "custom",
        "name": "item-a",
        "description": "Read an item",
        "input_schema": {"type": "object", "additionalProperties": False},
    }
    checked_servers, checked_tools = checked_door_arrays(servers=(SERVER,), tools=(ordinary,))
    assert checked_servers[0].model_dump(exclude_unset=True) == SERVER, "retain the raw URL"
    assert checked_tools[0].model_dump(exclude_unset=True) == ordinary, "retain schema options"
    with pytest.raises(ValueError, match="^invalid receiver array evidence$"):
        checked_door_arrays(servers=[{**SERVER, "url": "invalid address"}], tools=[])
