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
from anthropic import APIStatusError
from daimon.core import mcp_vault
from daimon.core._models import ConnectorToken
from daimon.core.agent_mcp_credentials import agent_mcp_write_lock
from daimon.core.call_place import CallPlace
from daimon.core.config import Settings
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_TOOLS,
    declared_door_choice,
    write_may_be_asked,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.mux_backend import resource_scope
from daimon.core.session_snapshot import session_mcp_servers
from daimon.core.stores import (
    agent_mcp_credentials,
    connector_tokens,
    credential_requests,
    mcp_oauth_flows,
)
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.testing.db import statements
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    mark_principal_foreign,
)
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from mux.contracts.ids import Scope
from mux.errors import ScopeViolation
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from mux.testing.isolated_sdk import build_async_anthropic
from pydantic import ValidationError
from sqlalchemy import event, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker

NOW = datetime(2026, 12, 19, tzinfo=UTC)
REVISE: dict[str, object] = {
    "question": "Revise this record?",
    "button": "Revise",
    "done": "Record updated.",
    "private": False,
    "fields": [["name", "Name"]],
}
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


def _settings(*, ordinary_collision: bool = False, reports=None, additional=()) -> Settings:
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
            **(reports or {}),
        },
        *additional,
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


@pytest.mark.parametrize("empty", ["candidates", "choices"])
async def test_empty_selection_has_no_io(db_committing_engine, empty) -> None:
    from daimon.core.door_selection import DoorChoice, DoorRequest, placed_doors, select_door_mount

    class UnreadableSettings:
        def __getattribute__(self, _name):
            _unexpected_io()

    pool = db_committing_engine.sync_engine.pool
    event.listen(pool, "checkout", _unexpected_io)
    try:
        if empty == "candidates":
            assert (
                await placed_doors(
                    _NoSessions(),
                    DoorRequest(UnreadableSettings(), (), CALLER),
                    agent=ma_agent(name="reader"),
                    policy=ToolSafetyPolicy(),
                    clock=_unexpected_io,
                )
                == ()
            ), "empty placement never reads settings or opens a transaction"
        async with build_fake_anthropic(_unexpected_io) as client:
            assert (
                await select_door_mount(
                    _NoSessions(),
                    client,
                    request=DoorRequest(
                        UnreadableSettings(), (REGISTRATION,) if empty == "choices" else (), CALLER
                    ),
                    choices=(DoorChoice(REGISTRATION, ("summary",)),)
                    if empty == "candidates"
                    else (),
                    agent=ma_agent(name="reader"),
                    agent_id=AGENT,
                    scope=resource_scope(tenant_id=str(TENANT), account_id=str(ACCOUNT)),
                    servers=(),
                    tools=(),
                    hidden=frozenset(),
                    vault_ids=("execution",),
                )
                == ()
            ), "empty selection never reads settings or opens a transaction"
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
    ("agent_id", "saved_provider", "caller_provider", "allowed"),
    [
        ("dm_agent_reader", "openai", "openai", True),
        ("dm_agent_reader", "gemini", "gemini", True),
        ("dm_agent_reader", "openai", "anthropic", False),
        ("dm_agent_reader", "anthropic", "gemini", False),
        ("sh_agent_reader", "openai", "gemini", False),
    ],
)
def test_receiver_record_kind_requires_the_callers_provider(
    agent_id, saved_provider, caller_provider, allowed
) -> None:
    from daimon.core.door_selection import eligible_agent_doors, saved_agent_matches

    saved = ma_agent(id=agent_id, tenant_id=TENANT, name="reader")
    saved = saved.model_copy(
        update={"model": saved.model.model_copy(update={"provider": saved_provider})}
    )
    for agent, expected in (
        (saved, allowed),
        (saved.model_copy(update={"archived_at": NOW}), False),
    ):
        assert bool(eligible_agent_doors(_settings(), agent, provider=caller_provider)) is expected
        assert (
            saved_agent_matches(
                agent,
                tenant_id=TENANT,
                ma_agent_id=agent_id,
                agent_name="reader",
                provider=caller_provider,
            )
            is expected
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


@pytest.mark.parametrize("routine_id", [None, AGENT], ids=["live", "routine"])
@pytest.mark.parametrize("guild", ["400", "401"])
async def test_private_catalogue_only_lists_receivers_for_its_workspace(
    committing_sessionmaker, guild, routine_id
) -> None:
    from daimon.core.door_selection import DoorRequest, placed_doors

    async with committing_sessionmaker.begin() as db:
        tenant = await make_tenant(db, platform="discord", workspace_id=guild)
        account = await make_account(db, tenant=tenant)
    caller = replace(
        CALLER,
        tenant_id=tenant.id,
        person=account.id,
        kind="dm",
        room_id=None,
        thread_id="dm:private",
        public_thread=False,
        attended=routine_id is None,
        routine_id=routine_id,
    )
    settings = _settings(
        reports={
            "door": {
                "tools": [
                    ["summary", "read"],
                    ["google_mail_draft", "write"],
                    ["rewrite", "write"],
                    ["revise", "write"],
                    ["share", "write"],
                ],
                "cards": {"revise": REVISE, "share": REVISE | {"private": True}},
            }
        }
    )
    choices = await placed_doors(
        committing_sessionmaker,
        DoorRequest(settings, eligible_door_registrations(settings), caller),
        agent=ma_agent(name="reader"),
        policy=ToolSafetyPolicy(),
        clock=_unexpected_io,
    )
    assert tuple(choice.registration.name for choice in choices) == (
        ("reports",) if guild == "400" else ()
    )

    if choices:
        (choice,) = choices
        assert choice.reads == ("summary",)
        # A write with no card is never offered, and a routine is offered no write.
        offered = ("google_mail_draft", "revise", "share")
        assert choice.writes == (offered if routine_id is None else ())

    for provider in ("openai", "gemini"):
        agent = ma_agent(id="dm_agent_reader", name="reader")
        agent = agent.model_copy(
            update={"model": agent.model.model_copy(update={"provider": provider})}
        )
        assert not await placed_doors(
            committing_sessionmaker,
            DoorRequest(settings, eligible_door_registrations(settings), caller),
            agent=agent,
            policy=ToolSafetyPolicy(),
            clock=_unexpected_io,
        )


@pytest.mark.parametrize(
    ("where", "address"),
    [
        ("admitted", "https://service.example/mcp"),
        ("admitted-toolset", None),
        ("saved", "https://service.example/mcp"),
        ("healed", "https://service.example/mcp"),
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
async def test_selection_checks_saved_hidden_and_effective_connections(
    db_session, where, address
) -> None:
    from daimon.core.door_selection import DoorConnections, door_conflicts

    await _selection_account(db_session)
    inputs = _selection_inputs(settings=_settings(additional=(_second_receiver(),)))
    saved = ma_agent(
        name="reader",
        tenant_id=TENANT,
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}] if where == "saved" else [],
        tools=[{**TOOLSET, "configs": []}] if where == "saved-toolset" else [],
    )
    effective = ma_agent(
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}]
        if where in {"effective", "ordinary"}
        else [],
        tools=[{**TOOLSET, "configs": []}] if where == "effective-toolset" else [],
    )
    effective_servers = effective.mcp_servers
    if where == "healed":
        inputs["agent"] = ma_agent(
            name="reader",
            mcp_servers=[{**SERVER, "name": DAIMON_SERVER_NAME, "url": address}],
        )
        effective_servers = session_mcp_servers(
            inputs["agent"],
            frozenset(),
            tool_safety=ToolSafetyPolicy(enabled=True),
            public_url="https://host.example/mcp",
        )
        assert tuple(server.url for server in effective_servers) == ("https://host.example/mcp",)
    assert door_conflicts(
        REGISTRATION,
        saved=saved,
        servers=effective_servers,
        tools=effective.tools,
        connections=DoorConnections(frozenset(), frozenset()),
        hidden=frozenset({"reports"}) if where == "hidden" else frozenset(),
        vault_urls=(address,) if where == "vault" else (),
    ) is (where not in {"ordinary", "admitted", "admitted-toolset", "healed"}), (
        "names and both addresses must be proved distinct"
    )

    if where.startswith("admitted"):
        inputs["agent"] = ma_agent(
            name="reader",
            mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}]
            if where == "admitted"
            else [],
            tools=[{**TOOLSET, "configs": []}] if where == "admitted-toolset" else [],
        )
    inputs["servers"] = effective_servers
    inputs["tools"] = effective.tools
    if where == "hidden":
        inputs["hidden"] = frozenset({"reports"})
    transport = ScriptedTransport()
    transport.queue(
        _saved_reply(saved.model_dump(mode="json")),
        _credential_page(rows=[_credential(address=address)] if where == "vault" else ()),
    )
    reports, totals = inputs["choices"]
    signed_effective = where == "effective" and address == REGISTRATION.local_url
    if signed_effective:
        assert await _select(db_session, ScriptedTransport(), inputs) == ()
        return
    expected = (
        ()
        if address == "invalid address"
        else ((reports, totals) if where == "ordinary" else (totals,))
    )
    assert await _select(db_session, transport, inputs) == expected
    transport.assert_consumed()


@pytest.mark.parametrize("endpoint", ["upstream", "local"])
async def test_selection_checks_applicable_database_connections(
    db_session, committing_sessionmaker, endpoint
) -> None:
    labels = (
        "revision",
        "reports",
        "pending",
        "personal",
        "personal-room",
        "shared",
        "shared-room",
        "other-person",
        "other-agent",
    )
    settings = _settings(
        reports={"url": "https://service.example/reports"},
        additional=(
            *(
                _second_receiver(name=name, audience=name, url=f"https://service.example/{name}")
                for name in labels
                if name != "reports"
            ),
            _second_receiver(
                name="sign-in", audience="sign-in", url="https://service.example/sign-in/reports"
            ),
        ),
    )
    inputs = _selection_inputs(settings=settings)
    agent_id = inputs["agent_id"]
    registrations = {choice.registration.name: choice.registration for choice in inputs["choices"]}

    def connection_url(name):
        registration = registrations[name]
        if endpoint == "local":
            return registration.for_session(str(settings.mcp.public_url)).local_url
        return registration.upstream_url

    tenant = await make_tenant(db_session, workspace_id="400", id=TENANT)
    account = await make_account(db_session, tenant=tenant, id=ACCOUNT)
    await make_platform_principal(
        db_session, platform="discord", external_id="100", tenant=tenant, account=account
    )
    other = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=4))
    other_agent = uuid.UUID(int=5)
    await put_named_spaces(db_session, tenant_id=TENANT, rooms={"room": ()})
    room_id = named_space_id(TENANT, "room")
    await agent_mcp_credentials.upsert_credential(
        db_session,
        tenant_id=TENANT,
        agent_id=agent_id,
        mcp_server_url=connection_url("revision"),
        encrypted_token=b"example",
    )
    for index, (name, account, agent, completed) in enumerate(
        (
            ("reports", ACCOUNT, agent_id, True),
            ("pending", ACCOUNT, agent_id, False),
            ("other-person", other.id, agent_id, True),
            ("other-agent", ACCOUNT, other_agent, True),
        ),
        start=10,
    ):
        url = f"https://service.example/sign-in/{name}"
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
        ("personal", ACCOUNT, agent_id, "ma"),
        ("personal-room", ACCOUNT, agent_id, "daimon"),
        ("shared", None, agent_id, "daimon"),
        ("shared-room", None, agent_id, "ma"),
        ("other-person", other.id, agent_id, "daimon"),
        ("other-agent", None, other_agent, "ma"),
    ):
        row = await connector_tokens.upsert_connector_token(
            db_session,
            tenant_id=TENANT,
            account_id=account,
            agent_id=agent,
            server_url=connection_url(name),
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
        if name.endswith("-room"):
            await db_session.execute(
                update(ConnectorToken).where(ConnectorToken.id == row.id).values(space_id=room_id)
            )

    from daimon.core.door_comparison import ordinary_connections_clear
    from daimon.core.door_selection import door_connections, door_pair
    from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

    await db_session.commit()
    async with committing_sessionmaker() as reader:
        connections = await door_connections(
            reader, tenant_id=TENANT, agent_id=agent_id, account_id=ACCOUNT
        )
    expected_clear = {"pending", "other-person", "other-agent"}
    saved = ma_agent(name="reader", tenant_id=TENANT)
    for choice in inputs["choices"]:
        choice = replace(
            choice, registration=choice.registration.for_session(str(settings.mcp.public_url))
        )
        server, toolset = door_pair(choice)
        effective = ma_session(agent=ma_session_agent(mcp_servers=[server], tools=[toolset]))
        assert ordinary_connections_clear(effective, saved, choice, "summary", connections) is (
            choice.registration.name in expected_clear
        ), choice.registration.name

    transport = ScriptedTransport()
    transport.queue(_saved_reply(), _credential_page())
    choices = await _select(db_session, transport, inputs)
    assert tuple(choice.registration.name for choice in choices) == (
        "pending",
        "other-person",
        "other-agent",
    ), "only this person's and this agent's applicable addresses are reserved"
    transport.assert_consumed()


@contextmanager
def _transactions(engine, *, include_reads=False) -> Iterator[list[tuple[str, int, int]]]:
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
        elif include_reads and "\nFROM " in sql:
            table = sql.split("\nFROM ", 1)[1].split()[0]
            seen.append((table, number, active[number]))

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


def test_installed_choice_returns_only_the_ordered_enabled_reads() -> None:
    from daimon.core import door_selection
    from daimon.core.door_selection import DoorChoice

    settings = _settings(
        reports={
            "door": {
                "tools": [
                    ["summary", "read"],
                    ["submit", "write"],
                    ["totals", "read"],
                    ["detail", "read"],
                ]
            }
        }
    )
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    first = deepcopy(TOOLSET["configs"][0])
    last = {**first, "name": "detail"}
    installed = {**TOOLSET, "configs": [first, last]}

    def inspect_pair(
        tool: str, *, servers: object = (SERVER,), tools: object = (installed,)
    ) -> DoorChoice | None:
        checked_servers, checked_tools = door_selection.checked_door_arrays(
            servers=servers, tools=tools
        )
        return door_selection.installed_door_choice(
            registration,
            declaration,
            servers=checked_servers,
            tools=checked_tools,
            tool_name=tool,
        )

    expected = DoorChoice(registration, ("summary", "detail"))
    assert inspect_pair("summary") == expected
    assert inspect_pair("detail") == expected
    assert inspect_pair("totals") is None
    totals = {**TOOLSET, "configs": [{**first, "name": "totals"}]}
    assert inspect_pair("totals", tools=(totals,)) == DoorChoice(registration, ("totals",))
    assert inspect_pair("summary", tools=(totals,)) is None
    assert inspect_pair("submit") is None
    assert inspect_pair("summary", servers=(SERVER, SERVER)) is None
    assert inspect_pair("summary", tools=(installed, installed)) is None
    assert inspect_pair("summary", tools=({**installed, "configs": [last, first]},)) == expected
    with_write = {**installed, "configs": [first, {**last, "name": "submit"}]}
    disabled = {**installed, "configs": [{**first, "enabled": False}, last]}
    assert inspect_pair("summary", tools=(with_write,)) == DoorChoice(registration, ("summary",))
    dead_always_allowed = deepcopy(with_write)
    dead_always_allowed["configs"][1]["permission_policy"]["type"] = "always_allow"
    assert inspect_pair("summary", tools=(dead_always_allowed,)) is None
    assert inspect_pair("summary", tools=(disabled,)) is None


@pytest.mark.parametrize("kind", ["write", "needs_a_person"])
async def test_public_write_requires_the_exact_generated_pair(db_session, kind):
    from daimon.core.door_selection import (
        checked_door_arrays,
        door_pair,
        door_pair_present,
        installed_door_choice,
    )

    settings = _settings(
        reports={
            "door": {
                "tools": [
                    ["summary", "read"],
                    ["revise", kind],
                    ["submit", "write"],
                    ["hide", "needs_a_person"],
                ],
                "cards": {"revise": REVISE, "hide": REVISE | {"private": True}},
            }
        }
    )
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    read = {"name": "summary", "enabled": True, "permission_policy": {"type": "always_ask"}}
    write = {**read, "name": "revise"}
    mixed = {**TOOLSET, "configs": [read, write]}

    def installed(raw, name="revise"):
        servers, tools = checked_door_arrays(servers=[SERVER], tools=[raw])
        return installed_door_choice(
            registration, declaration, servers=servers, tools=tools, tool_name=name
        )

    choice = installed(mixed)
    assert choice is not None, "the current installation contains an explicitly paused write"
    assert choice.reads == ("summary",)
    assert choice.writes == ("revise",)
    hidden = {**write, "name": "hide"}
    assert installed({**mixed, "configs": [read, hidden]}, "hide") is None
    assert installed(mixed, "summary") == choice
    assert installed(TOOLSET) is None
    assert installed(mixed, "submit") is None
    assert installed({**mixed, "configs": [write, read]}) == choice
    assert installed({**mixed, "configs": [read, {**write, "enabled": False}]}) is None
    allowed = {**write, "permission_policy": {"type": "always_allow"}}
    assert installed({**mixed, "configs": [read, allowed]}) is None
    assert installed({**mixed, "configs": [read, {**write, "name": "submit"}]}) is None
    assert installed({**mixed, "configs": [read, {**write, "extra": True}]}) is None
    enabled = {"enabled": True, "permission_policy": {"type": "always_ask"}}
    assert installed({**mixed, "default_config": enabled}) is None

    only = installed({**mixed, "configs": [write]})
    assert only is not None and only.reads == () and only.writes == ("revise",)
    server, toolset = door_pair(only)
    assert door_pair_present(only, servers=[server], tools=[toolset], tool_name="revise")
    assert not door_pair_present(only, servers=[server], tools=[toolset], tool_name="summary")

    await _selection_account(db_session)
    inputs = _selection_inputs(settings=settings)
    transport = ScriptedTransport()
    transport.queue(_saved_reply(), _credential_page())
    assert await _select(db_session, transport, {**inputs, "choices": (choice,)}) == (choice,)
    for invalid in (
        replace(choice, writes=("submit",)),
        replace(choice, writes=("summary",)),
        replace(choice, writes=("revise", "revise")),
        replace(choice, reads=("revise",)),
        replace(choice, reads=(), writes=()),
        only,
        replace(choice, registration=replace(registration, digest="stale")),
    ):
        assert await _select(db_session, transport, {**inputs, "choices": (invalid,)}) == ()
    held = replace(inputs["request"], caller=replace(CALLER, held="200"))
    assert (
        await _select(db_session, transport, {**inputs, "request": held, "choices": (choice,)})
        == ()
    )
    transport.assert_consumed()


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, True),
        ({"kind": "needs_a_person"}, True),
        ({"rule": "ask"}, True),
        ({"rule": "allow"}, True),
        ({"effects": {"reports": "read"}, "unattended_writes": ("*",)}, True),
        ({"rule": "deny"}, False),
        ({"denied": ("reports/revise",)}, False),
        ({"private": True}, False),
        ({"tool": "submit"}, False),
        ({"tool": "summary"}, False),
        ({"tool": "undeclared"}, False),
        ({"scoped": True}, False),
        ({"held": "200"}, False),
        ({"attended": False}, False),
        ({"dm": True}, True),
        ({"dm": True, "private": True}, True),
        ({"dm": True, "private": True, "rule": "deny"}, False),
        ({"dm": True, "private": True, "held": "200"}, False),
        ({"dm": True, "private": True, "attended": False}, False),
        ({"dm": True, "private": True, "routine_id": AGENT}, False),
        ({"dm": True, "private": True, "entry": "routine"}, False),
        ({"dm": True, "private": True, "platform": "slack"}, False),
        ({"dm": True, "private": True, "thread_id": "another-chat"}, False),
    ],
)
@pytest.mark.parametrize("enabled", [False, True], ids=["safety-off", "safety-on"])
def test_a_write_may_only_ever_be_asked(change, expected, enabled) -> None:
    from daimon.core.place_decision import Restriction

    tools = [["summary", "read"], ["revise", change.get("kind", "write")], ["submit", "write"]]
    cards = {"revise": REVISE | {"private": change.get("private", False)}}
    settings = _settings(
        reports={
            "door": {"tools": tools, "cards": cards},
            "channel_scoped": change.get("scoped", False),
        }
    )
    (declaration,) = settings.mcp_identity.doors
    place = {}
    if change.get("dm"):
        place = {"kind": "dm", "room_id": None, "thread_id": "dm:private", "public_thread": False}
    place.update(
        (key, change[key])
        for key in ("held", "attended", "routine_id", "entry", "platform", "thread_id")
        if key in change
    )
    caller = replace(CALLER, **place)
    options = {k: v for k, v in change.items() if k in ("effects", "denied", "unattended_writes")}
    tool = change.get("tool", "revise")
    rule = change.get("rule")
    assert (
        write_may_be_asked(
            declaration,
            caller=caller,
            tool=tool,
            policy=ToolSafetyPolicy(enabled=enabled, **options),
            restrictions=(Restriction(f"reports/{tool}", rule, "chat"),) if rule else (),
        )
        is expected
    )


@pytest.mark.parametrize("tool", sorted(PERSONAL_GOOGLE_TOOLS - {"google_mail_draft"}))
def test_a_room_never_gets_a_personal_google_write(tool) -> None:
    """Even when the server's entry says anyone may read its card."""
    settings = _settings(
        reports={
            "door": {"tools": [["summary", "read"], [tool, "write"]], "cards": {tool: REVISE}},
            "channel_scoped": False,
        }
    )
    (declaration,), (registration,) = (
        settings.mcp_identity.doors,
        eligible_door_registrations(settings),
    )
    dm = {"kind": "dm", "room_id": None, "thread_id": "dm:private", "public_thread": False}
    for caller, private in ((CALLER, False), (replace(CALLER, **dm), True)):
        assert (
            tool in declared_door_choice(registration, declaration, private=private).writes
        ) is private
        assert (
            write_may_be_asked(
                declaration,
                caller=caller,
                tool=tool,
                policy=ToolSafetyPolicy(enabled=True),
                restrictions=(),
            )
            is private
        )


def test_spaces_off_is_not_receiver_placement() -> None:
    from daimon.core.door_selection import door_space_allows
    from daimon.core.place_decision import Off, Operation

    operation = Operation("ag_reader", "reports", REGISTRATION.local_url, "summary")
    decision = Off(CALLER, operation)
    assert door_space_allows(decision, "reports") is False


def _selection_inputs(*, settings=None, native_id="ag_test"):
    from daimon.core.door_selection import DoorChoice, DoorRequest

    settings = settings or _settings()
    registrations = eligible_door_registrations(settings)
    agent = ma_agent(id=native_id, name="reader", tenant_id=TENANT)
    return {
        "request": DoorRequest(settings, registrations, CALLER),
        "choices": tuple(DoorChoice(registration, ("summary",)) for registration in registrations),
        "agent": agent,
        "agent_id": derive_agent_uuid(tenant_id=TENANT, ma_agent_id=agent.id),
        "scope": resource_scope(tenant_id=str(TENANT), account_id=str(ACCOUNT)),
        "servers": (),
        "tools": (),
        "hidden": frozenset(),
        "vault_ids": ("execution",),
    }


@pytest.mark.parametrize("private", [True, False], ids=["private-card", "room-card"])
async def test_a_routine_in_a_private_chat_mounts_no_write(private):
    from daimon.core.door_selection import DoorChoice, select_door_mount

    settings = _settings(
        reports={
            "door": {
                "tools": [["summary", "read"], ["revise", "write"]],
                "cards": {"revise": REVISE | {"private": private}},
            }
        }
    )
    inputs = _selection_inputs(settings=settings)
    request = inputs["request"]
    (registration,) = request.candidates
    caller = replace(
        CALLER,
        kind="dm",
        room_id=None,
        thread_id="dm:private",
        public_thread=False,
        attended=False,
        routine_id=AGENT,
    )
    inputs["request"] = replace(request, caller=caller)
    inputs["choices"] = (DoorChoice(registration, ("summary",), ("revise",)),)

    async with build_fake_anthropic(_unexpected_io) as client:
        assert await select_door_mount(_NoSessions(), client, **inputs) == ()


async def _selection_account(
    session, *, platform="discord", workspace="400", asker="100", foreign=False
):
    tenant = await make_tenant(session, id=TENANT, workspace_id=workspace, platform=platform)
    account = await make_account(session, id=ACCOUNT, tenant=tenant)
    if asker is not None:
        await make_platform_principal(
            session, platform=platform, external_id=asker, tenant=tenant, account=account
        )
    if foreign:
        await mark_principal_foreign(session, account_id=ACCOUNT)


def _saved_reply(body=None, *, status=200, native_id="ag_test"):
    if body is None:
        body = ma_agent_payload(id=native_id, name="reader", tenant_id=TENANT)
    return ScriptedReply("GET", f"/v1/agents/{native_id}", httpx.Response(status, json=body))


def _credential_page(vault="execution", rows=(), *, cursor=None, next_page=None, status=200):
    query = (("beta", "true"),) if cursor is None else (("beta", "true"), ("page", cursor))
    payload = {"data": list(rows), "next_page": next_page}
    if status != 200:
        payload = {"error": {"type": "overloaded_error"}}
    return ScriptedReply(
        "GET", f"/v1/vaults/{vault}/credentials", httpx.Response(status, json=payload), query=query
    )


def _credential(vault="execution", *, address="https://service.example/other"):
    return {
        "id": "credential",
        "type": "vault_credential",
        "vault_id": vault,
        "created_at": NOW.isoformat(),
        "updated_at": NOW.isoformat(),
        "auth": {"type": "static_bearer", "mcp_server_url": address},
    }


async def _select(session, transport, inputs):
    from daimon.core.door_selection import select_door_mount

    async with transport.client() as client:
        return await select_door_mount(session, client, **inputs)


@pytest.mark.parametrize(
    ("case", "stage"),
    [
        ("valid", "complete"),
        ("wrong-uuid", "input"),
        ("non-uuid-tenant", "input"),
        ("non-uuid-person", "input"),
        ("service", "input"),
        ("platform-scope", "input"),
        ("legacy-scope", "input"),
        ("scope-tenant", "input"),
        ("scope-account", "input"),
        ("padded-id", "input"),
        ("padded-name", "input"),
        ("admitted-version", "input"),
        ("local-admission", "input"),
        ("absent-account", "account"),
        ("absent-principal", "account"),
        ("wrong-asker", "account"),
        ("foreign-home", "account"),
        ("wrong-platform", "account"),
        ("wrong-workspace", "account"),
        ("missing-id", "saved"),
        ("missing-name", "saved"),
        ("missing-version", "saved"),
        ("missing-tools", "saved"),
        ("missing-mcp_servers", "saved"),
        ("missing-metadata", "saved"),
        ("missing-stamp", "saved"),
        ("wrong-tenant-stamp", "saved"),
        ("nonstring-metadata", "saved"),
        ("nonstring-key", "saved"),
        ("local-id", "saved"),
        ("alias", "saved"),
        ("archive", "saved"),
        ("stale", "saved"),
        ("bool-version", "saved"),
        ("string-version", "saved"),
        ("driver-tenant", "error"),
        ("driver-http", "error"),
        *(
            (f"relay-{where}-{kind}", stage if kind != "unscoped" else "complete")
            for where, stage in (("saved", "saved"), ("admitted", "input"), ("effective", "input"))
            for kind in ("unscoped", "scoped", "unregistered", "receiver")
        ),
    ],
)
async def test_selection_requires_personal_owner_and_current_saved_agent(
    db_session, db_engine, monkeypatch, case, stage
):
    from daimon.core import door_selection, mux_compat

    sibling = None
    where = None
    settings = _settings()
    if case.startswith("relay-"):
        _, where, kind = case.split("-")
        if kind in {"unscoped", "scoped"}:
            settings = _settings(
                additional=(
                    {
                        "name": "other",
                        "url": "https://service.example/other",
                        "issuer": "example",
                        "audience": "other",
                        "channel_scoped": kind == "scoped",
                    },
                )
            )
        name = "reports" if kind == "receiver" else "other"
        sibling = {**SERVER, "name": "alias", "url": f"https://host.example/mcp-identity/{name}"}
    inputs = _selection_inputs(settings=settings)
    if sibling is not None and where in {"admitted", "effective"}:
        relay_servers = ma_agent(mcp_servers=[sibling]).mcp_servers
        if where == "effective":
            inputs["servers"] = relay_servers
        else:
            inputs["agent"] = inputs["agent"].model_copy(update={"mcp_servers": relay_servers})
    request = inputs["request"]
    if stage in {"account", "complete"} and case != "absent-account":
        await _selection_account(
            db_session,
            asker={"absent-principal": None, "wrong-asker": "101"}.get(case, "100"),
            foreign=case == "foreign-home",
            platform="slack" if case == "wrong-platform" else "discord",
            workspace="401" if case == "wrong-workspace" else "400",
        )

    match case:
        case "wrong-uuid":
            inputs["agent_id"] = AGENT
        case "non-uuid-tenant":
            inputs["request"] = replace(request, caller=replace(CALLER, tenant_id=str(TENANT)))
        case "non-uuid-person":
            inputs["request"] = replace(request, caller=replace(CALLER, person=str(ACCOUNT)))
        case "service":
            inputs["scope"] = resource_scope(tenant_id=str(TENANT))
        case "platform-scope":
            inputs["scope"] = Scope.platform(reason="example").model_copy(
                update={"tenant_id": str(TENANT), "account_id": str(ACCOUNT)}
            )
        case "legacy-scope":
            inputs["scope"] = inputs["scope"].model_copy(update={"legacy_call_site": "example"})
        case "scope-tenant":
            inputs["scope"] = resource_scope(tenant_id=str(AGENT), account_id=str(ACCOUNT))
        case "scope-account":
            inputs["scope"] = resource_scope(tenant_id=str(TENANT), account_id=str(AGENT))
        case "padded-id" | "padded-name" | "admitted-version" | "local-admission":
            update = {
                "padded-id": {"id": " ag_test"},
                "padded-name": {"name": "reader "},
                "admitted-version": {"version": True},
                "local-admission": {"id": "dm_agent_example"},
            }[case]
            inputs["agent"] = inputs["agent"].model_copy(update=update)
            inputs["agent_id"] = derive_agent_uuid(tenant_id=TENANT, ma_agent_id=inputs["agent"].id)

    saved_body = ma_agent_payload(name="reader", tenant_id=TENANT)
    if case == "driver-tenant":
        saved_body["metadata"][MA_METADATA_KEY_TENANT] = str(AGENT)
    if where == "saved" and sibling is not None:
        saved_body["mcp_servers"] = [sibling]
    if case == "missing-stamp":
        del saved_body["metadata"][MA_METADATA_KEY_TENANT]
        saved_body["metadata"]["tenant_id"] = str(TENANT)
    if case == "archive":
        saved_body["archived_at"] = NOW.isoformat()
    if case == "stale":
        saved_body["version"] += 1
    if case == "alias":
        saved_body["name"] = "other"

    if case in {
        "missing-id",
        "missing-name",
        "missing-version",
        "missing-tools",
        "missing-mcp_servers",
        "missing-metadata",
        "wrong-tenant-stamp",
        "nonstring-metadata",
        "nonstring-key",
        "local-id",
        "bool-version",
        "string-version",
    }:

        async def deliver(client, agent_id, *, scope, records):
            assert agent_id == "ag_test" and scope == inputs["scope"] and records is None
            saved = await mux_compat.retrieve_agent(client, agent_id, scope=scope, records=records)
            if case.startswith("missing-"):
                saved.model_fields_set.remove(case.removeprefix("missing-"))
                return saved
            return saved.model_copy(
                update={
                    "wrong-tenant-stamp": {"metadata": {MA_METADATA_KEY_TENANT: str(AGENT)}},
                    "nonstring-metadata": {"metadata": {**saved.metadata, "other": 1}},
                    "nonstring-key": {"metadata": {**saved.metadata, 1: "other"}},
                    "local-id": {"id": "dm_agent_example"},
                    "bool-version": {"version": True},
                    "string-version": {"version": str(saved.version)},
                }[case]
            )

        monkeypatch.setattr(door_selection, "retrieve_agent", deliver, raising=False)

    transport = ScriptedTransport()
    if stage != "input":
        transport.queue(_saved_reply(saved_body, status=503 if case == "driver-http" else 200))
    if stage == "complete":
        transport.queue(_credential_page())

    with statements(db_engine) as sql:
        if stage == "error":
            with pytest.raises(ScopeViolation if case == "driver-tenant" else APIStatusError):
                await _select(db_session, transport, inputs)
        else:
            assert await _select(db_session, transport, inputs) == (
                inputs["choices"] if stage == "complete" else ()
            ), "only a current agent owned by the personal caller may select"
    transport.assert_consumed()
    assert [request.path for request in transport.requests] == {
        "input": [],
        "saved": ["/v1/agents/ag_test"],
        "error": ["/v1/agents/ag_test"],
        "account": ["/v1/agents/ag_test"],
        "complete": ["/v1/agents/ag_test", "/v1/vaults/execution/credentials"],
    }[stage]
    assert [
        statement.split("\nFROM ", 1)[1].split()[0] if "\nFROM " in statement else statement
        for statement in sql
    ] == {
        "input": [],
        "saved": [],
        "error": [],
        "account": ["SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "accounts"],
        "complete": [
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            "accounts",
            "agent_mcp_credentials",
            "mcp_oauth_flows",
            "connector_tokens",
        ],
    }[stage]


def _second_receiver(**changes):
    return {
        "name": "totals",
        "url": "https://service.example/totals",
        "issuer": "example",
        "audience": "totals",
        "agents": ["reader"],
        "workspaces": ["discord:400"],
        "channel_scoped": False,
        "door": {"tools": [["summary", "read"]]},
        **changes,
    }


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize(
    ("denied", "effects", "expected"),
    [
        ((), {}, True),
        (("reports/spend_report",), {}, False),
        (("reports",), {}, False),
        ((), {"reports": "write"}, False),
        ((), {"reports": "write", "reports/spend_report": "read"}, True),
        ((), {"reports": "read", "reports/spend_report": "write"}, False),
    ],
)
def test_operator_permits_only_a_declared_read_without_an_override(
    enabled, denied, effects, expected
):
    from daimon.core.door_selection import operator_permits_door_read

    settings = _settings(reports={"door": {"tools": [["spend_report", "read"]]}})
    (registration,) = eligible_door_registrations(settings)
    assert (
        operator_permits_door_read(
            ToolSafetyPolicy(enabled=enabled, denied=denied, effects=effects),
            server=registration.name,
            tool="spend_report",
            arguments={"period": "previous"},
        )
        is expected
    )


@pytest.mark.parametrize(
    "change",
    [
        "valid",
        "digest",
        "url",
        "unrequested",
        "agent",
        "scoped",
        "workspace",
        "empty",
        "duplicate-read",
        "undeclared",
        "write",
        "read-order",
        "ambiguous",
    ],
)
async def test_selection_preserves_only_placed_requested_reads(db_session, change):
    from daimon.core.door_selection import DoorChoice

    settings = _settings(
        reports={"door": {"tools": [["summary", "read"], ["totals", "read"], ["submit", "write"]]}},
        additional=(
            _second_receiver(
                **{
                    "agent": {"agents": ["other"]},
                    "scoped": {"channel_scoped": True},
                    "workspace": {"workspaces": ["discord:401"]},
                }.get(change, {})
            ),
        ),
    )
    inputs = _selection_inputs(settings=settings)
    first, second = inputs["choices"]
    request = inputs["request"]
    inputs["request"] = replace(
        request, candidates=(second.registration, first.registration, second.registration)
    )
    original = (DoorChoice(first.registration, ("totals",)), second)
    inputs["choices"] = original + (second,)
    if change == "digest":
        inputs["choices"] = (
            original[0],
            replace(second, registration=replace(second.registration, digest="stale")),
        )
    if change == "url":
        inputs["choices"] = (
            original[0],
            replace(
                second,
                registration=replace(
                    second.registration, upstream_url="https://service.example/other"
                ),
            ),
        )
    if change == "unrequested":
        inputs["request"] = replace(request, candidates=(first.registration,))
    if change in {"empty", "duplicate-read", "undeclared", "write", "read-order"}:
        inputs["choices"] = (
            replace(
                first,
                reads={
                    "empty": (),
                    "duplicate-read": ("summary", "summary"),
                    "undeclared": ("other",),
                    "write": ("submit",),
                    "read-order": ("totals", "summary"),
                }[change],
            ),
            second,
        )
    if change == "ambiguous":
        inputs["choices"] = (first, original[0], second)

    await _selection_account(db_session)
    transport = ScriptedTransport()
    if change != "ambiguous":
        transport.queue(_saved_reply(), _credential_page())
    expected = {
        "valid": original,
        "ambiguous": (),
        "empty": (second,),
        "duplicate-read": (second,),
        "undeclared": (second,),
        "write": (second,),
        "read-order": (second,),
    }.get(change, (original[0],))
    survivors = await _select(db_session, transport, inputs)
    assert survivors == expected, "only listed, ordered, distinct reads may survive"
    transport.assert_consumed()

    if change == "valid":
        # A conflict in the first pass drops reports. The next pass has no conflict.
        transport.queue(_saved_reply(), _credential_page())
        survivors = await _select(
            db_session, transport, {**inputs, "hidden": frozenset({"reports"})}
        )
        assert survivors == (second,)
        transport.queue(_saved_reply(), _credential_page())
        assert await _select(db_session, transport, {**inputs, "choices": survivors}) == (second,)
        transport.assert_consumed()


@pytest.mark.parametrize(
    ("case", "vaults", "expected"),
    [
        ("empty", ("execution",), "selected"),
        ("execution-competitor", ("execution",), "refused"),
        ("caller-competitor", ("execution", "caller"), "refused"),
        ("app-competitor", ("execution", "caller", "app"), "refused"),
        ("different-vaults", ("execution", "caller", "app"), "selected"),
        ("duplicate-vault", ("execution", "execution"), "no-requests"),
        ("padded-vault", ("execution ",), "no-requests"),
        ("numeric-vault", (1,), "no-requests"),
        ("no-vaults", (), "no-requests"),
        ("too-many-vaults", ("execution", "caller", "app", "fourth"), "no-requests"),
        ("wrong-vault", ("execution",), "refused"),
        ("duplicate-id", ("execution",), "refused"),
        ("missing-id", ("execution",), "invalid-row"),
        ("missing-vault", ("execution",), "refused"),
        ("bad-endpoint", ("execution",), "refused"),
        ("environment", ("execution",), "selected"),
        ("mixed", ("execution",), "mixed"),
        ("unknown", ("execution",), "unknown"),
        ("missing-auth", ("execution",), "missing"),
        ("error-after-collision", ("execution",), "late-error"),
    ],
)
async def test_selection_walks_every_proposed_vault(db_session, case, vaults, expected):
    await _selection_account(db_session)
    inputs = {**_selection_inputs(), "vault_ids": vaults}
    transport = ScriptedTransport()
    if expected != "no-requests":
        transport.queue(_saved_reply())
    if case == "empty":
        transport.queue(_credential_page())
    elif case.endswith("-competitor") or case == "different-vaults":
        for vault in vaults:
            row = _credential(
                vault,
                address=(
                    "https://service.example/mcp"
                    if case == f"{vault}-competitor"
                    else "https://service.example/other"
                ),
            )
            transport.queue(_credential_page(vault, next_page="2"))
            transport.queue(_credential_page(vault, [row], cursor="2"))
    elif case == "duplicate-id":
        transport.queue(
            _credential_page(rows=[_credential()], next_page="2"),
            _credential_page(rows=[_credential()], cursor="2"),
        )
    elif case == "error-after-collision":
        transport.queue(
            _credential_page(
                rows=[_credential(address="https://service.example/mcp")], next_page="2"
            ),
            _credential_page(cursor="2", status=503),
        )
    elif expected != "no-requests":
        row = _credential("caller" if case == "wrong-vault" else "execution")
        match case:
            case "missing-id":
                del row["id"]
            case "missing-vault":
                del row["vault_id"]
            case "bad-endpoint":
                row["auth"]["mcp_server_url"] = "relative"
            case "environment" | "mixed":
                row["auth"] = {
                    "type": "environment_variable",
                    "secret_name": "EXAMPLE",
                    "networking": {"type": "limited", "allowed_hosts": ["service.example"]},
                    "injection_location": {"header": True, "body": False},
                }
                if case == "mixed":
                    row["auth"]["mcp_server_url"] = None
            case "unknown":
                row["auth"] = {"type": "unknown"}
            case "missing-auth":
                del row["auth"]
        transport.queue(_credential_page(rows=[row]))

    if expected == "late-error":
        with pytest.raises(APIStatusError) as failure:
            await _select(db_session, transport, inputs)
        assert failure.value.status_code == 503
        assert failure.value.request.url.params.get("page") == "2"
    elif expected == "mixed":
        with pytest.raises(ValueError, match="^invalid credential listing evidence$"):
            await _select(db_session, transport, inputs)
    elif expected in {"missing", "unknown", "invalid-row"}:
        with pytest.raises(AttributeError if expected == "missing" else ValidationError):
            await _select(db_session, transport, inputs)
    else:
        assert await _select(db_session, transport, inputs) == (
            inputs["choices"] if expected == "selected" else ()
        ), "only fully read vaults with valid distinct endpoints allow selection"
    transport.assert_consumed()


def _writer_keys(agent_id):
    return (
        f"agent_mcp_credentials:{TENANT}:{agent_id}",
        f"mcp_vault:{ACCOUNT}:{agent_id}",
    )


async def _writer_key_available(engine, key):
    async with engine.begin() as conn:
        return await conn.scalar(
            text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
        )


async def _locked_selection(sessionmaker, client, inputs):
    from daimon.core.door_selection import select_door_mount

    async with agent_mcp_write_lock(
        sessionmaker, tenant_id=TENANT, agent_id=inputs["agent_id"]
    ) as session:
        return await select_door_mount(session, client, **inputs)


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize("outer", [False, True])
async def test_selection_serializes_with_agent_and_vault_writers(
    db_committing_engine, db_engine, outer
):
    # PostgreSQL advisory keys are shared across the workers' schemas.
    native_id = "ag_receiver_checkout" if outer else "ag_receiver_writers"
    inputs = _selection_inputs(
        settings=_settings(additional=(_second_receiver(),)), native_id=native_id
    )
    sessions = async_sessionmaker(db_committing_engine)
    writers = async_sessionmaker(db_engine)
    async with sessions.begin() as session:
        await _selection_account(session)
    agent_id = inputs["agent_id"]
    agent_key, vault_key = _writer_keys(agent_id)
    reports, totals = inputs["choices"]

    if outer:
        transport = ScriptedTransport()
        transport.queue(_saved_reply(native_id=native_id), _credential_page())
        with _transactions(db_committing_engine, include_reads=True) as seen:
            async with sessions.begin() as holder, transport.client() as client:
                await holder.execute(text("SELECT 1"))
                assert await _locked_selection(sessions, client, inputs) == (reports, totals)
        transport.assert_consumed()
        _assert_selection_transaction(seen, checkout=2)
        return

    arriving = {agent_key: asyncio.Event(), vault_key: asyncio.Event()}
    acquired = {agent_key: asyncio.Event(), vault_key: asyncio.Event()}
    published: dict[str, ScriptedReply] = {}
    transport = ScriptedTransport()

    def before_writer_lock(_conn, _cursor, statement, params, *_rest):
        if "pg_advisory_xact_lock(" in statement:
            arriving[params[0]].set()

    async def write_agent(reply=None):
        async with agent_mcp_write_lock(writers, tenant_id=TENANT, agent_id=agent_id):
            acquired[agent_key].set()
            if reply is not None:
                published["agent"] = reply

    async def write_vault(reply):
        async with writers.begin() as session:
            await mcp_vault.lock_agent_vault(session, account_id=ACCOUNT, agent_id=agent_id)
            acquired[vault_key].set()
            published["vault"] = reply

    event.listen(db_engine.sync_engine, "before_cursor_execute", before_writer_lock)
    try:
        # The provider-only writer can publish before selection starts reading vaults.
        saved_requested, resume_saved = asyncio.Event(), asyncio.Event()

        async def pause_saved(request):
            reply = transport.dispatch(request)
            if request.url.path == f"/v1/agents/{native_id}":
                saved_requested.set()
                await resume_saved.wait()
            return reply

        transport.queue(_saved_reply(native_id=native_id), _credential_page(next_page="2"))
        async with (
            build_async_anthropic(transport=httpx.MockTransport(pause_saved)) as client,
            asyncio.timeout(2),
            asyncio.TaskGroup() as tasks,
        ):
            selection = tasks.create_task(_locked_selection(sessions, client, inputs))
            await saved_requested.wait()
            tasks.create_task(write_agent())
            await arriving[agent_key].wait()
            assert not acquired[agent_key].is_set()
            assert not await _writer_key_available(db_engine, agent_key)
            assert await _writer_key_available(db_engine, vault_key)
            await write_vault(
                _credential_page(
                    rows=[_credential(address="https://service.example/mcp")], cursor="2"
                )
            )
            assert acquired[vault_key].is_set()
            transport.queue(published.pop("vault"))
            resume_saved.set()
            assert await selection == (totals,), "the completed vault write is visible"
        transport.assert_consumed()

        # Both locks remain held through the last page. Later writes affect the next pass.
        saved_competitor = ma_agent_payload(
            id=native_id,
            name="reader",
            tenant_id=TENANT,
            mcp_servers=[{**ORDINARY_SERVER, "url": "https://service.example/totals"}],
        )
        for marker in (*arriving.values(), *acquired.values()):
            marker.clear()
        page_requested, resume_page = asyncio.Event(), asyncio.Event()

        async def pause_later_page(request):
            reply = transport.dispatch(request)
            if request.url.params.get("page") == "2":
                page_requested.set()
                await resume_page.wait()
            return reply

        transport.queue(
            _saved_reply(native_id=native_id),
            _credential_page(next_page="2"),
            _credential_page(cursor="2"),
        )
        with _transactions(db_committing_engine, include_reads=True) as seen:
            async with (
                build_async_anthropic(transport=httpx.MockTransport(pause_later_page)) as client,
                asyncio.timeout(2),
                asyncio.TaskGroup() as tasks,
            ):
                selection = tasks.create_task(_locked_selection(sessions, client, inputs))
                await page_requested.wait()
                assert not await _writer_key_available(db_engine, agent_key)
                assert not await _writer_key_available(db_engine, vault_key)
                tasks.create_task(write_agent(_saved_reply(saved_competitor, native_id=native_id)))
                tasks.create_task(
                    write_vault(
                        _credential_page(rows=[_credential(address="https://service.example/mcp")])
                    )
                )
                for marker in arriving.values():
                    await marker.wait()
                assert not any(marker.is_set() for marker in acquired.values())
                resume_page.set()
                assert await selection == (reports, totals), (
                    "both writes wait for selection to finish"
                )
        _assert_selection_transaction(seen, checkout=1)
        assert all(marker.is_set() for marker in acquired.values())

        transport.queue(published.pop("agent"), published.pop("vault"))
        async with transport.client() as client:
            assert await _locked_selection(sessions, client, inputs) == (), (
                "the next pass sees the saved connection and the competing vault credential"
            )
        transport.assert_consumed()
    finally:
        event.remove(db_engine.sync_engine, "before_cursor_execute", before_writer_lock)


def _assert_selection_transaction(seen, *, checkout):
    assert [entry for entry in seen if entry[1] == checkout] == [
        ("checkout", checkout, checkout),
        ("begin", checkout, 0),
        ("lock", checkout, 1),
        ("lock", checkout, 2),
        ("accounts", checkout, 3),
        ("agent_mcp_credentials", checkout, 4),
        ("mcp_oauth_flows", checkout, 5),
        ("connector_tokens", checkout, 6),
        ("commit", checkout, 6),
        ("checkin", checkout, checkout - 1),
    ], seen
    assert sum(kind == "checkout" for kind, _, _ in seen) == checkout, seen
    assert max(count for kind, _, count in seen if kind == "checkout") == checkout, seen
    assert seen[-1] == ("checkin", 1, 0), seen


@pytest.mark.usefixtures("db_clean")
async def test_selection_releases_both_locks_on_cancellation(db_committing_engine, db_engine):
    native_id = "ag_receiver_cancel"
    inputs = _selection_inputs(native_id=native_id)
    sessions = async_sessionmaker(db_committing_engine)
    async with sessions.begin() as session:
        await _selection_account(session)
    agent_key, vault_key = _writer_keys(inputs["agent_id"])
    requested, release = asyncio.Event(), asyncio.Event()
    transport = ScriptedTransport()
    transport.queue(
        _saved_reply(native_id=native_id),
        _credential_page(next_page="2"),
        _credential_page(cursor="2"),
    )

    async def pause_last_page(request):
        reply = transport.dispatch(request)
        if request.url.params.get("page") == "2":
            requested.set()
            await release.wait()
        return reply

    with _transactions(db_committing_engine) as seen:
        async with build_async_anthropic(transport=httpx.MockTransport(pause_last_page)) as client:
            selection = asyncio.create_task(_locked_selection(sessions, client, inputs))
            waiting = asyncio.create_task(requested.wait())
            try:
                async with asyncio.timeout(2):
                    await asyncio.wait((selection, waiting), return_when=asyncio.FIRST_COMPLETED)
                    if selection.done():
                        selection.result()
                    assert not await _writer_key_available(db_engine, agent_key)
                    assert not await _writer_key_available(db_engine, vault_key)
            finally:
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)
                if not selection.done():
                    selection.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await selection
    assert seen[-2:] == [("rollback", 1, 6), ("checkin", 1, 0)], seen
    assert await _writer_key_available(db_engine, agent_key)
    assert await _writer_key_available(db_engine, vault_key)
    transport.assert_consumed()


def test_a_file_tool_is_personal_and_its_facts_are_for_daimon_alone() -> None:
    from daimon.core.config import DoorServer
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.door_selection import declared_door_choice, personal_google, private_writes
    from pydantic import AnyHttpUrl

    server = DoorServer.model_validate(
        {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "daimon",
            "audience": "records",
            "workspaces": ["discord:19"],
            "agents": ["item-a"],
            "channel_scoped": False,
            "door": {
                "tools": [
                    ["report", "read"],
                    ["file_outline", "read"],
                    ["file_facts", "read"],
                    ["file_insert", "file_edit"],
                    ["note_add", "write"],
                ],
                "from_apps": {
                    "file_outline": "file",
                    "file_facts": "facts",
                    "file_insert": "file",
                    "note_add": "everyday",
                },
            },
        }
    )
    registration = DoorRegistration.from_declaration(server, AnyHttpUrl("https://daimon.example"))
    assert registration is not None
    room = declared_door_choice(registration, server)
    assert room.reads == ("report",), "a room cannot list personal file tools"
    # A room session tries again each turn for a write it was not offered yet.
    assert room.writes == (), "an edit of one file is for a private chat alone"
    choice = declared_door_choice(registration, server, private=True)
    assert choice.reads == ("report", "file_outline"), "no agent is shown the facts"
    assert choice.writes == ("file_insert",), "a private chat is offered the edit of one file"
    assert private_writes(choice, server) == choice.writes
    personal = {name for name, _ in server.door.tools if personal_google(server.door, name)}
    assert personal == {"file_outline", "file_facts", "file_insert"}, "a plain change is not"


@pytest.mark.parametrize(
    ("policy", "draft", "edit"),
    [
        (ToolSafetyPolicy(enabled=True), True, True),
        (ToolSafetyPolicy(enabled=True, effects={"records": "write"}), False, True),
        (ToolSafetyPolicy(enabled=True, denied=frozenset({"records"})), False, False),
    ],
)
def test_the_press_on_the_file_meets_an_ask_but_never_a_deny(
    policy: ToolSafetyPolicy, draft: bool, edit: bool
) -> None:
    from daimon.core.door_selection import PRIVATE_DRAFT, private_write_permitted

    assert private_write_permitted(policy, server="records", tool=PRIVATE_DRAFT) is draft
    assert private_write_permitted(policy, server="records", tool="file_insert") is edit
