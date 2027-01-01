"""Authorize and record the same signed read through the real execution boundary."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import errno
import ssl
from dataclasses import dataclass, replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import pytest
from daimon.core._models import (
    DirectMessageConversation,
    McpToken,
    ThreadLease,
    ThreadSession,
    TurnOrigin,
)
from daimon.core.config import DoorServer, DoorSettings, McpIdentitySettings, Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_PRIVATE_DM
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.mcp_auth import (
    CHAT_TOKEN_TTL,
    DoorAuthority,
    DoorTokenFacts,
    SessionCredential,
    mint_chat_mcp_token,
)
from daimon.core.mcp_identity import RelayBinding, SessionKind
from daimon.core.place_decision import History
from daimon.core.session_seal import origin_stamp
from daimon.core.session_snapshot import DeclaredReceiver, SessionSnapshot
from daimon.core.stores import mux_state, turn_origins
from daimon.core.stores.accounts import get_account
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.domain import (
    PlatformPrincipalRow,
    ReadStamp,
    Role,
    SessionPlace,
    ThreadSessionRow,
    TurnOriginRow,
)
from daimon.core.stores.tenants import get_tenant
from daimon.testing.builders import new_thread_session
from daimon.testing.db import build_test_engine, statements
from daimon.testing.factories import make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.stored_rows import mark_flow_completed
from daimon_door import read_document
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy import event, exc, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.pool import NullPool
from structlog.testing import capture_logs

from .conftest import OriginClock
from .discord_admission import (
    DiscordAPI,
    assert_live_queries,
    evidence_clock,
    scan_failures,
)
from .test_db_transient import ServerError, database_failures, propagation_cases, unreadable_failure
from .test_door_selection import REVISE
from .test_place_decision import _connecting
from .test_signed_evidence import (
    AGENT,
    ASKER,
    CATEGORY,
    GENERAL,
    GUILD,
    OPERATION,
    OTHER,
    OWNER,
    SMALL,
    TEAM,
    THREAD,
    CertifiedRoom,
    _at,
    _set_spaces,
    _tie_address,
    inject_certificate_failure,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

MESSAGE = "740000000000000001"
SESSION = "session-example"
SECRET = "example key used only in offline tests"
ROOM_KEY = "discord:700000000000000001:720000000000000001"
THREAD_KEY = "discord:700000000000000001:720000000000000004"
SMALL_KEY = "discord:700000000000000001:720000000000000002"
AGENT_PATH = "/v1/agents/agent_example"
SESSION_PATH = "/v1/sessions/session-example"


@pytest.fixture
def api():
    from daimon.core import door_decision

    return door_decision


async def test_database_boundary_refuses_every_database_failure(api):
    for error in database_failures():
        with capture_logs() as logs, pytest.raises(api.ReadRefused) as refused:
            async with api.read_decision_io():
                raise error
        assert refused.value.reason == "unavailable", type(error)
        assert str(refused.value) == "unavailable"
        assert refused.value.__cause__ is None
        assert refused.value.__suppress_context__
        assert len(logs) == 1
        assert logs[0]["event"] == "door_decision.database_unavailable"
        assert logs[0]["log_level"] == "warning"
        assert logs[0]["error_type"] == type(error).__qualname__


async def test_database_boundary_preserves_caller_errors(api):
    for error in propagation_cases():
        with capture_logs() as logs, pytest.raises(BaseException) as caught:
            async with api.read_decision_io():
                raise error
        assert caught.value is error
        assert logs == []


async def test_database_boundary_preserves_invalid_results(api):
    with capture_logs() as logs, pytest.raises(api.ReadRefused) as refused:
        async with api.read_decision_io():
            raise exc.MultipleResultsFound("private")
    assert refused.value.reason == "invalid"
    assert logs == []


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            PermissionError(errno.EACCES, "private", "/private/ca.pem"),
            {"error_type": "PermissionError", "errno": errno.EACCES},
        ),
        (
            exc.ProgrammingError("SELECT private", {}, ServerError("42501")),
            {"error_type": "ProgrammingError", "sqlstate": "42501"},
        ),
        (
            asyncpg.InterfaceError("private 192.0.2.1"),
            {"error_type": "InterfaceError"},
        ),
        (unreadable_failure(), {"error_type": "ExceptionGroup"}),
    ],
)
async def test_read_database_diagnostic(api, error, expected):
    with capture_logs() as logs, pytest.raises(api.ReadRefused) as refused:
        async with api.read_decision_io():
            raise error
    assert refused.value.reason == "unavailable"
    assert logs == [
        {
            "event": "door_decision.database_unavailable",
            "log_level": "warning",
            **expected,
        }
    ]


@dataclass
class SessionReadCredential:
    facts: DoorTokenFacts
    token: str
    credential: SessionCredential


@dataclass
class ReadSetup:
    room: CertifiedRoom
    clock: OriginClock
    issued: SessionReadCredential
    principal: PlatformPrincipalRow
    origin: TurnOriginRow
    mapping: ThreadSessionRow
    snapshot: SessionSnapshot
    lease: Lease
    request: dict
    script: ScriptedTransport
    saved: dict
    effective: dict
    discord: DiscordAPI
    checkouts: set
    interleave: object = None

    @property
    def sessions(self):
        return self.room.sessions

    @property
    def engine(self):
        return self.sessions.kw["bind"]

    def queue(self, *, session=None, saved=None, status=200, agent_only=False):
        self.script.queue(
            ScriptedReply(
                "GET",
                AGENT_PATH,
                httpx.Response(status, json=(self.saved if saved is None else saved)),
            )
        )
        if not agent_only:
            self.script.queue(
                ScriptedReply(
                    "GET",
                    SESSION_PATH,
                    httpx.Response(200, json=(self.effective if session is None else session)),
                )
            )

    async def read(self, api, **changes):
        return await api.decide_read(self.sessions, **(self.request | changes))

    async def stored(self):
        async with self.sessions() as db:
            return (
                (
                    await db.execute(
                        select(
                            TurnOrigin.door_release_revision, TurnOrigin.door_release_evidence
                        ).where(TurnOrigin.id == self.origin.id)
                    )
                )
                .one()
                ._tuple()
            )

    async def change_origin(self, **values):
        async with self.sessions.begin() as writer:
            await writer.execute(
                update(TurnOrigin).where(TurnOrigin.id == self.origin.id).values(**values)
            )

    async def change_mapping(self, **values):
        async with self.sessions.begin() as writer:
            await writer.execute(
                update(ThreadSession).where(ThreadSession.id == self.mapping.id).values(**values)
            )

    async def change_token(self, **values):
        async with self.sessions.begin() as writer:
            await writer.execute(
                update(McpToken).where(McpToken.jti == self.issued.facts.jti).values(**values)
            )


@pytest.fixture
async def read_setup(request, certified_room, origin_clock, monkeypatch):
    """An installed receiver in a room or private chat, optionally with a write."""
    parameter = getattr(request, "param", None)
    private = parameter == "private"
    safety = True if private else parameter
    parent = "740000000000000021" if private else GENERAL
    thread = f"dm:{parent}" if private else THREAD
    session_kind = "private" if private else "room"
    writes = () if safety is None else ("revise",)
    room = certified_room
    account_id = room.caller.person
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://app.example/mcp", "jwt_secret": SECRET},
            **({} if safety is None else {"tool_safety": {"enabled": safety}}),
            "mcp_identity": {
                "servers": [
                    {
                        "name": "tools",
                        "audience": "tools",
                        "issuer": "example",
                        "url": "https://receiver.example/mcp",
                        "agents": ["reader"],
                        "workspaces": [f"discord:{GUILD}"],
                        "channel_scoped": False,
                        "door": {
                            "tools": [
                                ["read", "read"],
                                ["summary", "read"],
                                *([name, "write"] for name in writes),
                            ],
                            "cards": {tool: REVISE for tool in writes},
                        },
                    }
                ]
            },
        }
    )
    (registration,) = eligible_door_registrations(settings)
    grant = str(uuid4())
    address = registration.for_session(str(settings.mcp.public_url))
    snapshot = SessionSnapshot(
        ma_agent_id=AGENT,
        agent_name="reader",
        agent_version=3,
        model_id="example",
        system_sha256=None,
        skills_sha256="skills",
        environment_id="env-example",
        repo_url=None,
        repo_branch=None,
        memory_store_id="memory-example",
        memory_read_only=True,
        vault_id="ordinary",
        chat_session_id=grant,
        tools_sha256="tools",
        mcp_servers_sha256="servers",
        env_sha256=None,
        token_issued_at_by_installation={1: 1},
        receiver_vault_id="receiver",
        has_declared_receiver=True,
        uses_receiver_session_credentials=private,
        declared_receivers=(
            DeclaredReceiver(
                name=address.name,
                digest=address.digest,
                local_url=address.local_url,
                channel_scoped=False,
            ),
        ),
    )
    async with origin_clock(_at(3)) as clock:
        async with room.sessions.begin() as db:
            tenant = await get_tenant(db, room.tenant_id)
            account = await get_account(db, account_id)
            assert tenant is not None and account is not None
            principal = await make_platform_principal(
                db,
                platform="discord",
                external_id=ASKER,
                tenant=tenant,
                account=account,
            )
            if private:
                from daimon.core.stores.direct_messages import set_dm_enabled

                await set_dm_enabled(db, tenant_id=tenant.id, enabled=True)
                db.add(
                    DirectMessageConversation(
                        platform="discord",
                        route_key=parent,
                        external_user_id=ASKER,
                        tenant_id=tenant.id,
                        account_id=account.id,
                        workspace_id=GUILD,
                        channel_id=parent,
                        scope_id=thread,
                        source_url="https://discord.example/source",
                        source_channel_id=GENERAL,
                        context="",
                        memory_read_only=True,
                        history=[],
                        recent_message_ids=[MESSAGE],
                        claimed_at=_at(1),
                    )
                )
            mapping = await new_thread_session(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                thread_id=thread,
                ma_session_id=SESSION,
                ma_agent_id=AGENT,
                channel_id=SMALL,
                budget_channel_id=SMALL,
                effective_config=snapshot,
                created_at=_at(1),
                place=SessionPlace("discord", parent, thread, not private),
                seal_ids=frozenset(),
            )
            origin = await turn_origins.create_origin(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                parent_channel_id=parent,
                thread_id=thread,
                responder_ma_agent_id=AGENT,
                responder_name="reader",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                now=_at(1),
                expires_at=_at(90),
                sender_foreign=False,
                shared_channel=False,
                public_thread=not private,
                own_dm_reach=private,
                platform_channel_id=parent if private else None,
                platform_message_id=MESSAGE,
                direct_mention_message_id=None if private else MESSAGE,
                direct_mention_user_id=None if private else ASKER,
                mention_check=None if private else lambda: True,
            )
            slot = Slot(
                thread=ThreadRef(
                    channel=ChannelRef(
                        tenant_id=str(tenant.id), platform="discord", channel_id=SMALL
                    ),
                    thread_id=thread,
                ),
                account_id=str(account.id),
            )
            await mux_state.put_binding(
                db,
                ProviderBinding(
                    id="binding-example",
                    thread=slot.thread,
                    provider=MANAGED_AGENTS.provider,
                    profile=MANAGED_AGENTS.profile_id,
                    native_refs={"session": SESSION, "agent": AGENT},
                    generation=1,
                    config_revision=1,
                    legacy_account_id=slot.account_id,
                ),
                expected_generation=0,
            )
            lease = await mux_state.acquire_lease(
                db,
                slot,
                holder="worker-1",
                turn_id="turn-1",
                clock=clock.read,
                ttl=timedelta(seconds=90),
            )
            assert await turn_origins.bind_origin_session(
                db,
                origin_id=origin.id,
                chat_session_id=grant,
                human_invocation=True,
                memory_read_only=True,
                attended=True,
                lease=lease,
                private_user_id=ASKER if private else None,
                direct_mention_message_id=None if private else MESSAGE,
                direct_mention_user_id=None if private else ASKER,
                mention_check=None if private else lambda: True,
            ) == (grant, "worker-1", 1)
            issued = await _issue_read_credential(
                db,
                DoorAuthority(
                    registration,
                    tenant.id,
                    account.id,
                    derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT),
                    RelayBinding("reader", session_key=mapping.id, grant=grant),
                    None,
                    frozenset(),
                ),
                now=_at(1),
                session_kind=session_kind,
            )

        saved = ma_agent(
            id=AGENT, tenant_id=room.tenant_id, name="reader", version=4, model="example"
        )
        # Reduced provider response: explicit overrides, vaults, resources and origin metadata.
        effective = ma_session(
            id=SESSION,
            agent=ma_session_agent(
                id=AGENT,
                name="reader",
                version=3,
                model="example",
                mcp_servers=[
                    {
                        "type": "url",
                        "name": "tools",
                        "url": address.local_url,
                    }
                ],
                tools=[
                    {
                        "type": "mcp_toolset",
                        "mcp_server_name": "tools",
                        "default_config": {
                            "enabled": False,
                            "permission_policy": {"type": "always_ask"},
                        },
                        "configs": [
                            {
                                "name": name,
                                "enabled": True,
                                "permission_policy": {"type": "always_ask"},
                            }
                            for name in ("read", "summary", *writes)
                        ],
                    }
                ],
            ),
            vault_ids=["ordinary", "receiver"],
            resources=[
                {"type": "memory_store", "memory_store_id": "memory-example", "access": "read_only"}
            ],
            metadata={
                **(
                    {MA_METADATA_KEY_PRIVATE_DM: thread}
                    if private
                    else origin_stamp(channel_id=parent, thread_id=thread)
                ),
                MA_METADATA_KEY_TENANT: str(room.tenant_id),
                MA_METADATA_KEY_ACCOUNT: str(account_id),
                MA_METADATA_KEY_CHAT_SESSION: grant,
            },
        )
        script = ScriptedTransport()
        discord = DiscordAPI(monkeypatch, settings, room.raw, room.sessions)
        checkouts = set()

        async def provider(request):
            assert request.headers["x-api-key"] == "test"
            assert request.method == "GET" and request.content == b""
            if setup.interleave is not None:
                await setup.interleave(request)
            return script.dispatch(request)

        async with build_async_anthropic(
            transport=httpx.MockTransport(provider),
            api_key="test",
            base_url="https://provider.example",
            max_retries=2,
        ) as client:
            setup = ReadSetup(
                room,
                clock,
                issued,
                principal,
                origin,
                mapping,
                snapshot,
                lease,
                dict(
                    settings=settings,
                    discord=discord.reader,
                    client=client,
                    token=issued.credential,
                    registration=registration,
                    tool_name="read",
                    arguments={"filter": {"active": True, "limit": 1}},
                ),
                script,
                saved.model_dump(mode="json"),
                effective.model_dump(mode="json", exclude_unset=True),
                discord,
                checkouts,
            )

            def checked_out(connection, record, proxy):
                checkouts.add(record)

            def checked_in(connection, record):
                checkouts.discard(record)

            pool = setup.engine.sync_engine.pool
            event.listen(pool, "checkout", checked_out)
            event.listen(pool, "checkin", checked_in)
            try:
                with evidence_clock(setup.engine.sync_engine):
                    yield setup
                assert not checkouts, "all decision connections must return to the pool"
                script.assert_consumed()
            finally:
                event.remove(pool, "checkout", checked_out)
                event.remove(pool, "checkin", checked_in)


async def _issue_read_credential(db, authority, *, now, session_kind: SessionKind = "room"):
    token, jti, expiry = await mint_chat_mcp_token(
        db,
        account_id=authority.account_id,
        agent_id=authority.agent_id,
        secret=SECRET.encode(),
        now=now,
        chat_session_id=authority.relay.grant,
        session_kind=session_kind,
    )
    credential = SessionCredential(
        tenant_id=authority.tenant_id,
        account_id=authority.account_id,
        agent_id=authority.agent_id,
        grant=authority.relay.grant,
        hold=authority.hold,
        jti=jti,
        expires_at=expiry,
        asker_user_id=ASKER,
        session_kind=session_kind,
    )
    return SessionReadCredential(DoorTokenFacts(authority, jti, expiry), token, credential)


async def _replace_read_credential(setup, *, agent_id=AGENT, minted_at=None):
    authority = replace(
        setup.issued.facts.authority,
        agent_id=derive_agent_uuid(tenant_id=setup.room.tenant_id, ma_agent_id=agent_id),
    )
    async with setup.sessions.begin() as writer:
        issued = await _issue_read_credential(
            writer, authority, now=minted_at if minted_at is not None else _at(1)
        )
    snapshot = setup.snapshot.model_dump(mode="json")
    snapshot["ma_agent_id"] = agent_id
    await setup.change_mapping(ma_agent_id=agent_id, effective_config=snapshot)
    setup.issued = issued
    setup.request["token"] = issued.credential


async def _dispatch(setup, api, **changes):
    setup.queue()
    return await setup.read(api, **changes)


async def _refused(setup, api, reason, **changes):
    with pytest.raises(api.ReadRefused) as refused:
        await setup.read(api, **changes)
    assert refused.value.reason == reason
    assert str(refused.value) == reason


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_shared_dm_job_file_refusal_precedes_database_failure(
    api, read_setup, db_preflight, db_schema
):
    from daimon.core.caller_proof import REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE
    from daimon.core.routine_approval import revision_now
    from daimon.core.stores.routines import create_routine
    from daimon.testing.builders import new_routine_execution

    setup = read_setup
    (server,) = setup.request["settings"].mcp_identity.doors
    data = server.model_dump(mode="json")
    data["door"]["from_apps"] = {"read": "file", "revise": "everyday"}
    settings = setup.request["settings"].model_copy(
        update={
            "mcp_identity": McpIdentitySettings(
                servers=[data], signing_key=setup.request["settings"].mcp_identity.signing_key
            )
        }
    )
    (registration,) = eligible_door_registrations(settings)
    async with setup.sessions.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=setup.room.tenant_id,
            created_by_user_id=ASKER,
            agent_id=AGENT,
            agent_name="reader",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            destination_kind="dm",
            destination_id=ASKER,
            channel_id=ASKER,
        )
        execution = await new_routine_execution(
            db,
            tenant_id=routine.tenant_id,
            routine_id=routine.id,
            expires_at=_at(90),
            revision=await revision_now(db, routine),
        )
    token = replace(setup.issued.credential, routine_execution=(routine.id, execution))
    with pytest.raises(api.ReadRefused) as refused:
        await setup.read(api, settings=settings, registration=registration, token=token)
    assert refused.value.message == REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE

    from daimon.core.door_routine import decide_private_read

    with pytest.raises(api.ReadRefused) as refused:
        await decide_private_read(
            setup.sessions,
            settings=settings,
            discord=setup.request["discord"],
            client=setup.request["client"],
            credential=token,
            registration=registration,
            tool_name="read",
            arguments={},
            arguments_json=b"{}",
            ready_by=asyncio.get_running_loop().time() + 10,
            utc_now=lambda: _at(3),
        )
    assert refused.value.message == REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE

    async def broken_connect(*args, **kwargs):
        raise ConnectionRefusedError("synthetic database outage")

    engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
    _connecting(engine, broken_connect)
    try:
        with pytest.raises(api.ReadRefused) as refused:
            await api.decide_read(
                async_sessionmaker(engine),
                **(
                    setup.request
                    | {"settings": settings, "registration": registration, "token": token}
                ),
            )
        assert refused.value.reason == "access"
    finally:
        await engine.dispose()


def _document_bytes(setup, *, email="null", how="null", settings="{}"):
    return (
        f'{{"caller":{{"kind":"live","person":{{"account":"{setup.room.caller.person}",'
        f'"email":{email},"email_how":{how},"github_id":null}}}},"operation":{{"kind":"read"}},'
        '"place":{"all_readers_internal":true,"history":{"closed_threads":[],'
        f'"open_threads":["{THREAD_KEY}"],"rooms":["{ROOM_KEY}"],"unlisted_threads":"closed"}},'
        '"kind":"space","outcome":"placed","own":null,'
        f'"policy_rev":{setup.room.revision},"private_coverage":null,"reader_emails":null,'
        f'"room":"{GENERAL}","spaces":[{{"name":"north","settings":{settings},"standing":"member"}}],'
        f'"thread":"{THREAD}"}},"server":"tools","v":2}}'
    ).encode()


async def test_read_dispatch_keeps_the_original_request(api, read_setup):
    setup = read_setup
    with statements(setup.engine) as sql:
        dispatch = await _dispatch(setup, api)
    assert not any("CAST(turn_origins.door_release_evidence" in query for query in sql)
    assert dispatch.phase == "dispatch"
    assert dispatch.operation == OPERATION
    assert dispatch.facts == setup.issued.facts
    assert dispatch.pin.stamp == ReadStamp(
        setup.origin.id,
        MESSAGE,
        ASKER,
        setup.principal.id,
        setup.snapshot.chat_session_id,
        "worker-1",
        1,
    )
    assert dispatch.pin.execution.slot == setup.lease.slot
    assert dispatch.arguments_json == b'{"filter":{"active":true,"limit":1}}'
    assert dispatch.document_bytes == _document_bytes(setup)
    assert dispatch.history == History((ROOM_KEY,), (), (THREAD_KEY,))
    assert await setup.stored() == (None, None)


NORTH = {"meetings": ["c-1"], "drive": {"folders": ["north-folder"]}, "integrations": ["google"]}
NORTH_TEXT = '{"drive":{"folders":["north-folder"]},"integrations":["google"],"meetings":["c-1"]}'
ADDRESS = "zq.reader.77@example.test"
KNOWN = {"email": f'"{ADDRESS}"', "how": '"imported"'}


async def _open_north(setup, block, **changes):
    """North's own settings, beside another server's and another of the asker's Spaces'."""
    member = {"member_roles": [TEAM], "mcp_servers": {"tools": {"folders": ["south-only"]}}}
    north = {
        "member_roles": [TEAM],
        "rooms": [GENERAL, SMALL],
        "mcp_servers": {"another": {"key": "another-only"}, "tools": block},
    }
    revision = await _set_spaces(setup.room, {"south": member, "north": north}, **changes)
    setup.room = replace(setup.room, revision=revision)


async def test_read_carries_only_its_spaces_settings_for_its_receiver(api, read_setup):
    setup = read_setup
    await _open_north(setup, NORTH)
    await _tie_address(setup.room, value=ADDRESS)
    dispatch = await _dispatch(setup, api)
    decided = _document_bytes(setup, **KNOWN, settings=NORTH_TEXT)
    assert dispatch.document_bytes == decided
    assert dispatch.document == read_document(decided.decode())
    for shown in (dispatch, dispatch.document, dispatch.document.caller):
        assert ADDRESS not in repr(shown)
        assert "north-folder" not in repr(shown)

    # The decision stands as it was made; the next request sees what the operator changed.
    await _open_north(setup, {"meetings": ["c-2"]})
    await _tie_address(setup.room, value="moved@example.test")
    assert dispatch.document_bytes == decided
    changed = await _dispatch(setup, api)
    assert changed.document_bytes == _document_bytes(
        setup, email='"moved@example.test"', how='"imported"', settings='{"meetings":["c-2"]}'
    )


@pytest.mark.parametrize(
    ("changes", "contradictory"),
    [
        ({"how": "admin"}, False),
        ({"status": "broken"}, False),
        ({"platform": "slack"}, True),
        ({"platform_user_id": OTHER}, True),
        ({"value": "Zq.Reader.77@example.test"}, True),
        ({"value": "zq.reader.77\u200b@example.test"}, True),
        ("another person", True),
        ("another workspace", False),
    ],
)
async def test_read_without_a_usable_address_is_answered_as_before(
    api, read_setup, changes, contradictory
):
    """Only an imported, uncontested address of this person here is ever named."""
    from daimon.testing.factories import make_account, make_tenant

    setup = read_setup
    if isinstance(changes, dict):
        await _tie_address(setup.room, **({"value": ADDRESS} | changes))
    else:
        async with setup.sessions.begin() as db:
            here = await get_tenant(db, setup.room.tenant_id)
            tenant = here if changes == "another person" else await make_tenant(db)
            other = await make_account(db, tenant=tenant)
        await _tie_address(
            replace(setup.room, caller=replace(setup.room.caller, tenant_id=tenant.id)),
            account_id=other.id,
            value=ADDRESS,
        )
        if changes == "another person":
            await _tie_address(setup.room, value=ADDRESS)
    with capture_logs() as logs:
        dispatch = await _dispatch(setup, api)
    assert dispatch.document_bytes == _document_bytes(setup)
    assert [entry for entry in logs if entry["event"] == "door.address_contradictory"] == [
        {
            "event": "door.address_contradictory",
            "log_level": "warning",
            "account_id": str(setup.room.caller.person),
            "workspace_id": setup.room.raw.guild_id,
        }
    ] * contradictory
    assert "reader.77" not in repr(logs).lower()


async def test_read_refuses_when_the_address_cannot_be_looked_up(api, read_setup):
    setup = read_setup
    await _tie_address(setup.room, value=ADDRESS)

    def fail_lookup(_connection, _cursor, statement, *_args):
        if "FROM account_external_ids" in statement:
            raise exc.OperationalError(None, None, OSError(ADDRESS))

    engine = setup.engine.sync_engine
    event.listen(engine, "before_cursor_execute", fail_lookup)
    try:
        setup.queue()
        with capture_logs() as logs:
            await _refused(setup, api, "unavailable")
    finally:
        event.remove(engine, "before_cursor_execute", fail_lookup)
    assert ADDRESS not in repr(logs)


@pytest.mark.parametrize(
    "read_setup", [False, True], indirect=True, ids=["safety-off", "safety-on"]
)
async def test_an_installed_write_is_never_dispatched(api, read_setup):
    setup = read_setup
    await _refused(setup, api, "access", tool_name="revise")
    assert not setup.script.requests, "refused before the installation is read"
    dispatch = await _dispatch(setup, api)
    assert dispatch.operation == OPERATION, "the read beside it still works"
    assert await setup.stored() == (None, None)


async def test_read_decision_cannot_be_changed_through_its_inputs(api, read_setup):
    setup = read_setup
    arguments = copy.deepcopy(setup.request["arguments"])
    await setup.change_mapping(model_marks=["item-a"])

    async def mutate(request):
        arguments["filter"]["active"] = False

    setup.interleave = mutate
    setup.queue()
    dispatch = await setup.read(api, arguments=arguments)
    setup.interleave = None
    assert dispatch.arguments_json == b'{"filter":{"active":true,"limit":1}}'
    dispatch.arguments["filter"]["limit"] = 2
    dispatch.document.place.spaces[0].settings["extra"] = True
    dispatch.execution.mapping.model_marks.append("extra")
    dispatch.execution.mapping.effective_config.token_issued_at_by_installation[2] = 2
    object.__setattr__(dispatch.registration, "name", "other")
    object.__setattr__(dispatch.pin.stamp, "author_id", OTHER)
    assert dispatch.arguments == setup.request["arguments"]
    assert dispatch.document == read_document(_document_bytes(setup).decode())
    assert dispatch.execution.mapping.model_marks == ["item-a"]
    assert dispatch.execution.mapping.effective_config.token_issued_at_by_installation == {1: 1}
    assert dispatch.registration == setup.request["registration"]
    assert dispatch.pin.stamp.author_id == ASKER

    with pytest.raises(TypeError):
        api.ReadDecision()
    with pytest.raises(TypeError):
        dataclasses.replace(dispatch, arguments_json=b"{}")
    with pytest.raises(AttributeError):
        object.__setattr__(dispatch, "history", History((), (), ()))


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        {"nested": {1: "value"}},
        {"value": float("inf")},
        {"value": "\ud800"},
        {"value": (1,)},
    ],
    ids=["array", "key", "nonfinite", "surrogate", "tuple"],
)
async def test_read_rejects_non_json_arguments(api, arguments):
    with pytest.raises(api.ReadRefused) as refused:
        await api.decide_read(
            None,
            settings=None,
            discord=None,
            client=None,
            token="",
            registration=None,
            tool_name="read",
            arguments=arguments,
        )
    assert refused.value.reason == "invalid"


@pytest.mark.parametrize("when", ["during-confirmation", "renewal"])
async def test_read_distinguishes_initial_rejection_from_withdrawal(
    api,
    read_setup,
    monkeypatch,
    when,
):
    setup = read_setup
    if when == "during-confirmation":
        real_collect = api.signed_evidence_in

        async def revoke_after_collection(db, **kwargs):
            found = await real_collect(db, **kwargs)
            await setup.change_token(revoked_at=_at(3))
            return found

        monkeypatch.setattr(api, "signed_evidence_in", revoke_after_collection)
        setup.queue()
        await _refused(setup, api, "access")
    elif when == "renewal":
        await setup.change_token(renewal_root=uuid4())
        setup.queue()
        await _refused(setup, api, "access")
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("successor", [False, True], ids=["missing", "successor"])
async def test_read_uses_the_original_invocation_before_waiting(
    api,
    read_setup,
    successor,
):
    setup = read_setup
    if not successor:
        await setup.change_origin(direct_mention_message_id=None)
        await _refused(setup, api, "invocation")
        assert not setup.script.requests
        return

    successor_message = "740000000000000002"

    async def replace_origin(request):
        assert not setup.checkouts
        setup.discord.server.hooks.clear()
        await setup.change_origin(
            platform_message_id=successor_message,
            direct_mention_message_id=successor_message,
        )

    setup.discord.server.hooks["members"] = replace_origin
    setup.queue()
    await _refused(setup, api, "changed")
    setup.queue()
    next_dispatch = await setup.read(api)
    assert next_dispatch.pin.stamp.message_id == successor_message


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("unmounted", "incapable"),
        ("wrong-slot-address", "access"),
        ("missing-responder", "invalid"),
        ("blank-name", "invalid"),
        ("native-agent", "changed"),
        ("native-binding", "changed"),
        ("removed-pair", "access"),
        ("omitted-override", "access"),
        ("bad-override", "access"),
        ("vault", "changed"),
        ("foreign-tenant", "access"),
        ("grant", "changed"),
        ("agent-version", "changed"),
        ("open", None),
        ("stamped-opener", None),
        ("frozen", None),
    ],
)
async def test_read_requires_recorded_and_effective_managed_agents_installation(
    api,
    read_setup,
    case,
    reason,
):
    from daimon.core.defaults.metadata import MA_METADATA_KEY_THREAD
    from mux.profiles.selfhosted import LOOP

    setup = read_setup
    session = copy.deepcopy(setup.effective)
    if case in {"unmounted", "wrong-slot-address", "open", "stamped-opener"}:
        data = setup.snapshot.model_dump(mode="json")
        if case == "unmounted":
            data["declared_receivers"] = []
            data["has_declared_receiver"] = False
            data["receiver_vault_id"] = None
            data["vault_id"] = None
            await setup.change_mapping(effective_config=data)
        elif case in {"open", "stamped-opener"}:
            await setup.change_mapping(origin_thread_id=None, public_thread=False)
            if case == "open":
                session["metadata"].pop(MA_METADATA_KEY_THREAD)
        else:
            data["declared_receivers"][0]["local_url"] = "https://other.example/mcp"
            await setup.change_mapping(effective_config=data)
    elif case == "missing-responder":
        await setup.change_origin(responder_ma_agent_id="")
    elif case == "blank-name":
        await setup.change_origin(responder_name=" ")
    elif case == "native-agent":
        agent_id = "sh_agent_example"
        await setup.change_origin(responder_ma_agent_id=agent_id)
        await _replace_read_credential(setup, agent_id=agent_id)
    elif case == "native-binding":
        async with setup.sessions.begin() as db:
            original_binding = await mux_state.get_binding(db, setup.lease.slot)
            assert original_binding is not None
            await mux_state.put_binding(
                db,
                original_binding.model_copy(
                    update={
                        "provider": LOOP.provider,
                        "profile": LOOP.profile_id,
                        "generation": 2,
                    }
                ),
                expected_generation=1,
            )
    elif case == "removed-pair":
        session["agent"]["tools"] = []
    elif case == "omitted-override":
        session["agent"].pop("mcp_servers")
    elif case == "bad-override":
        session["agent"]["tools"][0]["configs"][0]["enabled"] = False
    elif case == "vault":
        session["vault_ids"].remove("ordinary")
    elif case == "foreign-tenant":
        session["metadata"][MA_METADATA_KEY_TENANT] = str(uuid4())
    elif case == "grant":
        session["metadata"][MA_METADATA_KEY_CHAT_SESSION] = str(uuid4())
    elif case == "agent-version":
        session["agent"]["version"] = 4

    before_provider = {
        "unmounted",
        "wrong-slot-address",
        "missing-responder",
        "blank-name",
        "native-agent",
        "native-binding",
    }
    if case not in before_provider:
        setup.queue(session=session)
    if reason is None:
        assert (await setup.read(api)).operation == OPERATION
    else:
        await _refused(setup, api, reason)
    if case in before_provider:
        assert not setup.script.requests


@pytest.mark.parametrize(
    ("status", "reason"), [(400, "changed"), (404, "changed"), (503, "unavailable")]
)
async def test_read_refreshes_provider_records_outside_transactions(
    api, read_setup, status, reason
):
    setup = read_setup

    async def inspect_checkout(request):
        assert not setup.checkouts, request.url.path

    setup.interleave = inspect_checkout
    setup.queue(status=status, saved={"error": {"message": "offline"}}, agent_only=True)
    await _refused(setup, api, reason)
    assert [(req.method, req.path, req.body) for req in setup.script.requests] == [
        ("GET", AGENT_PATH, b""),
    ]
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("change", ["diagnostic", "receiver-installation", "role", "memory"])
async def test_read_compares_the_original_mapping_after_provider_retrieval(
    api,
    read_setup,
    change,
):
    setup = read_setup
    paused, resume = asyncio.Event(), asyncio.Event()

    async def pause(request):
        if request.url.path == SESSION_PATH:
            assert not setup.checkouts
            paused.set()
            await resume.wait()

    async def update_mapping():
        await paused.wait()
        if change == "receiver-installation":
            data = setup.snapshot.model_dump(mode="json")
            data["receiver_vault_id"] = "other-receiver-vault"
            await setup.change_mapping(effective_config=data)
        elif change == "role":
            await setup.change_origin(role=Role.ADMIN)
        elif change == "memory":
            await setup.change_origin(memory_read_only=False)
        else:
            await setup.change_mapping(mutable_fingerprint="other-fingerprint")
        resume.set()

    setup.interleave = pause
    setup.queue()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(update_mapping())
        if change == "diagnostic":
            dispatch = await setup.read(api)
            assert dispatch.execution.mapping.mutable_fingerprint is None
        else:
            await _refused(setup, api, "changed")
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    "case", ["credential", "sign-in", "connector", "saved-server", "scoped-relay", "deny", "write"]
)
async def test_read_rechecks_ordinary_connections_and_operator_permission(api, read_setup, case):
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from daimon.core.stores.credential_requests import create_credential_request
    from daimon.core.stores.mcp_oauth_flows import consume_flow, create_flow

    setup = read_setup
    dispatch = await _dispatch(setup, api)
    changes = {}
    saved = copy.deepcopy(setup.saved)
    if case == "credential":
        async with setup.sessions.begin() as writer:
            writer.add(
                AgentMcpCredential(
                    tenant_id=setup.room.tenant_id,
                    agent_id=dispatch.facts.authority.agent_id,
                    mcp_server_url=dispatch.registration.upstream_url,
                    encrypted_token=b"example",
                )
            )
    elif case == "sign-in":
        async with setup.sessions.begin() as writer:
            await create_credential_request(
                writer,
                token="request-example",
                kind="mcp_oauth",
                tenant_id=setup.room.tenant_id,
                account_id=setup.room.caller.person,
                agent_id=dispatch.facts.authority.agent_id,
                target="ordinary",
                mcp_server_url=dispatch.registration.upstream_url,
                requester_platform_user_id=ASKER,
                channel_id=THREAD,
                expires_at=_at(30),
                idempotency_key=uuid4(),
                target_ma_agent_id=AGENT,
                target_name="reader",
                requested_work=None,
            )
            await create_flow(
                writer,
                state="state-example",
                request_token="request-example",
                tenant_id=setup.room.tenant_id,
                account_id=setup.room.caller.person,
                agent_id=dispatch.facts.authority.agent_id,
                server_name="ordinary",
                mcp_server_url=dispatch.registration.upstream_url,
                redirect_uri="https://app.example/callback",
                code_verifier="verifier-example",
                expires_at=_at(30),
            )
            assert await consume_flow(writer, state="state-example", now=_at(3)) is not None
            await mark_flow_completed(writer, state="state-example", now=_at(3))
    elif case == "connector":
        async with setup.sessions.begin() as writer:
            writer.add(
                ConnectorToken(
                    tenant_id=setup.room.tenant_id,
                    account_id=setup.room.caller.person,
                    server_url=dispatch.registration.upstream_url,
                    client_id="example",
                    access_token_encrypted=b"example",
                    token_endpoint="https://receiver.example/token",
                    agent_id=dispatch.facts.authority.agent_id,
                    token_endpoint_auth_method="none",
                    refresh_owner="daimon",
                    created_at=_at(1),
                    updated_at=_at(1),
                )
            )
    elif case == "saved-server":
        saved["mcp_servers"] = [
            {
                "type": "url",
                "name": "ordinary",
                "url": dispatch.registration.upstream_url,
            }
        ]
    elif case == "scoped-relay":
        saved["mcp_servers"] = [
            {
                "type": "url",
                "name": "new-scoped",
                "url": "https://app.example/mcp-identity/new-scoped",
            }
        ]
    else:
        settings = setup.request["settings"]
        restrictions = (
            {"denied": ["tools/read"]} if case == "deny" else {"effects": {"tools/read": "write"}}
        )
        changes["settings"] = settings.model_copy(
            update={
                "tool_safety": settings.tool_safety.model_validate(
                    {"enabled": False, **restrictions}
                ),
            }
        )
    setup.queue(saved=saved)
    await _refused(setup, api, "access", **changes)
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("case", ["run", "admin", "seals", "memory"])
async def test_read_requires_current_admission_seals_and_memory(api, read_setup, case):
    from .test_signed_evidence import _stored_change

    setup = read_setup
    room = setup.room
    session = copy.deepcopy(setup.effective)
    if case == "admin":
        await setup.change_origin(role=Role.ADMIN)
        await _stored_change(room, invoker_user_ids=[OTHER])
    elif case == "run":
        await _stored_change(room, agent_rules={"reader": {"runs_in": []}})
    elif case == "seals":
        await _stored_change(setup.room, channel_rules={GENERAL: {"readers": "inside"}})
    else:
        session["resources"][0]["access"] = "read_write"
    setup.queue(session=session)
    await _refused(setup, api, "access")
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("uncategorized", "uncategorized"),
        ("private", "access"),
        ("noninternal", "access"),
        ("space", "access"),
        ("missing-token", "unavailable"),
        ("missing-bot", "unavailable"),
        ("restricted", "access"),
        ("bad-policy", "invalid"),
    ],
)
async def test_read_translates_strict_evidence_refusals(api, read_setup, monkeypatch, case, reason):
    from .test_signed_evidence import _policy, _set_tool, _stored_change

    setup = read_setup
    room = setup.room
    await _dispatch(setup, api)
    if case == "uncategorized":
        setup.discord.channel(GENERAL)["parent_id"] = None
    elif case == "private":
        setup.discord.server.threads[0]["type"] = 12
    elif case == "noninternal":
        await _stored_change(room, internal_role_ids=[], team_role_ids=[])
    elif case == "space":
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id, attached=())
    elif case == "missing-token":
        setup.request["settings"].discord = None
        setup.request["discord"] = DiscordAdmission(setup.request["settings"], setup.sessions)
    elif case == "missing-bot":
        setup.discord.bot = {"id": "999", "bot": True}
    elif case == "restricted":
        await _set_tool(room, "tools/read", "deny")
    else:
        await _stored_change(room, agent_rules="unreadable")

    if case in {"uncategorized", "private", "missing-bot"}:
        await mark_material_change(setup.sessions, room.tenant_id)

    async def unexpected_poll(interval):
        pytest.fail(f"terminal refusal must not poll for {interval}")

    monkeypatch.setattr(api, "sleep", unexpected_poll)
    setup.queue()
    await _refused(setup, api, reason)
    assert await setup.stored() == (None, None)


async def test_live_discord_without_certification(api, read_setup):
    setup = read_setup
    await setup.room.gateway.rollback()
    await setup.room.write("DELETE FROM discord_signed_evidence WHERE tenant_id=:tenant")
    await setup.room.write(
        "UPDATE discord_audience_state SET fresh_until=NULL WHERE tenant_id=:tenant"
    )

    paths = []

    async def outside_reservation(request):
        assert not setup.checkouts, request.url.path
        paths.append(request.url.path.removeprefix("/api/v10"))

    setup.discord.before = outside_reservation
    with statements(setup.engine) as sql:
        dispatch = await _dispatch(setup, api)
    assert dispatch.document_bytes == _document_bytes(setup)
    assert dispatch.history == History((ROOM_KEY,), (), (THREAD_KEY,))
    assert await setup.stored() == (None, None)
    server = f"/guilds/{GUILD}"
    structure = [server, f"{server}/channels", f"{server}/threads/active"]
    assert paths[0] == "/users/@me"
    assert sorted(paths[1:4]) == structure
    assert paths[4] == f"{server}/members"
    assert sorted(paths[5:]) == structure
    assert_live_queries(sql, members=False)
    assert await setup.stored() == (None, None)


async def _live_evidence(setup, caller=None):
    from daimon.core.signed_evidence import signed_evidence_in

    live = await setup.discord.observe()
    assert isinstance(live, LiveGuild), live
    async with setup.room.snapshot() as reader:
        return await signed_evidence_in(
            reader, caller=caller or setup.room.caller, operation=OPERATION, live=live
        )


async def test_live_discord_next_request_sees_changed_permissions(api, read_setup):
    setup = read_setup
    first = await _dispatch(setup, api)
    assert first.document_bytes == _document_bytes(setup)
    setup.discord.server.roles[int(TEAM)] = 0
    await mark_material_change(setup.sessions, setup.room.tenant_id)
    setup.queue()
    await _refused(setup, api, "access")
    assert setup.discord.bot_reads == 2
    assert setup.discord.server.reads["members"] == 2
    assert first.document_bytes == _document_bytes(setup)


@pytest.mark.parametrize("change", ["join", "leave", "role", "stored-list-cleared"])
async def test_live_discord_does_not_read_the_stored_member_list(api, read_setup, change):
    from daimon.core.stores.workspace_members import clear_members

    from packages.adapters.discord.tests.audience_fakes import rest_member

    from .test_signed_evidence import NONVIEWER

    setup = read_setup
    server = setup.discord.server
    server.roles[710000000000000009] = 0
    if change == "join":
        server.members.append(rest_member(750000000000000003, 710000000000000009))
    elif change == "leave":
        server.members.remove(setup.discord.member(NONVIEWER))
    elif change == "role":
        setup.discord.member(NONVIEWER)["roles"] = ["710000000000000009"]
    else:
        async with setup.sessions.begin() as writer:
            await clear_members(writer, tenant_id=setup.room.tenant_id)
    with statements(setup.engine) as sql:
        dispatch = await _dispatch(setup, api)
    assert dispatch.document_bytes == _document_bytes(setup)
    assert "workspace_member" not in "\n".join(sql)
    assert setup.discord.server.reads["members"] == 1


async def test_live_discord_last_member_page_is_required(api, read_setup):
    from packages.adapters.discord.tests.audience_fakes import rest_member

    setup = read_setup
    server = setup.discord.server
    server.members.extend(
        rest_member(800000000000000000 + index, bot=True)
        for index in range(1000 - len(server.members))
    )
    cursors = []

    async def page(request):
        cursor = request.url.params["after"]
        cursors.append(cursor)
        if cursor != "0":
            return httpx.Response(403, content=b"upstream unavailable")
        return None

    server.hooks["members"] = page
    setup.queue()
    await _refused(setup, api, "unavailable")
    assert cursors == ["0", server.members[-1]["user"]["id"]]


async def test_live_discord_cancellation_releases_the_request(api, read_setup):
    setup = read_setup
    owner = asyncio.current_task()
    assert owner is not None
    scan = None
    finish = asyncio.Event()

    async def cancel(request):
        nonlocal scan
        assert not setup.checkouts
        scan = asyncio.current_task()
        owner.cancel()
        await finish.wait()

    setup.discord.server.hooks["members"] = cancel
    setup.queue()
    try:
        with pytest.raises(asyncio.CancelledError):
            await setup.read(api)
        assert not setup.checkouts
        assert setup.discord.server.reads == {"guild": 1, "channels": 1, "threads": 1, "members": 1}
        assert await setup.stored() == (None, None)
    finally:
        finish.set()
        if scan is not None:
            await scan


async def test_live_discord_admin_requires_current_guild_permissions(api, read_setup):
    from daimon.core.channel_visibility import DISCORD_MANAGE_GUILD

    from .test_signed_evidence import TEAM, _stored_change

    setup = read_setup
    await setup.change_origin(role=Role.ADMIN)
    await _stored_change(setup.room, invoker_user_ids=[OTHER])
    setup.discord.server.roles[int(TEAM)] |= DISCORD_MANAGE_GUILD
    dispatch = await _dispatch(setup, api)
    assert dispatch.document_bytes == _document_bytes(setup)
    setup.discord.server.roles[int(TEAM)] &= ~DISCORD_MANAGE_GUILD
    await mark_material_change(setup.sessions, setup.room.tenant_id)
    setup.queue()
    await _refused(setup, api, "access")


@pytest.mark.parametrize(
    ("primed", "created"),
    [(True, True), (True, False), (False, False)],
)
async def test_live_discord_looks_up_a_thread_missing_from_cache(api, read_setup, primed, created):
    setup = read_setup
    discord = setup.discord
    (thread,) = discord.server.threads
    discord.server.threads.clear()
    if primed:
        assert isinstance(await discord.observe(), LiveGuild)
    if created:
        discord.server.threads.append(thread)
    setup.queue()
    if created:
        decision = await setup.read(api)
        assert THREAD_KEY in decision.history.open_threads
    else:
        await _refused(setup, api, "access")
    assert discord.thread_reads == [THREAD]
    assert discord.server.reads["channels"] == 2


@pytest.mark.parametrize("change", ["invalidate", "newer-snapshot"])
async def test_shared_observation_is_confirmed_on_the_read_transaction(
    api, read_setup, monkeypatch, change
):
    from daimon.core.stores import discord_admission_kv

    setup = read_setup
    now = _at(3)

    async def clock(session):
        return now

    monkeypatch.setattr(discord_admission_kv, "database_now", clock)
    first = DiscordAdmission(setup.request["settings"], setup.sessions)
    second = DiscordAdmission(setup.request["settings"], setup.sessions)
    setup.request["discord"] = first
    cached = await setup.discord.observe(reader=first)
    assert isinstance(cached, LiveGuild)
    original = api.confirm_signed_evidence

    async def interleave(session, *, candidate):
        nonlocal now
        if change == "invalidate":
            # The gateway writes on a separate connection at the observation's
            # timestamp. An independent reader can publish a replacement afterward.
            await mark_material_change(setup.sessions, setup.room.tenant_id)
        now += timedelta(seconds=21)
        assert isinstance(await setup.discord.observe(reader=second), LiveGuild)
        return await original(session, candidate=candidate)

    monkeypatch.setattr(api, "confirm_signed_evidence", interleave)
    setup.queue()
    if change == "invalidate":
        await _refused(setup, api, "unavailable")
    else:
        decision = await setup.read(api)
        assert THREAD_KEY in decision.history.open_threads
    assert setup.discord.server.reads["channels"] == 4


@pytest.mark.parametrize("change", ["invalidate", "expire", "keep-at-60s"])
async def test_shared_observation_can_be_withdrawn_during_thread_lookup(
    api, read_setup, monkeypatch, change
):
    from daimon.core.stores import discord_admission_kv

    setup = read_setup
    discord = setup.discord
    now = _at(3)

    async def clock(session):
        return now

    monkeypatch.setattr(discord_admission_kv, "database_now", clock)
    reader = DiscordAdmission(setup.request["settings"], setup.sessions)
    setup.request["discord"] = reader
    thread = discord.server.threads.pop()
    assert isinstance(await discord.observe(reader=reader), LiveGuild)
    if change != "invalidate":
        now += timedelta(seconds=59)

        async def limited(request):
            return httpx.Response(429, json={"retry_after": 30})

        discord.server.hooks["channels"] = limited

    entered, finish = asyncio.Event(), asyncio.Event()

    async def lookup(request):
        if request.url.path == f"/api/v10/channels/{THREAD}":
            entered.set()
            await finish.wait()
            return httpx.Response(200, json=thread | {"guild_id": GUILD})
        return None

    discord.before = lookup
    setup.queue()
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        if change == "keep-at-60s":
            decision = tasks.create_task(setup.read(api))
        else:
            tasks.create_task(_refused(setup, api, "unavailable"))
        await entered.wait()
        try:
            if change == "invalidate":
                await mark_material_change(setup.sessions, setup.room.tenant_id)
            else:
                now += timedelta(seconds=2 if change == "expire" else 1)
        finally:
            finish.set()
    if change == "keep-at-60s":
        assert THREAD_KEY in decision.result().history.open_threads
    assert discord.thread_reads == [THREAD]
    assert discord.server.reads["channels"] == (2 if change == "invalidate" else 3)


async def test_live_discord_reparented_thread_requires_actual_parent(read_setup):
    from daimon.core.signed_evidence import EvidenceCandidate, EvidenceRefused

    setup = read_setup
    discord = setup.discord
    discord.channel(SMALL)["permission_overwrites"] = []
    (thread,) = discord.server.threads
    assert thread["id"] == THREAD
    thread["parent_id"] = SMALL

    actual = await _live_evidence(setup, replace(setup.room.caller, room_id=SMALL))
    assert isinstance(actual, EvidenceCandidate), actual
    assert actual.facts.parent_id == SMALL
    assert await _live_evidence(setup) == EvidenceRefused("not_public")


async def test_live_discord_asker_must_see_the_room(read_setup):
    from daimon.core.signed_evidence import EvidenceCandidate, EvidenceRefused

    from .test_signed_evidence import ASKER, TEAM, VR

    setup = read_setup
    assert isinstance(await _live_evidence(setup), EvidenceCandidate)
    setup.discord.channel(GENERAL)["permission_overwrites"].append(
        {"id": ASKER, "type": 1, "allow": "0", "deny": str(VR)}
    )
    assert TEAM in setup.discord.member(ASKER)["roles"], "still a member of the Space"
    await mark_material_change(setup.sessions, setup.room.tenant_id)
    assert await _live_evidence(setup) == EvidenceRefused("not_internal")


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("features", "unavailable"),
        ("flags", "unavailable"),
        ("duplicate", "unavailable"),
        ("absent-thread", "access"),
        ("parent", "access"),
        ("outsider", "access"),
        ("bot", "access"),
        ("wrong-bot", "access"),
        ("bits", "unavailable"),
        ("category", "uncategorized"),
        ("preview", "access"),
    ],
)
async def test_live_discord_validates_the_actual_audience(api, read_setup, fault, reason):
    from .test_signed_evidence import BOT, NONVIEWER, SECOND_BOT, TEAM, VR

    setup = read_setup
    discord = setup.discord
    server = discord.server
    if fault in ("features", "preview"):

        async def guild(request):
            body = server.payload("guild", {})
            if fault == "features":
                del body["features"]
            else:
                body["features"] = ["PREVIEW_ENABLED"]
            return httpx.Response(200, json=body)

        server.hooks["guild"] = guild
    elif fault == "flags":
        discord.channel(GENERAL)["flags"] = 1 << 17
    elif fault == "duplicate":
        discord.member(OTHER)["roles"].append(TEAM)
    elif fault == "absent-thread":
        server.threads.clear()
    elif fault == "parent":
        server.threads[0]["parent_id"] = SMALL
    elif fault == "outsider":
        discord.channel(GENERAL)["permission_overwrites"].append(
            {"id": NONVIEWER, "type": 1, "allow": str(VR), "deny": "0"}
        )
    elif fault == "bot":
        discord.channel(GENERAL)["permission_overwrites"].append(
            {"id": BOT, "type": 1, "allow": "0", "deny": str(VR)}
        )
    elif fault == "wrong-bot":
        discord.bot["id"] = SECOND_BOT
    elif fault == "bits":
        server.roles[int(TEAM)] = 1 << 63
    else:
        discord.channel(GENERAL)["parent_id"] = None
    setup.queue()
    with statements(setup.engine) as sql:
        await _refused(setup, api, reason)
    assert discord.bot_reads == 1
    assert "discord_signed_evidence" not in "\n".join(sql)
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    ("status", "code", "reason"),
    [
        (403, 50001, "access"),
        (403, 50013, "access"),
        (404, 10003, "access"),
        (404, 10004, "access"),
        (404, 10007, "access"),
        (403, None, "unavailable"),
        (404, None, "unavailable"),
        (403, "50001", "unavailable"),
        (403, 10003, "unavailable"),
        (404, 50013, "unavailable"),
        (401, 50001, "unavailable"),
        (404, 10003.0, "unavailable"),
    ],
)
async def test_live_discord_denial_requires_status_and_code(api, read_setup, status, code, reason):
    setup = read_setup

    async def denied(request):
        body = {} if code is None else {"code": code}
        return httpx.Response(status, json=body)

    setup.discord.server.hooks["channels"] = denied
    setup.queue()
    await _refused(setup, api, reason)
    assert setup.discord.server.reads["channels"] == 1
    assert await setup.stored() == (None, None)


DECLARATION_SKEW = {
    "add-agent": "agents",
    "remove-agent": "agents",  # ignored: this agent keeps its access
    "add-tool": "door.tools",
    "remove-tool": "door.tools",
    "card-words": "door.cards",
    "undo-mark": "door.cannot_undo",
    "upstream-url": "url",
    "issuer": "issuer",
}

REFUSED_SKEW_FIELDS = {
    "name": {"name": "other", "audience": "other"},
    "workspaces": {"workspaces": ["slack:other"]},
    "channel_scoped": {"channel_scoped": True},
}
INVALID_SKEW_FIELDS = {
    "auth": {"auth": "bearer", "issuer": "", "audience": ""},
    "audience": {"audience": "other"},
    "requester_meta": {"requester_meta": True},
    "wake_tools": {"wake_tools": ["read"], "requester_meta": True},
    "agent_chat_requester": {"agent_chat_requester": True, "requester_meta": True},
    "connection": {"connection": True},
    "answers_per_person": {"answers_per_person": False},
}
READ_COMPATIBLE_FIELDS = {
    "ca_certificate",
    "door.erasure",
    "door.from_apps",
    "door.personal_claims",
    "door.private_answers",
    "door.step_tools",
    "door.titles",
}


def test_declaration_skew_accounts_for_every_field():
    groups = [
        set(DECLARATION_SKEW.values()),
        set(REFUSED_SKEW_FIELDS),
        set(INVALID_SKEW_FIELDS),
        READ_COMPATIBLE_FIELDS,
    ]
    fields = set.union(*groups)
    assert len(fields) == sum(map(len, groups))
    assert {field.partition(".")[0] for field in fields} == DoorServer.model_fields.keys()
    assert {
        field.removeprefix("door.") for field in fields if field.startswith("door.")
    } == DoorSettings.model_fields.keys()


@pytest.mark.parametrize("field", INVALID_SKEW_FIELDS)
def test_invalid_skew_is_rejected_by_declaration_validation(field):
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="invalid door"):
        McpIdentitySettings(
            servers=[
                {
                    "name": "tools",
                    "audience": "tools",
                    "issuer": "example",
                    "url": "https://receiver.example/mcp",
                    "agents": ["reader"],
                    "workspaces": [f"discord:{GUILD}"],
                    "channel_scoped": False,
                    "door": {"tools": [["read", "read"]]},
                }
                | INVALID_SKEW_FIELDS[field]
            ]
        )


def changed_declaration(settings, **updates):
    (server,) = settings.mcp_identity.doors
    return settings.model_copy(
        update={
            "mcp_identity": McpIdentitySettings(
                servers=[server.model_dump(mode="json") | updates],
                signing_key=settings.mcp_identity.signing_key,
            )
        }
    )


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("field", REFUSED_SKEW_FIELDS)
async def test_room_read_refuses_binding_skew(api, read_setup, field):
    settings = changed_declaration(read_setup.request["settings"], **REFUSED_SKEW_FIELDS[field])
    candidates = eligible_door_registrations(settings)
    registration = next(
        (item for item in candidates if item.name == "tools"), read_setup.request["registration"]
    )
    await _refused(read_setup, api, "access", settings=settings, registration=registration)


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("field", sorted(READ_COMPATIBLE_FIELDS))
async def test_room_read_survives_other_declaration_changes(api, read_setup, field):
    settings = read_setup.request["settings"]
    (server,) = settings.mcp_identity.doors
    if field == "ca_certificate":
        from .test_erasure_fanout import _public_ca

        ca, _ = _public_ca()
        settings = changed_declaration(settings, ca_certificate=ca)
    else:
        value = {
            "door.from_apps": {"revise": "everyday"},
            "door.step_tools": {
                "finish": {
                    "kind": "write",
                    "description": "Sum up.",
                    "input_schema": {"type": "object"},
                }
            },
            "door.titles": {"read": "Read a record"},
        }.get(field, True)
        door = server.door.model_dump(mode="json") | {field.removeprefix("door."): value}
        settings = changed_declaration(settings, door=door)
    (registration,) = eligible_door_registrations(settings)
    assert (
        await _dispatch(read_setup, api, settings=settings, registration=registration)
    ).tool == "read"


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("case", ["first", "middle", "reordered", "write-becomes-read"])
async def test_room_read_uses_the_installed_tools_still_declared(api, read_setup, case):
    settings = read_setup.request["settings"]
    (server,) = settings.mcp_identity.doors
    door = server.door.model_dump(mode="json")
    removed = None
    if case == "reordered":
        door["tools"].reverse()
    elif case == "write-becomes-read":
        door["tools"][-1] = ["revise", "read"]
        door["cards"].pop("revise")
    else:
        removed, _ = door["tools"].pop(0 if case == "first" else 1)
    settings = changed_declaration(settings, door=door)
    (registration,) = eligible_door_registrations(settings)
    options = {"settings": settings, "registration": registration}
    if removed is not None:
        await _refused(read_setup, api, "access", tool_name=removed, **options)
    survivor = {"first": "summary", "write-becomes-read": "revise"}.get(case, "read")
    assert (await _dispatch(read_setup, api, tool_name=survivor, **options)).tool == survivor


@pytest.mark.parametrize("read_setup", [True], indirect=True)
async def test_rolling_back_an_added_tool_keeps_the_same_thread_working(api, read_setup):
    original = read_setup.request["settings"]
    expanded = skewed_declaration(original, "add-tool")
    (registration,) = eligible_door_registrations(expanded)
    options = {"settings": expanded, "registration": registration}
    first = await _dispatch(read_setup, api)
    assert (await _dispatch(read_setup, api, **options)).tool == "read"
    # The relay can roll back while the provider still advertises the expanded toolset.
    configs = read_setup.effective["agent"]["tools"][0]["configs"]
    configs.append(configs[0] | {"name": "extra"})
    assert (await _dispatch(read_setup, api, tool_name="extra", **options)).tool == "extra"
    await _refused(read_setup, api, "access", tool_name="extra")
    last = await _dispatch(read_setup, api)
    assert last.tool == first.tool == "read"
    assert last.pin.execution.slot == first.pin.execution.slot


def skewed_declaration(settings, case):
    (server,) = settings.mcp_identity.doors
    data = server.model_dump(mode="json")
    if case == "add-agent":
        data["agents"].append("another")
    elif case == "remove-agent":
        data["agents"] = ["another"]
    elif case == "add-tool":
        data["door"]["tools"].append(["extra", "read"])
    elif case == "remove-tool":
        data["door"]["tools"].remove(["summary", "read"])
    elif case == "card-words":
        data["door"]["cards"]["revise"]["question"] = "Save this edit?"
    elif case == "undo-mark":
        data["door"]["cannot_undo"] = ["revise"]
    elif case == "upstream-url":
        data["url"] = "https://new-receiver.example/mcp"
    elif case == "issuer":
        data["issuer"] = "new-issuer"
    else:
        raise AssertionError(case)
    return settings.model_copy(
        update={
            "mcp_identity": McpIdentitySettings(
                servers=[data], signing_key=settings.mcp_identity.signing_key
            )
        }
    )


def skewed_read(setup, case):
    settings = skewed_declaration(setup.request["settings"], case)
    (registration,) = eligible_door_registrations(settings)
    assert registration.digest != setup.snapshot.declared_receivers[0].digest
    return {"settings": settings, "registration": registration}


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("case", DECLARATION_SKEW)
async def test_room_read_follows_the_live_declaration(api, read_setup, case):
    options = skewed_read(read_setup, case)
    assert (await _dispatch(read_setup, api, **options)).phase == "dispatch"


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize("case", DECLARATION_SKEW)
async def test_private_read_follows_the_live_declaration(api, read_setup, case, monkeypatch):
    from daimon.core import door_routine

    monkeypatch.setattr(door_routine, "database_clock", read_setup.clock.read)
    options = skewed_read(read_setup, case)
    dispatch = await _dispatch(read_setup, api, **options)
    assert dispatch.tool == "read" and dispatch.document.place.kind == "private"


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize("case", DECLARATION_SKEW)
async def test_room_routine_read_follows_the_live_declaration(api, read_setup, case, monkeypatch):
    from daimon.core import door_routine
    from daimon.core.routine_approval import revision_now
    from daimon.core.stores.routines import create_routine
    from daimon.testing.builders import new_routine_execution

    setup = read_setup
    monkeypatch.setattr(door_routine, "database_clock", setup.clock.read)
    async with setup.sessions.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=setup.room.tenant_id,
            created_by_user_id=ASKER,
            agent_id=AGENT,
            agent_name="reader",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Summarize",
            destination_kind="channel",
            destination_id=GENERAL,
            channel_id=GENERAL,
        )
        execution = await new_routine_execution(
            db,
            tenant_id=routine.tenant_id,
            routine_id=routine.id,
            expires_at=_at(90),
            revision=await revision_now(db, routine),
        )
    credential = replace(setup.issued.credential, routine_execution=(routine.id, execution))
    options = skewed_read(setup, case) | {"token": credential}
    setup.queue(agent_only=True)
    dispatch = await setup.read(api, **options)
    assert dispatch.tool == "read" and dispatch.document.place.room == GENERAL


@pytest.mark.parametrize("denied", [False, True], ids=["readiness-budget", "already-denied"])
async def test_read_wait_preserves_the_original_budget_and_pin(
    api, read_setup, monkeypatch, denied
):
    setup = read_setup
    identify = AsyncMock(wraps=api.identify_read)
    monkeypatch.setattr(api, "identify_read", identify)
    monkeypatch.setattr(
        api, "signed_evidence_in", AsyncMock(return_value=api.EvidenceRefused("synchronizing"))
    )
    loop = asyncio.get_running_loop()
    now = 100.0
    intervals = []
    monkeypatch.setattr(loop, "time", lambda: now)

    async def provider_time(request):
        nonlocal now
        assert not setup.checkouts
        if request.url.path == SESSION_PATH:
            now += 9.5

    async def poll(interval):
        nonlocal now
        assert not setup.checkouts
        intervals.append(interval)
        now += interval

    setup.interleave = provider_time
    monkeypatch.setattr(api, "sleep", poll)
    setup.queue()
    if denied:
        settings = setup.request["settings"]
        settings = settings.model_copy(
            update={
                "tool_safety": settings.tool_safety.model_validate({"denied": ["tools/read"]}),
            }
        )
        await _refused(setup, api, "access", settings=settings)
        assert not intervals
        assert now == 109.5
    else:
        setup.queue()
        await _refused(setup, api, "unavailable")
        assert intervals == [0.5]
        assert now == 119.5
    identify.assert_awaited_once()


@pytest.mark.parametrize(
    ("limit", "expected"),
    [
        ("readiness", 120.0),
        ("credential", 100.000001),
        ("origin", 111.0),
        ("lease", 109.0),
    ],
)
async def test_read_returns_only_the_remaining_authority(
    api, read_setup, monkeypatch, limit, expected
):
    setup = read_setup
    if limit == "credential":
        await _replace_read_credential(setup, minted_at=_at(4) - CHAT_TOKEN_TTL)
        await setup.clock.set(_at(4) - timedelta(microseconds=1))
    elif limit == "origin":
        await setup.change_origin(expires_at=_at(14))
    elif limit == "lease":
        lease = setup.lease.model_copy(update={"expires_at": _at(42)})
        async with setup.sessions.begin() as writer:
            await writer.execute(update(ThreadLease).values(active=lease.model_dump(mode="json")))

    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    if limit == "readiness":

        async def take_one_second(request):
            nonlocal now
            if request.url.path == SESSION_PATH:
                now = 102.0

        setup.interleave = take_one_second

    setup.queue()
    assert (await setup.read(api)).deadline == expected


@pytest.mark.parametrize(
    ("failure_type", "propagate"),
    [
        pytest.param(ConnectionRefusedError, False, id="refused"),
        pytest.param(
            asyncpg.TargetServerAttributeNotMatched,
            False,
            id="no-primary",
        ),
        pytest.param(TimeoutError, False, id="early-timeout"),
        pytest.param(
            lambda _message: OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed "
                "('::1', 5432, 0, 0), "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed "
                "('127.0.0.1', 5432)"
            ),
            False,
            id="combined-refusal",
        ),
        pytest.param(
            lambda _message: OSError(
                "Multiple exceptions: "
                f"[Errno {errno.ENETUNREACH}] Network is unreachable, "
                f"[Errno {errno.ECONNREFUSED}] Connect call failed ('192.0.2.1', 5432)"
            ),
            False,
            id="mixed-network",
        ),
        pytest.param(PermissionError, False, id="permission"),
        pytest.param(FileNotFoundError, False, id="missing-file"),
        pytest.param(ssl.SSLCertVerificationError, False, id="certificate"),
        pytest.param(OSError, False, id="opaque"),
        pytest.param(asyncpg.InterfaceError, False, id="interface"),
        pytest.param(
            lambda message: ExceptionGroup(
                message,
                [
                    OSError(errno.ENETUNREACH, message),
                    ConnectionRefusedError(errno.ECONNREFUSED, message),
                ],
            ),
            False,
            id="mixed-structured",
        ),
        pytest.param(exc.ArgumentError, True, id="argument"),
        pytest.param(exc.CompileError, True, id="compile"),
        pytest.param(exc.InvalidRequestError, True, id="invalid-request"),
        pytest.param(exc.MissingGreenlet, True, id="greenlet"),
        pytest.param(asyncio.CancelledError, True, id="cancel"),
        pytest.param(RuntimeError, True, id="programming-error"),
    ],
)
async def test_read_checkout_failure(
    api,
    read_setup,
    db_preflight,
    db_schema,
    monkeypatch,
    failure_type,
    propagate,
):
    setup = read_setup
    requests = list(setup.script.requests)
    failure = failure_type("injected checkout failure")
    attempts = 0

    async def connect(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts != 1:
            pytest.fail("database failure must not retry checkout")
        raise failure

    async def unexpected_poll(interval):
        pytest.fail(f"database failure must not poll for {interval}")

    monkeypatch.setattr(api, "sleep", unexpected_poll)

    engine = build_test_engine(db_preflight.url, db_schema, poolclass=NullPool)
    _connecting(engine, connect)
    sessions = async_sessionmaker(engine)

    try:
        with monkeypatch.context() as frozen:
            frozen.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
            assert api.FACTS_WAIT_S > 0
            with statements(engine) as sql:
                if propagate:
                    with pytest.raises(type(failure)) as caught:
                        await api.decide_read(sessions, **setup.request)
                    assert caught.value is failure
                else:
                    with pytest.raises(api.ReadRefused) as refused:
                        await api.decide_read(sessions, **setup.request)
                    assert refused.value.reason == "unavailable"
                    assert str(refused.value) == "unavailable"
            assert not sql
    finally:
        await engine.dispose()

    assert attempts == 1
    assert setup.script.requests == requests
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    "boundary",
    [
        "signed_evidence_in",
        "door_connections",
        "confirm_door_token_in",
        "confirm_signed_evidence",
    ],
)
@pytest.mark.parametrize(
    "failure_type",
    [ConnectionRefusedError, TimeoutError, asyncpg.TargetServerAttributeNotMatched],
    ids=["refused", "early-timeout", "no-primary"],
)
async def test_read_refuses_database_failure_under_lock(
    api, read_setup, monkeypatch, boundary, failure_type
):
    setup = read_setup
    requests = len(setup.script.requests)
    error = failure_type("synthetic-private-input")
    failure = AsyncMock(side_effect=error)

    async def unexpected_poll(interval):
        pytest.fail(f"database failure must not poll for {interval}")

    setup.queue()
    with monkeypatch.context() as patch:
        patch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
        patch.setattr(api, boundary, failure)
        patch.setattr(api, "sleep", unexpected_poll)
        with capture_logs() as logs:
            await _refused(setup, api, "unavailable")

    failure.assert_awaited_once()
    assert [entry for entry in logs if entry["event"] == "door_decision.database_unavailable"] == [
        {
            "event": "door_decision.database_unavailable",
            "log_level": "warning",
            "error_type": failure_type.__qualname__,
        }
    ]
    assert "synthetic-private-input" not in repr(logs)
    assert len(setup.script.requests) == requests + 2
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("site", ["roles", "spaces"])
async def test_read_refuses_certificate_failure(api, read_setup, monkeypatch, site):
    setup = read_setup
    requests = len(setup.script.requests)

    async def no_wait(delay):
        pytest.fail(f"unexpected poll: {delay}")

    setup.queue()
    with monkeypatch.context() as patch:
        patch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
        patch.setattr(api, "sleep", no_wait)
        _, assert_injected = inject_certificate_failure(patch, site, setup.room.tenant_id)
        with capture_logs() as logs:
            await _refused(setup, api, "unavailable")
        assert_injected()

    assert [entry for entry in logs if entry["event"] == "door_decision.database_unavailable"] == [
        {
            "event": "door_decision.database_unavailable",
            "log_level": "warning",
            "error_type": "SSLCertVerificationError",
        }
    ]
    assert "/private/ca.pem" not in repr(logs)
    assert "192.0.2.1" not in repr(logs)
    assert len(setup.script.requests) == requests + 2
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("lock", ["policy", "origin"])
async def test_read_lock_query_timeout_is_terminal(api, read_setup, monkeypatch, lock):
    from daimon.core import session_fence_retry

    setup = read_setup
    requests = len(setup.script.requests)
    execute = AsyncSession.execute
    attempts = []
    failure = TimeoutError("driver command timeout")

    async def fail_query(db, statement, params=None, *args, **kwargs):
        key = params.get("key") if isinstance(params, dict) else None
        if "pg_try_advisory_xact_lock_shared" in str(statement) and isinstance(key, str):
            if key.startswith("policy_writes:"):
                actual = "policy"
            elif key.startswith("turn-origin-session:"):
                actual = "origin"
            else:
                actual = None

            if actual is not None:
                attempts.append(actual)
                if actual == lock:
                    assert attempts.count(lock) == 1
                    raise failure

        return await execute(db, statement, params, *args, **kwargs)

    async def no_wait(delay):
        pytest.fail(f"unexpected retry or poll: {delay}")

    setup.queue()
    with monkeypatch.context() as patch:
        patch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
        patch.setattr(AsyncSession, "execute", fail_query)
        patch.setattr(api, "sleep", no_wait)
        patch.setattr(
            session_fence_retry,
            "asyncio",
            SimpleNamespace(
                get_running_loop=asyncio.get_running_loop,
                timeout_at=asyncio.timeout_at,
                sleep=no_wait,
            ),
        )
        await _refused(setup, api, "unavailable")

    assert attempts == (["policy"] if lock == "policy" else ["policy", "origin"])
    assert len(setup.script.requests) == requests + 2
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("boundary", ["provider", "evidence", "credential"])
@pytest.mark.parametrize("cancel", [True, False], ids=["cancel", "failure"])
async def test_read_propagates_failure_and_task_cancellation(
    api,
    read_setup,
    monkeypatch,
    boundary,
    cancel,
):
    setup = read_setup
    entered = asyncio.Event()
    error = RuntimeError("injected programming failure")

    async def interrupt(*args, **kwargs):
        entered.set()
        if cancel:
            await asyncio.Future()
        raise error

    if boundary == "provider":
        monkeypatch.setattr(api, "retrieve_agent", interrupt)
    else:
        setup.queue()
        monkeypatch.setattr(
            api,
            {
                "evidence": "signed_evidence_in",
                "credential": "confirm_door_token_in",
            }[boundary],
            interrupt,
        )
    if cancel:
        task = asyncio.create_task(setup.read(api))
        reached = asyncio.create_task(entered.wait())
        try:
            await asyncio.wait({task, reached}, return_when=asyncio.FIRST_COMPLETED)
            if task.done():
                await task
                pytest.fail("the decision returned before the interruption")
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            reached.cancel()
    else:
        with pytest.raises(RuntimeError) as failure:
            await setup.read(api)
        assert failure.value is error
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("owner", "unavailable"),
        ("role", "unavailable"),
        ("overwrite", "unavailable"),
        ("category", "unavailable"),
        ("channel-type", "unavailable"),
        ("preview", "unavailable"),
        ("parent-gone", "access"),
        ("thread-moved", "unavailable"),
        ("client-name-lost", "unavailable"),
        ("client-name-gained", "unavailable"),
        ("thread-gone", "access"),
        ("malformed-before", "unavailable"),
        ("malformed-after", "unavailable"),
        ("coded", "access"),
        ("uncoded", "unavailable"),
        ("channel-added", None),
        ("channel-gone", None),
        ("unrelated", None),
    ],
)
async def test_live_discord_structure_changes_during_the_member_read(
    api, read_setup, change, reason
):
    """A permission change ends where the read would be allowed, so only the disagreement
    with the first structure read can refuse it."""
    from daimon.core.channel_visibility import DISCORD_MANAGE_GUILD

    from packages.adapters.discord.tests.audience_fakes import rest_member

    from .test_signed_evidence import BOT, TEAM, VR

    setup = read_setup
    discord = setup.discord
    server = discord.server
    general, small = discord.channel(GENERAL), discord.channel(SMALL)
    (thread,) = server.threads

    async def preview(request):
        body = server.payload("guild", {}) | {"features": ["PREVIEW_ENABLED"]}
        return httpx.Response(200, json=body)

    async def refused(request):
        body = {"code": 50001} if change == "coded" else {"message": "offline"}
        return httpx.Response(403, json=body)

    async def join(request):
        server.members.append(rest_member(750000000000000003))

    async def alter(request):
        if change == "owner":
            server.owner_id = int(OWNER)
        elif change == "role":
            server.roles[int(TEAM)] &= ~DISCORD_MANAGE_GUILD
        elif change == "overwrite":
            general["permission_overwrites"].pop()
        elif change == "category":
            general["parent_id"] = CATEGORY
        elif change == "channel-type":
            small["type"] = 0
        elif change == "preview":
            del server.hooks["guild"]
        elif change == "channel-added":
            server.channels.append(small)
        elif change == "channel-gone":
            server.channels.remove(small)
        elif change == "parent-gone":
            server.channels.remove(general)
            server.threads.clear()
        elif change == "thread-moved":
            thread["parent_id"] = GENERAL
        elif change == "client-name-lost":
            general["name"] = "support"
        elif change == "client-name-gained":
            general["name"] = "client-support"
        elif change == "thread-gone":
            server.threads.clear()
        elif change == "malformed-before":
            del general["flags"]
        elif change == "malformed-after":
            general["flags"] = 1 << 17
        elif change in ("coded", "uncoded"):
            server.hooks["channels"] = refused
        else:
            general.update(name="renamed", topic="new", last_message_id="99")
            thread.update(name="client-notes", last_message_id="99", message_count=200)
            server.threads[:] = [thread, thread | {"id": "750000000000000002"}]
            assert len(small["permission_overwrites"]) > 1
            small["permission_overwrites"].reverse()
            server.hooks["guild"] = join

    if change == "owner":
        server.owner_id = int(OTHER)
    elif change == "role":
        server.roles[int(TEAM)] |= DISCORD_MANAGE_GUILD
    elif change == "overwrite":
        general["permission_overwrites"].append(
            {"id": BOT, "type": 1, "allow": "0", "deny": str(VR)}
        )
    elif change == "category":
        general["parent_id"] = None
    elif change == "channel-type":
        small["type"] = 5
    elif change == "preview":
        server.hooks["guild"] = preview
    elif change == "channel-added":
        server.channels.remove(small)
    elif change == "thread-moved":
        thread["parent_id"] = SMALL
    elif change == "client-name-lost":
        general["name"] = "client-support"
    elif change == "malformed-before":
        general["flags"] = 1 << 17
    elif change == "unrelated":
        server.threads.append(thread | {"id": "750000000000000001"})
    server.hooks["members"] = alter

    setup.queue()
    if reason is None:
        assert (await setup.read(api)).document is not None
    else:
        await _refused(setup, api, reason)
    assert server.reads["channels"] == 2
    assert server.reads["members"] == 1
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("excluded", [GENERAL, THREAD], ids=["parent", "thread"])
async def test_live_discord_excluded_destination(read_setup, excluded):
    from daimon.core.signed_evidence import EvidenceRefused

    from .test_signed_evidence import _policy, _stored_change

    setup = read_setup
    if excluded == GENERAL:
        async with setup.sessions.begin() as writer:
            await _policy(writer, setup.room.tenant_id, (SMALL,), excluded_room_ids=[GENERAL])
    else:
        await _stored_change(setup.room, excluded_room_ids=[THREAD])
    assert await _live_evidence(setup) == EvidenceRefused("policy_denied")


async def test_live_discord_bot_must_read_a_parent_outside_history(read_setup):
    from daimon.core.channel_visibility import DISCORD_VIEW_CHANNEL
    from daimon.core.signed_evidence import EvidenceCandidate, EvidenceRefused

    from .test_signed_evidence import BOT, VR

    setup = read_setup
    overwrites = setup.discord.channel(GENERAL)["permission_overwrites"]
    overwrites.append(
        {
            "id": OTHER,
            "type": 1,
            "allow": str(DISCORD_VIEW_CHANNEL),
            "deny": str(VR ^ DISCORD_VIEW_CHANNEL),
        }
    )
    allowed = await _live_evidence(setup)
    assert isinstance(allowed, EvidenceCandidate), allowed
    assert ROOM_KEY not in allowed.facts.history.rooms
    overwrites.append({"id": BOT, "type": 1, "allow": "0", "deny": str(VR)})
    await mark_material_change(setup.sessions, setup.room.tenant_id)
    assert await _live_evidence(setup) == EvidenceRefused("policy_denied")


def _held_member_read(discord):
    entered, release, scans = asyncio.Event(), asyncio.Event(), []

    async def hold(request):
        scans.append(asyncio.current_task())
        entered.set()
        await release.wait()

    discord.server.hooks["members"] = hold
    return entered, release, scans


async def test_live_discord_concurrent_requests_share_one_scan(read_setup):
    discord = read_setup.discord
    now = asyncio.get_running_loop().time()
    entered, release, _ = _held_member_read(discord)
    first = asyncio.create_task(discord.observe())
    waiting = []
    try:
        async with asyncio.timeout(3):
            await entered.wait()
            waiting = [asyncio.create_task(discord.observe(ready_by=now + 4 + n)) for n in range(5)]
            assert await discord.observe(ready_by=now) == "unavailable"
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)
            release.set()
            results = await asyncio.gather(*waiting)
    finally:
        for task in (first, *waiting):
            task.cancel()
        await asyncio.gather(first, *waiting, return_exceptions=True)

    assert first.cancelled()
    assert all(isinstance(result, LiveGuild) for result in results)
    assert [result.ready_by for result in results] == [now + 4 + n for n in range(5)]
    assert discord.server.reads == {"guild": 2, "channels": 2, "threads": 2, "members": 1}

    assert isinstance(await discord.observe(), LiveGuild)
    assert discord.server.reads["members"] == 1, "a fresh scan is shared"


@pytest.mark.parametrize("failed", [False, True], ids=["complete", "failed"])
async def test_live_discord_finished_scan_serves_late_arrivals_under_shared_rules(
    read_setup, failed
):
    """A late request uses the committed snapshot or the failed scan's cooldown."""
    discord = read_setup.discord
    entered, release, scans = _held_member_read(discord)
    first = asyncio.create_task(discord.observe())
    late = []

    def arrive(scan):
        discord.server.hooks.clear()
        loop = asyncio.get_running_loop()  # Python 3.12 takes `eager_start` only with it
        late.append(asyncio.Task(discord.observe(), loop=loop, eager_start=True))

    async with asyncio.timeout(3):
        await entered.wait()
        scans[0].add_done_callback(arrive)
        if failed:

            async def refuse(request):
                return httpx.Response(403, json={"code": 50013})

            discord.server.hooks["channels"] = refuse
        release.set()
        result = await first
        assert (result == "bot_refused") if failed else isinstance(result, LiveGuild)
        following = await late[0]
        assert (following == "unavailable") if failed else isinstance(following, LiveGuild)
    assert discord.server.reads["members"] == 1


async def test_live_discord_late_scan_is_logged_once(api, read_setup, monkeypatch):
    setup = read_setup
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)

    async def provider(request):
        nonlocal now
        now += 1

    scans = []

    async def hang(request):
        nonlocal now
        now = 120.0
        scans.append(asyncio.current_task())
        await asyncio.Event().wait()

    setup.interleave = provider
    setup.discord.server.hooks["members"] = hang
    setup.queue()
    with capture_logs() as logs:
        await _refused(setup, api, "unavailable")
        await asyncio.wait(scans)
    assert scan_failures(logs) == [("unavailable", "deadline")]


async def test_live_discord_last_request_leaving_keeps_the_claimed_scan(read_setup):
    discord = read_setup.discord
    entered, release, scans = _held_member_read(discord)
    waiting = [asyncio.create_task(discord.observe()) for _ in range(2)]
    async with asyncio.timeout(3):
        try:
            await entered.wait()
            for task in waiting:
                task.cancel()
            await asyncio.gather(*waiting, return_exceptions=True)
            assert not scans[0].done()
        finally:
            release.set()
            await asyncio.gather(*waiting, *scans, return_exceptions=True)

    assert isinstance(await discord.observe(), LiveGuild)
    assert discord.server.reads == {"guild": 2, "channels": 2, "threads": 2, "members": 1}


async def test_live_discord_request_after_waiters_leave_joins_the_claimed_scan(read_setup):
    discord = read_setup.discord
    entered, release, scans = _held_member_read(discord)
    first = asyncio.create_task(discord.observe())
    second = None
    async with asyncio.timeout(3):
        try:
            await entered.wait()
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)
            second = asyncio.create_task(discord.observe())
            await asyncio.sleep(0)
            release.set()
            assert isinstance(await second, LiveGuild)
        finally:
            release.set()
            await asyncio.gather(first, *scans, return_exceptions=True)
    assert discord.server.reads["members"] == 1


@pytest.mark.parametrize(
    ("case", "outcome", "reason"),
    [
        ("coded", "bot_refused", "http_403"),
        ("changed", "unavailable", "structure_changed"),
        ("uncoded", "unavailable", "http_403"),
        ("complete", None, None),
    ],
)
async def test_live_discord_failed_scan_is_logged_once(read_setup, case, outcome, reason):
    discord = read_setup.discord

    async def alter(request):
        if case == "coded":
            return httpx.Response(403, json={"code": 50013, "message": "private body"})
        if case == "uncoded":
            return httpx.Response(403, json={"message": "private body"})
        if case == "changed":
            discord.server.owner_id = int(OTHER)

    discord.server.hooks["members"] = alter
    with capture_logs() as logs:
        results = await asyncio.gather(*(discord.observe() for _ in range(2)))
    if outcome is None:
        assert all(isinstance(result, LiveGuild) for result in results)
        assert logs == []
    else:
        assert results == [outcome] * 2
        assert logs == [
            {
                "event": "discord.admission.scan_failed",
                "log_level": "warning",
                "guild_id": GUILD,
                "outcome": outcome,
                "reason": reason,
            }
        ]


async def test_live_discord_rate_limit_is_kept_for_its_server_only(read_setup, monkeypatch):
    from datetime import UTC, datetime

    discord = read_setup.discord
    other = discord.another_server()
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)

    async def db_now(session):
        return datetime.fromtimestamp(now, UTC)

    discord.reader = DiscordAdmission(
        read_setup.request["settings"], read_setup.sessions, db_now=db_now
    )

    async def limited(request):
        body = {"retry_after": 30, "global": False}
        return httpx.Response(429, json=body, headers={"X-RateLimit-Scope": "user"})

    discord.server.hooks["members"] = limited
    assert await discord.observe(ready_by=now + 10) == "unavailable"
    discord.server.hooks.clear()
    assert await discord.observe(ready_by=now + 10) == "unavailable"
    assert discord.server.reads["members"] == 1
    result = await discord.observe(str(other.guild_id), ready_by=now + 10)
    assert isinstance(result, LiveGuild)
    assert result.raw.guild_id == str(other.guild_id)
    now += 30
    assert isinstance(await discord.observe(ready_by=now + 10), LiveGuild)


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    ("stored", "read"),
    [
        ({"channel_rules": {"720000000000000002": {"readers": "inside"}}}, True),
        ({"channel_rules": {"720000000000000002": {"readers": "own", "writers": "own"}}}, False),
        ({}, True),
    ],
    ids=["limited-by-hand", "own", "pinned"],
)
async def test_a_private_chats_copied_history_reads_a_pinned_room_and_one_limited_by_hand_but_not_an_own_room(
    api, read_setup, stored, read, monkeypatch
):
    """The person can open both rooms now, and both are pinned to a Space: the room limited by
    hand and the one pinned alone come into the copy, the room kept to its own agents not."""
    from daimon.core import door_routine

    from .test_signed_evidence import _stored_change

    monkeypatch.setattr(door_routine, "database_clock", read_setup.clock.read)
    await _stored_change(read_setup.room, **stored)
    dispatch = await _dispatch(read_setup, api)
    assert dispatch.document.place.kind == "private"
    assert (SMALL_KEY in dispatch.document.place.history.rooms) is read
