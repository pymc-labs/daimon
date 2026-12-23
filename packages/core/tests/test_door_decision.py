"""Authorize and record the same signed read through the real execution boundary."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import errno
import pickle
import ssl
from dataclasses import dataclass, replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg  # pyright: ignore[reportMissingTypeStubs]
import httpx
import pytest
from daimon.core._models import McpToken, ThreadLease, ThreadSession, TurnOrigin
from daimon.core.config import Settings
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.mcp_auth import CHAT_TOKEN_TTL, DoorAuthority, IssuedDoorToken, mint_door_mcp_token
from daimon.core.mcp_identity import RelayBinding
from daimon.core.place_decision import History
from daimon.core.session_seal import origin_stamp
from daimon.core.session_snapshot import DoorMount, DoorSlot, SessionSnapshot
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
from daimon_door import read_document
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy import event, exc, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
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
class ReadSetup:
    room: CertifiedRoom
    clock: OriginClock
    issued: IssuedDoorToken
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
    """An installed receiver. A parameter adds a paused write, with tool safety on or off."""
    safety = getattr(request, "param", None)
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
    jti = uuid4()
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
        door_mount=DoorMount(
            relay_vault_id="receiver",
            execution_vault_id="execution",
            slots=(
                DoorSlot(
                    name="tools",
                    digest=registration.digest,
                    local_url=registration.local_url,
                    channel_scoped=False,
                    credential_id="credential-example",
                    first_jti=str(jti),
                ),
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
            mapping = await new_thread_session(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                thread_id=THREAD,
                ma_session_id=SESSION,
                ma_agent_id=AGENT,
                channel_id=SMALL,
                budget_channel_id=SMALL,
                effective_config=snapshot,
                created_at=_at(1),
                place=SessionPlace("discord", GENERAL, THREAD, True),
                seal_ids=frozenset(),
            )
            origin = await turn_origins.create_origin(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                platform="discord",
                parent_channel_id=GENERAL,
                thread_id=THREAD,
                responder_ma_agent_id=AGENT,
                responder_name="reader",
                configuration_target_ma_agent_id=None,
                configuration_target_name=None,
                role=Role.USER,
                now=_at(1),
                expires_at=_at(90),
                sender_foreign=False,
                shared_channel=False,
                public_thread=True,
                platform_message_id=MESSAGE,
                direct_mention_message_id=MESSAGE,
                direct_mention_user_id=ASKER,
                mention_check=lambda: True,
            )
            slot = Slot(
                thread=ThreadRef(
                    channel=ChannelRef(
                        tenant_id=str(tenant.id), platform="discord", channel_id=SMALL
                    ),
                    thread_id=THREAD,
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
                direct_mention_message_id=MESSAGE,
                direct_mention_user_id=ASKER,
                mention_check=lambda: True,
            ) == (grant, "worker-1", 1)
            issued = await mint_door_mcp_token(
                db,
                settings=settings,
                authority=DoorAuthority(
                    registration,
                    tenant.id,
                    account.id,
                    derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT),
                    RelayBinding("reader", session_key=mapping.id, grant=grant),
                    None,
                    frozenset(),
                ),
                jti=jti,
                secret=SECRET.encode(),
                now=_at(1),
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
                        "url": "https://app.example/mcp-identity/tools",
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
            vault_ids=["ordinary", "receiver", "execution"],
            resources=[
                {"type": "memory_store", "memory_store_id": "memory-example", "access": "read_only"}
            ],
            metadata={
                **origin_stamp(channel_id=GENERAL, thread_id=THREAD),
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
                    token=issued.token,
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


async def _replace_first_token(setup, *, agent_id=AGENT, minted_at=None):
    jti = uuid4()
    authority = replace(
        setup.issued.facts.authority,
        agent_id=derive_agent_uuid(tenant_id=setup.room.tenant_id, ma_agent_id=agent_id),
    )
    async with setup.sessions.begin() as writer:
        issued = await mint_door_mcp_token(
            writer,
            settings=setup.request["settings"],
            authority=authority,
            jti=jti,
            secret=SECRET.encode(),
            now=minted_at if minted_at is not None else _at(1),
        )
    snapshot = setup.snapshot.model_dump(mode="json")
    snapshot["ma_agent_id"] = agent_id
    snapshot["door_mount"]["slots"][0]["first_jti"] = str(jti)
    await setup.change_mapping(ma_agent_id=agent_id, effective_config=snapshot)
    setup.request["token"] = issued.token


async def _dispatch(setup, api):
    setup.queue()
    return await setup.read(api)


async def _refused(setup, api, reason, **changes):
    with pytest.raises(api.ReadRefused) as refused:
        await setup.read(api, **changes)
    assert refused.value.reason == reason
    assert str(refused.value) == reason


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


async def _expected_storage(setup):
    from daimon.core.stores.access_policy import load_access_policy_and_revision

    async with setup.sessions() as db:
        _, policy = await load_access_policy_and_revision(db, tenant_id=setup.room.tenant_id)
    return setup.room.revision, {
        "v": 1,
        "thread_type": 11,
        "category_id": CATEGORY,
        "viewer_ids": [ASKER, OTHER, OWNER],
        "policy_digest": policy.digest,
        "receivers": [
            {
                "name": "tools",
                "registration_digest": setup.request["registration"].digest,
                "space_name": "north",
                "operation_agent": "agent_example",
                "tool_key": "tools/read",
                "rooms": [ROOM_KEY],
                "open_threads": [THREAD_KEY],
            }
        ],
    }


async def test_read_dispatch_and_release_keep_the_original_request(api, read_setup):
    setup = read_setup
    dispatch = await _dispatch(setup, api)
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
    expected = await _expected_storage(setup)
    assert (dispatch.released[0], dispatch.released[1].model_dump(mode="json")) == expected
    assert await setup.stored() == (None, None)
    setup.queue()
    release = await setup.read(api, previous=dispatch)
    assert release.phase == "release"
    for field in (
        "pin",
        "facts",
        "registration",
        "operation",
        "arguments_json",
        "document_bytes",
        "history",
        "released",
        "execution",
    ):
        assert getattr(release, field) == getattr(dispatch, field), field
    assert await setup.stored() == expected


NORTH = {"meetings": ["c-1"], "drive": {"folders": ["f-1"]}, "integrations": ["google"]}
NORTH_TEXT = '{"drive":{"folders":["f-1"]},"integrations":["google"],"meetings":["c-1"]}'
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
    for shown in (dispatch, dispatch.document, dispatch.document.caller, dispatch.released):
        assert ADDRESS not in repr(shown)
        assert "f-1" not in repr(shown)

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
    object.__setattr__(dispatch.released[1].receivers[0], "rooms", ())
    assert dispatch.arguments == setup.request["arguments"]
    assert dispatch.document == read_document(_document_bytes(setup).decode())
    assert dispatch.execution.mapping.model_marks == ["item-a"]
    assert dispatch.execution.mapping.effective_config.token_issued_at_by_installation == {1: 1}
    assert dispatch.registration == setup.request["registration"]
    assert dispatch.pin.stamp.author_id == ASKER
    assert dispatch.released[1].receivers[0].rooms == (ROOM_KEY,)

    with pytest.raises(TypeError):
        api.ReadDecision()
    with pytest.raises(TypeError):
        dataclasses.replace(dispatch, arguments_json=b"{}")
    with pytest.raises(AttributeError):
        object.__setattr__(dispatch, "history", History((), (), ()))

    from daimon.core.stores.discord_raw_facts import Channel

    from .test_signed_evidence import _ordinary

    room = setup.room
    raw = replace(room.raw, channels=(*room.raw.channels, Channel("92", 12, SMALL)))
    await room.republish(raw, _ordinary(raw))
    setup.discord.load(raw)
    await mark_material_change(setup.sessions, room.tenant_id)
    other = await _dispatch(setup, api)
    assert other.document_bytes != dispatch.document_bytes
    lookalike = SimpleNamespace(
        **{
            key: getattr(dispatch, key)
            for key in (
                "phase",
                "pin",
                "facts",
                "operation",
                "released",
                "registration",
                "arguments_json",
                "deadline",
                "execution",
            )
        },
        history=other.history,
        document_bytes=other.document_bytes,
    )

    class Impostor(api.ReadDecision):
        def __hash__(self):
            return hash(dispatch)

        def __eq__(self, other):
            return other is dispatch

    requests = len(setup.script.requests)
    with statements(setup.engine) as sql:
        for previous in (
            object.__new__(api.ReadDecision),
            lookalike,
            copy.copy(dispatch),
            copy.deepcopy(dispatch),
            pickle.loads(pickle.dumps(dispatch)),
            object.__new__(Impostor),
        ):
            await _refused(setup, api, "invalid", previous=previous)
    assert not sql
    assert len(setup.script.requests) == requests
    assert await setup.stored() == (None, None)
    setup.queue()
    release = await setup.read(api, previous=dispatch)
    assert release.document_bytes == _document_bytes(setup)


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


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("registration", "access"),
        ("tool", "access"),
        ("value", "access"),
        ("boolean", "access"),
        ("float", "access"),
        ("released", "invalid"),
    ],
)
async def test_read_release_requires_the_dispatch_operation(api, read_setup, change, reason):
    setup = read_setup
    dispatch = await _dispatch(setup, api)
    changes = {"previous": dispatch}
    if change == "registration":
        changes["registration"] = replace(setup.request["registration"], name="other")
    elif change == "tool":
        changes["tool_name"] = "summary"
    elif change == "released":
        setup.queue()
        changes["previous"] = await setup.read(api, previous=dispatch)
    else:
        arguments = copy.deepcopy(setup.request["arguments"])
        key, value = {"value": ("limit", 2), "boolean": ("active", 1), "float": ("limit", 1.0)}[
            change
        ]
        arguments["filter"][key] = value
        changes["arguments"] = arguments
    if change == "boolean":
        setup.queue()
    with statements(setup.engine) as sql:
        await _refused(setup, api, reason, **changes)
    assert not sql
    if change != "released":
        assert await setup.stored() == (None, None)
    if change == "boolean":
        assert (await setup.read(api, previous=dispatch)).phase == "release"


@pytest.mark.parametrize(
    "when", ["during-confirmation", "before-release", "replacement", "renewal"]
)
async def test_read_distinguishes_initial_rejection_from_withdrawal(
    api,
    read_setup,
    monkeypatch,
    when,
):
    setup = read_setup
    await _refused(setup, api, "credential", token="not a bearer")
    assert not setup.script.requests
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
    else:
        dispatch = await _dispatch(setup, api)
        if when == "replacement":
            async with setup.sessions.begin() as writer:
                other = await mint_door_mcp_token(
                    writer,
                    settings=setup.request["settings"],
                    authority=setup.issued.facts.authority,
                    jti=uuid4(),
                    secret=SECRET.encode(),
                    now=_at(1),
                )
            await _refused(setup, api, "access", previous=dispatch, token=other.token)
        else:
            await setup.change_token(revoked_at=_at(3))
            await _refused(setup, api, "access", previous=dispatch)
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


@pytest.mark.parametrize("case", ["zero", "partial", "null", "damaged", "interleaved"])
async def test_read_checks_disposition_before_provider_and_under_lock(api, read_setup, case):
    from sqlalchemy import JSON

    setup = read_setup
    revision, evidence = await _expected_storage(setup)
    assert await setup.stored() == (None, None)
    if case == "interleaved":

        async def record(request):
            if request.url.path == SESSION_PATH:
                assert not setup.checkouts
                await setup.change_origin(
                    door_release_revision=revision, door_release_evidence=evidence
                )

        setup.interleave = record
        setup.queue()
        await _refused(setup, api, "invocation")
    else:
        revision, evidence, reason = {
            "zero": (0, evidence, "invocation"),
            "partial": (revision, None, "invalid"),
            "null": (revision, JSON.NULL, "invalid"),
            "damaged": (revision, {"v": 2}, "invalid"),
        }[case]
        await setup.change_origin(door_release_revision=revision, door_release_evidence=evidence)
        await _refused(setup, api, reason)
        assert not setup.script.requests


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("unmounted", "incapable"),
        ("other-slot", "incapable"),
        ("first-token", "access"),
        ("slot-digest", "access"),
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
    if case in {"unmounted", "other-slot", "first-token", "slot-digest", "open", "stamped-opener"}:
        data = setup.snapshot.model_dump(mode="json")
        if case == "unmounted":
            data.pop("door_mount")
            data["vault_id"] = None
            await setup.change_mapping(effective_config=data, seal_ids=None)
        elif case in {"open", "stamped-opener"}:
            await setup.change_mapping(origin_thread_id=None, public_thread=False)
            if case == "open":
                session["metadata"].pop(MA_METADATA_KEY_THREAD)
        else:
            data["door_mount"]["slots"][0].update(
                {
                    "other-slot": {"name": "other"},
                    "first-token": {"first_jti": str(uuid4())},
                    "slot-digest": {"digest": "stale"},
                }[case]
            )
            await setup.change_mapping(effective_config=data)
    elif case == "missing-responder":
        await setup.change_origin(responder_ma_agent_id="")
    elif case == "blank-name":
        await setup.change_origin(responder_name=" ")
    elif case == "native-agent":
        agent_id = "sh_agent_example"
        await setup.change_origin(responder_ma_agent_id=agent_id)
        await _replace_first_token(setup, agent_id=agent_id)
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
        "other-slot",
        "first-token",
        "slot-digest",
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
    dispatch = await _dispatch(setup, api)
    setup.queue(status=status, saved={"error": {"message": "offline"}}, agent_only=True)
    await _refused(setup, api, reason, previous=dispatch)
    assert [(req.method, req.path, req.body) for req in setup.script.requests] == [
        ("GET", AGENT_PATH, b""),
        ("GET", SESSION_PATH, b""),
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
            data["door_mount"]["slots"][0]["credential_id"] = "other-credential"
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
    from daimon.core.stores.mcp_oauth_flows import consume_flow, create_flow, mark_flow_completed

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
    await _refused(setup, api, "access", previous=dispatch, **changes)
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("case", ["run", "admin", "seals", "memory"])
async def test_read_requires_current_admission_seals_and_memory(api, read_setup, case):
    from daimon.core.channel_visibility import DISCORD_ADMINISTRATOR

    from .test_signed_evidence import TEAM, _ordinary, _stored_change

    setup = read_setup
    room = setup.room
    if case == "admin":
        await setup.change_origin(role=Role.ADMIN)
        admin = replace(
            room.raw,
            roles={
                **room.raw.roles,
                TEAM: room.raw.roles[TEAM] | DISCORD_ADMINISTRATOR,
            },
        )
        await room.republish(admin, _ordinary(admin))
        setup.discord.load(admin)
        await _stored_change(room, invoker_user_ids=[OTHER])
    dispatch = await _dispatch(setup, api)
    session = copy.deepcopy(setup.effective)
    if case == "admin":
        await room.republish(room.raw, room.rows)
    elif case == "run":
        await _stored_change(room, agent_rules={"reader": {"runs_in": []}})
    elif case == "seals":
        await _stored_change(setup.room, channel_rules={GENERAL: {"readers": "inside"}})
    else:
        session["resources"][0]["access"] = "read_write"
    setup.queue(session=session)
    await _refused(setup, api, "access", previous=dispatch)
    if case in {"run", "seals"}:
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


@pytest.mark.parametrize("denied", [False, True], ids=["readiness-budget", "already-denied"])
async def test_read_wait_preserves_the_original_budget_and_pin(
    api, read_setup, monkeypatch, denied
):
    setup = read_setup
    room = setup.room
    dispatch = await _dispatch(setup, api)
    await room.publish(room.raw, room.rows)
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
        await _refused(setup, api, "access", previous=dispatch, settings=settings)
        assert not intervals
        assert now == 109.5
    else:
        setup.queue()
        await _refused(setup, api, "unavailable", previous=dispatch)
        assert intervals == [0.5]
        assert now == 119.5


@pytest.mark.parametrize("case", ["grow", "lose-room", "close-thread", "inconsistent-original"])
async def test_read_release_preserves_the_original_history_ceiling(
    api,
    read_setup,
    monkeypatch,
    case,
):
    from daimon.core.stores.discord_raw_facts import Channel

    from .test_signed_evidence import _channel, _ordinary

    setup = read_setup
    room = setup.room
    source_thread = "91"
    hidden_thread = "92"
    if case == "inconsistent-original":
        build_release = api.release_for_read

        def shorten_obligation(*args, **kwargs):
            revision, release = build_release(*args, **kwargs)
            (receiver,) = release.receivers
            return revision, release.model_copy(
                update={
                    "receivers": (receiver.model_copy(update={"rooms": (), "open_threads": ()}),),
                }
            )

        with monkeypatch.context() as patch:
            patch.setattr(api, "release_for_read", shorten_obligation)
            dispatch = await _dispatch(setup, api)
        assert dispatch.history.rooms == (ROOM_KEY,)
        assert dispatch.history.open_threads == (THREAD_KEY,)
        (receiver,) = dispatch.released[1].receivers
        assert receiver.rooms == receiver.open_threads == ()
        setup.queue()
        await _refused(setup, api, "invalid", previous=dispatch)
    elif case == "grow":
        raw = replace(room.raw, channels=(*room.raw.channels, Channel(hidden_thread, 12, SMALL)))
        await room.republish(raw, _ordinary(raw))
        setup.discord.load(raw)
        dispatch = await _dispatch(setup, api)
        assert dispatch.history.closed_threads == (f"discord:{GUILD}:{hidden_thread}",)
        raw = _channel(room.raw, SMALL, overwrites=())
        raw = replace(raw, channels=(*raw.channels, Channel(source_thread, 11, SMALL)))
        await room.republish(raw, _ordinary(raw))
        setup.queue()
        release = await setup.read(api, previous=dispatch)
        assert release.document_bytes == dispatch.document_bytes
        assert release.history == dispatch.history
        assert await setup.stored() == await _expected_storage(setup)
        return
    else:
        raw = _channel(room.raw, SMALL, overwrites=())
        raw = replace(raw, channels=(*raw.channels, Channel(source_thread, 11, SMALL)))
        await room.republish(raw, _ordinary(raw))
        setup.discord.load(raw)
        dispatch = await _dispatch(setup, api)
        assert f"discord:{GUILD}:{SMALL}" in dispatch.history.rooms
        assert f"discord:{GUILD}:{source_thread}" in dispatch.history.open_threads
        if case == "lose-room":
            raw = _channel(raw, SMALL, overwrites=room.raw.channels[2].overwrites)
            rows = _ordinary(raw)
        else:
            rows = _ordinary(raw)
            del rows[source_thread]
        await room.republish(raw, rows)
        setup.queue()
        await _refused(setup, api, "access", previous=dispatch)
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    "case", ["viewers", "category", "space", "policy-revision", "policy-digest", "restriction"]
)
async def test_read_release_requires_the_same_audience_and_permissions(api, read_setup, case):
    from daimon.core.channel_visibility import DISCORD_VIEW_CHANNEL
    from daimon.core.stores.discord_raw_facts import MEMBER, Channel, Overwrite

    from .test_signed_evidence import (
        SCAN_FACTS,
        _channel,
        _ordinary,
        _policy,
        _set_tool,
        _stored_change,
    )

    setup = read_setup
    room = setup.room
    dispatch = await _dispatch(setup, api)
    if case == "viewers":
        raw = _channel(
            room.raw, GENERAL, overwrites=(Overwrite(MEMBER, OTHER, 0, DISCORD_VIEW_CHANNEL),)
        )
        await room.republish(raw, _ordinary(raw))
    elif case == "category":
        category = "93"
        raw = replace(room.raw, channels=(*room.raw.channels, Channel(category, 4)))
        scan = replace(
            SCAN_FACTS,
            categories={GENERAL: category, SMALL: CATEGORY},
        )
        await room.republish(raw, _ordinary(raw), scan_facts=scan)
    elif case == "space":
        async with room.sessions.begin() as db:
            await _policy(db, room.tenant_id, attached=())
    elif case == "policy-revision":
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id)
    elif case == "policy-digest":
        await _stored_change(room, invoker_admin_bypass=False)
    else:
        await _set_tool(room, "tools/read", "ask")
    setup.queue()
    await _refused(setup, api, "access", previous=dispatch)
    assert await setup.stored() == (None, None)


async def test_read_release_requires_identical_document_bytes(api, read_setup, monkeypatch):
    from daimon_door import Space

    setup = read_setup
    dispatch = await _dispatch(setup, api)
    build_document = api.read_document_for

    def different_document(*args, **kwargs):
        document = build_document(*args, **kwargs)
        return replace(
            document,
            place=replace(
                document.place,
                spaces=(Space("north", "member", {"extra": True}),),
            ),
        )

    monkeypatch.setattr(api, "read_document_for", different_document)
    setup.queue()
    await _refused(setup, api, "access", previous=dispatch)
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    ("limit", "expected"),
    [
        ("before-cleanup-expiry", 118.999999),
        ("at-cleanup-expiry", 119.0),
        ("readiness", 120.0),
        ("credential", 100.000001),
        ("origin", 111.0),
        ("lease", 109.0),
        ("fresh-release", 169.0),
        ("write-equality", 119.0),
        ("commit-equality", 119.0),
    ],
)
async def test_read_returns_only_the_remaining_authority(
    api, read_setup, monkeypatch, limit, expected
):
    if limit in {"before-cleanup-expiry", "at-cleanup-expiry"}:
        await _release_at_cleanup(api, read_setup, monkeypatch, expected)
    else:
        await _read_at_limit(api, read_setup, monkeypatch, limit, expected)


async def _release_at_cleanup(api, read_setup, monkeypatch, after_close):
    setup = read_setup
    dispatch = await _dispatch(setup, api)
    expected = await _expected_storage(setup)
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    real_write = api.record_door_release_in
    real_commit = AsyncSession.commit
    real_close = AsyncConnection.close
    release_outer = None
    release_connection = None
    committed = advanced = False

    async def write(outer, **kwargs):
        nonlocal release_outer, release_connection
        release_outer = outer
        release_connection = outer.bind
        return await real_write(outer, **kwargs)

    async def commit(outer):
        nonlocal committed
        await real_commit(outer)
        if outer is release_outer:
            committed = True

    async def close_and_advance(conn):
        nonlocal now, advanced
        await real_close(conn)
        if conn is release_connection and committed:
            now = after_close
            advanced = True

    monkeypatch.setattr(api, "record_door_release_in", write)
    monkeypatch.setattr(AsyncSession, "commit", commit)
    monkeypatch.setattr(AsyncConnection, "close", close_and_advance)
    setup.queue()
    if after_close == 119.0:
        await _refused(setup, api, "expired", previous=dispatch)
    else:
        release = await setup.read(api, previous=dispatch)
        assert release.deadline == 119.0
    assert committed and advanced
    assert now == after_close
    assert await setup.stored() == expected


async def _read_at_limit(api, read_setup, monkeypatch, limit, expected):
    setup = read_setup
    if limit == "credential":
        await _replace_first_token(setup, minted_at=_at(4) - CHAT_TOKEN_TTL)
        await setup.clock.set(_at(4) - timedelta(microseconds=1))
    elif limit == "origin":
        await setup.change_origin(expires_at=_at(14))
    elif limit == "lease":
        lease = setup.lease.model_copy(update={"expires_at": _at(42)})
        async with setup.sessions.begin() as writer:
            await writer.execute(update(ThreadLease).values(active=lease.model_dump(mode="json")))

    release_phase = limit in {"fresh-release", "write-equality", "commit-equality"}
    now = 100.0
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    dispatch = await _dispatch(setup, api) if release_phase else None
    outer = None
    if limit == "fresh-release":
        assert dispatch.deadline == 120.0
        now = 150.0
    if limit == "readiness":

        async def take_one_second(request):
            nonlocal now
            if request.url.path == SESSION_PATH:
                now = 102.0

        setup.interleave = take_one_second
    elif limit in {"write-equality", "commit-equality"}:
        write = api.record_door_release_in
        commit = AsyncSession.commit

        async def write_and_advance(db, **kwargs):
            nonlocal now, outer
            outer = db
            written = await write(db, **kwargs)
            assert written is True
            if limit == "write-equality":
                now = 119.0
            return written

        async def commit_and_advance(db):
            nonlocal now
            await commit(db)
            if db is outer and limit == "commit-equality":
                now = 119.0

        monkeypatch.setattr(api, "record_door_release_in", write_and_advance)
        monkeypatch.setattr(AsyncSession, "commit", commit_and_advance)

    setup.queue()
    if limit in {"write-equality", "commit-equality"}:
        await _refused(setup, api, "expired", previous=dispatch)
        assert now == expected
        if limit == "write-equality":
            assert await setup.stored() == (None, None)
        else:
            assert await setup.stored() == await _expected_storage(setup)
    else:
        authorized = await setup.read(api, previous=dispatch)
        assert authorized.deadline == expected


async def test_read_release_has_one_winner(api, read_setup, monkeypatch):
    from sqlalchemy.exc import DBAPIError

    setup = read_setup
    first = await _dispatch(setup, api)
    second = await _dispatch(setup, api)
    expected = await _expected_storage(setup)
    real_write = api.record_door_release_in
    written, second_get, commit_first = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def write(outer, **kwargs):
        recorded = await real_write(outer, **kwargs)
        assert recorded
        written.set()
        await commit_first.wait()
        return recorded

    async def observe_provider(request):
        if request.url.path == SESSION_PATH and written.is_set():
            second_get.set()

    async def contend():
        await written.wait()

        async def probe():
            await second_get.wait()
            try:
                async with setup.sessions() as db:
                    with pytest.raises(DBAPIError) as blocked:
                        async with db.begin_nested():
                            await db.execute(
                                select(TurnOrigin.id)
                                .where(TurnOrigin.id == setup.origin.id)
                                .with_for_update(nowait=True)
                            )
                    assert blocked.value.orig.sqlstate == "55P03"
            finally:
                commit_first.set()

        async with asyncio.TaskGroup() as group:
            group.create_task(probe())
            await _refused(setup, api, "invocation", previous=second)

    setup.interleave = observe_provider
    monkeypatch.setattr(api, "record_door_release_in", write)
    setup.queue()
    setup.queue()
    async with asyncio.TaskGroup() as group:
        group.create_task(contend())
        release = await setup.read(api, previous=first)
    assert release.phase == "release"
    assert await setup.stored() == expected


async def test_read_release_refuses_a_lost_conditional_write(api, read_setup, monkeypatch):
    from daimon.core._models import Tenant

    setup = read_setup
    dispatch = await _dispatch(setup, api)
    calls = []

    async def lose(outer, **kwargs):
        calls.append(kwargs["stamp"])
        await outer.execute(
            update(Tenant)
            .where(Tenant.id == setup.room.tenant_id)
            .values(last_reconcile_error="failed write")
        )
        return False

    monkeypatch.setattr(api, "record_door_release_in", lose)
    setup.queue()
    await _refused(setup, api, "changed", previous=dispatch)
    assert calls == [dispatch.pin.stamp]
    assert await setup.stored() == (None, None)
    async with setup.sessions() as db:
        assert (
            await db.scalar(
                select(Tenant.last_reconcile_error).where(Tenant.id == setup.room.tenant_id)
            )
            is None
        )


@pytest.mark.parametrize(
    "case", ["acknowledgement", "before-stop", "after-stop", "failed-stop-read"]
)
async def test_read_release_requires_acknowledged_commit_and_cancellation_clearance(
    api,
    read_setup,
    monkeypatch,
    case,
):
    from daimon.core._models import MuxOperation
    from daimon.core.mux_backend import resource_scope
    from sqlalchemy.exc import OperationalError

    setup = read_setup
    dispatch = await _dispatch(setup, api)
    expected = await _expected_storage(setup)
    real_writer = api.record_door_release_in
    real_commit = AsyncSession.commit
    real_cancel = mux_state.read_execution_cancel
    outer = None
    committed = False
    writes = 0

    async def cancel(scope, key):
        async with setup.sessions.begin() as db:
            operation = await mux_state.begin_operation(
                db,
                scope,
                key=key,
                request_digest="item-a",
                operation_id="item-b",
                now=setup.clock.now(),
                slot=setup.lease.slot,
            )
            record = operation.record.model_dump(mode="json")
            record["operation"]["status"] = "failed"
            await db.execute(
                update(MuxOperation)
                .where(MuxOperation.key == key)
                .values(record=record, status="failed")
            )

    async def write(db, **kwargs):
        nonlocal outer, writes
        outer = db
        writes += 1
        return await real_writer(db, **kwargs)

    async def commit(db):
        nonlocal committed
        await real_commit(db)
        if db is outer:
            committed = True
            if case == "acknowledgement":
                raise OperationalError("commit", {}, RuntimeError("offline"))
            if case == "before-stop":
                scope = resource_scope(
                    tenant_id=str(setup.room.tenant_id),
                    account_id=str(setup.room.caller.person),
                )
                await cancel(scope, "turn-1:cancel:0")

    async def read_cancel(db, scope, key):
        if db is outer and committed and case == "failed-stop-read":
            raise OperationalError("read", {}, RuntimeError("offline"))
        found = await real_cancel(db, scope, key)
        if db is outer and committed and case == "after-stop":
            assert found == "missing"
            await cancel(scope, key)
        return found

    monkeypatch.setattr(api, "record_door_release_in", write)
    monkeypatch.setattr(AsyncSession, "commit", commit)
    monkeypatch.setattr(mux_state, "read_execution_cancel", read_cancel)
    setup.queue()
    if case == "after-stop":
        assert (await setup.read(api, previous=dispatch)).phase == "release"
    else:
        await _refused(
            setup, api, "cancelled" if case == "before-stop" else "unavailable", previous=dispatch
        )
    assert committed and writes == 1
    assert await setup.stored() == expected


@pytest.mark.parametrize("phase", ["dispatch", "release"])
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
    phase,
    failure_type,
    propagate,
):
    setup = read_setup
    previous = await _dispatch(setup, api) if phase == "release" else None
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

    writer = AsyncMock(side_effect=AssertionError("unexpected release write"))
    monkeypatch.setattr(api, "record_door_release_in", writer)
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
                        await api.decide_read(sessions, **setup.request, previous=previous)
                    assert caught.value is failure
                else:
                    with pytest.raises(api.ReadRefused) as refused:
                        await api.decide_read(sessions, **setup.request, previous=previous)
                    assert refused.value.reason == "unavailable"
                    assert str(refused.value) == "unavailable"
            assert not sql
    finally:
        await engine.dispose()

    assert attempts == 1
    assert setup.script.requests == requests
    writer.assert_not_called()
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize(
    "boundary",
    [
        "signed_evidence_in",
        "door_connections",
        "confirm_door_token_in",
        "confirm_signed_evidence",
        "record_door_release_in",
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
    dispatch = await _dispatch(setup, api)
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
            await _refused(setup, api, "unavailable", previous=dispatch)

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


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("site", ["roles", "spaces"])
async def test_read_refuses_certificate_failure(api, read_setup, monkeypatch, phase, site):
    setup = read_setup
    previous = await _dispatch(setup, api) if phase == "release" else None
    requests = len(setup.script.requests)
    writer = AsyncMock(side_effect=AssertionError("unexpected release write"))

    async def no_wait(delay):
        pytest.fail(f"unexpected poll: {delay}")

    setup.queue()
    with monkeypatch.context() as patch:
        patch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
        patch.setattr(api, "sleep", no_wait)
        patch.setattr(api, "record_door_release_in", writer)
        _, assert_injected = inject_certificate_failure(patch, site, setup.room.tenant_id)
        with capture_logs() as logs:
            await _refused(setup, api, "unavailable", previous=previous)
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
    writer.assert_not_called()
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("phase", ["dispatch", "release"])
@pytest.mark.parametrize("lock", ["policy", "origin"])
async def test_read_lock_query_timeout_is_terminal(api, read_setup, monkeypatch, phase, lock):
    from daimon.core import session_fence_retry

    setup = read_setup
    previous = await _dispatch(setup, api) if phase == "release" else None
    requests = len(setup.script.requests)
    execute = AsyncSession.execute
    attempts = []
    failure = TimeoutError("driver command timeout")
    writer = AsyncMock(side_effect=AssertionError("unexpected release write"))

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
        patch.setattr(api, "record_door_release_in", writer)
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
        await _refused(setup, api, "unavailable", previous=previous)

    assert attempts == (["policy"] if lock == "policy" else ["policy", "origin"])
    assert len(setup.script.requests) == requests + 2
    writer.assert_not_called()
    assert not setup.checkouts
    assert await setup.stored() == (None, None)


@pytest.mark.parametrize("boundary", ["provider", "evidence", "credential", "write"])
@pytest.mark.parametrize("cancel", [True, False], ids=["cancel", "failure"])
async def test_read_propagates_failure_and_task_cancellation(
    api,
    read_setup,
    monkeypatch,
    boundary,
    cancel,
):
    setup = read_setup
    dispatch = await _dispatch(setup, api)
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
        monkeypatch.setattr(
            api,
            {
                "evidence": "signed_evidence_in",
                "credential": "confirm_door_token_in",
                "write": "record_door_release_in",
            }[boundary],
            interrupt,
        )
        setup.queue()
    if cancel:
        task = asyncio.create_task(setup.read(api, previous=dispatch))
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
            await setup.read(api, previous=dispatch)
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
