from dataclasses import replace
from datetime import timedelta
from uuid import UUID

import pytest
from anthropic.types.beta import BetaManagedAgentsMCPServerURLDefinition
from daimon.core import door_comparison
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import AgentRef, Place, Subject
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_AGENT_CHAT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_PRIVATE_DM,
    MA_METADATA_KEY_SEALED,
    MA_METADATA_KEY_THREAD,
)
from daimon.core.door_execution import ExecutionFacts, ExecutionPin
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import DoorChoice, DoorConnections, door_declaration, door_pair
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.session_seal import origin_stamp
from daimon.core.session_snapshot import DeclaredReceiver, DoorMount, DoorSlot, SessionSnapshot
from daimon.core.signed_evidence import EvidenceCandidate, SignedEvidence, confirm_signed_evidence
from daimon.core.stores.domain import Role, ThreadSessionRow, TurnOriginRow
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_hold import TurnHold
from daimon.testing.ma_models import ma_agent
from daimon_door import (
    Document,
    History,
    LiveCaller,
    Person,
    Placed,
    Read,
    Space,
    document_text,
    read_document,
)
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.state.lease import Lease, Slot
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

from .test_door_selection import ACCOUNT, NOW, REVISE, TENANT, _second_receiver, _settings
from .test_mux_vault_call_sites import script
from .test_signed_evidence import ASKER, GENERAL, GUILD, TEAM, THREAD, CertifiedRoom
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions

_FIRST_JTI = UUID("00000000-0000-0000-0000-000000000011")
_SIBLING_JTI = UUID("00000000-0000-0000-0000-000000000012")
_GRANT = str(UUID(int=20))
_AGENT_ID = "ag_test"
_SESSION_ID = "sess_test"
_PARENT = "200"
_THREAD = "300"
_EXPIRES = NOW + timedelta(hours=1)
_ORDINARY_RELAY = {
    "name": "ordinary",
    "url": "https://service.example/ordinary",
    "issuer": "example",
    "audience": "ordinary",
    "channel_scoped": False,
}
_SIBLING = _second_receiver(door={"tools": [["detail", "read"], ["breakdown", "read"]]})


@pytest.fixture
def settings():
    return _settings(additional=(_SIBLING, _ORDINARY_RELAY))


def _slot(registration):
    return DeclaredReceiver(
        name=registration.name,
        digest=registration.digest,
        local_url=registration.local_url,
        channel_scoped=False,
    )


@pytest.fixture
def choices(settings):
    registrations = {
        item.name: item.for_session(str(settings.mcp.public_url))
        for item in eligible_door_registrations(settings)
    }
    return (
        DoorChoice(registrations["reports"], ("summary",)),
        DoorChoice(registrations["totals"], ("breakdown",)),
    )


@pytest.fixture
def snapshot(choices):
    return SessionSnapshot(
        ma_agent_id=_AGENT_ID,
        agent_name="reader",
        agent_version=3,
        model_id="example",
        system_sha256=None,
        skills_sha256="skills",
        environment_id="env_test",
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        tools_sha256="tools",
        mcp_servers_sha256="servers",
        env_sha256=None,
        vault_id="ordinary",
        chat_session_id=_GRANT,
        receiver_vault_id="relay",
        has_declared_receiver=True,
        declared_receivers=(_slot(choices[0].registration),),
    )


@pytest.fixture
def historical_mount():
    return DoorMount(
        relay_vault_id="relay",
        slots=(
            DoorSlot(
                name="reports",
                digest="legacy",
                local_url="https://host.example/mcp-identity/reports",
                channel_scoped=False,
                credential_id="old-credential",
                first_jti=str(_FIRST_JTI),
            ),
        ),
    )


@pytest.fixture
def mapping(snapshot):
    return ThreadSessionRow(
        id=UUID(int=7),
        tenant_id=TENANT,
        account_id=ACCOUNT,
        platform="discord",
        channel_id=_PARENT,
        thread_id=_THREAD,
        ma_session_id=_SESSION_ID,
        ma_agent_id=_AGENT_ID,
        seal_ids=(),
        watermark_message_id=None,
        status="active",
        created_at=NOW,
        updated_at=NOW,
        effective_config=snapshot,
        origin_platform="discord",
        origin_channel_id=_PARENT,
        origin_thread_id=_THREAD,
        public_thread=True,
    )


def _origin(*, tenant=TENANT, parent=_PARENT, thread=_THREAD):
    return TurnOriginRow(
        id=UUID(int=8),
        tenant_id=tenant,
        account_id=ACCOUNT,
        chat_session_id=_GRANT,
        platform="discord",
        parent_channel_id=parent,
        thread_id=thread,
        responder_ma_agent_id=_AGENT_ID,
        responder_name="reader",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=NOW,
        expires_at=_EXPIRES,
        memory_read_only=False,
        public_thread=True,
    )


@pytest.fixture
def execution(mapping):
    mapping = mapping.model_copy(update={"status": "live"})
    slot = Slot(
        thread=ThreadRef(
            channel=ChannelRef(tenant_id=str(TENANT), platform="discord", channel_id=_PARENT),
            thread_id=_THREAD,
        ),
        account_id=str(ACCOUNT),
    )
    lease = Lease(
        slot=slot,
        holder="holder",
        turn_id="turn-1",
        fence=1,
        acquired_at=NOW,
        expires_at=_EXPIRES,
    )
    origin = _origin().model_copy(
        update={
            "platform_message_id": "500",
            "direct_mention_message_id": "500",
            "lease_holder": lease.holder,
            "lease_fence": lease.fence,
            "attended": True,
            "human_invocation": True,
        }
    )
    pin = ExecutionPin(
        tenant_id=TENANT,
        account_id=ACCOUNT,
        agent_id=derive_agent_uuid(tenant_id=TENANT, ma_agent_id=_AGENT_ID),
        agent_name="reader",
        mapping_id=mapping.id,
        ma_session_id=_SESSION_ID,
        ma_agent_id=_AGENT_ID,
        grant=_GRANT,
        origin_id=origin.id,
        message_id="500",
        parent_id=_PARENT,
        thread_id=_THREAD,
        slot=slot,
        binding_id="binding-1",
        generation=1,
        holder=lease.holder,
        fence=lease.fence,
        turn_id=lease.turn_id,
        acquired_at=lease.acquired_at,
    )
    return ExecutionFacts(pin, origin, mapping, lease, NOW, 100.0)


@pytest.fixture
def token(choices):
    return DoorTokenFacts(
        DoorAuthority(
            choices[0].registration,
            TENANT,
            ACCOUNT,
            derive_agent_uuid(tenant_id=TENANT, ma_agent_id=_AGENT_ID),
            RelayBinding("reader", session_key=UUID(int=7), grant=_GRANT),
            None,
            frozenset(),
        ),
        _FIRST_JTI,
        _EXPIRES,
    )


_ATTEMPT_BYTES = (
    b'["write-attempt",1,"00000000-0000-0000-0000-000000000001",'
    b'"00000000-0000-0000-0000-000000000002","f0749168-0e57-5a8b-a40d-40505c2e1802",'
    b'"reader","00000000-0000-0000-0000-000000000008","500","200","300",'
    b'"00000000-0000-0000-0000-000000000007","sess_test","ag_test",'
    b'"00000000-0000-0000-0000-000000000014","anthropic","anthropic.managed_agents",'
    b'"binding-1",1,["00000000-0000-0000-0000-000000000001","discord",'
    b'"200","300","00000000-0000-0000-0000-000000000002"],"holder",1,"turn-1",'
    b'"2026-12-19T00:00:00.000000Z","relay","execution","credential-1",'
    b'"00000000-0000-0000-0000-000000000011"]'
)
_ATTEMPT_DIGEST = "cSgx6zoijNSO9fD1J_Wki1jDgknw416OJZ1F6_uikS8"
_TURN_DEADLINE = NOW + timedelta(minutes=30)
_NEW_UUID = UUID(int=99)


def _with_pairs(*choices, **fields):
    pairs = [door_pair(choice) for choice in choices]
    return ma_session(
        id=_SESSION_ID,
        agent=ma_session_agent(
            id=_AGENT_ID,
            name="reader",
            version=3,
            mcp_servers=[server for server, _ in pairs],
            tools=[toolset for _, toolset in pairs],
        ),
        **fields,
    )


def _arrays(session, **updates):
    return session.model_copy(update={"agent": session.agent.model_copy(update=updates)})


def _server(name, url):
    return BetaManagedAgentsMCPServerURLDefinition(type="url", name=name, url=url)


@pytest.mark.parametrize(
    ("metadata", "expected"),
    [
        ({MA_METADATA_KEY_PRIVATE_DM: "dm:123"}, True),
        ({MA_METADATA_KEY_PRIVATE_DM: f"routine:{UUID(int=1)}"}, False),
        ({MA_METADATA_KEY_PRIVATE_DM: "D0123456789"}, False),
        ({MA_METADATA_KEY_PRIVATE_DM: ""}, False),
        ({}, False),
        ({MA_METADATA_KEY_PRIVATE_DM: "dm:123", MA_METADATA_KEY_AGENT_CHAT: "true"}, False),
    ],
    ids=["discord-dm", "routine", "slack-dm", "empty", "unstamped", "agent-chat"],
)
def test_private_session_requires_a_discord_dm_stamp(metadata, expected):
    assert door_comparison._private_session(ma_session(metadata=metadata)) is expected


@pytest.mark.parametrize(
    ("vaults", "expected"),
    [
        (["relay", "ordinary", "caller"], True),
        (["ordinary", "caller", "relay"], True),
        (["relay"], False),
        (["ordinary"], False),
        (["relay", "ordinary", "ordinary"], False),
        (["relay", "ordinary", ""], False),
        (["relay", "ordinary", " caller"], False),
        (["relay", "ordinary", 42], False),
        (("relay", "ordinary"), False),
    ],
)
def test_recorded_vaults_require_complete_distinct_membership(
    snapshot, historical_mount, vaults, expected
):
    from daimon.core.door_comparison import recorded_vaults_present

    assert recorded_vaults_present(snapshot, vaults) is expected
    ordinary = snapshot.model_copy(update={"receiver_vault_id": None, "declared_receivers": ()})
    assert recorded_vaults_present(ordinary, ["ordinary"])
    assert not recorded_vaults_present(ordinary, ["caller"])
    historical = snapshot.model_copy(update={"door_mount": historical_mount})
    assert not recorded_vaults_present(historical, vaults)


def test_same_installation_keeps_the_first_security_facts(
    mapping, snapshot, choices, historical_mount
):
    from daimon.core.door_comparison import same_installation

    assert same_installation(mapping, mapping) is True
    for field, value in {
        "id": UUID(int=11),
        "tenant_id": UUID(int=12),
        "account_id": UUID(int=13),
        "ma_session_id": "other",
        "ma_agent_id": "other",
        "platform": "other",
        "channel_id": "201",
        "thread_id": "301",
        "origin_platform": "other",
        "origin_channel_id": "201",
        "origin_thread_id": "301",
        "public_thread": False,
        "seal_ids": ("200",),
    }.items():
        assert same_installation(mapping, mapping.model_copy(update={field: value})) is False, field

    for field, value in {
        "ma_agent_id": "other",
        "agent_name": "other",
        "agent_version": 4,
        "vault_id": "other",
        "chat_session_id": str(UUID(int=11)),
        "mcp_hold": "held",
        "memory_scope": "restricted",
        "memory_store_id": "shared",
        "personal_memory_store_id": "personal",
        "memory_read_only": True,
    }.items():
        changed = snapshot.model_copy(update={field: value})
        assert (
            same_installation(mapping, mapping.model_copy(update={"effective_config": changed}))
            is False
        ), field

    sibling = _slot(choices[1].registration)
    paired = snapshot.model_copy(
        update={"declared_receivers": (*snapshot.declared_receivers, sibling)}
    )
    first = mapping.model_copy(update={"effective_config": paired})
    for change in (
        {"receiver_vault_id": "other"},
        {"receiver_only": True},
        {
            "declared_receivers": (
                *snapshot.declared_receivers,
                sibling.model_copy(update={"digest": "stale"}),
            )
        },
        {"declared_receivers": snapshot.declared_receivers},
    ):
        changed = paired.model_copy(update=change)
        assert not same_installation(
            first, mapping.model_copy(update={"effective_config": changed})
        ), change

    for field in (
        "account_id",
        "ma_agent_id",
        "channel_id",
        "origin_platform",
        "effective_config",
        "seal_ids",
    ):
        missing = mapping.model_copy(update={field: None})
        assert same_installation(missing, missing) is False, field
    unmounted = mapping.model_copy(
        update={
            "effective_config": snapshot.model_copy(
                update={"declared_receivers": (), "receiver_vault_id": None}
            )
        }
    )
    assert same_installation(unmounted, unmounted) is True
    assert same_installation(mapping, unmounted) is same_installation(unmounted, mapping) is False
    for fields in (
        {"door_mount": historical_mount},
        {"memory_read_only": 0},
        {"agent_version": True},
    ):
        malformed = mapping.model_copy(
            update={"effective_config": snapshot.model_copy(update=fields)}
        )
        assert same_installation(malformed, malformed) is False, fields
    for seals in (("x", "x"), (" true",), ("true",), ("a,b",), ("\x00unknown-seal",), ("",)):
        malformed = mapping.model_copy(update={"seal_ids": seals})
        assert same_installation(malformed, malformed) is False, seals

    first = mapping.model_copy(update={"seal_ids": ("200", "300")})
    changed_snapshot = snapshot.model_copy(
        update={
            "tools_sha256": "new-hash",
            "mcp_servers_sha256": "new-server-hash",
            "repo_token_issued_at": 1,
        }
    )
    changed_mapping = mapping.model_copy(
        update={
            "seal_ids": ("300", "200"),
            "watermark_message_id": "21",
            "effective_config": changed_snapshot,
        }
    )
    assert same_installation(first, changed_mapping) is True


@pytest.mark.parametrize(
    "change",
    [
        "live",
        "later-version",
        "no-version",
        "boolean-version",
        "account",
        "grant",
        "session",
        "name",
        "agent",
        "tenant",
        "private",
        "agent-chat",
        "no-metadata",
        "no-resources",
        "no-vaults",
        "opener",
        "opener-stamped",
        "no-thread",
        "wrong-recorded-thread",
        "wrong-thread",
        "blank-thread",
    ],
)
async def test_effective_session_requires_the_frozen_provider_identity(execution, choices, change):
    from daimon.core.door_comparison import effective_session_matches
    from daimon.core.door_selection import _saved_agent_matches, saved_agent_matches

    pin = execution.pin
    saved_template = ma_agent(id=_AGENT_ID, name="reader", tenant_id=TENANT, version=4)
    if change in {"opener", "opener-stamped", "wrong-recorded-thread", "boolean-version"}:
        mapping = execution.mapping
        if change == "boolean-version":
            mapping = mapping.model_copy(
                update={
                    "effective_config": mapping.effective_config.model_copy(
                        update={"agent_version": 1}
                    )
                }
            )
        else:
            mapping = mapping.model_copy(
                update={
                    "origin_thread_id": "301" if change == "wrong-recorded-thread" else None,
                    "public_thread": change == "wrong-recorded-thread",
                }
            )
        execution = replace(execution, mapping=mapping)
    metadata = {
        **origin_stamp(
            channel_id=_PARENT, thread_id=None if change in {"opener", "no-thread"} else _THREAD
        ),
        MA_METADATA_KEY_TENANT: str(TENANT),
        MA_METADATA_KEY_ACCOUNT: str(ACCOUNT),
        MA_METADATA_KEY_CHAT_SESSION: _GRANT,
    }
    metadata_update = {
        "account": {MA_METADATA_KEY_ACCOUNT: str(UUID(int=99))},
        "grant": {MA_METADATA_KEY_CHAT_SESSION: str(UUID(int=99))},
        "private": {MA_METADATA_KEY_PRIVATE_DM: "true"},
        "agent-chat": {MA_METADATA_KEY_AGENT_CHAT: "true"},
        "wrong-thread": {MA_METADATA_KEY_THREAD: "301"},
        "blank-thread": {MA_METADATA_KEY_THREAD: ""},
    }
    proposed = _with_pairs(
        choices[0],
        metadata={**metadata, **metadata_update.get(change, {})},
        vault_ids=["execution", "relay", "ordinary", "caller"],
    )
    body = proposed.model_dump(mode="json", exclude_unset=True)
    if change == "later-version":
        body["agent"]["version"] = 4
    if change == "boolean-version":
        body["agent"]["version"] = 1
    if change == "no-version":
        body["agent"].pop("version")
    if change == "name":
        body["agent"]["name"] = "other"
    if change == "agent":
        body["agent"]["id"] = "ag_other"
    for case, field in (
        ("no-metadata", "metadata"),
        ("no-resources", "resources"),
        ("no-vaults", "vault_ids"),
    ):
        if change == case:
            body.pop(field)

    transport = script(
        [
            ("GET", f"/v1/agents/{_AGENT_ID}", 200, saved_template.model_dump(mode="json")),
            ("GET", f"/v1/sessions/{_SESSION_ID}", 200, body),
        ]
    )
    scope = resource_scope(tenant_id=str(TENANT), account_id=str(ACCOUNT))
    async with transport.client() as client:
        saved = await retrieve_agent(client, _AGENT_ID, scope=scope, records=None)
        returned = await retrieve_session_record(client, _SESSION_ID, scope=scope)
    transport.assert_consumed()
    assert [(req.method, req.path, req.body) for req in transport.requests] == [
        ("GET", f"/v1/agents/{_AGENT_ID}", b""),
        ("GET", f"/v1/sessions/{_SESSION_ID}", b""),
    ]
    assert saved.version == 4
    assert saved_agent_matches(
        saved, tenant_id=pin.tenant_id, ma_agent_id=pin.ma_agent_id, agent_name=pin.agent_name
    )
    assert not _saved_agent_matches(
        saved, agent=saved.model_copy(update={"version": 3}), tenant_id=TENANT
    )
    if change == "boolean-version":
        assert type(returned.agent.version) is int and returned.agent.version == 1
        assert effective_session_matches(returned, execution) is True
        returned = _arrays(returned, version=True)
    elif change == "tenant":
        from mux.contracts.errors import ScopeViolation

        bad_metadata = {**returned.metadata, MA_METADATA_KEY_TENANT: str(UUID(int=99))}
        bad_reply = script(
            [("GET", f"/v1/sessions/{_SESSION_ID}", 200, {**body, "metadata": bad_metadata})]
        )
        async with bad_reply.client() as client:
            with pytest.raises(ScopeViolation, match="provider record belongs to another tenant"):
                await retrieve_session_record(client, _SESSION_ID, scope=scope)
        bad_reply.assert_consumed()
        returned = returned.model_copy(update={"metadata": bad_metadata})
    elif change == "session":
        returned = returned.model_copy(update={"id": "sess_other"})
    assert effective_session_matches(returned, execution) is (
        change in {"live", "opener", "opener-stamped"}
    )


def test_installed_read_requires_the_effective_generated_pair(choices):
    from daimon.core.door_comparison import installed_read_present

    settings = _settings(
        reports={"door": {"tools": [["summary", "read"], ["detail", "read"], ["send", "write"]]}}
    )
    (registration,) = eligible_door_registrations(settings)
    declaration = door_declaration(settings, registration)
    session = _with_pairs(DoorChoice(registration, ("summary",)))
    server, toolset = session.agent.mcp_servers[0], session.agent.tools[0]
    (summary,) = toolset.configs

    assert installed_read_present(session, declaration, registration, "summary") is True
    assert installed_read_present(session, declaration, registration, "detail") is False
    assert installed_read_present(session, declaration, registration, "send") is False
    saved = ma_agent(name="reader", tenant_id=TENANT, mcp_servers=[server], tools=[toolset])
    assert (saved.mcp_servers, saved.tools) == ([server], [toolset])
    assert (
        installed_read_present(
            _arrays(session, tools=[], mcp_servers=[]), declaration, registration, "summary"
        )
        is False
    )

    omitted = ma_session_agent(id=_AGENT_ID, name="reader", version=3)
    omitted.model_fields_set.difference_update({"mcp_servers", "tools"})
    changed = [
        session.model_copy(update={"agent": omitted}),
        _arrays(session, tools=None),
        _arrays(session, mcp_servers=[server, server]),
        _arrays(
            session, mcp_servers=[server.model_copy(update={"url": "https://other.example/mcp"})]
        ),
        _arrays(
            session,
            tools=[
                toolset.model_copy(
                    update={
                        "default_config": toolset.default_config.model_copy(
                            update={"enabled": True}
                        )
                    }
                )
            ],
        ),
    ]
    for update in (
        {"enabled": False},
        {"permission_policy": {"type": "always_allow"}},
        {"name": "other"},
    ):
        changed.append(
            _arrays(
                session,
                tools=[toolset.model_copy(update={"configs": [summary.model_copy(update=update)]})],
            )
        )
    for malformed in changed:
        assert installed_read_present(malformed, declaration, registration, "summary") is False


def test_mixed_installation_keeps_the_read_boundary(snapshot):
    tools = [["summary", "read"], ["revise", "write"]]
    settings = _settings(reports={"door": {"tools": tools, "cards": {"revise": REVISE}}})
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors

    # Build the provider response independently of the declaration classifier.
    session = _with_pairs(DoorChoice(registration, ("summary", "revise")))
    assert door_comparison.installed_read_present(session, declaration, registration, "summary")
    assert not door_comparison.installed_read_present(session, declaration, registration, "revise")
    assert door_comparison.installed_write_present(session, declaration, registration, "revise")
    assert not door_comparison.installed_write_present(
        session, declaration, registration, "summary"
    )

    saved = ma_agent(name="reader", tenant_id=TENANT)
    registration = registration.for_session(str(settings.mcp.public_url))
    session = _with_pairs(DoorChoice(registration, ("summary", "revise")))
    recorded = snapshot.model_copy(update={"declared_receivers": (_slot(registration),)})
    assert door_comparison.relay_scope_clear(settings, recorded, saved, session)
    choice = DoorChoice(registration, ("summary",), ("revise",))
    connections = DoorConnections(frozenset(), frozenset())
    for name in ("summary", "revise"):
        assert door_comparison.ordinary_connections_clear(session, saved, choice, name, connections)

    (toolset,) = session.agent.tools
    read, write = toolset.configs
    for change in (
        {"enabled": False},
        {"permission_policy": {"type": "always_allow"}},
    ):
        changed = toolset.model_copy(update={"configs": [read, write.model_copy(update=change)]})
        malformed = _arrays(session, tools=[changed])
        assert not door_comparison.installed_write_present(
            malformed, declaration, registration, "revise"
        )
        assert not door_comparison.installed_read_present(
            malformed, declaration, registration, "summary"
        )

    stale = _with_pairs(DoorChoice(registration, ("summary", "other")))
    assert door_comparison.installed_read_present(stale, declaration, registration, "summary")
    assert not door_comparison.installed_write_present(stale, declaration, registration, "revise")
    assert not door_comparison.installed_read_present(stale, declaration, registration, "other")


def test_updating_a_routine_session_trims_only_the_private_card_write(snapshot):
    settings = _settings(
        reports={
            "door": {
                "tools": [["summary", "read"], ["revise", "write"], ["submit", "write"]],
                "cards": {"revise": REVISE, "submit": REVISE | {"private": True}},
            }
        }
    )
    (registration,) = eligible_door_registrations(settings)
    registration = registration.for_session(str(settings.mcp.public_url))
    recorded = snapshot.model_copy(update={"declared_receivers": (_slot(registration),)})
    session = _with_pairs(
        DoorChoice(registration, ("summary",), ("revise", "submit")),
        metadata={MA_METADATA_KEY_PRIVATE_DM: f"routine:{UUID(int=1)}"},
    )
    saved = ma_agent(name="reader", tenant_id=TENANT)

    kept, trimmed = door_comparison.installed_door_pairs(
        settings, recorded, saved, session, servers=(), tools=()
    )

    ((server, toolset),) = kept
    assert server.name == registration.name
    assert [config.name for config in toolset.configs] == ["summary", "revise"]
    assert trimmed == {registration.name}


def test_ordinary_connections_leave_every_competing_entry_visible(choices):
    from daimon.core.door_comparison import ordinary_connections_clear

    choice, sibling = choices
    saved = ma_agent(name="reader", tenant_id=TENANT)
    session = _with_pairs(choice)
    server = session.agent.mcp_servers[0]
    toolset = session.agent.tools[0]
    no_connections = DoorConnections(frozenset(), frozenset())
    for current, original, connections, expected in (
        (session, saved, no_connections, True),
        (
            session,
            saved.model_copy(
                update={"mcp_servers": [_server("reports", "https://service.example/other")]}
            ),
            no_connections,
            False,
        ),
        (session, saved.model_copy(update={"tools": [toolset]}), no_connections, False),
        (_with_pairs(choice, sibling), saved, no_connections, True),
        (_with_pairs(sibling), saved, no_connections, False),
        (_arrays(session, tools=[toolset, toolset]), saved, no_connections, False),
        (session, saved, DoorConnections(frozenset({"reports"}), frozenset()), False),
        (session, saved, DoorConnections(frozenset(), frozenset({"invalid address"})), False),
        *(
            (
                _arrays(session, mcp_servers=[server, _server("alias", url)]),
                saved,
                no_connections,
                False,
            )
            for url in (choice.registration.local_url, choice.registration.upstream_url)
        ),
    ):
        before = (current.model_dump(), original.model_dump())
        assert (
            ordinary_connections_clear(current, original, choice, "summary", connections)
            is expected
        )
        assert (current.model_dump(), original.model_dump()) == before


def test_relay_scope_clear_checks_saved_and_effective_plain_relays(
    settings, snapshot, choices, historical_mount
):
    from daimon.core.door_comparison import relay_scope_clear

    effective = _with_pairs(*choices)
    saved = ma_agent(name="reader", tenant_id=TENANT)
    servers = effective.agent.mcp_servers
    ordinary = _server("ordinary", "https://host.example/mcp-identity/ordinary")
    external = _server("external", "https://external.example/mcp")
    scoped = _server("new-scoped", "https://host.example/mcp-identity/new-scoped")
    scoped_ordinary_settings = _settings(
        additional=(_SIBLING, {**_ORDINARY_RELAY, "channel_scoped": True})
    )
    receiver = _server("alias", "https://host.example/mcp-identity/reports")
    historical = snapshot.model_copy(update={"door_mount": historical_mount})
    cases = (
        (
            settings,
            snapshot,
            saved.model_copy(update={"mcp_servers": [receiver]}),
            effective,
            False,
        ),
        (settings, snapshot, saved, effective, True),
        (settings, snapshot, saved, _arrays(effective, mcp_servers=[*servers, ordinary]), True),
        (settings, snapshot, saved, _arrays(effective, mcp_servers=[*servers, external]), True),
        (settings, snapshot, saved.model_copy(update={"mcp_servers": [scoped]}), effective, False),
        (settings, snapshot, saved, _arrays(effective, mcp_servers=[*servers, scoped]), False),
        (
            scoped_ordinary_settings,
            snapshot,
            saved,
            _arrays(effective, mcp_servers=[*servers, ordinary]),
            False,
        ),
        (settings, historical, saved, effective, False),
        (settings, snapshot, saved.model_copy(update={"mcp_servers": None}), effective, False),
        (settings, snapshot, saved, _arrays(effective, tools=None), False),
    )
    for config, recorded, template, returned, expected in cases:
        before = (template.model_dump(warnings=False), returned.model_dump(warnings=False))
        assert relay_scope_clear(config, recorded, template, returned) is expected
        assert (template.model_dump(warnings=False), returned.model_dump(warnings=False)) == before


def test_unheld_installation_refuses_each_recorded_hold(snapshot, token):
    from daimon.core.door_comparison import unheld_installation

    origin = _origin()
    assert unheld_installation(token.authority, origin, snapshot) is True
    for hold in (
        TurnHold("discord", _PARENT, client=False),
        TurnHold("discord", _PARENT, client=False, relay=True),
    ):
        assert unheld_installation(replace(token.authority, hold=hold), origin, snapshot) is False
    for field in ("mcp_hold", "memory_scope"):
        for value in ("held", ""):
            assert (
                unheld_installation(
                    token.authority, origin, snapshot.model_copy(update={field: value})
                )
                is False
            )
    for field in ("sender_foreign", "shared_channel"):
        assert (
            unheld_installation(token.authority, origin.model_copy(update={field: True}), snapshot)
            is False
        )


@pytest.fixture
async def confirmed_room(certified_room: CertifiedRoom):
    room = certified_room
    candidate = await room.candidate()
    async with room.outer(5) as outer:
        confirmed = await confirm_signed_evidence(outer, candidate=candidate)
    assert isinstance(confirmed, SignedEvidence), confirmed
    return candidate, confirmed


def test_current_permission_requires_one_matching_unheld_asker(confirmed_room, monkeypatch):
    from daimon.core import door_comparison
    from daimon.core.door_comparison import require_current_permission
    from daimon.core.turn.admission import require_public_discord_permission

    subjects: list[Subject] = []

    def observe_permission(
        policy: TenantAccessPolicy, *, subject: Subject, agent: AgentRef, place: Place
    ) -> None:
        subjects.append(subject)
        require_public_discord_permission(policy, subject=subject, agent=agent, place=place)

    monkeypatch.setattr(door_comparison, "require_public_discord_permission", observe_permission)

    candidate, evidence = confirmed_room
    origin = _origin(tenant=evidence.tenant_id, parent=GENERAL, thread=THREAD)
    saved = ma_agent(name="reader", tenant_id=evidence.tenant_id, id=_AGENT_ID)
    assert require_current_permission(origin, evidence, saved) is None
    (subject,) = subjects

    matching_policy = evidence.policy.model_copy(
        update={"agent_rules": {"reader": AgentRule(invoker_role_ids=(TEAM,))}}
    )
    assert (
        require_current_permission(origin, replace(evidence, policy=matching_policy), saved) is None
    ), "verified membership and the matching role should permit the read"
    missing_role_policy = evidence.policy.model_copy(
        update={"agent_rules": {"reader": AgentRule(invoker_role_ids=("740000000000000001",))}}
    )
    with pytest.raises(AdmissionDenied) as error:
        require_current_permission(origin, replace(evidence, policy=missing_role_policy), saved)
    assert error.value.reason == "invoker_not_allowed", (
        "a missing required role should refuse the read"
    )

    assert subject.verified_membership is True, "the comparison has verified room evidence"
    assert subject.membership_fresh is False, "stored room evidence has no fresh membership lookup"
    assert subject.platform_user_id == ASKER, "permission should be checked for the asker"
    assert subject.role_ids == (TEAM,), "permission should use the viewer's exact roles"

    asker = next(v for v in evidence.viewers if v.discord_id == ASKER)
    mismatches = [
        (origin.model_copy(update={field: value}), evidence, saved)
        for field, value in {
            "tenant_id": UUID(int=99),
            "parent_channel_id": _PARENT,
            "thread_id": _THREAD,
            "platform": "other",
            "public_thread": False,
        }.items()
    ]
    mismatches.extend(
        [
            (
                origin,
                replace(evidence, viewers=tuple(v for v in evidence.viewers if v != asker)),
                saved,
            ),
            (origin, replace(evidence, viewers=(*evidence.viewers, asker)), saved),
            (origin, evidence, saved.model_copy(update={"id": "ag_other"})),
            (
                origin,
                evidence,
                saved.model_copy(
                    update={
                        "name": "other",
                        "metadata": {
                            **saved.metadata,
                            "daimon_name": "reader",
                        },
                    }
                ),
            ),
            (origin, candidate, saved),
        ]
    )
    for field in ("shared_channel", "sender_foreign"):
        mismatches.append(
            (
                origin.model_copy(update={field: True, "role": Role.ADMIN}),
                replace(evidence, asker_platform_admin=True),
                saved,
            )
        )
    for changed_origin, changed_evidence, changed_saved in mismatches:
        with pytest.raises(AdmissionDenied) as error:
            require_current_permission(changed_origin, changed_evidence, changed_saved)
        assert error.value.reason == "invoker_not_allowed"
        assert str(error.value) == "invoker_not_allowed"


@pytest.mark.parametrize(
    ("role", "platform_admin", "bypass", "agent_role", "allowed"),
    [
        (Role.USER, False, True, False, False),
        (Role.USER, True, True, False, False),
        (Role.ADMIN, False, True, False, False),
        (Role.ADMIN, True, True, False, True),
        (Role.ADMIN, True, False, False, False),
        (Role.ADMIN, True, True, True, False),
    ],
)
def test_current_permission_requires_both_administration_facts(
    confirmed_room,
    role,
    platform_admin,
    bypass,
    agent_role,
    allowed,
):
    from daimon.core.door_comparison import require_current_permission

    _, evidence = confirmed_room
    origin = _origin(tenant=evidence.tenant_id, parent=GENERAL, thread=THREAD).model_copy(
        update={"role": role}
    )
    saved = ma_agent(name="reader", tenant_id=evidence.tenant_id, id=_AGENT_ID)
    policy = evidence.policy.model_copy(
        update={
            "invoker_user_ids": ("740000000000000001",),
            "invoker_role_ids": ("740000000000000002",),
            "invoker_admin_bypass": bypass,
            "agent_rules": {"reader": AgentRule(invoker_role_ids=("740000000000000003",))}
            if agent_role
            else {},
        }
    )
    observed = replace(evidence, policy=policy, asker_platform_admin=platform_admin)
    if allowed:
        assert require_current_permission(origin, observed, saved) is None
    else:
        with pytest.raises(AdmissionDenied) as error:
            require_current_permission(origin, observed, saved)
        assert error.value.reason == "invoker_not_allowed"


def test_seals_match_requires_the_complete_canonical_set(mapping, token):
    from daimon.core.door_comparison import seals_match

    stamp = origin_stamp(channel_id=_PARENT, thread_id=_THREAD)
    policy = TenantAccessPolicy()
    limited = TenantAccessPolicy(channel_rules={_PARENT: ChannelRule(readers="inside")})
    both = replace(token.authority, seal_ids=frozenset({_PARENT, _THREAD}))
    both_metadata = {**stamp, MA_METADATA_KEY_SEALED: "200,300"}
    for recorded, authority, metadata, effective, expected in (
        ((), token.authority, stamp, policy, True),
        (None, token.authority, stamp, policy, False),
        (("200", "200"), token.authority, stamp, policy, False),
        (("",), token.authority, stamp, policy, False),
        ((" 200",), token.authority, stamp, policy, False),
        (("200,300",), token.authority, stamp, policy, False),
        (("true",), token.authority, stamp, policy, False),
        (("\x00unknown-seal",), token.authority, stamp, policy, False),
        (("300", "200"), both, both_metadata, limited, True),
        (("200",), both, both_metadata, policy, False),
        ((), token.authority, stamp, limited, False),
        (("200", "300"), both, both_metadata, policy, True),
        ((), token.authority, {**stamp, MA_METADATA_KEY_SEALED: ""}, policy, False),
        (("200", "300"), both, {**stamp, MA_METADATA_KEY_SEALED: "true"}, policy, False),
        (("200", "300"), both, {**stamp, MA_METADATA_KEY_SEALED: "200,200,300"}, policy, False),
        (("200", "300"), both, {**stamp, MA_METADATA_KEY_SEALED: "300,200"}, policy, False),
        ((), token.authority, {**stamp, MA_METADATA_KEY_CHANNEL: "201"}, policy, False),
        ((), token.authority, {**stamp, MA_METADATA_KEY_THREAD: "301"}, policy, False),
    ):
        assert (
            seals_match(
                authority,
                mapping.model_copy(update={"seal_ids": recorded}),
                metadata,
                effective,
                _PARENT,
                _THREAD,
            )
            is expected
        ), (recorded, metadata)


def _memory(store, access="read_write"):
    return {"type": "memory_store", "memory_store_id": store, "access": access}


@pytest.mark.parametrize(
    ("store_ids", "origin_posture", "snapshot_read_only", "mounts", "expected"),
    [
        (("shared", None), False, False, [_memory("shared")], True),
        ((None, "personal"), False, False, [_memory("personal")], True),
        (("shared", "personal"), False, False, [_memory("shared"), _memory("personal")], True),
        (("shared", None), True, False, [_memory("shared")], False),
        ((None, "personal"), False, True, [_memory("personal")], False),
        (
            ("shared", "personal"),
            True,
            False,
            [_memory("shared"), _memory("personal", "read_only")],
            False,
        ),
        (
            ("shared", "personal"),
            True,
            False,
            [_memory("shared", "read_only"), _memory("personal", "read_only")],
            True,
        ),
        (("shared", None), False, False, [_memory("shared", "read_only")], True),
        ((None, None), None, False, [], False),
        ((None, None), True, False, [], True),
        (("shared", "personal"), False, False, [_memory("shared")], False),
        ((None, None), False, False, [_memory("shared")], False),
        (("shared", None), False, False, [_memory("shared"), _memory("shared")], False),
        (("shared", "shared"), False, False, [_memory("shared")], False),
        (("shared", None), False, False, [_memory("shared"), {"type": "unknown"}], False),
        (("shared", None), False, False, None, False),
        (("shared", None), False, False, [_memory("shared", "unknown")], False),
    ],
)
def test_memory_access_never_gets_broader(
    confirmed_room,
    snapshot,
    store_ids,
    origin_posture,
    snapshot_read_only,
    mounts,
    expected,
):
    from daimon.core.door_comparison import memory_access_permitted

    _, evidence = confirmed_room
    shared, personal = store_ids
    snapshot = snapshot.model_copy(
        update={
            "memory_store_id": shared,
            "personal_memory_store_id": personal,
            "memory_read_only": snapshot_read_only,
        }
    )
    origin = _origin().model_copy(update={"memory_read_only": origin_posture})
    session = ma_session(
        resources=[
            m for m in mounts or () if m["type"] == "memory_store" and m["access"] != "unknown"
        ]
    )
    if mounts is None:
        session.model_fields_set.remove("resources")
    elif mounts and mounts[-1]["type"] == "unknown":
        session = session.model_copy(update={"resources": [*session.resources, mounts[-1]]})
    elif mounts and mounts[-1]["access"] == "unknown":
        resource = ma_session(resources=[_memory("shared")]).resources[0]
        session = session.model_copy(
            update={"resources": [resource.model_copy(update={"access": "unknown"})]}
        )
    assert (
        memory_access_permitted(
            origin, snapshot, session, evidence, AgentRef.of("reader"), frozenset()
        )
        is expected
    )


def test_memory_access_respects_room_facts_and_inherited_seals(confirmed_room, snapshot):
    from daimon.core.access_policy import attach_automatic_rules
    from daimon.core.door_comparison import memory_access_permitted

    _, evidence = confirmed_room
    policy = TenantAccessPolicy(
        agent_rules={"reader": AgentRule(runs_in=(GENERAL,))},
        channel_rules={GENERAL: ChannelRule(readers="own", writers="own")},
    )
    wide = attach_automatic_rules(policy, {GENERAL: ChannelRule()}, unknown_narrow=False)
    snapshot = snapshot.model_copy(update={"memory_store_id": "shared"})
    session = ma_session(
        resources=[
            _memory("shared"),
            {
                "type": "file",
                "id": "res_file",
                "file_id": "file_test",
                "mount_path": "/mnt/file",
                "created_at": NOW,
                "updated_at": NOW,
            },
            {
                "type": "github_repository",
                "id": "res_repo",
                "url": "https://example.com/repo",
                "mount_path": "/mnt/repo",
                "checkout": {"type": "branch", "name": "main"},
                "created_at": NOW,
                "updated_at": NOW,
            },
        ]
    )
    for effective, claim, seals, expected in (
        (wide, "team", frozenset({GENERAL, THREAD, f"{GENERAL}:{THREAD}"}), True),
        (wide, "team", frozenset({_PARENT}), False),
        (wide, "narrow", frozenset({GENERAL}), True),
        (
            attach_automatic_rules(
                policy, {GENERAL: ChannelRule(readers="inside")}, unknown_narrow=False
            ),
            "team",
            frozenset({GENERAL}),
            False,
        ),
        (
            attach_automatic_rules(policy, {}, unknown_narrow=True),
            "team",
            frozenset({GENERAL}),
            False,
        ),
        (
            attach_automatic_rules(policy, {}, unknown_narrow=False, facts_missing=True),
            "team",
            frozenset({GENERAL}),
            False,
        ),
    ):
        assert (
            memory_access_permitted(
                _origin(),
                snapshot,
                session,
                replace(evidence, policy=effective, room_claim=claim),
                AgentRef.of("reader"),
                seals,
            )
            is expected
        )


@pytest.mark.parametrize("internal", [True, False])
def test_read_document_for_uses_only_confirmed_public_evidence(
    certified_room: CertifiedRoom, confirmed_room, internal
):
    from daimon.core.door_comparison import read_document_for

    candidate, evidence = confirmed_room
    closed = "discord:700000000000000001:720000000000000099"
    evidence = replace(
        evidence,
        history=replace(evidence.history, closed_threads=(closed,)),
        all_readers_internal=internal,
    )
    expected = Document(
        "tools",
        LiveCaller(Person(str(certified_room.caller.person))),
        Read(),
        Placed(
            "space",
            GENERAL,
            THREAD,
            certified_room.revision,
            spaces=(Space("north", "member", {}),),
            history=History(
                (f"discord:{GUILD}:{GENERAL}",), (closed,), (f"discord:{GUILD}:{THREAD}",), "closed"
            ),
            all_readers_internal=internal,
        ),
    )
    result = read_document_for(evidence)
    encoded = document_text(result)
    assert (
        '"history":{"closed_threads":["discord:700000000000000001:720000000000000099"],'
        '"open_threads":["discord:700000000000000001:720000000000000004"],'
        '"rooms":["discord:700000000000000001:720000000000000001"],'
        '"unlisted_threads":"closed"}'
    ) in encoded
    assert result == expected
    assert read_document(encoded) == result
    assert document_text(read_document(encoded)) == encoded
    assert result.place.all_readers_internal is internal
    assert (
        result.caller.person.email,
        result.caller.person.email_how,
        result.caller.person.github_id,
    ) == (None, None, None)
    assert (result.place.reader_emails, result.place.own, result.place.private_coverage) == (
        None,
        None,
        None,
    )
    for viewer in evidence.viewers:
        assert viewer.discord_id not in encoded
        assert all(role not in encoded for role in viewer.role_ids)
    assert isinstance(candidate, EvidenceCandidate)
    with pytest.raises(TypeError, match="^confirmed receiver evidence required$"):
        read_document_for(candidate)
