import json
from base64 import urlsafe_b64encode
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from hashlib import sha256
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
from daimon.core.door_execution import ExecutionFacts, ExecutionPin, ExecutionRefused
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
from daimon.core.session_snapshot import DoorMount, DoorSlot, SessionSnapshot
from daimon.core.signed_evidence import EvidenceCandidate, SignedEvidence, confirm_signed_evidence
from daimon.core.stores.domain import ProofExecution, Role, ThreadSessionRow, TurnOriginRow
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
from pydantic import BaseModel, ValidationError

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


def _slot(registration, *, sibling=False):
    return DoorSlot(
        name=registration.name,
        digest=registration.digest,
        local_url=registration.local_url,
        channel_scoped=False,
        credential_id="credential-2" if sibling else "credential-1",
        first_jti=str(_SIBLING_JTI if sibling else _FIRST_JTI),
    )


@pytest.fixture
def choices(settings):
    registrations = {item.name: item for item in eligible_door_registrations(settings)}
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
        door_mount=DoorMount(
            relay_vault_id="relay",
            execution_vault_id="execution",
            slots=(_slot(choices[0].registration),),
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


def _encoded_attempt(identity):
    return json.dumps(identity, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


def _attempt_digest(body):
    return urlsafe_b64encode(sha256(body).digest()).decode("ascii").rstrip("=")


def _proof_inputs(settings, execution, token):
    return {
        "settings": settings,
        "execution": execution,
        "credential": token,
        "turn_deadline": _TURN_DEADLINE,
    }


def _with_proof_value(root, path, value):
    if not path:
        return value
    member, *rest = path
    if isinstance(root, dict):
        return root | {member: _with_proof_value(root[member], rest, value)}
    if isinstance(root, tuple):
        return (*root[:member], _with_proof_value(root[member], rest, value), *root[member + 1 :])
    updated = _with_proof_value(getattr(root, member), rest, value)
    if isinstance(root, BaseModel):
        return root.model_copy(update={member: updated})
    return replace(root, **{member: updated})


def _refused_proof(inputs, reason):
    with pytest.raises(ExecutionRefused) as refused:
        door_comparison.write_execution(**inputs)
    assert refused.value.reason == reason
    assert refused.value.args == (reason,)
    assert str(refused.value) == reason


def test_write_execution_vector(settings, execution, token, monkeypatch):
    inputs = _proof_inputs(settings, execution, token)
    bodies = []
    digest = door_comparison.digest

    def observe_digest(body):
        bodies.append(body.encode("utf-8"))
        return digest(body)

    monkeypatch.setattr(door_comparison, "digest", observe_digest)
    proof = door_comparison.write_execution(**inputs)
    assert proof == ProofExecution(
        origin_id=str(UUID(int=8)),
        mapping_id=str(UUID(int=7)),
        token_id=str(_FIRST_JTI),
        recovery_deadline=_TURN_DEADLINE,
        attempt_digest=_ATTEMPT_DIGEST,
    )
    assert bodies == [_ATTEMPT_BYTES]
    assert (
        sha256(_ATTEMPT_BYTES).hexdigest()
        == "712831eb3a228cd48ef5f0f527f5a48b58c38249f0e35e8e259d45ebfba2912f"
    )
    assert _attempt_digest(_ATTEMPT_BYTES) == proof.attempt_digest
    for micros, stamp in (
        (0, "2026-12-19T00:30:00Z"),
        (100000, "2026-12-19T00:30:00.100000Z"),
    ):
        deadline = _TURN_DEADLINE.replace(microsecond=micros)
        timed = door_comparison.write_execution(**(inputs | {"turn_deadline": deadline}))
        serialized = timed.model_dump_json()
        assert json.loads(serialized)["recovery_deadline"] == stamp
        assert ProofExecution.model_validate_json(serialized) == timed


_SNAPSHOT = ("execution", "mapping", "effective_config")
_MOUNT = (*_SNAPSHOT, "door_mount")
_MOUNT_SLOT = (*_MOUNT, "slots", 0)
_PIN = ("execution", "pin")
_LEASE = ("execution", "lease")
_ORIGIN = ("execution", "origin")
_MAPPING = ("execution", "mapping")
_AUTHORITY = ("credential", "authority")
_RELAY = (*_AUTHORITY, "relay")
_REGISTRATION = (*_AUTHORITY, "registration")


@pytest.mark.parametrize(
    "case",
    [
        "tenant",
        "account",
        "agent_name",
        "origin_id",
        "message",
        "parent",
        "thread",
        "mapping",
        "provider_session",
        "provider_agent",
        "grant",
        "binding_id",
        "generation",
        "mapped_channel",
        "empty_channel",
        "holder",
        "fence",
        "turn_id",
        "acquired_at",
        "relay_vault",
        "execution_vault",
        "absent_vault",
        "credential_id",
        "jti",
    ],
)
def test_write_execution_binds_each_attempt_input(settings, execution, token, case):
    inputs = _proof_inputs(settings, execution, token)
    identity = json.loads(_ATTEMPT_BYTES)
    slot = identity[18]
    if case == "tenant":
        agent = UUID("2a1997d0-e603-5f3c-8790-becbb646fcb7")
        identity[2], identity[4], slot[0] = str(_NEW_UUID), str(agent), str(_NEW_UUID)
        changes = {
            (*_PIN, "tenant_id"): _NEW_UUID,
            (*_PIN, "agent_id"): agent,
            (*_AUTHORITY, "tenant_id"): _NEW_UUID,
            (*_AUTHORITY, "agent_id"): agent,
            (*_MAPPING, "tenant_id"): _NEW_UUID,
            (*_ORIGIN, "tenant_id"): _NEW_UUID,
        }
    elif case == "account":
        identity[3] = slot[4] = str(_NEW_UUID)
        changes = {
            (*source, "account_id"): _NEW_UUID for source in (_PIN, _AUTHORITY, _MAPPING, _ORIGIN)
        }
    elif case == "agent_name":
        settings = _settings(reports={"agents": ["other"]}, additional=(_SIBLING, _ORDINARY_RELAY))
        registration = next(
            item for item in eligible_door_registrations(settings) if item.name == "reports"
        )
        identity[5] = "other"
        changes = {
            ("settings",): settings,
            (*_PIN, "agent_name"): "other",
            (*_RELAY, "agent_name"): "other",
            (*_SNAPSHOT, "agent_name"): "other",
            (*_ORIGIN, "responder_name"): "other",
            _REGISTRATION: registration,
            (*_MOUNT_SLOT, "digest"): registration.digest,
        }
    elif case == "origin_id":
        identity[6] = str(_NEW_UUID)
        changes = {(*_PIN, "origin_id"): _NEW_UUID, (*_ORIGIN, "id"): _NEW_UUID}
    elif case == "message":
        identity[7] = "501"
        changes = {
            (*_PIN, "message_id"): "501",
            (*_ORIGIN, "platform_message_id"): "501",
            (*_ORIGIN, "direct_mention_message_id"): "501",
        }
    elif case == "parent":
        identity[8] = "201"
        changes = {
            (*_PIN, "parent_id"): "201",
            (*_ORIGIN, "parent_channel_id"): "201",
            (*_MAPPING, "origin_channel_id"): "201",
        }
    elif case == "thread":
        identity[9] = slot[3] = "301"
        changes = {
            (*_PIN, "thread_id"): "301",
            (*_ORIGIN, "thread_id"): "301",
            (*_MAPPING, "thread_id"): "301",
            (*_MAPPING, "origin_thread_id"): "301",
        }
    elif case == "mapping":
        identity[10] = str(_NEW_UUID)
        changes = {
            (*_PIN, "mapping_id"): _NEW_UUID,
            (*_MAPPING, "id"): _NEW_UUID,
            (*_RELAY, "session_key"): _NEW_UUID,
        }
    elif case == "provider_session":
        identity[11] = "session-2"
        changes = {(*_PIN, "ma_session_id"): "session-2", (*_MAPPING, "ma_session_id"): "session-2"}
    elif case == "provider_agent":
        agent = UUID("0e0c55cc-869f-5ce4-9ded-b969c584f688")
        identity[4], identity[12] = str(agent), "agent-2"
        changes = {
            (*_PIN, "ma_agent_id"): "agent-2",
            (*_MAPPING, "ma_agent_id"): "agent-2",
            (*_SNAPSHOT, "ma_agent_id"): "agent-2",
            (*_ORIGIN, "responder_ma_agent_id"): "agent-2",
            (*_PIN, "agent_id"): agent,
            (*_AUTHORITY, "agent_id"): agent,
        }
    elif case == "grant":
        identity[13] = str(_NEW_UUID)
        changes = {
            (*_PIN, "grant"): str(_NEW_UUID),
            (*_RELAY, "grant"): str(_NEW_UUID),
            (*_ORIGIN, "chat_session_id"): str(_NEW_UUID),
            (*_SNAPSHOT, "chat_session_id"): str(_NEW_UUID),
        }
    elif case == "binding_id":
        identity[16] = "binding-2"
        changes = {(*_PIN, "binding_id"): "binding-2"}
    elif case == "generation":
        identity[17] = 2
        changes = {(*_PIN, "generation"): 2}
    elif case in ("mapped_channel", "empty_channel"):
        channel = "201" if case == "mapped_channel" else ""
        slot[2] = channel
        changes = {(*_MAPPING, "channel_id"): channel or None}
    elif case == "holder":
        identity[19] = "holder-2"
        changes = {
            (*_PIN, "holder"): "holder-2",
            (*_LEASE, "holder"): "holder-2",
            (*_ORIGIN, "lease_holder"): "holder-2",
        }
    elif case == "fence":
        identity[20] = 2
        changes = {(*_PIN, "fence"): 2, (*_LEASE, "fence"): 2, (*_ORIGIN, "lease_fence"): 2}
    elif case == "turn_id":
        identity[21] = "turn-2"
        changes = {(*_PIN, "turn_id"): "turn-2", (*_LEASE, "turn_id"): "turn-2"}
    elif case == "acquired_at":
        identity[22] = "2026-12-19T00:00:00.000001Z"
        changes = {
            (*_PIN, "acquired_at"): NOW.replace(microsecond=1),
            (*_LEASE, "acquired_at"): NOW.replace(microsecond=1),
        }
    elif case == "relay_vault":
        identity[23] = "relay-2"
        changes = {(*_MOUNT, "relay_vault_id"): "relay-2"}
    elif case in ("execution_vault", "absent_vault"):
        identity[24] = "execution-2" if case == "execution_vault" else None
        changes = {(*_MOUNT, "execution_vault_id"): identity[24]}
    elif case == "credential_id":
        identity[25] = "credential-2"
        changes = {(*_MOUNT_SLOT, "credential_id"): "credential-2"}
    else:
        assert case == "jti"
        identity[26] = str(_NEW_UUID)
        changes = {("credential", "jti"): _NEW_UUID, (*_MOUNT_SLOT, "first_jti"): str(_NEW_UUID)}
    if case in ("tenant", "account", "thread", "mapped_channel", "empty_channel"):
        tenant, platform, channel, thread, account = slot
        channel_ref = ChannelRef(tenant_id=tenant, platform=platform, channel_id=channel)
        new_slot = Slot(thread=ThreadRef(channel=channel_ref, thread_id=thread), account_id=account)
        changes |= {(*_PIN, "slot"): new_slot, (*_LEASE, "slot"): new_slot}
    assert _encoded_attempt(json.loads(_ATTEMPT_BYTES)) == _ATTEMPT_BYTES
    assert _attempt_digest(_ATTEMPT_BYTES) == _ATTEMPT_DIGEST
    for path, value in changes.items():
        inputs = _with_proof_value(inputs, path, value)
    proof = door_comparison.write_execution(**inputs)
    assert proof.attempt_digest == _attempt_digest(_encoded_attempt(identity))
    assert proof.attempt_digest != _ATTEMPT_DIGEST
    assert proof.origin_id == identity[6]
    assert proof.mapping_id == identity[10]
    assert proof.token_id == identity[26]
    assert proof.recovery_deadline == _TURN_DEADLINE
    if case == "empty_channel":
        explicit = _with_proof_value(inputs, (*_MAPPING, "channel_id"), "")
        assert door_comparison.write_execution(**explicit) == proof
        for invalid in (False, 0):
            malformed = _with_proof_value(inputs, (*_MAPPING, "channel_id"), invalid)
            _refused_proof(malformed, "invalid")


@pytest.mark.parametrize(
    "case",
    [
        "tenant",
        "account",
        "agent",
        "agent_name",
        "mapping",
        "grant",
        "sibling",
        "jti",
        "digest",
        "url",
        "scope",
    ],
)
def test_write_execution_rejects_foreign_installation(settings, execution, token, choices, case):
    inputs = _proof_inputs(settings, execution, token)
    if case == "agent_name":
        settings = _settings(
            reports={"agents": ["reader", "other"]}, additional=(_SIBLING, _ORDINARY_RELAY)
        )
        registration = next(
            item for item in eligible_door_registrations(settings) if item.name == "reports"
        )
        inputs = _with_proof_value(inputs, ("settings",), settings)
        inputs = _with_proof_value(inputs, _REGISTRATION, registration)
        inputs = _with_proof_value(inputs, (*_MOUNT_SLOT, "digest"), registration.digest)
        mounted = inputs["execution"].mapping.effective_config
        assert door_comparison.installed_slot(settings, inputs["credential"], mounted) is not None
        inputs = _with_proof_value(inputs, (*_RELAY, "agent_name"), "other")
        assert door_comparison.installed_slot(settings, inputs["credential"], mounted) is not None
    elif case == "sibling":
        inputs = _with_proof_value(inputs, _REGISTRATION, choices[1].registration)
        inputs = _with_proof_value(inputs, ("credential", "jti"), _SIBLING_JTI)
    else:
        path, value = {
            "tenant": ((*_AUTHORITY, "tenant_id"), _NEW_UUID),
            "account": ((*_AUTHORITY, "account_id"), _NEW_UUID),
            "agent": ((*_AUTHORITY, "agent_id"), _NEW_UUID),
            "mapping": ((*_RELAY, "session_key"), _NEW_UUID),
            "grant": ((*_RELAY, "grant"), str(_NEW_UUID)),
            "jti": (("credential", "jti"), _NEW_UUID),
            "digest": ((*_MOUNT_SLOT, "digest"), choices[1].registration.digest),
            "url": ((*_MOUNT_SLOT, "local_url"), "https://other.example/mcp"),
            "scope": ((*_MOUNT_SLOT, "channel_scoped"), True),
        }[case]
        inputs = _with_proof_value(inputs, path, value)
    _refused_proof(inputs, "changed")


_MIXED_PROOF_VALUES = {
    (*_PIN, "agent_id"): derive_agent_uuid(tenant_id=TENANT, ma_agent_id="agent-2"),
    (*_PIN, "slot", "account_id"): str(_NEW_UUID),
    (*_PIN, "slot", "thread", "thread_id"): "301",
    (*_PIN, "slot", "thread", "channel", "tenant_id"): str(_NEW_UUID),
    (*_PIN, "slot", "thread", "channel", "platform"): "slack",
    (*_LEASE, "slot", "thread", "channel", "channel_id"): "201",
    (*_LEASE, "holder"): "holder-2",
    (*_LEASE, "fence"): 2,
    (*_LEASE, "turn_id"): "turn-2",
    (*_LEASE, "acquired_at"): NOW.replace(microsecond=1),
    (*_MAPPING, "id"): _NEW_UUID,
    (*_MAPPING, "tenant_id"): _NEW_UUID,
    (*_MAPPING, "account_id"): _NEW_UUID,
    (*_MAPPING, "platform"): "slack",
    (*_MAPPING, "thread_id"): "301",
    (*_MAPPING, "channel_id"): "201",
    (*_MAPPING, "ma_session_id"): "session-2",
    (*_MAPPING, "ma_agent_id"): "agent-2",
    (*_MAPPING, "status"): "closed",
    (*_MAPPING, "origin_platform"): "slack",
    (*_MAPPING, "origin_channel_id"): "201",
    (*_MAPPING, "origin_thread_id"): "301",
    (*_MAPPING, "public_thread"): False,
    (*_MAPPING, "seal_ids"): ("seal-1",),
    (*_SNAPSHOT, "chat_session_id"): str(_NEW_UUID),
    (*_SNAPSHOT, "ma_agent_id"): "agent-2",
    (*_SNAPSHOT, "agent_name"): "other",
    (*_SNAPSHOT, "mcp_hold"): "held",
    (*_SNAPSHOT, "memory_scope"): "held",
    (*_ORIGIN, "id"): _NEW_UUID,
    (*_ORIGIN, "tenant_id"): _NEW_UUID,
    (*_ORIGIN, "account_id"): _NEW_UUID,
    (*_ORIGIN, "platform"): "slack",
    (*_ORIGIN, "chat_session_id"): str(_NEW_UUID),
    (*_ORIGIN, "parent_channel_id"): "201",
    (*_ORIGIN, "thread_id"): "301",
    (*_ORIGIN, "platform_message_id"): "501",
    (*_ORIGIN, "direct_mention_message_id"): "501",
    (*_ORIGIN, "responder_ma_agent_id"): "agent-2",
    (*_ORIGIN, "responder_name"): "other",
    (*_ORIGIN, "lease_holder"): "holder-2",
    (*_ORIGIN, "lease_fence"): 2,
    (*_ORIGIN, "attended"): False,
    (*_ORIGIN, "human_invocation"): False,
    (*_ORIGIN, "public_thread"): False,
    (*_ORIGIN, "sender_foreign"): True,
    (*_ORIGIN, "shared_channel"): True,
    (*_AUTHORITY, "hold"): TurnHold("discord", _PARENT, client=False),
}


def _proof_path_id(path):
    return ".".join(str(member) for member in path)


@pytest.mark.parametrize(
    "path",
    [*_MIXED_PROOF_VALUES, ("equivalent-offset",), ("absent-opener-thread",)],
    ids=_proof_path_id,
)
def test_write_execution_rejects_mixed_facts(settings, execution, token, path):
    inputs = _proof_inputs(settings, execution, token)
    if path == ("equivalent-offset",):
        offset = NOW.astimezone(timezone(timedelta(hours=2)))
        equivalent = _with_proof_value(inputs, (*_LEASE, "acquired_at"), offset)
        assert door_comparison.write_execution(**equivalent) == door_comparison.write_execution(
            **inputs
        )
    elif path == ("absent-opener-thread",):
        opener = _with_proof_value(inputs, (*_MAPPING, "origin_thread_id"), None)
        opener = _with_proof_value(opener, (*_MAPPING, "public_thread"), False)
        assert door_comparison.write_execution(**opener) == door_comparison.write_execution(
            **inputs
        )
    else:
        value = _MIXED_PROOF_VALUES[path]
        inputs = _with_proof_value(inputs, path, value)
        if path[:3] == (*_PIN, "slot"):
            inputs = _with_proof_value(inputs, (*_LEASE, *path[2:]), value)
        elif path == (*_PIN, "agent_id"):
            assert value != execution.pin.agent_id
            inputs = _with_proof_value(inputs, (*_AUTHORITY, "agent_id"), value)
        _refused_proof(inputs, "changed")


class _NoOffset(tzinfo):
    def utcoffset(self, instant):
        return None


_TIME_PATHS = (
    (*_PIN, "acquired_at"),
    (*_LEASE, "acquired_at"),
    (*_LEASE, "expires_at"),
    (*_ORIGIN, "expires_at"),
    ("execution", "checked_at"),
    ("credential", "expires_at"),
    ("turn_deadline",),
)
_TEXT_PATHS = (
    *(
        (*_PIN, field)
        for field in (
            "agent_name",
            "ma_session_id",
            "ma_agent_id",
            "binding_id",
            "holder",
            "turn_id",
            "grant",
            "message_id",
            "parent_id",
            "thread_id",
        )
    ),
    *(
        (*source, "slot", "thread", "channel", field)
        for source in (_PIN, _LEASE)
        for field in ("tenant_id", "platform", "channel_id")
    ),
    *(
        (*source, "slot", *field)
        for source in (_PIN, _LEASE)
        for field in (("account_id",), ("thread", "thread_id"))
    ),
    (*_LEASE, "holder"),
    (*_LEASE, "turn_id"),
    *(
        (*_MAPPING, field)
        for field in (
            "platform",
            "status",
            "ma_session_id",
            "ma_agent_id",
            "thread_id",
            "channel_id",
            "origin_platform",
            "origin_channel_id",
            "origin_thread_id",
        )
    ),
    *(
        (*_ORIGIN, field)
        for field in (
            "chat_session_id",
            "platform",
            "parent_channel_id",
            "thread_id",
            "platform_message_id",
            "direct_mention_message_id",
            "responder_name",
            "responder_ma_agent_id",
            "lease_holder",
        )
    ),
    *(
        (*_SNAPSHOT, field)
        for field in (
            "agent_name",
            "ma_agent_id",
            "chat_session_id",
            "vault_id",
            "mcp_hold",
            "memory_scope",
        )
    ),
    (*_MOUNT, "relay_vault_id"),
    (*_MOUNT, "execution_vault_id"),
    *(
        (*_MOUNT_SLOT, field)
        for field in ("name", "digest", "local_url", "credential_id", "first_jti")
    ),
    (*_RELAY, "agent_name"),
    (*_RELAY, "grant"),
    *((*_REGISTRATION, field) for field in ("name", "digest", "local_url", "upstream_url")),
)
_OPTIONAL_TEXT_PATHS = {
    (*_MAPPING, "channel_id"),
    (*_MAPPING, "origin_thread_id"),
    (*_MOUNT, "execution_vault_id"),
    (*_SNAPSHOT, "mcp_hold"),
    (*_SNAPSHOT, "memory_scope"),
}
_UUID_PATHS = (
    *(
        (*_PIN, field)
        for field in ("tenant_id", "account_id", "agent_id", "mapping_id", "origin_id")
    ),
    *(
        (*source, field)
        for source in (_MAPPING, _ORIGIN)
        for field in ("id", "tenant_id", "account_id")
    ),
    *((*_AUTHORITY, field) for field in ("tenant_id", "account_id", "agent_id")),
    ("credential", "jti"),
    (*_RELAY, "session_key"),
)
_INT_PATHS = (
    (*_PIN, "fence"),
    (*_PIN, "generation"),
    (*_LEASE, "fence"),
    (*_ORIGIN, "lease_fence"),
)
_BOOL_PATHS = (
    (*_MAPPING, "public_thread"),
    (*_MOUNT_SLOT, "channel_scoped"),
    *(
        (*_ORIGIN, field)
        for field in (
            "attended",
            "human_invocation",
            "public_thread",
            "sender_foreign",
            "shared_channel",
        )
    ),
)
_CONTAINER_PATHS = (
    ("settings",),
    ("execution",),
    ("credential",),
    _PIN,
    _LEASE,
    _ORIGIN,
    _MAPPING,
    _AUTHORITY,
    _RELAY,
    _REGISTRATION,
    _SNAPSHOT,
    _MOUNT,
    (*_MOUNT, "slots"),
    _MOUNT_SLOT,
    *(
        (*source, "slot", *field)
        for source in (_PIN, _LEASE)
        for field in ((), ("thread",), ("thread", "channel"))
    ),
    (*_MAPPING, "seal_ids"),
    (*_AUTHORITY, "seal_ids"),
)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        *(
            pytest.param(path, value, id=f"{_proof_path_id(path)}-{case}")
            for paths, values in (
                (
                    _TIME_PATHS,
                    (
                        ("null", None),
                        ("wrong-type", "today"),
                        ("naive", NOW.replace(tzinfo=None)),
                        ("no-offset", NOW.replace(tzinfo=_NoOffset())),
                        ("underflow", datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=2)))),
                        (
                            "overflow",
                            datetime(9999, 12, 31, 23, 59, tzinfo=timezone(-timedelta(hours=2))),
                        ),
                    ),
                ),
                (
                    _TEXT_PATHS,
                    (
                        ("null", None),
                        ("wrong-type", 7),
                        ("blank", " "),
                        ("padded", " key"),
                        ("unicode", "\ud800"),
                        ("c0", "key\x00value"),
                        ("c1", "key\x85value"),
                    ),
                ),
                (_UUID_PATHS, (("null", None), ("text", str(_NEW_UUID)), ("wrong-type", 7))),
                (
                    _INT_PATHS,
                    (("null", None), ("text", "1"), ("nonpositive", 0), ("boolean", True)),
                ),
                (_BOOL_PATHS, (("null", None), ("integer", 1), ("text", "true"))),
                (_CONTAINER_PATHS, (("null", None), ("wrong-type", {}))),
            )
            for path in paths
            for case, value in values
            if not (value is None and path in _OPTIONAL_TEXT_PATHS)
        ),
        pytest.param((*_AUTHORITY, "hold"), "held", id="wrong-hold-type"),
        pytest.param((*_MOUNT, "slots"), (), id="no-slots"),
        pytest.param((*_MOUNT, "execution_vault_id"), "relay", id="duplicate-vault"),
        pytest.param((*_SNAPSHOT, "vault_id"), "relay", id="ordinary-vault-collision"),
        pytest.param((*_MOUNT_SLOT, "first_jti"), _FIRST_JTI.hex, id="noncanonical-first-jti"),
        pytest.param((*_REGISTRATION, "name"), "Invalid", id="invalid-registration-name"),
        pytest.param((*_REGISTRATION, "digest"), "invalid", id="invalid-registration-digest"),
        pytest.param(
            (*_REGISTRATION, "local_url"),
            "http://host.example/mcp",
            id="invalid-registration-local-url",
        ),
        pytest.param(
            (*_REGISTRATION, "upstream_url"),
            "http://host.example/mcp",
            id="invalid-registration-upstream-url",
        ),
        pytest.param((*_MOUNT_SLOT, "digest"), "invalid", id="invalid-slot-digest"),
        pytest.param((*_MOUNT_SLOT, "local_url"), "http://host.example/mcp", id="invalid-slot-url"),
        pytest.param((*_RELAY, "grant"), "invalid", id="invalid-relay"),
        pytest.param((*_PIN, "grant"), "invalid", id="invalid-pin-grant"),
        pytest.param((*_PIN, "parent_id"), _THREAD, id="pin-parent-equals-thread"),
        pytest.param((*_ORIGIN, "parent_channel_id"), _THREAD, id="origin-parent-equals-thread"),
        pytest.param((*_MAPPING, "thread_id"), "0300", id="noncanonical-thread"),
        pytest.param((*_MAPPING, "seal_ids"), ("seal-1", "seal-1"), id="duplicate-seal"),
        pytest.param((*_AUTHORITY, "seal_ids"), frozenset({"\x00unknown-seal"}), id="unknown-seal"),
        pytest.param((*_MOUNT, "slots"), "duplicate", id="duplicate-slots"),
    ],
)
def test_write_execution_rejects_malformed_facts(settings, execution, token, path, value):
    if value == "duplicate":
        slot = execution.mapping.effective_config.door_mount.slots[0]
        value = (slot, slot)
    inputs = _proof_inputs(settings, execution, token)
    if path in (("credential",), _AUTHORITY, (*_AUTHORITY, "tenant_id")):
        inputs = _with_proof_value(inputs, (*_MAPPING, "status"), "closed")
    else:
        inputs = _with_proof_value(inputs, (*_AUTHORITY, "tenant_id"), _NEW_UUID)
    _refused_proof(_with_proof_value(inputs, path, value), "invalid")


@pytest.mark.parametrize(
    ("case", "path", "offset", "expected"),
    [
        (
            "credential_earlier",
            ("credential", "expires_at"),
            timedelta(minutes=10),
            NOW + timedelta(minutes=10),
        ),
        ("turn_earlier", ("turn_deadline",), timedelta(minutes=20), NOW + timedelta(minutes=20)),
        ("equal_future", ("credential", "expires_at"), timedelta(minutes=30), _TURN_DEADLINE),
        ("equality", ("turn_deadline",), timedelta(0), "expired"),
        ("turn_before", ("turn_deadline",), -timedelta(microseconds=1), "expired"),
        (
            "turn_just_live",
            ("turn_deadline",),
            timedelta(microseconds=1),
            NOW.replace(microsecond=1),
        ),
        ("credential_equality", ("credential", "expires_at"), timedelta(0), "expired"),
        ("credential_before", ("credential", "expires_at"), -timedelta(microseconds=1), "expired"),
        (
            "credential_just_live",
            ("credential", "expires_at"),
            timedelta(microseconds=1),
            NOW.replace(microsecond=1),
        ),
        ("origin_equality", (*_ORIGIN, "expires_at"), timedelta(0), "expired"),
        ("origin_before", (*_ORIGIN, "expires_at"), -timedelta(microseconds=1), "expired"),
        ("origin_just_live", (*_ORIGIN, "expires_at"), timedelta(microseconds=1), _TURN_DEADLINE),
        ("lease_equality", (*_LEASE, "expires_at"), timedelta(seconds=30), "expired"),
        (
            "lease_below",
            (*_LEASE, "expires_at"),
            timedelta(seconds=29, microseconds=999999),
            "expired",
        ),
        (
            "lease_just_live",
            (*_LEASE, "expires_at"),
            timedelta(seconds=30, microseconds=1),
            _TURN_DEADLINE,
        ),
        ("changed_before_expired", ("turn_deadline",), timedelta(0), "changed"),
    ],
    ids=[
        "credential_earlier",
        "turn_earlier",
        "equal_future",
        "equality",
        "turn_before",
        "turn_just_live",
        "credential_equality",
        "credential_before",
        "credential_just_live",
        "origin_equality",
        "origin_before",
        "origin_just_live",
        "lease_equality",
        "lease_below",
        "lease_just_live",
        "changed_before_expired",
    ],
)
def test_write_execution_deadline(settings, execution, token, case, path, offset, expected):
    inputs = _proof_inputs(settings, execution, token)
    changed = _with_proof_value(inputs, path, NOW + offset)
    if case == "changed_before_expired":
        changed = _with_proof_value(changed, (*_LEASE, "acquired_at"), NOW.replace(microsecond=1))
    if isinstance(expected, str):
        _refused_proof(changed, expected)
    else:
        proof = door_comparison.write_execution(**changed)
        assert proof.recovery_deadline == expected and proof.recovery_deadline.tzinfo is UTC
        equivalent = _with_proof_value(
            changed, path, (NOW + offset).astimezone(timezone(timedelta(hours=2)))
        )
        assert door_comparison.write_execution(**equivalent) == proof
        original = door_comparison.write_execution(**inputs)
        assert proof.attempt_digest == original.attempt_digest
        assert (proof == original) is (expected == _TURN_DEADLINE)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        ((*_LEASE, "expires_at"), _EXPIRES + timedelta(minutes=10)),
        (("execution", "sampled_at"), 101.0),
        (("execution", "checked_at"), NOW + timedelta(seconds=1)),
        ((*_LEASE, "took_over"), True),
    ],
    ids=["renewal", "sample", "observation", "takeover"],
)
def test_write_execution_ignores_renewal(settings, execution, token, path, value):
    inputs = _proof_inputs(settings, execution, token)
    original = door_comparison.write_execution(**inputs)
    renewed = door_comparison.write_execution(**_with_proof_value(inputs, path, value))
    assert renewed == original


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


def test_installed_slot_requires_the_original_registration_and_token(
    settings, snapshot, token, choices
):
    from daimon.core.door_comparison import installed_slot

    mount = snapshot.door_mount
    (slot,) = mount.slots
    assert installed_slot(settings, token, snapshot) == slot
    other = _slot(choices[1].registration, sibling=True)
    for fields in ({"door_mount": None}, {"chat_session_id": None}, {"vault_id": None}):
        assert installed_slot(settings, token, snapshot.model_copy(update=fields)) is None, fields

    for fields in (
        {"digest": "other"},
        {"local_url": "https://host.example/mcp-identity/other"},
        {"channel_scoped": True},
        {"name": "unknown"},
    ):
        changed = slot.model_copy(update=fields)
        altered = snapshot.model_copy(
            update={"door_mount": mount.model_copy(update={"slots": (changed,)})}
        )
        assert installed_slot(settings, token, altered) is None, fields
    sibling_only = snapshot.model_copy(
        update={"door_mount": mount.model_copy(update={"slots": (other,)})}
    )
    assert installed_slot(settings, token, sibling_only) is None

    for authority in (
        replace(token.authority, relay=replace(token.authority.relay, agent_name="other")),
        replace(
            token.authority,
            registration=replace(
                token.authority.registration, upstream_url="https://other.example/mcp"
            ),
        ),
    ):
        assert installed_slot(settings, replace(token, authority=authority), snapshot) is None
    assert installed_slot(settings, replace(token, jti=_SIBLING_JTI), snapshot) is None

    invalid_mounts = [
        mount.model_copy(
            update={"slots": (slot, other.model_copy(update={field: getattr(slot, field)}))}
        )
        for field in ("name", "local_url", "credential_id", "first_jti")
    ]
    noncanonical = slot.model_copy(update={"first_jti": _FIRST_JTI.hex})
    invalid_mounts.append(mount.model_copy(update={"slots": (noncanonical,)}))
    for unvalidated in (
        *(snapshot.model_copy(update={"door_mount": invalid}) for invalid in invalid_mounts),
        snapshot.model_copy(update={"chat_session_id": "invalid"}),
        snapshot.model_copy(update={"vault_id": "relay"}),
        snapshot.model_copy(update={"vault_id": "execution"}),
    ):
        with pytest.raises(ValidationError):
            SessionSnapshot.model_validate(
                {name: getattr(unvalidated, name) for name in SessionSnapshot.model_fields}
            )
        assert installed_slot(settings, token, unvalidated) is None


@pytest.mark.parametrize(
    ("vaults", "expected"),
    [
        (["execution", "relay", "ordinary", "caller"], True),
        (["ordinary", "caller", "relay", "execution"], True),
        (["execution", "relay"], False),
        (["execution", "ordinary"], False),
        (["relay", "ordinary"], False),
        (["execution", "relay", "ordinary", "ordinary"], False),
        (["execution", "relay", "ordinary", ""], False),
        (["execution", "relay", "ordinary", " caller"], False),
        (["execution", "relay", "ordinary", 42], False),
        (("execution", "relay", "ordinary"), False),
    ],
)
def test_recorded_vaults_require_complete_distinct_membership(snapshot, vaults, expected):
    from daimon.core.door_comparison import recorded_vaults_present

    assert recorded_vaults_present(snapshot, vaults) is expected
    no_execution = snapshot.model_copy(
        update={"door_mount": snapshot.door_mount.model_copy(update={"execution_vault_id": None})}
    )
    assert recorded_vaults_present(no_execution, ["ordinary", "relay"]) is True
    # A session with no mount needs its own vault only; a damaged mount never counts as none.
    unmounted = snapshot.model_copy(update={"door_mount": None})
    assert recorded_vaults_present(unmounted, ["ordinary"]) is True
    assert recorded_vaults_present(unmounted, ["caller"]) is False
    damaged = snapshot.door_mount.model_copy(update={"slots": ()})
    assert (
        recorded_vaults_present(snapshot.model_copy(update={"door_mount": damaged}), vaults)
        is False
    )


def test_same_installation_keeps_the_first_security_facts(mapping, snapshot, choices):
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

    mount = snapshot.door_mount
    sibling = _slot(choices[1].registration, sibling=True)
    paired = mount.model_copy(update={"slots": (*mount.slots, sibling)})
    first = mapping.model_copy(
        update={"effective_config": snapshot.model_copy(update={"door_mount": paired})}
    )
    for change in (
        {"relay_vault_id": "other"},
        {"execution_vault_id": "other"},
        {"slots": (*mount.slots, sibling.model_copy(update={"credential_id": "credential-3"}))},
        {"slots": (*mount.slots, sibling.model_copy(update={"first_jti": str(UUID(int=22))}))},
    ):
        changed = snapshot.model_copy(update={"door_mount": paired.model_copy(update=change)})
        assert (
            same_installation(first, mapping.model_copy(update={"effective_config": changed}))
            is False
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
        update={"effective_config": snapshot.model_copy(update={"door_mount": None})}
    )
    assert same_installation(unmounted, unmounted) is True
    assert same_installation(mapping, unmounted) is same_installation(unmounted, mapping) is False
    damaged = mount.model_copy(update={"slots": ()})
    for fields in ({"door_mount": damaged}, {"memory_read_only": 0}, {"agent_version": True}):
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
    mount = snapshot.door_mount.model_copy(update={"slots": (_slot(registration),)})
    recorded = snapshot.model_copy(update={"door_mount": mount})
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
        {"name": "other"},
    ):
        changed = toolset.model_copy(update={"configs": [read, write.model_copy(update=change)]})
        malformed = _arrays(session, tools=[changed])
        assert not door_comparison.installed_write_present(
            malformed, declaration, registration, "revise"
        )
        assert not door_comparison.installed_read_present(
            malformed, declaration, registration, "summary"
        )
        assert not door_comparison.relay_scope_clear(settings, recorded, saved, malformed)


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


def test_relay_scope_clear_proves_each_effective_exclusion(settings, snapshot, choices):
    from daimon.core.door_comparison import (
        installed_read_present,
        ordinary_connections_clear,
        relay_scope_clear,
    )

    target, sibling = choices
    mount = snapshot.door_mount
    sibling_slot = _slot(sibling.registration, sibling=True)
    paired = snapshot.model_copy(
        update={"door_mount": mount.model_copy(update={"slots": (*mount.slots, sibling_slot)})}
    )
    unmounted = snapshot.model_copy(update={"door_mount": None})
    target_only = _with_pairs(target)
    effective = _with_pairs(target, sibling)
    saved = ma_agent(name="reader", tenant_id=TENANT)
    servers, tools = effective.agent.mcp_servers, effective.agent.tools
    scoped = _server("new-scoped", "https://host.example/mcp-identity/new-scoped")
    ordinary = _server("ordinary", "https://host.example/mcp-identity/ordinary")
    external = _server("external", "https://external.example/mcp")
    alias = _server("alias", sibling.registration.local_url)
    saved_with_scope = saved.model_copy(update={"mcp_servers": [scoped]})
    effective_with_scope = _arrays(effective, mcp_servers=[*servers, scoped])
    scoped_ordinary_settings = _settings(
        additional=(_SIBLING, {**_ORDINARY_RELAY, "channel_scoped": True})
    )
    (sibling_config,) = tools[1].configs

    cases = [
        (settings, snapshot, saved, target_only, True),
        (settings, paired, saved, effective, True),
        (settings, paired, saved, _arrays(effective, mcp_servers=servers[::-1]), True),
        (settings, paired, saved_with_scope, effective, False),
        (settings, paired, saved, effective_with_scope, False),
        (settings, paired, saved, _arrays(effective, mcp_servers=[*servers, ordinary]), True),
        (
            scoped_ordinary_settings,
            paired,
            saved,
            _arrays(effective, mcp_servers=[*servers, ordinary]),
            False,
        ),
        (
            settings,
            paired,
            saved,
            _arrays(
                effective,
                mcp_servers=[
                    *servers,
                    _server("unknown", "https://host.example/mcp-identity/unknown"),
                ],
            ),
            False,
        ),
        (settings, paired, saved, _arrays(effective, mcp_servers=[*servers, external]), True),
        (
            settings,
            paired,
            saved.model_copy(update={"mcp_servers": servers, "tools": tools}),
            effective,
            False,
        ),
        (settings, paired, saved, _arrays(effective, tools=tools[:1]), False),
        (settings, snapshot, saved, effective, False),
        (settings, paired, saved, _arrays(effective, mcp_servers=[*servers, servers[1]]), False),
        (settings, paired, saved, _arrays(effective, tools=[*tools, tools[1]]), False),
        (settings, paired, saved, _arrays(effective, mcp_servers=[*servers, alias]), False),
        (settings, paired, saved, target_only, True),
        (
            settings.model_copy(
                update={"mcp": settings.mcp.model_copy(update={"public_url": None})}
            ),
            paired,
            saved,
            effective_with_scope,
            False,
        ),
        (settings, unmounted, saved, effective, True),
        (settings, unmounted, saved, effective_with_scope, False),
        (settings, unmounted.model_copy(update={"agent_name": "other"}), saved, effective, False),
        (
            settings,
            paired.model_copy(update={"door_mount": mount.model_copy(update={"slots": ()})}),
            saved,
            effective,
            False,
        ),
        (settings, paired, saved.model_copy(update={"mcp_servers": None}), effective, False),
        (settings, paired, saved, _arrays(effective, tools=None), False),
    ]
    for update in (
        {"digest": "wrong"},
        {"local_url": "https://other.example/mcp"},
        {"channel_scoped": True},
    ):
        wrong = paired.model_copy(
            update={
                "door_mount": mount.model_copy(
                    update={"slots": (*mount.slots, sibling_slot.model_copy(update=update))}
                )
            }
        )
        cases.append((settings, wrong, saved, effective, False))
    for configs in (
        [],
        [sibling_config.model_copy(update={"name": "unknown"})],
        [sibling_config.model_copy(update={"enabled": False})],
        [sibling_config.model_copy(update={"permission_policy": {"type": "always_allow"}})],
    ):
        cases.append(
            (
                settings,
                paired,
                saved,
                _arrays(
                    effective, tools=[tools[0], tools[1].model_copy(update={"configs": configs})]
                ),
                False,
            )
        )
    scoped_settings = _settings(additional=({**_SIBLING, "channel_scoped": True},))
    scoped_sibling = next(
        r for r in eligible_door_registrations(scoped_settings) if r.name == "totals"
    )
    scoped_snapshot = paired.model_copy(
        update={
            "door_mount": mount.model_copy(
                update={"slots": (*mount.slots, _slot(scoped_sibling, sibling=True))}
            )
        }
    )
    cases.append((scoped_settings, scoped_snapshot, saved, effective, False))

    for config, recorded, template, returned, expected in cases:
        before = (template.model_dump(warnings=False), returned.model_dump(warnings=False))
        assert relay_scope_clear(config, recorded, template, returned) is expected
        assert (template.model_dump(warnings=False), returned.model_dump(warnings=False)) == before

    absent_target = _with_pairs(sibling)
    assert relay_scope_clear(settings, paired, saved, absent_target) is True
    assert (
        installed_read_present(
            absent_target,
            door_declaration(settings, target.registration),
            target.registration,
            "summary",
        )
        is False
    )
    assert relay_scope_clear(settings, paired, saved, effective) is True
    no_connections = DoorConnections(frozenset(), frozenset())
    assert ordinary_connections_clear(effective, saved, target, "summary", no_connections) is True
    overlapping = replace(target.registration, upstream_url=sibling.registration.local_url)
    assert (
        ordinary_connections_clear(
            effective, saved, DoorChoice(overlapping, target.reads), "summary", no_connections
        )
        is False
    )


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
        (wide, "narrow", frozenset({GENERAL}), False),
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


def test_read_document_for_uses_only_confirmed_public_evidence(
    certified_room: CertifiedRoom, confirmed_room
):
    from daimon.core.door_comparison import read_document_for

    candidate, evidence = confirmed_room
    closed = "discord:700000000000000001:720000000000000099"
    evidence = replace(evidence, history=replace(evidence.history, closed_threads=(closed,)))
    expected = Document(
        "tools",
        LiveCaller(Person("00000000-0000-0000-0000-000000000002")),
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
            all_readers_internal=True,
        ),
    )
    result = read_document_for(UUID(int=2), evidence)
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
    assert result.place.all_readers_internal is True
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
        read_document_for(UUID(int=2), candidate)
