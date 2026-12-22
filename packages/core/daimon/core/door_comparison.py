"""Compare the recorded receiver installation with current read evidence."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import TypeGuard, cast
from uuid import UUID

import structlog
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsMCPServerURLDefinition,
    BetaManagedAgentsMCPToolset,
    BetaManagedAgentsSession,
)
from anthropic.types.beta.sessions.beta_managed_agents_file_resource import (
    BetaManagedAgentsFileResource,
)
from anthropic.types.beta.sessions.beta_managed_agents_github_repository_resource import (
    BetaManagedAgentsGitHubRepositoryResource,
)
from anthropic.types.beta.sessions.beta_managed_agents_memory_store_resource import (
    BetaManagedAgentsMemoryStoreResource,
)
from daimon.core.access_policy import TenantAccessPolicy, with_public_thread_room
from daimon.core.authz import AgentRef, build_agent_ref, build_subject, build_turn_place
from daimon.core.config import DoorServer, Settings, SignedServerName
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_AGENT_CHAT,
    MA_METADATA_KEY_CHANNEL,
    MA_METADATA_KEY_PRIVATE_DM,
    MA_METADATA_KEY_SEALED,
    MA_METADATA_KEY_THREAD,
)
from daimon.core.door_document import member_space
from daimon.core.door_execution import (
    LEASE_MARGIN,
    ExecutionFacts,
    ExecutionPin,
    ExecutionRefused,
    PrivateReadPin,
)
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import (
    DoorChoice,
    DoorConnections,
    agent_arrays,
    checked_door_arrays,
    declared_door_choice,
    door_conflicts,
    door_declaration,
    door_pair,
    door_pair_present,
    installed_door_choice,
    saved_agent_matches,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_metadata_keys import (
    MA_METADATA_KEY_ACCOUNT,
    MA_METADATA_KEY_CHAT_SESSION,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts
from daimon.core.mcp_identity import RelayBinding, parse_door_binding
from daimon.core.mcp_server_url import valid_door_url
from daimon.core.permissions import limiting_ids_at
from daimon.core.relay_scope import agent_has_identity_relay
from daimon.core.session_seal import origin_stamp, seal_ids, session_facts
from daimon.core.session_snapshot import (
    DeclaredReceiver,
    DoorMount,
    DoorSlot,
    MaTool,
    SessionSnapshot,
    canonical_json,
)
from daimon.core.signed_contents import is_canonical_id
from daimon.core.signed_evidence import SignedEvidence
from daimon.core.stores.domain import (
    ProofDigest,
    ProofExecution,
    Role,
    ThreadSessionRow,
    TurnOriginRow,
)
from daimon.core.turn.admission import (
    inherited_memory_read_only,
    place_memory_read_only,
    require_public_discord_permission,
)
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_hold import TurnHold
from daimon_door import Document, History, LiveCaller, Placed, Read, digest
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Acquisition, Lease, Slot, acquisition_key, lease_instant
from pydantic import HttpUrl, JsonValue, TypeAdapter

log = structlog.get_logger(__name__)


def _nonblank(value: object) -> TypeGuard[str]:
    return type(value) is str and bool(value) and value == value.strip()


def _seal_id(value: object) -> bool:
    return _nonblank(value) and "," not in value and value not in ("true", "\x00unknown-seal")


def _known_seals(value: object) -> TypeGuard[tuple[str, ...]]:
    if type(value) is not tuple:
        return False
    items = cast("tuple[object, ...]", value)
    return all(_seal_id(item) for item in items) and len(set(items)) == len(items)


def _validated_mount(snapshot: SessionSnapshot) -> DoorMount | None:
    try:
        if (
            snapshot.door_mount is None
            or not _nonblank(snapshot.vault_id)
            or not _nonblank(snapshot.chat_session_id)
        ):
            return None
        mount = DoorMount.model_validate(snapshot.door_mount)
        fields: dict[str, object] = {
            name: getattr(snapshot, name) for name in SessionSnapshot.model_fields
        }
        fields["door_mount"] = mount
        SessionSnapshot.model_validate(fields)
        return mount
    except (AttributeError, RecursionError, TypeError, ValueError):
        return None


def _slot_matches(
    slot: DeclaredReceiver,
    registration: DoorRegistration,
    declaration: DoorServer,
) -> bool:
    return (
        slot.digest == registration.digest
        and slot.local_url == registration.local_url
        and slot.channel_scoped is False
        and declaration.channel_scoped is False
    )


def recorded_door_registration(
    settings: Settings,
    snapshot: SessionSnapshot,
    registration: DoorRegistration,
) -> DoorRegistration | None:
    """Resolve the live address from the exact receiver binding recorded at creation."""
    root = settings.mcp.public_url
    if snapshot.declared_receivers and root is not None:
        registration = registration.for_session(str(root))
    declaration = door_declaration(settings, registration)
    if declaration is not None and any(
        slot.name == registration.name and _slot_matches(slot, registration, declaration)
        for slot in snapshot.receiver_bindings
    ):
        return registration
    return None


def installed_slot(
    settings: Settings,
    facts: DoorTokenFacts,
    snapshot: SessionSnapshot,
) -> DoorSlot | None:
    registration = facts.authority.registration
    try:
        declaration = door_declaration(settings, registration)
        if declaration is None or facts.authority.relay.agent_name not in declaration.agents:
            return None
    except (AttributeError, RecursionError, TypeError, ValueError):
        return None
    mount = _validated_mount(snapshot)
    if mount is None:
        return None
    slots = [
        slot for slot in snapshot.active_legacy_receiver_slots if slot.name == registration.name
    ]
    if len(slots) != 1:
        return None
    (slot,) = slots
    if not _slot_matches(slot, registration, declaration) or facts.jti != UUID(slot.first_jti):
        return None
    return slot


_PROOF_DIGEST: TypeAdapter[str] = TypeAdapter(ProofDigest)
_PROOF_SERVER_NAME: TypeAdapter[str] = TypeAdapter(SignedServerName)


def _proof_type[T](value: object, kind: type[T]) -> T:
    if not isinstance(value, kind):
        raise ExecutionRefused("invalid")
    return value


def _proof_time(value: object) -> datetime:
    try:
        return lease_instant(value)
    except ValueError:
        raise ExecutionRefused("invalid") from None


def _proof_text(value: object) -> TypeGuard[str]:
    return _nonblank(value) and not any(
        ord(char) < 32 or 127 <= ord(char) <= 159 or 0xD800 <= ord(char) <= 0xDFFF for char in value
    )


def _proof_uuid_text(value: object) -> bool:
    if not _proof_text(value):
        return False
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def _proof_place_id(value: object) -> bool:
    return _proof_text(value) and is_canonical_id(value)


def _proof_acquisition(value: Acquisition) -> tuple[Slot, str, int, str, datetime]:
    key = acquisition_key(value)
    slot, holder, _, turn_id, _ = key
    thread = _proof_type(slot.thread, ThreadRef)
    channel = _proof_type(thread.channel, ChannelRef)
    if not (
        _proof_uuid_text(channel.tenant_id)
        and _proof_uuid_text(slot.account_id)
        and _proof_text(channel.platform)
        and (channel.channel_id == "" or _proof_place_id(channel.channel_id))
        and _proof_place_id(thread.thread_id)
        and _proof_text(holder)
        and _proof_text(turn_id)
    ):
        raise ExecutionRefused("invalid")
    return key


def _validate_proof_pin(pin: ExecutionPin) -> None:
    for identifier in (pin.tenant_id, pin.account_id, pin.agent_id, pin.mapping_id, pin.origin_id):
        _proof_type(identifier, UUID)
    if (
        not all(
            _proof_text(value)
            for value in (pin.agent_name, pin.ma_session_id, pin.ma_agent_id, pin.binding_id)
        )
        or not _proof_uuid_text(pin.grant)
        or not all(
            _proof_place_id(value) for value in (pin.message_id, pin.parent_id, pin.thread_id)
        )
        or pin.parent_id == pin.thread_id
        or type(pin.generation) is not int
        or pin.generation <= 0
    ):
        raise ExecutionRefused("invalid")


def _validate_proof_origin(origin: TurnOriginRow) -> None:
    for identifier in (origin.id, origin.tenant_id, origin.account_id):
        _proof_type(identifier, UUID)
    if (
        not _proof_uuid_text(origin.chat_session_id)
        or not all(
            _proof_text(value)
            for value in (
                origin.platform,
                origin.responder_name,
                origin.responder_ma_agent_id,
                origin.lease_holder,
            )
        )
        or not all(
            _proof_place_id(value)
            for value in (
                origin.parent_channel_id,
                origin.thread_id,
                origin.platform_message_id,
                origin.direct_mention_message_id,
            )
        )
        or origin.parent_channel_id == origin.thread_id
        or type(origin.lease_fence) is not int
        or origin.lease_fence <= 0
        or not all(
            type(value) is bool
            for value in (
                origin.attended,
                origin.human_invocation,
                origin.public_thread,
                origin.sender_foreign,
                origin.shared_channel,
            )
        )
    ):
        raise ExecutionRefused("invalid")


def _validate_proof_mount(snapshot: SessionSnapshot) -> DoorMount:
    mount = _proof_type(snapshot.door_mount, DoorMount)
    if (
        not all(
            _proof_text(value)
            for value in (
                snapshot.agent_name,
                snapshot.ma_agent_id,
                snapshot.vault_id,
                mount.relay_vault_id,
            )
        )
        or not _proof_uuid_text(snapshot.chat_session_id)
        or (mount.execution_vault_id is not None and not _proof_text(mount.execution_vault_id))
        or (snapshot.mcp_hold is not None and not _proof_text(snapshot.mcp_hold))
        or (snapshot.memory_scope is not None and not _proof_text(snapshot.memory_scope))
        or type(mount.slots) is not tuple
    ):
        raise ExecutionRefused("invalid")
    for candidate in mount.slots:
        slot = _proof_type(candidate, DoorSlot)
        if (
            not all(
                _proof_text(value)
                for value in (slot.name, slot.digest, slot.local_url, slot.credential_id)
            )
            or type(slot.channel_scoped) is not bool
            or not _proof_uuid_text(slot.first_jti)
            or not valid_door_url(slot.local_url)
        ):
            raise ExecutionRefused("invalid")
        _PROOF_DIGEST.validate_python(slot.digest, strict=True)
    validated = _validated_mount(snapshot)
    if validated is None:
        raise ExecutionRefused("invalid")
    return validated


def _validate_proof_authority(authority: DoorAuthority) -> None:
    relay = _proof_type(authority.relay, RelayBinding)
    registration = _proof_type(authority.registration, DoorRegistration)
    if authority.hold is not None:
        _proof_type(authority.hold, TurnHold)
    if (
        not all(
            isinstance(value, UUID)
            for value in (
                authority.tenant_id,
                authority.account_id,
                authority.agent_id,
                relay.session_key,
            )
        )
        or not _proof_text(relay.agent_name)
        or not _proof_uuid_text(relay.grant)
        or parse_door_binding(relay.claim()) != relay
        or not all(
            _proof_text(value)
            for value in (
                registration.name,
                registration.digest,
                registration.local_url,
                registration.upstream_url,
            )
        )
        or not all(
            valid_door_url(url) for url in (registration.local_url, registration.upstream_url)
        )
        or type(authority.seal_ids) is not frozenset
        or not all(_proof_text(value) and _seal_id(value) for value in authority.seal_ids)
    ):
        raise ExecutionRefused("invalid")
    _PROOF_SERVER_NAME.validate_python(registration.name, strict=True)
    _PROOF_DIGEST.validate_python(registration.digest, strict=True)


def write_execution(
    *,
    settings: Settings,
    execution: ExecutionFacts,
    credential: DoorTokenFacts,
    turn_deadline: datetime | None,
) -> ProofExecution:
    try:
        _proof_type(settings, Settings)
        _proof_type(execution, ExecutionFacts)
        _proof_type(credential, DoorTokenFacts)
        p = _proof_type(execution.pin, ExecutionPin)
        mapping = _proof_type(execution.mapping, ThreadSessionRow)
        origin = _proof_type(execution.origin, TurnOriginRow)
        lease = _proof_type(execution.lease, Lease)
        authority = _proof_type(credential.authority, DoorAuthority)
        snapshot = _proof_type(mapping.effective_config, SessionSnapshot)
        _proof_type(credential.jti, UUID)
        _validate_proof_pin(p)
        _validate_proof_origin(origin)
        _validate_proof_authority(authority)
        mount = _validate_proof_mount(snapshot)
        pinned_key = _proof_acquisition(p)
        active_key = _proof_acquisition(lease)
        acquired = pinned_key[-1]
        checked_at = _proof_time(execution.checked_at)
        lease_expiry = _proof_time(lease.expires_at)
        origin_expiry = _proof_time(origin.expires_at)
        recovery = min(_proof_time(turn_deadline), _proof_time(credential.expires_at))
        place = mapping.place
        recorded_seals = mapping.seal_ids
        if (
            place is None
            or not all(
                isinstance(value, UUID)
                for value in (mapping.id, mapping.tenant_id, mapping.account_id)
            )
            or not all(
                _proof_text(value)
                for value in (
                    mapping.platform,
                    mapping.status,
                    mapping.ma_session_id,
                    mapping.ma_agent_id,
                    place.platform,
                )
            )
            or not _proof_place_id(mapping.thread_id)
            or (
                mapping.channel_id is not None
                and not (type(mapping.channel_id) is str and mapping.channel_id == "")
                and not _proof_place_id(mapping.channel_id)
            )
            or not _proof_place_id(place.channel_id)
            or (place.thread_id is not None and not _proof_place_id(place.thread_id))
            or type(place.public_thread) is not bool
            or not _known_seals(recorded_seals)
            or not all(_proof_text(value) for value in recorded_seals)
        ):
            raise ExecutionRefused("invalid")
    except (AttributeError, ValueError):
        raise ExecutionRefused("invalid") from None

    pinned_channel = p.slot.thread.channel
    if (
        (
            pinned_channel.tenant_id,
            p.slot.account_id,
            pinned_channel.platform,
            p.slot.thread.thread_id,
        )
        != (str(p.tenant_id), str(p.account_id), "discord", p.thread_id)
        or pinned_key != active_key
        or (
            mapping.id,
            mapping.tenant_id,
            mapping.account_id,
            mapping.platform,
            mapping.thread_id,
            mapping.ma_session_id,
            mapping.ma_agent_id,
        )
        != (
            p.mapping_id,
            p.tenant_id,
            p.account_id,
            "discord",
            p.thread_id,
            p.ma_session_id,
            p.ma_agent_id,
        )
        or mapping.status != "live"
        or (mapping.channel_id or "") != pinned_channel.channel_id
        or place.platform != "discord"
        or place.channel_id != p.parent_id
        or (
            place.thread_id is not None
            and (place.thread_id != p.thread_id or not place.public_thread)
        )
        or (snapshot.chat_session_id, snapshot.ma_agent_id, snapshot.agent_name)
        != (p.grant, p.ma_agent_id, p.agent_name)
        or derive_agent_uuid(tenant_id=p.tenant_id, ma_agent_id=p.ma_agent_id) != p.agent_id
    ):
        raise ExecutionRefused("changed")

    if (
        (
            origin.id,
            origin.tenant_id,
            origin.account_id,
            origin.platform,
            origin.chat_session_id,
            origin.parent_channel_id,
            origin.thread_id,
            origin.platform_message_id,
            origin.direct_mention_message_id,
            origin.responder_ma_agent_id,
            origin.responder_name,
            origin.lease_holder,
            origin.lease_fence,
        )
        != (
            p.origin_id,
            p.tenant_id,
            p.account_id,
            "discord",
            p.grant,
            p.parent_id,
            p.thread_id,
            p.message_id,
            p.message_id,
            p.ma_agent_id,
            p.agent_name,
            p.holder,
            p.fence,
        )
        or not (origin.attended and origin.human_invocation and origin.public_thread)
        or (
            authority.tenant_id,
            authority.account_id,
            authority.agent_id,
            authority.relay.agent_name,
            authority.relay.session_key,
            authority.relay.grant,
        )
        != (p.tenant_id, p.account_id, p.agent_id, p.agent_name, p.mapping_id, p.grant)
        or frozenset(recorded_seals) != authority.seal_ids
        or not unheld_installation(authority, origin, snapshot)
    ):
        raise ExecutionRefused("changed")
    slot = installed_slot(settings, credential, snapshot)
    if slot is None:
        raise ExecutionRefused("changed")

    if (
        recovery <= checked_at
        or origin_expiry <= checked_at
        or lease_expiry - checked_at <= LEASE_MARGIN
    ):
        raise ExecutionRefused("expired")

    channel = p.slot.thread.channel
    identity: list[JsonValue] = [
        "write-attempt",
        1,
        str(p.tenant_id),
        str(p.account_id),
        str(p.agent_id),
        p.agent_name,
        str(p.origin_id),
        p.message_id,
        p.parent_id,
        p.thread_id,
        str(p.mapping_id),
        p.ma_session_id,
        p.ma_agent_id,
        p.grant,
        MANAGED_AGENTS.provider,
        MANAGED_AGENTS.profile_id,
        p.binding_id,
        p.generation,
        [
            channel.tenant_id,
            channel.platform,
            channel.channel_id,
            p.slot.thread.thread_id,
            p.slot.account_id,
        ],
        p.holder,
        p.fence,
        p.turn_id,
        acquired.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        mount.relay_vault_id,
        mount.execution_vault_id,
        slot.credential_id,
        str(credential.jti),
    ]

    return ProofExecution(
        origin_id=str(p.origin_id),
        mapping_id=str(p.mapping_id),
        token_id=str(credential.jti),
        recovery_deadline=recovery,
        attempt_digest=digest(canonical_json(identity)),
    )


def same_installation(original: ThreadSessionRow, current: ThreadSessionRow) -> bool:
    first = original.effective_config
    latest = current.effective_config
    first_place = original.place
    latest_place = current.place
    if first is None or latest is None or first_place is None or latest_place is None:
        return False
    if (
        original.account_id is None
        or current.account_id is None
        or not _known_seals(original.seal_ids)
        or not _known_seals(current.seal_ids)
    ):
        return False

    for row, snapshot, place in ((original, first, first_place), (current, latest, latest_place)):
        if (
            not all(
                _nonblank(value)
                for value in (
                    row.ma_session_id,
                    row.ma_agent_id,
                    row.channel_id,
                    row.thread_id,
                    place.channel_id,
                    snapshot.ma_agent_id,
                    snapshot.agent_name,
                )
            )
            or type(snapshot.agent_version) is not int
            or type(snapshot.memory_read_only) is not bool
        ):
            return False
        if place.thread_id is None:
            if row.platform != "discord" or place.platform != "discord":
                return False
        elif not _nonblank(place.thread_id):
            return False

    first_mount = _validated_mount(first)
    latest_mount = _validated_mount(latest)
    return (
        # A session has no mount, or the same valid one both times.
        (first_mount is None) == (first.door_mount is None)
        and (latest_mount is None) == (latest.door_mount is None)
        and first_mount == latest_mount
        and first.receiver_bindings == latest.receiver_bindings
        and first.receiver_vault_id == latest.receiver_vault_id
        and first.receiver_only == latest.receiver_only
        and (
            original.id,
            original.tenant_id,
            original.account_id,
            original.ma_session_id,
            original.ma_agent_id,
            original.platform,
            original.channel_id,
            original.thread_id,
            first_place,
        )
        == (
            current.id,
            current.tenant_id,
            current.account_id,
            current.ma_session_id,
            current.ma_agent_id,
            current.platform,
            current.channel_id,
            current.thread_id,
            latest_place,
        )
        and (
            first.ma_agent_id,
            first.agent_name,
            first.agent_version,
            first.chat_session_id,
            first.vault_id,
            first.mcp_hold,
            first.memory_scope,
            first.memory_store_id,
            first.personal_memory_store_id,
            first.memory_read_only,
        )
        == (
            latest.ma_agent_id,
            latest.agent_name,
            latest.agent_version,
            latest.chat_session_id,
            latest.vault_id,
            latest.mcp_hold,
            latest.memory_scope,
            latest.memory_store_id,
            latest.personal_memory_store_id,
            latest.memory_read_only,
        )
        and frozenset(original.seal_ids) == frozenset(current.seal_ids)
    )


def recorded_vaults_present(snapshot: SessionSnapshot, vault_ids: object) -> bool:
    mount = _validated_mount(snapshot)
    if (mount is None and snapshot.door_mount is not None) or type(vault_ids) is not list:
        return False
    ids = cast("list[object]", vault_ids)
    if not all(_nonblank(value) for value in ids):
        return False
    members = set(ids)
    return (
        len(members) == len(ids)
        and snapshot.vault_id in members
        and (snapshot.receiver_vault_id is None or snapshot.receiver_vault_id in members)
        and (
            mount is None
            or (
                mount.relay_vault_id in members
                and (mount.execution_vault_id is None or mount.execution_vault_id in members)
            )
        )
    )


def _effective_arrays(
    session: BetaManagedAgentsSession,
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, ...], tuple[MaTool, ...]]:
    try:
        agent = session.agent
        if (
            "agent" in session.model_fields_set
            and {"mcp_servers", "tools"} <= agent.model_fields_set
            and type(agent.mcp_servers) is list
            and type(agent.tools) is list
        ):
            return checked_door_arrays(servers=agent.mcp_servers, tools=agent.tools)
    except (AttributeError, RecursionError, TypeError, ValueError):
        pass
    raise ValueError("invalid receiver array evidence") from None


def _string_metadata(value: object) -> TypeGuard[Mapping[str, str]]:
    return isinstance(value, Mapping) and all(
        type(key) is str and type(item) is str
        for key, item in cast("Mapping[object, object]", value).items()
    )


def _public_stamp_matches(
    mapping: ThreadSessionRow,
    metadata: Mapping[str, str],
    parent_id: str,
    thread_id: str,
) -> bool:
    place = mapping.place
    facts = session_facts(metadata, owned=True, legacy_thread_id=thread_id)
    if (
        place is None
        or mapping.platform != "discord"
        or place.platform != "discord"
        or mapping.thread_id != thread_id
        or not _nonblank(parent_id)
        or not _nonblank(thread_id)
        or place.channel_id != parent_id
        or facts.channel != parent_id
        or facts.private
        or MA_METADATA_KEY_AGENT_CHAT in metadata
    ):
        return False
    if place.thread_id is None:
        return facts.thread in (None, thread_id)
    return (
        place.thread_id == thread_id and place.public_thread is True and facts.thread == thread_id
    )


def effective_session_matches(
    session: BetaManagedAgentsSession,
    execution: ExecutionFacts,
) -> bool:
    pin = execution.pin
    snapshot = execution.mapping.effective_config
    if snapshot is None or type(snapshot.agent_version) is not int:
        return False
    try:
        if not {"id", "agent", "vault_ids", "metadata", "resources"} <= session.model_fields_set:
            return False
        agent = session.agent
        if not {"id", "name", "version"} <= agent.model_fields_set:
            return False
        _effective_arrays(session)
        metadata = session.metadata
        return (
            _nonblank(session.id)
            and session.id == pin.ma_session_id
            and _nonblank(agent.id)
            and agent.id == pin.ma_agent_id == snapshot.ma_agent_id
            and _nonblank(agent.name)
            and agent.name == pin.agent_name == snapshot.agent_name
            and type(agent.version) is int
            and agent.version == snapshot.agent_version
            and recorded_vaults_present(snapshot, session.vault_ids)
            and type(session.resources) is list
            and _string_metadata(metadata)
            and metadata.get(MA_METADATA_KEY_TENANT) == str(pin.tenant_id)
            and metadata.get(MA_METADATA_KEY_ACCOUNT) == str(pin.account_id)
            and metadata.get(MA_METADATA_KEY_CHAT_SESSION) == pin.grant
            and _public_stamp_matches(execution.mapping, metadata, pin.parent_id, pin.thread_id)
        )
    except (AttributeError, RecursionError, TypeError, ValueError):
        return False


def private_session_matches(
    session: BetaManagedAgentsSession, pin: PrivateReadPin, mapping: ThreadSessionRow
) -> bool:
    snapshot, agent, metadata = mapping.effective_config, session.agent, session.metadata
    thread = pin.lease.slot.thread
    return (
        snapshot is not None
        and {"id", "agent", "vault_ids", "metadata", "resources"} <= session.model_fields_set
        and {"id", "name", "version"} <= agent.model_fields_set
        and session.id == mapping.ma_session_id
        and agent.id == mapping.ma_agent_id == snapshot.ma_agent_id
        and agent.name == snapshot.agent_name
        and type(agent.version) is int
        and agent.version == snapshot.agent_version
        and recorded_vaults_present(snapshot, session.vault_ids)
        and _string_metadata(metadata)
        and metadata.get(MA_METADATA_KEY_TENANT) == thread.channel.tenant_id
        and metadata.get(MA_METADATA_KEY_ACCOUNT) == pin.lease.slot.account_id
        and metadata.get(MA_METADATA_KEY_CHAT_SESSION) == snapshot.chat_session_id == pin.grant
        and metadata.get(MA_METADATA_KEY_PRIVATE_DM) == mapping.thread_id == thread.thread_id
        and MA_METADATA_KEY_AGENT_CHAT not in metadata
        and _known_seals(mapping.seal_ids)
        and seal_ids(metadata) == frozenset(mapping.seal_ids)
    )


def _installed_choice(
    session: BetaManagedAgentsSession,
    declaration: DoorServer,
    registration: DoorRegistration,
    tool_name: str,
) -> DoorChoice | None:
    try:
        servers, tools = _effective_arrays(session)
    except ValueError:
        return None
    return installed_door_choice(
        registration, declaration, servers=servers, tools=tools, tool_name=tool_name
    )


def installed_read_present(
    session: BetaManagedAgentsSession,
    declaration: DoorServer,
    registration: DoorRegistration,
    tool_name: str,
) -> bool:
    choice = _installed_choice(session, declaration, registration, tool_name)
    return choice is not None and tool_name in choice.reads


def installed_write_present(
    session: BetaManagedAgentsSession,
    declaration: DoorServer,
    registration: DoorRegistration,
    tool_name: str,
) -> bool:
    choice = _installed_choice(session, declaration, registration, tool_name)
    return choice is not None and tool_name in choice.writes


def ordinary_connections_clear(
    session: BetaManagedAgentsSession,
    saved: BetaManagedAgentsAgent,
    choice: DoorChoice,
    tool_name: str,
    connections: DoorConnections,
) -> bool:
    try:
        agent_arrays(saved)
        servers, tools = _effective_arrays(session)
    except ValueError:
        return False
    if not door_pair_present(choice, servers=servers, tools=tools, tool_name=tool_name):
        return False
    name = choice.registration.name
    return not door_conflicts(
        choice.registration,
        saved=saved,
        servers=tuple(server for server in servers if server.name != name),
        tools=tuple(
            tool
            for tool in tools
            if not isinstance(tool, BetaManagedAgentsMCPToolset) or tool.mcp_server_name != name
        ),
        connections=connections,
    )


def require_current_permission(
    origin: TurnOriginRow,
    evidence: SignedEvidence,
    saved: BetaManagedAgentsAgent,
) -> None:
    if not saved_agent_matches(
        saved,
        tenant_id=origin.tenant_id,
        ma_agent_id=origin.responder_ma_agent_id,
        agent_name=origin.responder_name,
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    require_room_reader(
        origin, evidence, build_agent_ref(saved.name, saved.metadata, origin.responder_name)
    )


def require_room_reader(origin: TurnOriginRow, evidence: SignedEvidence, agent: AgentRef) -> None:
    if (
        not isinstance(cast("object", evidence), SignedEvidence)
        or origin.platform != "discord"
        or origin.tenant_id != evidence.tenant_id
        or origin.parent_channel_id != evidence.parent_id
        or origin.thread_id != evidence.thread_id
        or origin.public_thread is not True
        or origin.sender_foreign is not False
        or origin.shared_channel is not False
    ):
        raise AdmissionDenied(reason="invoker_not_allowed")
    viewers = [viewer for viewer in evidence.viewers if viewer.discord_id == evidence.asker_id]
    if len(viewers) != 1:
        raise AdmissionDenied(reason="invoker_not_allowed")
    (viewer,) = viewers
    policy = with_public_thread_room(
        evidence.policy, channel_id=evidence.parent_id, thread_id=evidence.thread_id
    )
    subject = build_subject(
        is_admin=(
            origin.role is Role.ADMIN
            and evidence.asker_platform_admin is True
            and origin.sender_foreign is False
            and origin.shared_channel is False
        ),
        platform_user_id=evidence.asker_id,
        role_ids=viewer.role_ids,
        verified_membership=True,
        client=False,
    )
    place = build_turn_place(
        channel_id=evidence.parent_id,
        thread_id=evidence.thread_id,
        category_id=evidence.category_id,
    )
    require_public_discord_permission(policy, subject=subject, agent=agent, place=place)


def unheld_installation(
    authority: DoorAuthority,
    origin: TurnOriginRow,
    snapshot: SessionSnapshot,
) -> bool:
    return (
        authority.hold is None
        and snapshot.mcp_hold is None
        and snapshot.memory_scope is None
        and origin.sender_foreign is False
        and origin.shared_channel is False
    )


def relay_scope_clear(
    settings: Settings,
    snapshot: SessionSnapshot,
    saved: BetaManagedAgentsAgent,
    session: BetaManagedAgentsSession,
) -> bool:
    try:
        if not isinstance(settings.mcp.public_url, HttpUrl):
            return False
        mount = _validated_mount(snapshot)
        if mount is None and snapshot.door_mount is not None:
            return False
        saved_servers, _ = agent_arrays(saved)
        servers, tools = _effective_arrays(session)
        unscoped = settings.mcp_identity.unscoped_names
        eligible = eligible_door_registrations(settings)
        public_url = str(settings.mcp.public_url)
        proved_indices: set[int] = set()
        for registration in eligible:
            if snapshot.declared_receivers:
                recorded = recorded_door_registration(settings, snapshot, registration)
                if recorded is None:
                    continue
                registration = recorded
            name = registration.name
            declaration = door_declaration(settings, registration)
            if (
                declaration is None
                or declaration.channel_scoped is not False
                or (
                    mount is not None
                    and not any(
                        slot.name == name and _slot_matches(slot, registration, declaration)
                        for slot in snapshot.active_legacy_receiver_slots
                    )
                )
                or saved.name != snapshot.agent_name
                or saved.name not in declaration.agents
            ):
                continue
            indices = [index for index, server in enumerate(servers) if server.name == name]
            toolsets = [
                tool
                for tool in tools
                if isinstance(tool, BetaManagedAgentsMCPToolset) and tool.mcp_server_name == name
            ]
            if len(indices) != 1 or len(toolsets) != 1 or not toolsets[0].configs:
                continue
            if door_pair_present(
                declared_door_choice(registration, declaration),
                servers=servers,
                tools=tools,
                tool_name=toolsets[0].configs[0].name,
            ):
                proved_indices.add(indices[0])
        urls = (
            *(server.url for server in saved_servers),
            *(server.url for index, server in enumerate(servers) if index not in proved_indices),
        )
        return not agent_has_identity_relay(urls, public_url=public_url, unscoped=unscoped)
    except (AttributeError, RecursionError, TypeError, ValueError):
        return False


def installed_door_pairs(
    settings: Settings,
    snapshot: SessionSnapshot,
    saved: BetaManagedAgentsAgent,
    session: BetaManagedAgentsSession,
    *,
    servers: Sequence[BetaManagedAgentsMCPServerURLDefinition],
    tools: Sequence[MaTool],
    on_name_conflict: Callable[[str], None] | None = None,
) -> tuple[tuple[BetaManagedAgentsMCPServerURLDefinition, BetaManagedAgentsMCPToolset], ...]:
    """The receivers a session keeps when its ordinary `servers` and `tools` are replaced.

    Each is exactly what the session has now, and only while its recorded slot still
    matches the current registration. A server the agent has under that name or address
    takes its place. Nothing is ever installed here.
    """
    if (snapshot.door_mount is not None and _validated_mount(snapshot) is None) or (
        not snapshot.receiver_bindings
    ):
        return ()
    try:
        live_servers, live_tools = _effective_arrays(session)
    except ValueError:
        return ()
    slots = {slot.name: slot for slot in snapshot.receiver_bindings}
    offered = {
        tool.mcp_server_name: tool.configs[0].name
        for tool in live_tools
        if isinstance(tool, BetaManagedAgentsMCPToolset) and tool.configs
    }
    kept: list[tuple[BetaManagedAgentsMCPServerURLDefinition, BetaManagedAgentsMCPToolset]] = []
    for candidate in eligible_door_registrations(settings):
        registration = recorded_door_registration(settings, snapshot, candidate)
        if registration is None:
            continue
        tool_name = offered.get(registration.name)
        declaration = door_declaration(settings, registration)
        if (
            tool_name is None
            or declaration is None
            or snapshot.agent_name not in declaration.agents
        ):
            continue
        choice = installed_door_choice(
            registration, declaration, servers=live_servers, tools=live_tools, tool_name=tool_name
        )
        if choice is not None and not door_conflicts(
            registration,
            saved=saved,
            servers=servers,
            tools=tools,
            connections=DoorConnections(frozenset(), frozenset()),
            on_name_conflict=on_name_conflict,
        ):
            kept.append(door_pair(choice))
    if dropped := sorted(slots.keys() - {server.name for server, _ in kept}):
        log.info("session.door_dropped", receivers=dropped)
    return tuple(kept)


def seals_match(
    authority: DoorAuthority,
    mapping: ThreadSessionRow,
    metadata: Mapping[str, str],
    policy: TenantAccessPolicy,
    parent_id: str,
    thread_id: str,
) -> bool:
    if not _known_seals(mapping.seal_ids) or not all(_seal_id(item) for item in authority.seal_ids):
        return False
    recorded = frozenset(mapping.seal_ids)
    current = limiting_ids_at(policy, channel_id=parent_id, thread_id=thread_id)
    if recorded != authority.seal_ids or recorded | current != authority.seal_ids:
        return False
    try:
        if (
            not _string_metadata(metadata)
            or not _public_stamp_matches(mapping, metadata, parent_id, thread_id)
            or seal_ids(metadata) != authority.seal_ids
        ):
            return False
        expected = origin_stamp(
            channel_id=parent_id, thread_id=metadata.get(MA_METADATA_KEY_THREAD), seal=recorded
        )
        return all(
            (key in metadata) == (key in expected) and metadata.get(key) == expected.get(key)
            for key in (MA_METADATA_KEY_CHANNEL, MA_METADATA_KEY_THREAD, MA_METADATA_KEY_SEALED)
        )
    except (AttributeError, RecursionError, TypeError, ValueError):
        return False


def room_is_narrow(evidence: SignedEvidence) -> bool:
    policy = with_public_thread_room(
        evidence.policy, channel_id=evidence.parent_id, thread_id=evidence.thread_id
    )
    rule = policy.automatic_channel_rules.get(evidence.parent_id)
    return (
        evidence.room_claim == "narrow"
        or (rule is not None and rule.readers == "inside")
        or (rule is None and (policy.automatic_unknown_narrow or policy.automatic_facts_missing))
    )


def memory_access_permitted(
    origin: TurnOriginRow,
    snapshot: SessionSnapshot,
    session: BetaManagedAgentsSession,
    evidence: SignedEvidence,
    agent: AgentRef,
    seals: frozenset[str],
) -> bool:
    if type(origin.memory_read_only) is not bool:
        return False
    policy = with_public_thread_room(
        evidence.policy, channel_id=evidence.parent_id, thread_id=evidence.thread_id
    )
    place = build_turn_place(
        channel_id=evidence.parent_id,
        thread_id=evidence.thread_id,
        category_id=evidence.category_id,
    )
    required = (
        origin.memory_read_only
        or place_memory_read_only(
            policy, agent, place, bool(seals), room_is_narrow(evidence), False
        )
        or inherited_memory_read_only(policy, agent, place, evidence.thread_id, seals)
    )

    mounted = _recorded_memory_access(session, snapshot)
    return mounted is not None and (
        (not snapshot.memory_read_only and not required)
        or all(access == "read_only" for access in mounted.values())
    )


def private_memory_access_permitted(
    session: BetaManagedAgentsSession,
    pin: PrivateReadPin,
    mapping: ThreadSessionRow,
    origin: TurnOriginRow,
) -> bool:
    snapshot = mapping.effective_config
    if snapshot is None or origin.id != pin.origin_id or type(origin.memory_read_only) is not bool:
        return False
    mounted = _recorded_memory_access(session, snapshot)
    if mounted is None:
        return False
    if snapshot.memory_read_only or origin.memory_read_only or mapping.seal_ids:
        return all(access == "read_only" for access in mounted.values())
    return snapshot.memory_store_id is None or mounted[snapshot.memory_store_id] == "read_only"


def _recorded_memory_access(
    session: BetaManagedAgentsSession, snapshot: SessionSnapshot
) -> dict[str, str] | None:
    mounted: dict[str, str] = {}
    try:
        if "resources" not in session.model_fields_set or type(session.resources) is not list:
            return None
        for resource in cast("list[object]", session.resources):
            if isinstance(resource, BetaManagedAgentsMemoryStoreResource):
                if (
                    not {"type", "memory_store_id", "access"} <= resource.model_fields_set
                    or resource.type != "memory_store"
                    or not _nonblank(resource.memory_store_id)
                    or resource.memory_store_id in mounted
                    or resource.access not in ("read_only", "read_write")
                ):
                    return None
                mounted[resource.memory_store_id] = resource.access
            elif not (
                (isinstance(resource, BetaManagedAgentsFileResource) and resource.type == "file")
                or (
                    isinstance(resource, BetaManagedAgentsGitHubRepositoryResource)
                    and resource.type == "github_repository"
                )
            ):
                return None
    except (AttributeError, RecursionError, TypeError, ValueError):
        return None

    recorded = [
        item
        for item in (snapshot.memory_store_id, snapshot.personal_memory_store_id)
        if item is not None
    ]
    if not all(_nonblank(item) for item in recorded):
        return None
    if len(recorded) != len(set(recorded)) or set(recorded) != mounted.keys():
        return None
    return mounted


def read_document_for(evidence: SignedEvidence) -> Document:
    if not isinstance(cast("object", evidence), SignedEvidence):
        raise TypeError("confirmed receiver evidence required")

    history = evidence.history
    return Document(
        evidence.receiver,
        LiveCaller(evidence.person),
        Read(),
        Placed(
            "space",
            evidence.parent_id,
            evidence.thread_id,
            evidence.policy_rev,
            spaces=(member_space(evidence.space_name, evidence.settings_json),),
            history=History(history.rooms, history.closed_threads, history.open_threads, "closed"),
            all_readers_internal=True,
        ),
    )
