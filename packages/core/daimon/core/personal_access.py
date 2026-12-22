"""Certified evidence for a private read."""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from typing import Literal, TypeGuard, cast
from urllib.parse import urlsplit
from uuid import UUID

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import spaces
from daimon.core.access_policy import (
    TenantAccessPolicy,
    attach_automatic_rules,
    is_discord_snowflake,
    room_fact_rules,
    tells_people_apart,
)
from daimon.core.agent_pins import agent_pin_names
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.audience_facts import PUBLIC_THREAD_TYPES
from daimon.core.call_place import of_personal
from daimon.core.config import (
    DoorServer,
    DoorSettings,
    HubSettings,
    McpIdentitySettings,
    McpSettings,
    Settings,
    SignedServerName,
)
from daimon.core.db_transient import is_database_io_failure
from daimon.core.discord_admission import LiveGuild
from daimon.core.door_registration import (
    DoorRegistration,
    PersonalRegistration,
    personal_registration,
)
from daimon.core.door_selection import door_declaration
from daimon.core.features.deployment import deployment_value
from daimon.core.features.registry import FEATURES
from daimon.core.features.resolver import TierValue, resolve_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_TENANT
from daimon.core.personal_tools import PersonalTools, PersonalToolsUnreadable, personal_tools_in
from daimon.core.place_decision import History as PlacementHistory
from daimon.core.place_decision import PlaceCalculation, calculate_place_in, room_maps
from daimon.core.scope import DeploymentDefault, ScopeContext, TenantConfigRow, pick_agent
from daimon.core.signed_contents import ROOM_TYPES, THREAD_PARENT_TYPES, is_canonical_id
from daimon.core.signed_evidence import (
    EvidenceBase,
    EvidencePublication,
    EvidenceRefused,
    begin_evidence_confirmation,
    certified_bot_can_read,
    certified_platform_admin,
    clean_evidence_transaction,
    confirmed_history,
    evidence_base_in,
    evidence_deadline,
    evidence_publication_in,
    evidence_window_live,
    finish_evidence_confirmation,
    finite_number,
    valid_evidence_timestamp,
)
from daimon.core.space_access import NoRoom, Standing, rule_sources, visible_spaces
from daimon.core.spaces import SpaceSpec, spaces_of
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.discord_raw_facts import Member
from daimon.core.stores.discord_signed_evidence import StoredProof
from daimon.core.stores.external_ids import PersonalEmailUnreadable, personal_email
from daimon.core.stores.identity import PersonalIdentity, personal_identity
from daimon.core.stores.personal_evidence import (
    PersonalObservation,
    PersonalSourceRows,
    confirm_admission_sources,
    confirm_personal_proof_in,
    read_admission_sources,
    read_personal_sources,
)
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.selfhosted_resources import list_live_agent_facts
from daimon.core.stores.spaces import named_space_id, room_set_id, workspace_space_id
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon_door import (
    Document,
    History,
    JsonValue,
    Person,
    PersonalCaller,
    Placed,
    Read,
    Refused,
    Space,
    document_text,
    read_document,
    strict_json,
    validate_tools,
)
from pydantic import TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

type PersonalEvidenceRefusal = Literal[
    "link", "membership", "spaces_off", "connection", "synchronizing", "unavailable", "invalid"
]


@dataclass(frozen=True, slots=True, repr=False)
class PersonalEvidenceRequest:
    identity: PersonalIdentity
    registration: PersonalRegistration
    settings: Settings
    agents: tuple[BetaManagedAgentsAgent, ...]
    deployment_default: DeploymentDefault
    tool: str | None
    arguments: dict[str, object] | None
    live: LiveGuild | None = None


@dataclass(frozen=True, slots=True)
class PersonalSpace:
    id: UUID
    name: str
    settings_json: str = field(repr=False)


@dataclass(frozen=True, slots=True, repr=False)
class PersonalScope:
    identity: PersonalIdentity
    registration: PersonalRegistration
    policy_rev: int
    policy_digest: str
    spaces: tuple[PersonalSpace, ...]
    person: Person
    history: History
    thread_parents: tuple[tuple[str, str], ...]
    tools: PersonalTools


@dataclass(frozen=True, slots=True, repr=False)
class PersonalCandidate:
    scope: PersonalScope
    proof: StoredProof | LiveGuild
    checked_at: datetime
    valid_until: datetime
    deadline: float
    observation: PersonalObservation


@dataclass(frozen=True, slots=True, repr=False)
class ConfirmedPersonalScope:
    scope: PersonalScope
    checked_at: datetime
    valid_until: datetime
    deadline: float
    credential_deadline: float | None = None


@dataclass(frozen=True, slots=True, repr=False)
class _SettingsAuthority:
    registration: PersonalRegistration
    declaration: str
    denied: tuple[str, ...]
    effects: tuple[tuple[str, str], ...]
    deployment: tuple[str | None, str | None]


@dataclass(frozen=True, slots=True, repr=False)
class PreparedPersonalEvidence:
    identity: PersonalIdentity
    authority: _SettingsAuthority
    declaration: DoorServer
    safety: ToolSafetyPolicy
    agents: tuple[BetaManagedAgentsAgent, ...]
    deployment_default: DeploymentDefault
    tool: str | None
    arguments: dict[str, object] | None
    live: LiveGuild | None = None

    @property
    def registration(self) -> PersonalRegistration:
        return self.authority.registration

    def settings_check(
        self, settings: Settings, deployment: DeploymentDefault
    ) -> Callable[[], PersonalEvidenceRefusal | None]:
        """Retain only the fixed comparison and its live inputs for this operation."""
        authority = self.authority
        identity = self.identity

        def compare() -> PersonalEvidenceRefusal | None:
            return _compare_personal_settings(authority, identity, settings, deployment)

        return compare


_SERVER_NAME: TypeAdapter[SignedServerName] = TypeAdapter(SignedServerName)
_DATA_ERRORS = (
    TypeError,
    ValueError,
    AttributeError,
    LookupError,
    OverflowError,
    RecursionError,
    Refused,
)


def _discord_id(value: object) -> TypeGuard[str]:
    return type(value) is str and is_canonical_id(value) and is_discord_snowflake(value)


def _name(value: object) -> TypeGuard[str]:
    if type(value) is not str or not value or value.strip() != value:
        return False
    value.encode("utf-8")
    return all(not (ord(c) < 32 or 127 <= ord(c) <= 159) for c in value)


def _tool_name(value: object) -> TypeGuard[str]:
    return _name(value) and value != "*" and "/" not in value


def _operator_key(key: str) -> bool:
    server, separator, tool = key.partition("/")
    return _tool_name(server) and (not separator or _tool_name(tool))


def _settings_inputs(
    identity: PersonalIdentity,
    supplied: PersonalRegistration,
    settings: Settings,
    deployment: DeploymentDefault,
) -> (
    tuple[_SettingsAuthority, DoorServer, ToolSafetyPolicy, DeploymentDefault]
    | PersonalEvidenceRefusal
):
    try:
        if (
            type(settings) is not Settings
            or type(settings.mcp) is not McpSettings
            or type(settings.hub) is not HubSettings
            or type(settings.mcp_identity) is not McpIdentitySettings
            or type(settings.tool_safety) is not ToolSafetyPolicy
            or type(deployment) is not DeploymentDefault
        ):
            return "invalid"
        for value in (deployment.agent_name, deployment.environment_name):
            if value is not None and not _name(value):
                return "invalid"
        default = DeploymentDefault.model_validate(
            deployment.model_dump(mode="python"), strict=True
        )
        declarations = tuple(
            d for d in settings.mcp_identity.doors if d.name == supplied.registration.name
        )
        if len(declarations) != 1:
            return "connection"
        (declaration,) = declarations
        door = declaration.door
        if (
            type(declaration) is not DoorServer
            or type(door) is not DoorSettings
            or type(cast(object, declaration.agents)) is not tuple
            or not all(_name(name) for name in declaration.agents)
            or type(cast(object, declaration.workspaces)) is not frozenset
            or type(cast(object, declaration.channel_scoped)) is not bool
            or type(cast(object, door.personal_claims)) is not bool
            or type(cast(object, door.tools)) is not tuple
            or type(cast(object, door.cannot_undo)) is not frozenset
            or not all(
                type(cast(object, pair)) is tuple and len(pair) == 2 and _tool_name(pair[0])
                for pair in door.tools
            )
        ):
            return "invalid"
        validate_tools(door.tools)
        detached = DoorServer.model_validate(declaration.model_dump(mode="python"))
        if (
            detached.model_dump(mode="python") != declaration.model_dump(mode="python")
            or detached.door.tools != door.tools
        ):
            return "invalid"
        selected = personal_registration(
            settings,
            platform=identity.platform,
            workspace_id=identity.workspace_id,
            server=supplied.registration.name,
        )
        if (
            selected != supplied
            or selected is None
            or door_declaration(settings, selected.registration) is not declaration
            or DoorRegistration.from_declaration(detached, settings.mcp.public_url)
            != selected.registration
            or detached.door.personal_claims is not True
            or detached.channel_scoped is not False
            or detached.workspaces != frozenset({f"discord:{identity.workspace_id}"})
            or not any(kind == "read" for _, kind in detached.door.tools)
        ):
            return "connection"
        assert detached.workspaces is not None
        safety = settings.tool_safety
        denied = safety.denied
        if (
            type(cast(object, denied)) is not tuple
            or type(cast(object, safety.effects)) is not dict
            or not all(
                type(cast(object, key)) is str and _operator_key(key)
                for key in (*denied, *safety.effects)
            )
            or any(
                type(cast(object, value)) is not str or value not in ("read", "write")
                for value in safety.effects.values()
            )
        ):
            return "invalid"
        safety = ToolSafetyPolicy.model_validate(safety.model_dump(mode="python"), strict=True)
        authority = _SettingsAuthority(
            selected,
            _json_text(
                (
                    detached.name,
                    detached.auth,
                    detached.issuer,
                    detached.audience,
                    detached.url,
                    sorted(detached.workspaces),
                    detached.channel_scoped,
                    detached.agents,
                    detached.door.personal_claims,
                    detached.door.tools,
                    sorted(detached.door.cannot_undo),
                )
            ),
            denied,
            tuple(sorted(safety.effects.items())),
            (default.agent_name, default.environment_name),
        )
        return authority, detached, safety, default
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"


def _agent_authority(
    agents: Sequence[BetaManagedAgentsAgent], tenant_id: UUID
) -> dict[str, tuple[str, int, Mapping[str, str]]]:
    evidence: dict[str, tuple[str, int, Mapping[str, str]]] = {}
    for agent in agents:
        metadata = agent.metadata
        if (
            not {"id", "name", "version", "metadata"} <= agent.model_fields_set
            or not _name(agent.id)
            or not _name(agent.name)
            or type(cast(object, agent.version)) is not int
            or type(cast(object, metadata)) is not dict
            or metadata.get(MA_METADATA_KEY_TENANT) != str(tenant_id)
            or any(
                type(cast(object, key)) is not str or type(cast(object, value)) is not str
                for key, value in metadata.items()
            )
            or agent.archived_at is not None
            or any(
                name is not None and not _name(name)
                for name in agent_pin_names(agent.name, metadata)
            )
        ):
            raise PersonalToolsUnreadable
        current = agent.name, agent.version, metadata
        if evidence.setdefault(agent.id, current) != current:
            raise PersonalToolsUnreadable
    return evidence


def _check_json(value: object) -> None:
    if value is None or type(value) in (bool, int):
        return
    if type(value) is str:
        value.encode("utf-8")
        return
    if type(value) is float and math.isfinite(value):
        return
    if type(value) is list:
        for item in cast("list[object]", value):
            _check_json(item)
        return
    if type(value) is dict:
        for key, item in cast("dict[object, object]", value).items():
            if type(key) is not str:
                raise ValueError
            key.encode("utf-8")
            _check_json(item)
        return
    raise ValueError


def _detach_arguments(arguments: object) -> dict[str, object]:
    if type(arguments) is not dict:
        raise ValueError
    _check_json(cast("dict[object, object]", arguments))
    encoded = json.dumps(
        arguments, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")
    decoded = strict_json(encoded.decode("utf-8"))
    if type(decoded) is not dict:
        raise ValueError
    return dict[str, object](decoded)


def prepare_personal_evidence(
    request: PersonalEvidenceRequest,
) -> PreparedPersonalEvidence | PersonalEvidenceRefusal:
    try:
        if type(cast(object, request)) is not PersonalEvidenceRequest:
            return "invalid"
        identity, registration = request.identity, request.registration
        if type(identity) is not PersonalIdentity or type(registration) is not PersonalRegistration:
            return "invalid"
        selected = registration.registration
        if (
            type(selected) is not DoorRegistration
            or not all(
                isinstance(cast(object, item), UUID)
                for item in (identity.tenant_id, identity.account_id, identity.principal_id)
            )
            or not all(
                type(item) is str
                for item in (
                    identity.platform,
                    identity.workspace_id,
                    identity.platform_user_id,
                    registration.platform,
                    registration.workspace_id,
                )
            )
            or type(cast(object, request.agents)) is not tuple
            or any(type(agent) is not BetaManagedAgentsAgent for agent in request.agents)
            or type(request.settings) is not Settings
            or type(request.deployment_default) is not DeploymentDefault
        ):
            return "invalid"
        if request.tool is None:
            if request.arguments is not None:
                return "invalid"
            arguments = None
        else:
            if not _tool_name(request.tool):
                return "invalid"
            arguments = _detach_arguments(request.arguments)
        if (
            identity.platform != "discord"
            or registration.platform != identity.platform
            or registration.workspace_id != identity.workspace_id
        ):
            return "membership"
        if not _discord_id(identity.workspace_id) or not _discord_id(identity.platform_user_id):
            return "invalid"
        if (
            derive_tenant_uuid(platform="discord", workspace_id=identity.workspace_id)
            != identity.tenant_id
        ):
            return "membership"
        if not _name(selected.name):
            return "invalid"
        _SERVER_NAME.validate_python(selected.name, strict=True)
        if not all(
            _name(item)
            for item in (
                selected.digest,
                selected.local_url,
                selected.upstream_url,
                registration.key_url,
            )
        ):
            return "invalid"
        if registration.hub_url is not None and not _name(registration.hub_url):
            return "invalid"
    except _DATA_ERRORS:
        return "invalid"

    try:
        agents = deepcopy(request.agents)
    except Exception as error:
        if is_database_io_failure(error):
            raise
        return "unavailable"
    try:
        _agent_authority(agents, identity.tenant_id)
    except (*_DATA_ERRORS, PersonalToolsUnreadable):
        return "unavailable"

    inputs = _settings_inputs(identity, registration, request.settings, request.deployment_default)
    if isinstance(inputs, str):
        return inputs
    authority, declaration, safety, default = inputs
    return PreparedPersonalEvidence(
        identity,
        authority,
        declaration,
        safety,
        agents,
        default,
        request.tool,
        arguments,
        request.live,
    )


def _compare_personal_settings(
    original: _SettingsAuthority,
    identity: PersonalIdentity,
    settings: Settings,
    deployment: DeploymentDefault,
) -> PersonalEvidenceRefusal | None:
    inputs = _settings_inputs(identity, original.registration, settings, deployment)
    if isinstance(inputs, str):
        return inputs
    authority, _, _, _ = inputs
    if authority.declaration != original.declaration:
        return "connection"
    if authority != original:
        return "unavailable"
    return None


def personal_read_document(
    evidence: ConfirmedPersonalScope,
) -> Document | PersonalEvidenceRefusal:
    if type(cast(object, evidence)) is not ConfirmedPersonalScope:
        raise TypeError("confirmed personal evidence required")
    return _checked_document(evidence.scope)


def _checked_document(
    scope: PersonalScope,
) -> Document | PersonalEvidenceRefusal:
    try:
        document = _build_document(scope)
        encoded = document_text(document).encode("utf-8")
        decoded = read_document(encoded.decode("utf-8"))
        if document_text(decoded).encode("utf-8") != encoded:
            return "invalid"
        return document
    except (
        Refused,
        TypeError,
        ValueError,
        AttributeError,
        LookupError,
        OverflowError,
        RecursionError,
    ):
        return "invalid"


def _build_document(scope: PersonalScope) -> Document:
    if not scope.spaces:
        raise ValueError("personal member attachment required")
    if type(scope.policy_rev) is not int or scope.policy_rev < 0:
        raise ValueError("invalid policy revision")

    spaces: list[Space] = []
    for item in scope.spaces:
        settings = strict_json(item.settings_json)
        if type(settings) is not dict:
            raise ValueError("personal settings must be an object")
        spaces.append(Space(item.name, "member", settings))

    return Document(
        scope.registration.registration.name,
        PersonalCaller(scope.person),
        Read(),
        Placed(
            kind="private",
            room=None,
            thread=None,
            policy_rev=scope.policy_rev,
            spaces=tuple(spaces),
            history=scope.history,
            all_readers_internal=False,
            reader_emails=None,
            own=None,
            private_coverage="checked",
        ),
    )


def _refusal(refused: EvidenceRefused) -> PersonalEvidenceRefusal:
    match refused.reason:
        case "space_denied":
            return "spaces_off"
        case "synchronizing" | "unavailable":
            return refused.reason
        case _:
            return "invalid"


def _proof_is_bound(proof: StoredProof | LiveGuild, identity: PersonalIdentity) -> bool:
    if isinstance(proof, LiveGuild):
        return (
            proof.raw.guild_id == identity.workspace_id
            and _discord_id(proof.bot_user_id)
            and evidence_window_live(proof.ready_by)
        )
    return (
        type(proof) is StoredProof
        and proof.tenant_id == identity.tenant_id
        and type(cast(object, proof.certification)) is int
        and proof.certification > 0
        and type(cast(object, proof.generation)) is int
        and proof.generation > 0
        and type(cast(object, proof.holder_owner_key)) is int
        and 0 <= proof.holder_owner_key < 1 << 63
        and _discord_id(proof.bot_user_id)
        and type(cast(object, proof.contents_sha256)) is bytes
        and len(proof.contents_sha256) == 32
        and type(cast(object, proof.scan_facts_json)) is str
        and bool(proof.scan_facts_json)
    )


def _json_text(value: object) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def _rows(value: JsonValue, columns: int) -> list[list[JsonValue]]:
    if type(value) is not list:
        raise ValueError("invalid evidence rows")
    for row in value:
        if type(row) is not list or len(row) != columns:
            raise ValueError("invalid evidence row")
    return cast("list[list[JsonValue]]", value)


def _permissions(bits: object) -> bool:
    return type(bits) is int and 0 <= bits < 1 << 63


def _validate_publication(publication: EvidencePublication) -> None:
    raw = publication.raw.facts
    if (
        not _discord_id(raw.guild_id)
        or not _discord_id(raw.owner_id)
        or any(not _discord_id(role) or not _permissions(bits) for role, bits in raw.roles.items())
        or any(
            not _discord_id(m.id)
            or type(cast(object, m.is_bot)) is not bool
            or any(not _discord_id(r) for r in m.role_ids)
            or (m.timed_out_until is not None and not valid_evidence_timestamp(m.timed_out_until))
            for m in raw.members
        )
    ):
        raise ValueError("invalid publication facts")
    channels = {c.id: c.type for c in raw.channels}
    if len(channels) != len(raw.channels) or any(
        not _discord_id(c.id)
        or type(cast(object, c.type)) is not int
        or c.type not in ROOM_TYPES | THREAD_PARENT_TYPES.keys() | {4}
        or (c.parent_id is not None and not _discord_id(c.parent_id))
        or any(not _discord_id(o.target_id) for o in c.overwrites)
        for c in raw.channels
    ):
        raise ValueError("invalid raw channels")
    seen: set[str] = set()
    for row in publication.rows:
        if (
            not _discord_id(row.channel_id)
            or row.channel_id in seen
            or any(
                type(cast(object, flag)) is not bool
                for flag in (
                    row.public_thread,
                    row.contained,
                    row.narrow,
                    row.team_by_mark,
                )
            )
            or (row.parent_id is not None and not _discord_id(row.parent_id))
            or (
                row.public_thread
                and (
                    row.parent_id is None
                    or row.parent_id == row.channel_id
                    or channels.get(row.channel_id) not in PUBLIC_THREAD_TYPES
                )
            )
        ):
            raise ValueError("invalid ordinary channels")
        seen.add(row.channel_id)


def _placement(
    calculation: PlaceCalculation,
    identity: PersonalIdentity,
    policy: TenantAccessPolicy,
    room_facts: dict[str, bool],
    public_threads: dict[str, str],
) -> PersonalEvidenceRefusal | None:
    found, place, facts = calculation.found, calculation.place, calculation.facts
    if found.reason == spaces.STALE:
        return "unavailable"
    if found.reason == spaces.NO_DISCORD:
        return "link"
    if found.reason in (spaces.NO_PERSON, spaces.UNREADABLE) or found.place != "private":
        return "invalid"
    if calculation.discord != identity.platform_user_id:
        return "link"
    automatic, unknown_narrow, missing, threads = room_fact_rules(
        room_facts,
        usable=True,
        public_threads=public_threads,
    )
    expected_rules = attach_automatic_rules(
        policy,
        automatic,
        unknown_narrow=unknown_narrow,
        facts_missing=missing,
        public_threads=threads,
    )
    expected = expected_rules.model_dump(
        mode="json", exclude={"spaces", "excluded_room_ids", "space_order"}
    )
    if (
        place.tenant_id != identity.tenant_id
        or place.platform != "mcp"
        or place.person != identity.account_id
        or place.room != NoRoom("personal")
        or place.known is not True
        or place.outside_room is not False
        or place.standing != Standing.of(found)
        or calculation.room is not None
        or facts.get("audience_hold") != "on"
        or facts.get("asker")
        != {"account": str(identity.account_id), "discord": identity.platform_user_id}
        or facts["guild"]["id"] != identity.workspace_id
        or _json_text(facts.get("policy")) != _json_text(policy.model_dump(mode="json"))
        or _json_text(facts.get("room_facts")) != _json_text(room_facts)
        or facts.get("public_threads") != public_threads
        or _json_text(
            calculation.rules.model_dump(
                mode="json", exclude={"spaces", "excluded_room_ids", "space_order"}
            )
        )
        != _json_text(expected)
        or calculation.rules.automatic_channel_rules != expected_rules.automatic_channel_rules
        or calculation.rules.automatic_public_threads != expected_rules.automatic_public_threads
        or calculation.rules.automatic_unknown_narrow is not unknown_narrow
        or calculation.rules.automatic_facts_missing is not missing
    ):
        return "invalid"
    return None


def _policy_spaces(
    policy: JsonValue, calculation: PlaceCalculation, base: EvidenceBase
) -> dict[str, SpaceSpec]:
    if type(policy) is not list or len(policy) != 2 or policy[0] != base.base.rev:
        raise ValueError("invalid policy revision")
    records = _rows(policy[1], 4)
    if not records:
        if base.base.digest != "none":
            raise ValueError("invalid policy absence")
        stored: dict[str, JsonValue] = {}
    else:
        if len(records) != 1 or base.base.digest == "none":
            raise ValueError("invalid policy record")
        tenant, payload, backends, explicit = records[0]
        if (
            tenant != str(base.tenant_id)
            or type(payload) is not dict
            or type(backends) is not list
            or type(explicit) is not bool
        ):
            raise ValueError("invalid policy record")
        encoded = json.dumps([payload, backends, explicit], sort_keys=True, separators=(",", ":"))
        if sha256(encoded.encode()).hexdigest() != base.base.digest:
            raise ValueError("inconsistent policy digest")
        stored = payload

    original = stored.get("spaces", {})
    compiled = spaces_of(calculation.facts["policy"])
    if type(original) is not dict or set(original) != compiled.keys():
        raise ValueError("invalid policy names")
    if _json_text(original) != _json_text(calculation.facts["policy"].get("spaces", {})):
        raise ValueError("policy names were changed by normalization")
    for name, spec in compiled.items():
        if not _name(name) or name == spaces.WORKSPACE:
            raise ValueError("invalid space name")
        Space(name, "member", {})
        authored = original[name]
        if type(authored) is not dict or spec.name != name:
            raise ValueError("invalid space definition")
        for field_name, expected in (
            ("rooms", spec.rooms),
            ("member_roles", spec.member_roles),
            ("guest_roles", spec.guest_roles),
        ):
            values = authored.get(field_name, [])
            if (
                type(values) is not list
                or not all(_discord_id(value) for value in values)
                or tuple(values) != expected
            ):
                raise ValueError("invalid space roles or rooms")
        attached = authored.get("mcp_servers", [])
        if type(attached) is list:
            if not all(_tool_name(key) for key in attached) or tuple(attached) != spec.mcp_servers:
                raise ValueError("invalid server names")
            blocks: dict[str, JsonValue] = {cast(str, key): {} for key in attached}
        elif type(attached) is dict:
            if not all(_tool_name(key) for key in attached) or set(attached) != set(
                spec.mcp_servers
            ):
                raise ValueError("invalid server names")
            blocks = attached
        else:
            raise ValueError("invalid server attachments")
        if _json_text(blocks) != _json_text(dict(spec.server_settings)):
            raise ValueError("invalid server settings")
    return compiled


@dataclass(frozen=True, slots=True)
class _SpaceDomain:
    named: dict[str, UUID]
    identities: frozenset[UUID]
    # Preparation and live rules can record different names for the same agent.
    agents: dict[str, UUID]


def _space_domain(
    sources: PersonalSourceRows,
    identity: PersonalIdentity,
    specs: Mapping[str, SpaceSpec],
    calculation: PlaceCalculation,
    policy: TenantAccessPolicy,
) -> _SpaceDomain:
    tenant = identity.tenant_id
    stored: dict[UUID, tuple[str, str]] = {}
    named: dict[str, UUID] = {}
    workspace = workspace_space_id(tenant)
    active_workspace = False
    for raw_id, raw_tenant, kind, label, pinned_agent in _rows(sources.spaces, 5):
        if raw_tenant != str(tenant) or not _name(label) or not isinstance(raw_id, str):
            raise ValueError("invalid Space row")
        space_id = UUID(raw_id)
        if space_id in stored or kind not in ("workspace", "space", "room_set"):
            raise ValueError("duplicate or invalid Space")
        if kind == "workspace":
            if active_workspace or space_id != workspace or pinned_agent is not None:
                raise ValueError("invalid workspace Space")
            active_workspace = True
        elif kind == "space":
            if pinned_agent is not None:
                raise ValueError("invalid named Space")
            if label in specs:
                if label in named or space_id != named_space_id(tenant, label):
                    raise ValueError("invalid named Space identity")
                named[label] = space_id
        elif not _name(pinned_agent) or space_id != room_set_id(tenant, pinned_agent):
            raise ValueError("invalid room set identity")
        stored[space_id] = kind, label
    if not active_workspace or named.keys() != specs.keys():
        raise ValueError("missing Space identity")
    expected = {room: named[name] for name, spec in specs.items() for room in spec.rooms}
    pinned: dict[str, UUID] = {}
    for raw_tenant, room, raw_space in _rows(sources.pins, 3):
        if (
            raw_tenant != str(tenant)
            or not _discord_id(room)
            or not isinstance(raw_space, str)
            or room in pinned
        ):
            raise ValueError("invalid room assignment")
        space_id = UUID(raw_space)
        owner = stored.get(space_id)
        if (
            owner is None
            or owner[0] == "workspace"
            or (owner[0] == "space" and expected.get(room) != space_id)
        ):
            raise ValueError("invalid room ownership")
        pinned[room] = space_id
    placed = calculation.workspace
    if (
        any(pinned.get(room) != space_id for room, space_id in expected.items())
        or placed.workspace != workspace
        or placed.named != named
        or placed.pinned != pinned
        or placed.fenced is not tells_people_apart(policy, spaces_on=True)
    ):
        raise ValueError("inconsistent Space domain")
    agents: dict[str, UUID] = {}
    claimed: set[UUID] = set()
    for raw_tenant, agent_uuid, agent, name, raw_space in _rows(sources.space_agents, 5):
        if (
            raw_tenant != str(tenant)
            or not isinstance(agent_uuid, str)
            or not _name(agent)
            or not _name(name)
            or not isinstance(raw_space, str)
        ):
            raise ValueError("invalid Space agent")
        UUID(agent_uuid)
        space_id = UUID(raw_space)
        if space_id not in stored or space_id in claimed or agent in agents:
            raise ValueError("contradictory Space agent")
        claimed.add(space_id)
        agents[agent] = space_id
    return _SpaceDomain(named, frozenset(stored), agents)


def _member_attachments(
    specs: Mapping[str, SpaceSpec],
    domain: _SpaceDomain,
    calculation: PlaceCalculation,
    human: Member,
    registration: DoorRegistration,
) -> tuple[str, ...] | PersonalEvidenceRefusal:
    found = calculation.found
    if not specs:
        return "connection" if found.spaces == (spaces.WORKSPACE,) else "invalid"
    names = tuple(
        name for name, spec in specs.items() if not spec.members.isdisjoint(human.role_ids)
    )
    if found.spaces != names or found.reason != (spaces.MEMBER if names else spaces.NOT_MEMBER):
        return "invalid"
    attachments = tuple(
        sorted(name for name in names if registration.name in specs[name].mcp_servers)
    )
    if not attachments:
        return "connection"
    visible = tuple(domain.named[name] for name in names)
    if visible_spaces(calculation.place, calculation.workspace).order != visible or rule_sources(
        calculation.place, calculation.workspace
    ) != (*visible, workspace_space_id(calculation.place.tenant_id)):
        return "invalid"
    return attachments


def _stored_rules(
    sources: PersonalSourceRows, identity: PersonalIdentity, domain: _SpaceDomain
) -> None:
    seen: set[int] = set()
    for rule_id, tenant, agent, name, raw_space, channel, key, url, rule, scope, revision in _rows(
        sources.rules, 11
    ):
        if (
            tenant != str(identity.tenant_id)
            or type(rule_id) is not int
            or rule_id in seen
            or not _name(agent)
            or not _name(name)
            or type(revision) is not int
            or revision <= 0
            or not _name(key)
            or not _name(url)
            or (channel is not None and not _discord_id(channel))
            or rule not in (None, "allow", "ask", "deny")
            or scope not in ("chat", "chat_and_routines")
        ):
            raise ValueError("invalid restriction row")
        seen.add(rule_id)
        server, separator, tool = key.partition("/")
        parsed = urlsplit(url)
        if (
            not _tool_name(server)
            or not separator
            or (tool != "*" and not _tool_name(tool))
            or parsed.scheme not in ("http", "https")
            or parsed.hostname is None
            or parsed.port == 0
        ):
            raise ValueError("invalid restriction key or address")
        owner = domain.agents.get(agent)
        if raw_space is None:
            if owner is not None or agent.startswith("space:"):
                raise ValueError("missing restriction owner")
            continue
        if not isinstance(raw_space, str):
            raise ValueError("invalid restriction owner")
        space_id = UUID(raw_space)
        if space_id not in domain.identities or (
            owner != space_id if owner is not None else agent != f"space:{space_id}"
        ):
            raise ValueError("contradictory restriction owner")


def _scope_config(value: JsonValue, tenant: UUID) -> TenantConfigRow | None:
    rows = _rows(value, 3)
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError("invalid workspace configuration")
    raw_tenant, mode, name = rows[0]
    if (
        raw_tenant != str(tenant)
        or mode not in ("agent", "user_active")
        or (name is not None and not _name(name))
    ):
        raise ValueError("invalid workspace responder")
    return TenantConfigRow(tenant_id=tenant, mode=mode, agent_name=name)


def _freeze_spaces(
    attachments: tuple[str, ...],
    selected: str,
    specs: Mapping[str, SpaceSpec],
    domain: _SpaceDomain,
) -> tuple[PersonalSpace, ...]:
    spaces_found: list[PersonalSpace] = []
    for name in attachments:
        spec = specs[name]
        if set(spec.mcp_servers) != set(spec.server_settings):
            raise ValueError("incomplete server settings")
        block = spec.server_settings[selected]
        _check_json(block)
        settings_json = _json_text(block)
        decoded = strict_json(settings_json.encode("utf-8").decode("utf-8"))
        if type(decoded) is not dict:
            raise ValueError("invalid server settings object")
        space = Space(name, "member", decoded)
        if _json_text(space.settings) != settings_json:
            raise ValueError("server settings changed")
        spaces_found.append(PersonalSpace(domain.named[name], name, settings_json))
    return tuple(spaces_found)


def _history_keys(history: PlacementHistory, prefix: str, *, intersected: bool) -> None:
    for keys in (history.rooms, history.closed_threads, history.open_threads):
        if (
            type(cast(object, keys)) is not tuple
            or len(set(keys)) != len(keys)
            or any(
                type(cast(object, key)) is not str
                or not key.startswith(prefix)
                or not _discord_id(key[len(prefix) :])
                for key in keys
            )
        ):
            raise ValueError("invalid history key")
    if (
        set(history.rooms).intersection(history.closed_threads)
        or set(history.rooms).intersection(history.open_threads)
        or (intersected and set(history.closed_threads).intersection(history.open_threads))
    ):
        raise ValueError("contradictory history")


def _private_history(
    calculation: PlaceCalculation,
    publication: EvidencePublication,
    bot: Member,
    checked_at: datetime,
) -> tuple[History, tuple[tuple[str, str], ...]] | PersonalEvidenceRefusal:
    raw = publication.raw.facts
    prefix = f"discord:{raw.guild_id}:"
    proposed = calculation.history()
    _history_keys(proposed, prefix, intersected=False)
    history = confirmed_history(proposed, raw=raw, rows=publication.rows)
    _history_keys(history, prefix, intersected=True)
    raw_parents = {
        prefix + c.id: prefix + c.parent_id for c in raw.channels if c.parent_id is not None
    }
    parents = tuple(sorted((thread, raw_parents[thread]) for thread in history.open_threads))
    if any(parent not in history.rooms for _, parent in parents):
        return "invalid"
    if not certified_bot_can_read(
        bot, raw=raw, checked_at=checked_at, history=history, parent_id=None
    ):
        return "unavailable"
    return History(history.rooms, history.closed_threads, history.open_threads, "closed"), parents


def _check_sources(
    sources: PersonalSourceRows,
    identity: PersonalIdentity,
    publication: EvidencePublication,
) -> None:
    seen: set[tuple[str, int, str]] = set()
    stored: set[tuple[JsonValue, ...]] = set()
    for tenant, channel, kind, target, allow, deny in _rows(sources.raw_overwrites, 6):
        if (
            tenant != str(identity.tenant_id)
            or not _discord_id(channel)
            or type(kind) is not int
            or kind not in (0, 1)
            or not _discord_id(target)
            or not _permissions(allow)
            or not _permissions(deny)
            or (channel, kind, target) in seen
        ):
            raise ValueError("invalid overwrite source")
        seen.add((channel, kind, target))
        stored.add((channel, kind, target, allow, deny))
    if stored != {
        (channel.id, overwrite.target_type, overwrite.target_id, overwrite.allow, overwrite.deny)
        for channel in publication.raw.facts.channels
        for overwrite in channel.overwrites
    }:
        raise ValueError("inconsistent overwrite evidence")


def _switch_is_on(observation: PersonalObservation) -> bool:
    spec = FEATURES["spaces"]
    value, locked = observation.switch_value, observation.switch_locked
    deployment = deployment_value(None, spec)
    tiers = [] if deployment is None else [deployment]
    if value is not None:
        if locked is None or not spec.accepts(value, "workspace"):
            raise ValueError("invalid Spaces switch")
        tiers.append(TierValue("workspace", value, locked))
    return resolve_feature(spec, tiers, default=spec.default_for("discord")).value == "on"


async def personal_evidence_in(
    session: AsyncSession,
    *,
    request: PersonalEvidenceRequest,
) -> PersonalCandidate | PersonalEvidenceRefusal:
    prepared = prepare_personal_evidence(request)
    if isinstance(prepared, str):
        return prepared
    return await calculate_personal_evidence(session, prepared=prepared)


async def calculate_personal_evidence(
    session: AsyncSession, *, prepared: PreparedPersonalEvidence
) -> PersonalCandidate | PersonalEvidenceRefusal:
    if (
        not clean_evidence_transaction(session)
        or session.in_nested_transaction()
        or session.identity_map
        or not await session.scalar(
            text("""
            SELECT current_setting('transaction_isolation') = 'repeatable read'
                AND current_setting('transaction_read_only') = 'on'
        """)
        )
    ):
        return "invalid"
    identity, selected = prepared.identity, prepared.registration
    current = await personal_identity(
        session, tenant_id=identity.tenant_id, account_id=identity.account_id
    )
    if not isinstance(current, PersonalIdentity):
        return "link" if current == "link" else "membership"
    if type(current) is not PersonalIdentity or current != identity:
        return "link"

    try:
        base = await evidence_base_in(session, tenant_id=identity.tenant_id, live=prepared.live)
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"
    if isinstance(base, EvidenceRefused):
        return _refusal(base)
    if (
        type(cast(object, base.base.rev)) is not int
        or base.base.rev < 0
        or type(cast(object, base.base.digest)) is not str
        or not base.base.digest
    ):
        return "invalid"
    if base.guild_id != identity.workspace_id:
        return "membership"
    try:
        publication = await evidence_publication_in(session, base=base)
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"
    if isinstance(publication, EvidenceRefused):
        if prepared.live is not None and publication.reason in ("audience_changed", "not_internal"):
            return "membership"
        return _refusal(publication)
    if publication.pending:
        return "synchronizing"
    proof, scan, valid_until = publication.proof, publication.scan, publication.valid_until
    if proof is None or scan is None or valid_until is None or not _proof_is_bound(proof, identity):
        return "invalid"
    if scan.preview_features:
        return "unavailable"
    human = next(
        (member for member in publication.members if member.id == identity.platform_user_id), None
    )
    if human is None or human.is_bot is not False:
        return "membership"
    bot = next((member for member in publication.members if member.id == proof.bot_user_id), None)
    if bot is None or bot.is_bot is not True:
        return "invalid"

    try:
        if isinstance(proof, LiveGuild):
            sources = await read_admission_sources(session, identity=identity)
        else:
            sources = await read_personal_sources(session, identity=identity)
            _check_sources(sources, identity, publication)
        _validate_publication(publication)
        room_facts, public_threads = room_maps(publication.rows)
        calculation = await calculate_place_in(
            session,
            of_personal(identity.tenant_id, person=identity.account_id),
            now=base.snapshot.checked_at,
            raw=publication.raw,
            policy=base.policy,
            mode="on",
            room_facts=room_facts,
            public_threads=public_threads,
        )
        if failure := _placement(calculation, identity, base.policy, room_facts, public_threads):
            return failure
        specs = _policy_spaces(sources.stored_policy, calculation, base)
        domain = _space_domain(sources, identity, specs, calculation, base.policy)
        attachments = _member_attachments(specs, domain, calculation, human, selected.registration)
        if isinstance(attachments, str):
            return attachments
        _stored_rules(sources, identity, domain)
        raw_config = _scope_config(sources.responder, identity.tenant_id)
        config = await resolve(
            session,
            context=ScopeContext(tenant_id=identity.tenant_id),
            default=prepared.deployment_default,
        )
        if (config.agent_name, config.agent_name_tier) != pick_agent(
            None, raw_config, prepared.deployment_default
        ):
            return "invalid"
        switch_on = _switch_is_on(sources.observation)
    except (*_DATA_ERRORS, AccessPolicyUnreadable) as error:
        if is_database_io_failure(error):
            raise
        return "invalid"

    try:
        listing = _agent_authority(
            [agent for agent in prepared.agents if agent.id.startswith(DAIMON_ID_PREFIXES)],
            identity.tenant_id,
        )
        local = await list_live_agent_facts(session, tenant_id=identity.tenant_id)
        if _agent_authority(local, identity.tenant_id) != listing:
            return "unavailable"
    except (*_DATA_ERRORS, PersonalToolsUnreadable) as error:
        if is_database_io_failure(error):
            raise
        return "unavailable"

    try:
        tools = await personal_tools_in(
            session,
            calculation=calculation,
            agents=prepared.agents,
            declaration=prepared.declaration,
            registration=selected.registration,
            responder=config.agent_name,
            is_admin=certified_platform_admin(human, raw=publication.raw.facts),
            safety=prepared.safety,
            tool=prepared.tool,
            arguments=prepared.arguments,
        )
        if tools is None:
            return "membership"
        known = {tool for tool, _ in prepared.declaration.door.tools}
        if prepared.tool is not None:
            known.add(prepared.tool)
        if (
            type(tools) is not PersonalTools
            or not tools.agents
            or type(cast(object, tools.agents)) is not tuple
            or any(not _name(agent) for agent in tools.agents)
            or tuple(sorted(set(tools.agents))) != tools.agents
            or any(
                type(cast(object, keys)) is not frozenset or not keys <= known
                for keys in (
                    tools.denied,
                    tools.asks,
                    tools.operator_writes,
                )
            )
        ):
            return "invalid"
        member_spaces = _freeze_spaces(attachments, selected.registration.name, specs, domain)
        history_result = _private_history(calculation, publication, bot, base.snapshot.checked_at)
        if isinstance(history_result, str):
            return history_result
        history, parents = history_result
    except PersonalToolsUnreadable:
        return "unavailable"
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"
    try:
        email = await personal_email(
            session,
            tenant_id=identity.tenant_id,
            account_id=identity.account_id,
            platform_user_id=identity.platform_user_id,
        )
    except PersonalEmailUnreadable as error:
        if is_database_io_failure(error):
            raise
        return "unavailable"
    try:
        person = Person(str(identity.account_id), email, None if email is None else "imported")
    except _DATA_ERRORS:
        return "invalid" if email is None else "unavailable"

    scope = PersonalScope(
        identity,
        selected,
        base.base.rev,
        base.base.digest,
        member_spaces,
        person,
        history,
        parents,
        tools,
    )
    if isinstance(_checked_document(scope), str):
        return "invalid"
    observation = sources.observation
    if (
        not observation.tenant_eligible
        or not observation.account_bound
        or not observation.account_eligible
        or not observation.principals_bound
        or not observation.principals_eligible
        or not observation.web_people_eligible
        or not observation.caller_present
        or not observation.marker_present
        or (email is not None and observation.competing_holder)
        or not switch_on
    ):
        return "invalid"
    deadline = evidence_deadline(
        sampled_at=base.sampled_at, checked_at=base.snapshot.checked_at, valid_until=valid_until
    )
    if deadline is None:
        return "unavailable"
    return PersonalCandidate(
        scope, proof, base.snapshot.checked_at, valid_until, deadline, observation
    )


def begin_personal_confirmation(
    session: AsyncSession, *, candidate: PersonalCandidate
) -> float | PersonalEvidenceRefusal:
    try:
        if (
            type(cast(object, candidate)) is not PersonalCandidate
            or type(candidate.scope) is not PersonalScope
            or type(candidate.scope.identity) is not PersonalIdentity
            or not _proof_is_bound(candidate.proof, candidate.scope.identity)
            or type(candidate.observation) is not PersonalObservation
            or session.in_nested_transaction()
        ):
            return "invalid"
        sampled_at = begin_evidence_confirmation(
            session,
            checked_at=candidate.checked_at,
            valid_until=candidate.valid_until,
            deadline=candidate.deadline,
        )
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"
    return _refusal(sampled_at) if isinstance(sampled_at, EvidenceRefused) else sampled_at


def _compare_observations(
    before: PersonalObservation,
    after: PersonalObservation,
    tenant: UUID,
) -> PersonalEvidenceRefusal | None:
    if before.tenant != after.tenant:
        return "invalid" if after.tenant_eligible else "membership"
    if not after.account_bound:
        return "link"
    if before.account != after.account or not after.account_eligible:
        return "membership"
    if not after.principals_bound:
        return "link"
    if not after.principals_eligible:
        return "membership"
    if before.principals != after.principals:
        return "link"
    if not after.web_people_eligible:
        return "membership"
    if before.web_people != after.web_people:
        return "link"
    if not after.caller_present or not after.marker_present:
        return "membership"
    if before.mirror != after.mirror:
        return "invalid"
    if before.email != after.email or before.competing_holder != after.competing_holder:
        return "unavailable"
    if before.switch != after.switch:
        return "invalid" if _switch_is_on(after) else "spaces_off"
    if (
        before.policy != after.policy
        or before.spaces != after.spaces
        or before.pins != after.pins
        or before.space_agents != after.space_agents
        or before.rules != after.rules
    ):
        return "invalid"
    if before.responder != after.responder:
        _scope_config(strict_json(after.responder_row), tenant)
        return "unavailable"
    if before.local_agents != after.local_agents:
        return "unavailable"
    if (
        before.raw_guild != after.raw_guild
        or before.raw_roles != after.raw_roles
        or before.raw_members != after.raw_members
        or before.raw_channels != after.raw_channels
        or before.raw_overwrites != after.raw_overwrites
        or before.ordinary != after.ordinary
    ):
        return "invalid"
    return None


async def observe_personal_confirmation(
    session: AsyncSession,
    *,
    candidate: PersonalCandidate,
    sampled_at: float,
) -> ConfirmedPersonalScope | PersonalEvidenceRefusal:
    try:
        if isinstance(candidate.proof, LiveGuild):
            current = await confirm_admission_sources(session, identity=candidate.scope.identity)
            if current is None:
                return "invalid"
            checked_at, after = current
            if (
                not valid_evidence_timestamp(checked_at)
                or checked_at < candidate.checked_at
                or not finite_number(sampled_at)
                or sampled_at < 0
            ):
                return "invalid"
            if failure := _compare_observations(
                candidate.observation, after, candidate.scope.identity.tenant_id
            ):
                return failure
            if not evidence_window_live(candidate.deadline):
                return "unavailable"
            return ConfirmedPersonalScope(
                candidate.scope, checked_at, candidate.valid_until, candidate.deadline
            )
        observation = await confirm_personal_proof_in(
            session, proof=candidate.proof, identity=candidate.scope.identity
        )
        confirmation = observation[0] if isinstance(observation, tuple) else observation
        window = finish_evidence_confirmation(
            sampled_at=sampled_at,
            proof=candidate.proof,
            checked_at=candidate.checked_at,
            valid_until=candidate.valid_until,
            deadline=candidate.deadline,
            confirmation=confirmation,
        )
        if isinstance(window, EvidenceRefused):
            return _refusal(window)
        if not isinstance(observation, tuple):
            return "invalid"
        if failure := _compare_observations(
            candidate.observation, observation[1], candidate.scope.identity.tenant_id
        ):
            return failure
        if not evidence_window_live(window.deadline):
            return "unavailable"
        return ConfirmedPersonalScope(
            candidate.scope, window.checked_at, window.valid_until, window.deadline
        )
    except _DATA_ERRORS as error:
        if is_database_io_failure(error):
            raise
        return "invalid"


async def confirm_personal_evidence(
    session: AsyncSession,
    *,
    candidate: PersonalCandidate,
) -> ConfirmedPersonalScope | PersonalEvidenceRefusal:
    sampled_at = begin_personal_confirmation(session, candidate=candidate)
    if isinstance(sampled_at, str):
        return sampled_at
    return await observe_personal_confirmation(session, candidate=candidate, sampled_at=sampled_at)


def personal_scope_covers(original: PersonalScope, current: PersonalScope) -> bool:
    """Require the original private scope to remain authorized."""
    if (
        original.identity != current.identity
        or original.registration != current.registration
        or original.policy_rev != current.policy_rev
        or original.policy_digest != current.policy_digest
        or original.spaces != current.spaces
        or original.person != current.person
        or original.tools.agents != current.tools.agents
    ):
        return False

    before, after = original.history, current.history
    if (
        before.unlisted_threads != "closed"
        or after.unlisted_threads != "closed"
        or not set(before.rooms).issubset(after.rooms)
        or not set(before.open_threads).isdisjoint(after.closed_threads)
    ):
        return False

    old_parents = dict(original.thread_parents)
    new_parents = dict(current.thread_parents)
    return (
        len(old_parents) == len(original.thread_parents)
        and len(new_parents) == len(current.thread_parents)
        and old_parents.keys() == set(before.open_threads)
        and new_parents.keys() == set(after.open_threads)
        and all(
            parent in before.rooms and new_parents.get(thread) == parent
            for thread, parent in old_parents.items()
        )
    )
