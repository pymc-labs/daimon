"""Compare the persisted inputs of a certified personal read."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Final

from daimon.core.stores import discord_signed_evidence as certification
from daimon.core.stores.discord_signed_evidence import (
    ProofConfirmation,
    ProofReadRefusal,
    StoredProof,
)
from daimon.core.stores.identity import PersonalIdentity
from daimon_door import JsonValue, strict_json
from sqlalchemy import Text, bindparam, text
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True, repr=False)
class PersonalObservation:
    tenant: bytes
    tenant_eligible: bool
    account: bytes
    account_bound: bool
    account_eligible: bool
    principals: bytes
    principals_bound: bool
    principals_eligible: bool
    web_people: bytes
    web_people_eligible: bool
    caller_present: bool
    marker_present: bool
    mirror: bytes
    email: bytes
    competing_holder: bool
    switch: bytes
    switch_value: str | None
    switch_locked: bool | None
    policy: bytes
    spaces: bytes
    pins: bytes
    space_agents: bytes
    rules: bytes
    responder: bytes
    responder_row: str
    local_agents: bytes
    raw_guild: bytes
    raw_roles: bytes
    raw_members: bytes
    raw_channels: bytes
    raw_overwrites: bytes
    ordinary: bytes


@dataclass(frozen=True, slots=True, repr=False)
class PersonalSourceRows:
    observation: PersonalObservation
    stored_policy: JsonValue
    spaces: JsonValue
    pins: JsonValue
    space_agents: JsonValue
    rules: JsonValue
    responder: JsonValue
    raw_overwrites: JsonValue


# Include the complete key in each ordering, including when a tenant is fixed by the predicate.
# Convert timestamp columns to UTC before encoding so the observing connection's zone is immaterial.
_LOCAL_SETS: Final = {
    "tenant": """
        SELECT jsonb_agg(jsonb_build_array(id, platform, external_id, provision_status,
                       archived_at AT TIME ZONE 'UTC', retired_at AT TIME ZONE 'UTC')
                       ORDER BY id)
        FROM tenants WHERE id = :tenant
    """,
    "account": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, role) ORDER BY id)
        FROM accounts WHERE id = :account
    """,
    "principals": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, platform, account_id, external_id,
                       foreign_home_id) ORDER BY id)
        FROM platform_principals
        WHERE tenant_id = :tenant AND account_id = :account AND platform = 'discord'
    """,
    "web_people": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, account_id, kind, status) ORDER BY id)
        FROM web_people WHERE tenant_id = :tenant AND account_id = :account
    """,
    "mirror": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, platform_user_id,
            CASE WHEN role_ids IS NULL THEN NULL ELSE
                ARRAY(SELECT DISTINCT role FROM unnest(role_ids) AS role ORDER BY role)
            END) ORDER BY tenant_id, platform_user_id)
        FROM workspace_members WHERE tenant_id = :tenant
    """,
    "email": """
        SELECT jsonb_agg(jsonb_build_array(account_id, kind, tenant_id, value, status, how,
                       platform, platform_user_id) ORDER BY account_id, kind)
        FROM account_external_ids WHERE account_id = :account AND kind = 'email'
    """,
    "switch": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, tier, key, value, locked) ORDER BY id)
        FROM feature_values WHERE tenant_id = :tenant AND key = 'spaces' AND tier = 'workspace'
            AND agent_id = '' AND channel_id = ''
    """,
    "policy": """
        SELECT jsonb_build_array(
            coalesce((SELECT max(rev) FROM access_policy_revisions WHERE tenant_id = :tenant), 0),
            coalesce((SELECT jsonb_agg(jsonb_build_array(tenant_id, policy, enabled_backends,
                             enabled_backends_explicit) ORDER BY tenant_id)
                      FROM tenant_access_policies WHERE tenant_id = :tenant), '[]'::jsonb)
        )
    """,
    "spaces": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, kind, label, pinned_agent_name)
                         ORDER BY id)
        FROM spaces WHERE tenant_id = :tenant
    """,
    "pins": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, channel_id, space_id)
                         ORDER BY tenant_id, channel_id)
        FROM space_rooms WHERE tenant_id = :tenant
    """,
    "space_agents": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)
                         ORDER BY tenant_id, agent_uuid)
        FROM space_agents WHERE tenant_id = :tenant
    """,
    "rules": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, agent_id, agent_name, space_id,
                         channel_id, tool_key, server_url, rule, scope, revision) ORDER BY id)
        FROM agent_tool_rules WHERE tenant_id = :tenant
    """,
    "responder": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, mode, agent_name) ORDER BY tenant_id)
        FROM tenant_config WHERE tenant_id = :tenant
    """,
    "local_agents": """
        SELECT jsonb_agg(jsonb_build_array(id, tenant_id, name, revision,
                         archived_at AT TIME ZONE 'UTC',
                         spec->'name', spec->'metadata') ORDER BY id)
        FROM selfhosted_agents WHERE tenant_id = :tenant AND archived_at IS NULL
    """,
}
_DISCORD_SETS: Final = {
    "raw_guild": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, generation, guild_id, owner_id)
                         ORDER BY tenant_id)
        FROM discord_guild_facts WHERE tenant_id = :tenant
    """,
    "raw_roles": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, role_id, permissions)
                         ORDER BY tenant_id, role_id)
        FROM discord_role_facts WHERE tenant_id = :tenant
    """,
    "raw_members": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, user_id, is_bot, role_ids,
                         timed_out_until AT TIME ZONE 'UTC') ORDER BY tenant_id, user_id)
        FROM discord_member_facts WHERE tenant_id = :tenant
    """,
    "raw_channels": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, channel_id, type, name, parent_id)
                         ORDER BY tenant_id, channel_id)
        FROM discord_channel_facts WHERE tenant_id = :tenant
    """,
    "raw_overwrites": """
        SELECT jsonb_agg(jsonb_build_array(tenant_id, channel_id, target_type, target_id,
                         allow, deny)
                         ORDER BY tenant_id, channel_id, target_type, target_id)
        FROM discord_overwrite_facts WHERE tenant_id = :tenant
    """,
    "ordinary": """
        SELECT jsonb_agg(jsonb_build_array(a.tenant_id, a.channel_id, a.generation, a.parent_id,
                         a.contained, a.narrow, a.team_by_mark, a.public_thread)
                         ORDER BY a.tenant_id, a.channel_id)
        FROM discord_channel_audience a
        JOIN discord_audience_state s USING (tenant_id, generation)
        WHERE a.tenant_id = :tenant
    """,
}

_SETS: Final = {**_LOCAL_SETS, **_DISCORD_SETS}


def _projections(queries: dict[str, str]) -> str:
    columns = ", ".join(
        f"coalesce(({query}), '[]'::jsonb) AS {family}" for family, query in queries.items()
    )
    return f"authority AS (SELECT {columns})"


_PROJECTIONS = _projections(_SETS)
# Admission takes everybody else's membership from Discord itself.
_ADMISSION_PROJECTIONS = _projections(
    {
        **_LOCAL_SETS,
        **dict.fromkeys(_DISCORD_SETS, "SELECT '[]'::jsonb"),
        "mirror": _LOCAL_SETS["mirror"] + " AND platform_user_id = :user_id",
    }
)

_SCALARS = """
    EXISTS (
        SELECT 1 FROM tenants WHERE id = :tenant AND platform = 'discord'
          AND external_id = :workspace AND provision_status = 'ready'
          AND archived_at IS NULL AND retired_at IS NULL
    ) AS tenant_eligible,
    EXISTS (SELECT 1 FROM accounts WHERE id = :account AND tenant_id = :tenant) AS account_bound,
    EXISTS (
        SELECT 1 FROM accounts WHERE id = :account AND role IN ('user', 'admin')
    ) AS account_eligible,
    (jsonb_array_length(authority.principals) = 1 AND
        EXISTS (SELECT 1 FROM platform_principals WHERE id = :principal AND tenant_id = :tenant
            AND account_id = :account AND platform = 'discord' AND external_id = :user_id)
    ) AS principals_bound,
    NOT EXISTS (
        SELECT 1 FROM platform_principals WHERE id = :principal AND foreign_home_id IS NOT NULL
    )
        AS principals_eligible,
    NOT EXISTS (
        SELECT 1 FROM web_people WHERE tenant_id = :tenant AND account_id = :account
            AND (status = 'suspended' OR kind <> 'member' OR status <> 'active')
    ) AS web_people_eligible,
    EXISTS (
        SELECT 1 FROM workspace_members WHERE tenant_id = :tenant AND platform_user_id = :user_id
    ) AS caller_present,
    EXISTS (SELECT 1 FROM workspace_member_syncs WHERE tenant_id = :tenant) AS marker_present,
    EXISTS (
        SELECT 1 FROM account_external_ids tie
        JOIN account_external_ids holder ON holder.tenant_id = :tenant AND holder.kind = 'email'
            AND lower(holder.value) = lower(tie.value) AND holder.account_id <> :account
        WHERE tie.account_id = :account AND tie.kind = 'email'
    ) AS competing_holder,
    CASE WHEN jsonb_array_length(authority.switch) = 1
        THEN authority.switch->0->>4
        WHEN jsonb_array_length(authority.switch) = 0 THEN NULL
        ELSE 'inconsistent'
    END AS switch_value,
    CASE WHEN jsonb_array_length(authority.switch) = 1
        THEN CAST(authority.switch->0->>5 AS boolean)
    END AS switch_locked,
    CAST(authority.responder AS text) AS responder_row
"""
_DIGESTS = ", ".join(
    f"sha256(convert_to(CAST(authority.{family} AS text), 'UTF8')) AS {family}" for family in _SETS
)
_SOURCE_COLUMNS = f"""
    SELECT {_DIGESTS}, {_SCALARS},
        CAST(authority.policy AS text) AS stored_policy,
        CAST(authority.spaces AS text) AS source_spaces,
        CAST(authority.pins AS text) AS source_pins,
        CAST(authority.space_agents AS text) AS source_space_agents,
        CAST(authority.rules AS text) AS source_rules,
        CAST(authority.raw_overwrites AS text) AS source_raw_overwrites
    FROM authority
"""
_READ_SOURCES = text(f"WITH {_PROJECTIONS} {_SOURCE_COLUMNS}")
_READ_ADMISSION = text(f"WITH {_ADMISSION_PROJECTIONS} {_SOURCE_COLUMNS}")
_CONFIRM_ADMISSION = text(f"""
    WITH {_ADMISSION_PROJECTIONS}
    SELECT clock_timestamp() AS checked_at, {_DIGESTS}, {_SCALARS}
    FROM authority
    WHERE current_setting('transaction_isolation') = 'read committed'
      AND current_setting('transaction_read_only') = 'off'
""")
_CONFIRM_PERSONAL = text(f"""
    {certification.PROOF_CONFIRMATION_CLOCK_SQL},
    {_PROJECTIONS}
    SELECT {certification.PROOF_CONFIRMATION_COLUMNS_SQL},
        {certification.CONFIRMATION_OWNER_COLUMNS_SQL},
        {_DIGESTS}, {_SCALARS}
    {certification.PROOF_CONFIRMATION_FROM_SQL}
    CROSS JOIN authority
""").bindparams(bindparam("scan_facts_json", type_=Text()))


def _identity_parameters(identity: PersonalIdentity) -> dict[str, object]:
    return {
        "tenant": identity.tenant_id,
        "account": identity.account_id,
        "principal": identity.principal_id,
        "user_id": identity.platform_user_id,
        "workspace": identity.workspace_id,
    }


def _comparison(row: RowMapping) -> PersonalObservation:
    def digest(key: str) -> bytes:
        value = row[key]
        if type(value) is not bytes or len(value) != 32:
            raise ValueError("invalid evidence digest")
        return value

    def flag(key: str) -> bool:
        value = row[key]
        if type(value) is not bool:
            raise ValueError("invalid evidence flag")
        return value

    switch = row["switch_value"]
    locked = row["switch_locked"]
    responder = row["responder_row"]
    if (
        (switch is not None and type(switch) is not str)
        or (locked is not None and type(locked) is not bool)
        or type(responder) is not str
    ):
        raise ValueError("invalid evidence comparison")
    return PersonalObservation(
        tenant=digest("tenant"),
        tenant_eligible=flag("tenant_eligible"),
        account=digest("account"),
        account_bound=flag("account_bound"),
        account_eligible=flag("account_eligible"),
        principals=digest("principals"),
        principals_bound=flag("principals_bound"),
        principals_eligible=flag("principals_eligible"),
        web_people=digest("web_people"),
        web_people_eligible=flag("web_people_eligible"),
        caller_present=flag("caller_present"),
        marker_present=flag("marker_present"),
        mirror=digest("mirror"),
        email=digest("email"),
        competing_holder=flag("competing_holder"),
        switch=digest("switch"),
        switch_value=switch,
        switch_locked=locked,
        policy=digest("policy"),
        spaces=digest("spaces"),
        pins=digest("pins"),
        space_agents=digest("space_agents"),
        rules=digest("rules"),
        responder=digest("responder"),
        responder_row=responder,
        local_agents=digest("local_agents"),
        raw_guild=digest("raw_guild"),
        raw_roles=digest("raw_roles"),
        raw_members=digest("raw_members"),
        raw_channels=digest("raw_channels"),
        raw_overwrites=digest("raw_overwrites"),
        ordinary=digest("ordinary"),
    )


async def read_personal_sources(
    session: AsyncSession, *, identity: PersonalIdentity
) -> PersonalSourceRows:
    row = (await session.execute(_READ_SOURCES, _identity_parameters(identity))).mappings().one()
    return _source_rows(row)


async def read_admission_sources(
    session: AsyncSession, *, identity: PersonalIdentity
) -> PersonalSourceRows:
    row = (await session.execute(_READ_ADMISSION, _identity_parameters(identity))).mappings().one()
    return _source_rows(row)


async def confirm_admission_sources(
    session: AsyncSession, *, identity: PersonalIdentity
) -> tuple[datetime, PersonalObservation] | None:
    row = (
        (await session.execute(_CONFIRM_ADMISSION, _identity_parameters(identity)))
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    checked_at = row["checked_at"]
    if not isinstance(checked_at, datetime):
        return None
    return checked_at, _comparison(row)


def _source_rows(row: RowMapping) -> PersonalSourceRows:
    return PersonalSourceRows(
        _comparison(row),
        strict_json(row["stored_policy"]),
        strict_json(row["source_spaces"]),
        strict_json(row["source_pins"]),
        strict_json(row["source_space_agents"]),
        strict_json(row["source_rules"]),
        strict_json(row["responder_row"]),
        strict_json(row["source_raw_overwrites"]),
    )


async def confirm_personal_proof_in(
    session: AsyncSession, *, proof: StoredProof, identity: PersonalIdentity
) -> tuple[ProofConfirmation, PersonalObservation] | ProofReadRefusal:
    owner = await certification.observe_confirmation_owner(session, proof.holder_owner_key)
    if refusal := owner.refusal():
        return refusal
    private = _identity_parameters(identity)
    private.update(certification.owner_lock_parameters(proof.holder_owner_key))
    params, sampled_at = certification.start_proof_confirmation(proof)
    row = (await session.execute(_CONFIRM_PERSONAL, params | private)).mappings().one_or_none()
    if row is None:
        return ProofReadRefusal.INVALID
    if refusal := certification.ConfirmationOwner.from_row(row).refusal():
        return refusal
    confirmation = certification.proof_confirmation_result(
        proof=proof,
        sampled_at=sampled_at,
        checked_at=row["checked_at"],
        fresh_until=row["fresh_until"],
        same_proof=row["same_proof"],
        same_acquisition=row["same_acquisition"],
        current_generation=row["current_generation"],
        current_time_ok=row["current_time_ok"],
    )
    if isinstance(confirmation, ProofReadRefusal):
        return confirmation
    return confirmation, _comparison(row)
