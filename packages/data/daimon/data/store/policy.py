"""Main's per-room read rule, read on the store's connection.

The rule is main's own: ``decide_policy`` builds the workspace's access policy from its rows
with ``policy_from_rows``, the one decision every reader of the policy makes. The audience
mode is resolved by the resolver the caller hands in, main's own
(``daimon.core.channel_audience.mode_from_rows``): the store imports nothing that reaches a
provider's SDK, and the feature resolver does. This module only reads the rows, through
main's workspace views (``MAIN_VIEWS``), on the connection and inside the transaction of the
read they bind, so the rule a read obeys is the one committed when it started. A row the
decision does not need is not read.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime
from typing import Literal

from daimon.core.access_policy import (
    AudienceFacts,
    AudienceMode,
    PolicyNeed,
    PolicyRows,
    StoredPolicyRow,
    TenantAccessPolicy,
    WorkspaceRow,
    decide_policy,
    facts_usable,
    policy_write_fence,
    stored_policy,
)
from daimon.core.audience import scope
from daimon.core.data_store.query import all_rows, first_row
from daimon.core.ids import TenantId
from daimon.core.provider_keys import default_enabled_backends
from daimon.core.session_fence_retry import schema_scoped_key
from pydantic import BaseModel, ConfigDict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = [
    "FeatureRow",
    "ResolveMode",
    "hold_room_rule",
    "internal_roles_named",
    "load_room_policy",
]

#: The schema of main's tables: the one the store's views over them name.
MAIN_SCHEMA = "public"
#: Main's policy-write fence, shared: it waits for a policy write that holds it and keeps the
#: next one from committing first. An advisory lock, so it needs no right on main's tables.
_HOLD_RULE = text(
    f"SELECT pg_advisory_xact_lock_shared({schema_scoped_key('CAST(:schema AS text)')})"
)

#: The payload and the backend list, each decoded by the driver as main's own session decodes
#: its column, whatever shape it holds: the decision checks them, as for main.
_STORED = (
    "SELECT policy, enabled_backends, enabled_backends_explicit "
    "FROM data.ws_tenant_access_policies WHERE tenant_id = :t"
)
_WORKSPACE = "SELECT platform, external_id FROM data.ws_tenants WHERE id = :t"
#: The workspace's own rows of every feature, as `place_values` reads a place with no agent,
#: room or thread; the resolver reads the one feature it resolves.
_FEATURES = (
    "SELECT tier, key, value, locked FROM data.ws_feature_values "
    "WHERE tenant_id = :t AND tier = 'workspace' AND agent_id = '' AND channel_id = ''"
)
_STATE = "SELECT complete, fresh_until FROM data.ws_discord_audience_state WHERE tenant_id = :t"
#: Each room of the state's current generation, as `list_channel_facts` reads them.
_ROOMS = (
    "SELECT r.channel_id, r.narrow FROM data.ws_discord_channel_audience r "
    "JOIN data.ws_discord_audience_state s "
    "ON s.tenant_id = r.tenant_id AND s.generation = r.generation "
    "WHERE r.tenant_id = :t ORDER BY r.channel_id"
)


class _Row(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Stored(_Row):
    """A stored row. Its JSON columns are `object`, which the row's parse passes through
    as decoded, unchecked."""

    policy: object
    enabled_backends: object
    enabled_backends_explicit: bool


class _Workspace(_Row):
    platform: str
    external_id: str


class FeatureRow(_Row):
    """One feature the workspace itself set: its key, value and whether it is locked."""

    tier: Literal["workspace"]
    key: str
    value: str
    locked: bool


type ResolveMode = Callable[[TenantId, Sequence[FeatureRow]], AudienceMode]
"""Main's resolver of the audience mode from the workspace's own feature rows."""


class _State(_Row):
    complete: bool
    fresh_until: datetime | None


class _Room(_Row):
    channel_id: str
    narrow: bool


async def hold_room_rule(conn: AsyncConnection, tenant_id: TenantId) -> None:
    """Hold main's per-room rule of ``tenant_id`` until the transaction ends: no policy write
    commits before this transaction does, and one in progress is waited for. It takes main's
    own policy-write fence shared, the fence main's policy writes hold alone (by name,
    ``policy_write_fence``, in main's schema). Take it before any row lock, as main's writers
    do; they try for it without waiting, so it never waits on them in turn."""
    await conn.execute(_HOLD_RULE, {"schema": MAIN_SCHEMA, "key": policy_write_fence(tenant_id)})


async def load_room_policy(
    conn: AsyncConnection, tenant_id: TenantId, *, now: datetime, resolve_mode: ResolveMode
) -> TenantAccessPolicy:
    """The workspace's access policy as main loads it, read in this connection's transaction;
    ``now`` judges whether the room facts are fresh, ``resolve_mode`` resolves the audience
    mode. A stored policy that cannot be used raises `AccessPolicyUnreadable`, as it does for
    main: the caller refuses."""
    await scope(conn, tenant_id)
    args = {"t": tenant_id}
    rows = await _stored_rows(conn, tenant_id)

    async def fetch(rows: PolicyRows, need: PolicyNeed) -> PolicyRows:
        read = rows.read | {need}
        match need:
            case "workspace":
                return replace(rows, read=read, workspace=await _workspace(conn, tenant_id))
            case "mode":
                found = await all_rows(conn, FeatureRow, _FEATURES, args)
                return replace(rows, read=read, mode=resolve_mode(tenant_id, found))
            case "audience_workspace":
                found = await _workspace(conn, tenant_id)
                return replace(rows, read=read, audience_workspace=found)
            case "facts":
                return replace(rows, read=read, facts=await _facts(conn, tenant_id, now))

    policy, _ = await decide_policy(tenant_id, rows, fetch)
    return policy


async def internal_roles_named(conn: AsyncConnection, tenant_id: TenantId) -> bool:
    """Whether the workspace's stored policy names internal roles, decided as main decides its
    stored policy (`stored_policy`): main publishes room facts only for a server whose policy
    does. A stored policy that cannot be used raises `AccessPolicyUnreadable`."""
    await scope(conn, tenant_id)
    rows = await _stored_rows(conn, tenant_id)

    async def fetch(rows: PolicyRows, need: PolicyNeed) -> PolicyRows:
        # The stored policy alone needs no row but the workspace, to judge its roles.
        found = await _workspace(conn, tenant_id)
        return replace(rows, read=rows.read | {need}, workspace=found)

    policy, _ = await decide_policy(tenant_id, rows, fetch, stored_policy)
    return bool(policy.internal_role_ids)


async def _stored_rows(conn: AsyncConnection, tenant_id: TenantId) -> PolicyRows:
    """The decision's rows with the stored row read, as main reads it."""
    stored = await first_row(conn, _Stored, _STORED, {"t": tenant_id})
    return PolicyRows(
        None
        if stored is None
        else StoredPolicyRow(
            stored.policy, stored.enabled_backends, stored.enabled_backends_explicit
        ),
        default_enabled_backends(),
    )


async def _workspace(conn: AsyncConnection, tenant_id: TenantId) -> WorkspaceRow | None:
    found = await first_row(conn, _Workspace, _WORKSPACE, {"t": tenant_id})
    return None if found is None else WorkspaceRow(found.platform, found.external_id)


async def _facts(conn: AsyncConnection, tenant_id: TenantId, now: datetime) -> AudienceFacts:
    """The room facts as main's store reads them: the rooms only when the state is usable."""
    args = {"t": tenant_id}
    state = await first_row(conn, _State, _STATE, args)
    complete = state is not None and state.complete
    fresh_until = None if state is None else state.fresh_until
    usable = facts_usable(complete, fresh_until, now)
    rooms = await all_rows(conn, _Room, _ROOMS, args) if usable else []
    return AudienceFacts(complete, fresh_until, {r.channel_id: r.narrow for r in rooms}, now)
