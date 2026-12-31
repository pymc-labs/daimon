"""Archive the copy a channel kept to its own agents was given, once that channel closes.

`set_channel_rule` stamps each copy it makes with its channel
(`MA_METADATA_KEY_CHANNEL_COPY`). `archive_channel_copy` archives only
such a copy, never a built-in agent or a workspace or deployment default.
A copy with an agent rule or a channel's default is refused, unless that one
place is the channel named as closing, its own: its rule and default there go
with it. The channel keeps its rule, so nothing answers there after.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_names import normalize_agent_name, same_configured_agent
from daimon.core.agent_ownership import (
    agent_name_lock,
    agent_records_in_transaction,
    archive_names_are_locked,
    own_agent_names,
)
from daimon.core.agent_pins import agent_pin_names
from daimon.core.agent_space_references import archive_routing_names
from daimon.core.anthropic_guard import AnthropicDisabled
from daimon.core.authz import Action, AgentRef, Subject, authorize
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.defaults.ma_index import find_agents_by_daimon_tag, list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_CHANNEL_COPY, MA_METADATA_KEY_MANAGED
from daimon.core.defaults.owned import owned_scope
from daimon.core.errors import AgentArchiveChanged, AgentNeededBySpace, DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.memory_resource import archive_memory_store_for_agent
from daimon.core.mux_compat import archive_agent
from daimon.core.permissions import SEALED_REFUSAL, without_agent_rules
from daimon.core.scope import ChannelConfigRow, DeploymentDefault, TenantConfigRow
from daimon.core.stores.access_policy import (
    load_access_policy,
    lock_access_policy,
    lock_policy_writes_exclusive_retrying,
    set_access_policy,
)
from daimon.core.stores.mcp_tokens import revoke_agent_tokens
from daimon.core.stores.scoped_config_read import list_propagations_for_tenant
from daimon.core.stores.scoped_config_write import clear_agent_references
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


ArchiveRefusal = Literal[
    "admin_required",
    "sealed_channel",
    "not_found",
    "ambiguous",
    "changed",
    "not_channel_copy",
    "other_channel",
    "default_agent",
    "has_rule",
    "channel_default",
    "space_agent",
]

_REFUSALS: dict[ArchiveRefusal, str] = {
    "admin_required": "Only an admin can archive an agent.",
    "sealed_channel": SEALED_REFUSAL,
    "not_found": "There is no agent by that name.",
    "ambiguous": "More than one agent has that name, or it changed: list the agents again.",
    "changed": "The agent changed. Find it by its current name and try again.",
    "not_channel_copy": (
        "That agent wasn't made as a channel's own copy, so this tool doesn't archive it."
    ),
    "other_channel": "That agent was made for another channel.",
    "default_agent": "That agent is a default for everyone here, or for all of Daimon.",
    "has_rule": (
        "That agent still has a rule naming a channel. Name the channel being closed, or "
        "drop its rule first."
    ),
    "channel_default": (
        "That agent is still a channel's default. Name the channel being closed, or change "
        "the default first."
    ),
    "space_agent": "Give the Spaces that name this agent another agent first.",
}


class ChannelCopyArchiveRefused(DaimonError):
    """The archive was refused; the message is person-facing."""

    def __init__(self, reason: ArchiveRefusal, *, message: str | None = None) -> None:
        super().__init__(message or _REFUSALS[reason])
        self.reason: ArchiveRefusal = reason


@dataclass(frozen=True)
class ArchivedCopy:
    name: str
    agent_id: str
    closed_channel_id: str | None


def archive_refusal(
    *,
    name: str,
    names: Sequence[str],
    metadata: Mapping[str, str],
    policy: TenantAccessPolicy,
    tenant: TenantConfigRow | None,
    channels: Sequence[ChannelConfigRow],
    default: DeploymentDefault,
    closing_channel_id: str | None,
) -> ChannelCopyArchiveRefused | None:
    """Why the copy can't be archived now; None when it can. Pure."""
    made_for = metadata.get(MA_METADATA_KEY_CHANNEL_COPY)
    if not made_for or metadata.get(MA_METADATA_KEY_MANAGED) == "true":
        return ChannelCopyArchiveRefused("not_channel_copy")
    if closing_channel_id is not None and closing_channel_id != made_for:
        return ChannelCopyArchiveRefused("other_channel")
    if any(
        same_configured_agent(alias, configured)
        for alias in names
        for configured in (tenant.agent_name if tenant is not None else None, default.agent_name)
    ):
        return ChannelCopyArchiveRefused("default_agent")
    closing: set[str] = {closing_channel_id} if closing_channel_id is not None else set()
    for each in names:
        rule = policy.agent_rules.get(each)
        runs_in = rule.runs_in if rule is not None else None
        if runs_in is not None and (not closing or set(runs_in) - closing):
            return ChannelCopyArchiveRefused("has_rule")
    if any(
        row.channel_id not in closing
        and any(same_configured_agent(row.agent_name, alias) for alias in names)
        for row in channels
    ):
        return ChannelCopyArchiveRefused("channel_default")
    return None


async def _find(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    name: str,
    expected_ma_agent_id: str | None,
) -> BetaManagedAgentsAgent:
    found = await find_agents_by_daimon_tag(
        client, tenant_id=tenant_id, name=name, records=sessionmaker
    )
    if not found:
        raise ChannelCopyArchiveRefused("not_found")
    if len(found) > 1 or (expected_ma_agent_id not in (None, found[0].id)):
        raise ChannelCopyArchiveRefused("ambiguous")
    return found[0]


async def archive_channel_copy(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    name: str,
    closing_channel_id: str | None,
    subject: Subject,
    default: DeploymentDefault,
    expected_ma_agent_id: str | None = None,
) -> ArchivedCopy:
    """Archive `name`; raise `ChannelCopyArchiveRefused` unless it may go.

    Decided and written under the policy lock, archiving first: a failed
    write then leaves only a rule or default naming an archived agent, never
    a copy freed from its channel and still running.
    """
    agent = await _find(
        client,
        sessionmaker,
        tenant_id=tenant_id,
        name=name,
        expected_ma_agent_id=expected_ma_agent_id,
    )
    names = own_agent_names(name, agent)
    async with agent_name_lock(
        sessionmaker,
        tenant_id=tenant_id,
        name=name,
        aliases=(*names, *archive_routing_names(agent)),
    ) as session:
        records = await agent_records_in_transaction(session)
        active = await list_agents_by_tenant(client, tenant_id=tenant_id, records=records)
        live = next((other for other in active if other.id == agent.id), None)
        if live is None or not archive_names_are_locked(live, names):
            raise ChannelCopyArchiveRefused("changed")
        await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
        await lock_access_policy(session, tenant_id=tenant_id)
        policy = await load_access_policy(session, tenant_id=tenant_id)
        decision = authorize(
            policy,
            subject=subject,
            action=Action.ARCHIVE_CHANNEL_COPY,
            agent=AgentRef.of(name, *agent_pin_names(live.name, live.metadata)),
        )
        if not decision:
            raise ChannelCopyArchiveRefused(
                "sealed_channel" if decision.reason == "sealed_channel" else "admin_required"
            )
        tenant, channels = await list_propagations_for_tenant(session, tenant_id=tenant_id)
        refusal = archive_refusal(
            name=name,
            names=names,
            metadata=live.metadata,
            policy=policy,
            tenant=tenant,
            channels=channels,
            default=default,
            closing_channel_id=closing_channel_id,
        )
        if refusal is not None:
            raise refusal
        try:
            await archive_agent(
                client,
                live.id,
                scope=owned_scope(tenant_id, None),
                records=records,
                session=session,
                agent=live,
            )
        except AgentNeededBySpace as exc:
            raise ChannelCopyArchiveRefused("space_agent", message=str(exc)) from exc
        except AgentArchiveChanged as exc:
            raise ChannelCopyArchiveRefused("changed") from exc
        used = {
            alias
            for other in active
            if other.id != agent.id
            for alias in own_agent_names("", other)
        }
        remaining = tuple(alias for alias in names if alias not in used)
        await revoke_agent_tokens(
            session,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=live.id),
            now=datetime.now(UTC),
        )
        updated = without_agent_rules(policy, remaining)
        if updated != policy:
            await set_access_policy(session, tenant_id=tenant_id, policy=updated)
        used_avatars = {normalize_agent_name(alias) for alias in used}
        for each in remaining:
            await clear_agent_references(
                session,
                tenant_id=tenant_id,
                agent_name=each,
                keep_avatar=normalize_agent_name(each) in used_avatars,
            )
    try:
        await archive_memory_store_for_agent(
            client,
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id),
        )
    except (anthropic.APIError, AnthropicDisabled) as error:
        # The agent is archived already; its store is an audit trail, kept.
        _log.warning(
            "channel_copy.memory_store_archive_failed",
            tenant_id=str(tenant_id),
            agent=name,
            causes=backend_refusal_causes(error),
        )
    return ArchivedCopy(name=name, agent_id=agent.id, closed_channel_id=closing_channel_id)
