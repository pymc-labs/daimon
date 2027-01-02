"""A channel's further settings, from any surface, each authorized, compared and recorded.

The sandbox, channel skills, tool rules, the provider pin, a channel's copy, the
workspace default agent and the overrides a channel's threads keep. Each follows
`daimon.core.channel_changes`: an `Expected` value that moved raises
`StaleChannelValue`, a refusal is `ChannelChangeRefused`, and the change is recorded
with the actor's `on_write` hook in the same transaction.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import OPEN_RULE, TenantAccessPolicy
from daimon.core.agent_model_names import AmbiguousModel
from daimon.core.agent_servers import server_url
from daimon.core.authz import Action, Place, authorize, build_agent_ref
from daimon.core.backend_refusals import refusal_card
from daimon.core.channel_backend import (
    AgentBackendRefused,
    BackendActor,
    BackendUnsupported,
    agent_selection,
    clear_channel_backend,
    current_backend,
    set_channel_backend,
)
from daimon.core.channel_changes import (
    NEEDS_ADMIN,
    ChannelActor,
    ChannelChangeRefused,
    Expected,
    after_write,
    refusal_for,
    refused_binding,
    require_channel_admin,
)
from daimon.core.channel_copies import ArchivedCopy, archive_channel_copy
from daimon.core.channel_environments import (
    authorize_environment_pick,
    build_limited_channels_confirm,
    build_limited_network_confirm,
    build_limited_network_refusal,
    save_scope_environment,
)
from daimon.core.channel_skills import REFUSALS, add_skill_to_channel, may_set_channel_skills
from daimon.core.config import Settings
from daimon.core.connections.rule_names import NoSuchRule, key_of
from daimon.core.errors import StaleChannelValue
from daimon.core.models_catalog import catalog_model
from daimon.core.permissions import channel_rule, with_channel_rule
from daimon.core.rule_views import binding_refusal
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, TenantScopeRef
from daimon.core.specs import SkillRef
from daimon.core.stores import agent_tool_rules as tool_rules
from daimon.core.stores import connections as connection_store
from daimon.core.stores import mux_state
from daimon.core.stores import thread_agent_bindings as bindings
from daimon.core.stores.access_policy import (
    load_access_policy,
    load_access_policy_to_change,
    lock_access_policy,
    set_access_policy,
)
from daimon.core.stores.channel_changes import WORKSPACE_ID, record_change, write_workspace_default
from daimon.core.stores.channel_skills import list_channel_skills, remove_channel_skill
from daimon.core.stores.domain import ChannelSkillRow, FeatureTarget
from daimon.core.stores.feature_values import clear_feature_value, list_feature_values
from daimon.core.stores.platform_names import list_channel_names
from daimon.core.stores.scoped_config_read import get_scope
from mux.contracts.config import DEFAULT_BACKEND, BackendConfig, ConfigRevision
from mux.contracts.ids import ChannelRef, ModelRef
from mux.errors import InvalidConfig
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import ModelOffer

_MISSING_ENVIRONMENT = "No environment by that name. Nothing changed."
_NO_SKILL = "This channel doesn't add that skill. Nothing changed."
_TOOL_SAFETY_OFF = "Tool rules are read only while tool safety is off."
_BAD_TOOL = "Name a tool as connection/tool, from a connection the agent has."


class ConfirmNeeded(ChannelChangeRefused):
    """An allowed change that waits for the actor to confirm it; the message says why."""

    def __init__(self, message: str) -> None:
        super().__init__(message, kind="invalid", reason="needs_confirm")


@dataclass(frozen=True)
class ValueChange[T]:
    before: T
    after: T


# ---------- Sandbox ----------


async def set_environment(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str | None,
    environment_name: str | None,
    default: DeploymentDefault,
    confirm_open_network: bool = False,
    hidden: frozenset[str] = frozenset(),
    expected: Expected[str | None] | None = None,
) -> ValueChange[str | None]:
    """Pick (None: clear) the channel's sandbox, or the workspace's when `channel_id` is None.

    `hidden` are names the actor's isolation hides; they read as missing. A pick that
    leaves a sealed channel on an open network raises `ConfirmNeeded` until confirmed.
    """
    async with sessionmaker() as session:
        pick = await authorize_environment_pick(
            session,
            client,
            tenant_id=actor.tenant_id,
            subject=actor.subject,
            channel_id=channel_id,
            environment_name=environment_name,
            default=default,
            records=sessionmaker,
        )
    if not pick.decision and pick.decision.reason != "not_a_reader":
        raise refusal_for(pick.decision)
    if environment_name in hidden or pick.missing:
        raise ChannelChangeRefused(_MISSING_ENVIRONMENT, kind="not_found")
    if not pick.decision:
        raise ChannelChangeRefused(
            build_limited_network_refusal(environment_name=environment_name),
            kind="forbidden",
            reason="limited_network",
        )
    if pick.needs_confirm and not confirm_open_network:
        raise ConfirmNeeded(
            build_limited_network_confirm(environment_name=environment_name)
            if channel_id is not None
            else build_limited_channels_confirm(environment_name=environment_name)
        )
    name = pick.environment.name if pick.environment is not None else environment_name
    scope = (
        ChannelScopeRef(tenant_id=actor.tenant_id, channel_id=channel_id)
        if channel_id is not None
        else TenantScopeRef(tenant_id=actor.tenant_id)
    )
    async with sessionmaker.begin() as session:
        row = await get_scope(session, scope=scope)
        current = row.environment_name if row is not None else None
        if expected is not None and expected.value != current:
            raise StaleChannelValue("environment", current)
        previous = await save_scope_environment(
            session,
            tenant_id=actor.tenant_id,
            channel_id=channel_id,
            environment_name=name,
            actor_account_id=actor.account_id,
            platform=platform,
            surface=actor.surface,
        )
        await after_write(session, actor, previous != name)
    return ValueChange(previous, name)


# ---------- Skills ----------


async def add_skill(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    skill: str,
    default: DeploymentDefault,
    platform_skills: Mapping[str, Sequence[SkillRef]],
    settings: Settings | None,
    expected: Expected[Sequence[str]] | None = None,
) -> ChannelSkillRow:
    """Add `skill` for the agent answering here. Raises SkillsListTruncatedError when unread."""
    await _require_skill_admin(sessionmaker, actor, channel_id)
    async with sessionmaker.begin() as session:
        await _compare_skills(session, actor, platform, channel_id, expected)
        added = await add_skill_to_channel(
            session,
            client,
            tenant_id=actor.tenant_id,
            platform=platform,
            channel_id=channel_id,
            skill=skill,
            default=default,
            actor_account_id=actor.account_id,
            platform_skills=platform_skills,
            surface=actor.surface,
            settings=settings,
            records=sessionmaker,
        )
        if isinstance(added, str):
            raise ChannelChangeRefused(REFUSALS[added], kind="invalid", reason=added)
        await after_write(session, actor, True)
    return added


async def remove_skill(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    skill_id: str,
    expected: Expected[Sequence[str]] | None = None,
) -> None:
    await _require_skill_admin(sessionmaker, actor, channel_id)
    async with sessionmaker.begin() as session:
        await _compare_skills(session, actor, platform, channel_id, expected)
        removed = await remove_channel_skill(
            session,
            tenant_id=actor.tenant_id,
            platform=platform,
            channel_id=channel_id,
            skill_id=skill_id,
            actor_account_id=actor.account_id,
            surface=actor.surface,
        )
        if not removed:
            raise ChannelChangeRefused(_NO_SKILL, kind="not_found")
        await after_write(session, actor, True)


async def _require_skill_admin(
    sessionmaker: async_sessionmaker[AsyncSession], actor: ChannelActor, channel_id: str
) -> None:
    if actor.subject.via_agent_key:
        raise ChannelChangeRefused(NEEDS_ADMIN, kind="forbidden")
    async with sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
    decision = may_set_channel_skills(policy, actor.subject, channel_id)
    if not decision:
        raise refusal_for(decision)


async def _compare_skills(
    session: AsyncSession,
    actor: ChannelActor,
    platform: str,
    channel_id: str,
    expected: Expected[Sequence[str]] | None,
) -> None:
    if expected is None:
        return
    rows = await list_channel_skills(
        session, tenant_id=actor.tenant_id, platform=platform, channel_id=channel_id
    )
    current = sorted(r.skill_id for r in rows)
    if sorted(expected.value) != current:
        raise StaleChannelValue("skills", list(current))


# ---------- Tool rules ----------


async def tool_server_url(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    tool_key: str,
) -> str:
    """The URL of the connection `tool_key` (connection/tool) names for `agent`: a server in
    its definition, or any connection of the workspace."""
    server, sep, tool = tool_key.partition("/")
    if sep and server and tool and "/" not in tool:
        url = await server_url(session, tenant_id=tenant_id, agent=agent, name=server)
        if url is not None:
            return url
    raise ChannelChangeRefused(_BAD_TOOL, kind="invalid", reason="bad_tool")


async def connection_urls(session: AsyncSession, *, tenant_id: uuid.UUID) -> frozenset[str]:
    """The addresses of the workspace's connections, read once for `rule_counts`."""
    rows = await connection_store.list_connections(session, tenant_id=tenant_id)
    return frozenset(c.url for c in rows)


def rule_counts(urls: frozenset[str], server_url: str, *, tool_safety: bool) -> bool:
    """Whether a rule for the server at `server_url` can be kept: tool safety and agent rules
    are on, or the address is one of the connections' `urls`, whose rules always count."""
    return tool_safety or server_url in urls


async def set_tool_rule(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    tool_safety: bool,
    channel_id: str,
    agent: BetaManagedAgentsAgent,
    tool_key: str,
    rule: tool_rules.Rule | None,
    scope: tool_rules.Scope = "chat",
    expected_revision: int | None = None,
) -> tool_rules.AgentToolRule:
    """Set (None: clear) `agent`'s rule for `tool_key` in this channel.

    While tool safety is off only a connection's rule can be set or cleared; any other is
    refused. `expected_revision` is the rule's own compare. The rule's history table records it.
    """
    async with sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
    decision = authorize(
        policy,
        subject=actor.subject,
        action=Action.SET_CHANNEL_AGENT_TOOL_RULE,
        agent=build_agent_ref(agent.name, agent.metadata),
        place=Place(channel_id=channel_id),
    )
    if actor.subject.via_agent_key or not decision:
        raise refusal_for(decision)
    async with sessionmaker.begin() as session:
        try:
            tool_key = await key_of(
                session,
                tool_key,
                tenant_id=actor.tenant_id,
                agent_id=agent.id,
                channel_id=channel_id,
            )
        except NoSuchRule as exc:
            raise ChannelChangeRefused(str(exc), kind="not_found") from exc
        existing = await tool_rules.get_rule(
            session,
            tenant_id=actor.tenant_id,
            agent_id=agent.id,
            tool_key=tool_key,
            channel_id=channel_id,
        )
        url: str | None
        try:
            url = (
                existing.server_url
                if existing is not None and rule is None
                else await tool_server_url(
                    session, tenant_id=actor.tenant_id, agent=agent, tool_key=tool_key
                )
            )
        except ChannelChangeRefused:
            if tool_safety:
                raise
            url = None
        urls = await connection_urls(session, tenant_id=actor.tenant_id)
        if url is None or not rule_counts(urls, url, tool_safety=tool_safety):
            raise ChannelChangeRefused(_TOOL_SAFETY_OFF, kind="invalid", reason="tool_safety_off")
        try:
            row = await tool_rules.set_rule(
                session,
                tenant_id=actor.tenant_id,
                agent_id=agent.id,
                agent_name=agent.name,
                tool_key=tool_key,
                channel_id=channel_id,
                server_url=url,
                rule=rule,
                scope=scope,
                set_by=str(actor.account_id),
                actor=actor.subject,
                expected_revision=expected_revision,
            )
        except tool_rules.StaleAgentToolRule as exc:
            raise StaleChannelValue(
                "tool_rule", existing.revision if existing is not None else 0
            ) from exc
        await after_write(session, actor, True)
    return row


# ---------- Provider pin ----------


async def provider_pin(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> ConfigRevision | None:
    """The provider this channel pins, or None when it follows its agents'."""
    ref = ChannelRef(tenant_id=str(tenant_id), platform=platform, channel_id=channel_id)
    latest = await current_backend(session, ref)
    if latest is None or await mux_state.config_origin(session, ref, latest.local) != "channel":
        return None
    return latest


def pin_json(pin: ConfigRevision | None) -> dict[str, object] | None:
    """A pin as a change record and the web carry it. Pure."""
    if pin is None:
        return None
    return {"backend": pin.backend, "model": pin.model, "local": pin.local}


def pin_target(value: str, offer: ModelOffer) -> ModelRef:
    """The catalog model a pin names: one on another provider this workspace offers."""
    try:
        model = catalog_model(value, offer=offer)
        agent_selection(model.provider, model.id)
    except AmbiguousModel as named:
        raise ChannelChangeRefused(f"{named} Nothing was changed.", kind="invalid") from named
    except AgentBackendRefused as exc:
        line = refusal_card(exc)[0]
        raise ChannelChangeRefused(f"{line} Nothing was changed.", kind="invalid") from exc
    if model.provider == DEFAULT_BACKEND:
        raise ChannelChangeRefused(
            "A pin names a model on another provider. Nothing was changed.", kind="invalid"
        )
    return model


@dataclass(frozen=True)
class PinPreview:
    """What pinning a channel to a model changes, bound to the pin it read."""

    value: str
    """The catalog model, `provider:id`."""
    named: str
    expected_local: int | None
    """The pin read, None for none: `set_provider_pin`'s `expected_local`."""
    digest: str


async def preview_provider_pin(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    value: str,
    offer: ModelOffer,
) -> PinPreview:
    """The one preview a chat pin and its card both read; refused as `set_provider_pin` is."""
    from daimon.core.agent_configuration import channel_pin_set_digest
    from daimon.core.turn.notices import provider_name

    model = pin_target(value, offer)
    before = await provider_pin(
        session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
    )
    ref = ChannelRef(tenant_id=str(tenant_id), platform=platform, channel_id=channel_id)
    canonical = f"{model.provider}:{model.id}"
    local = before.local if before is not None else None
    return PinPreview(
        value=canonical,
        named=f"{provider_name(model.provider)} ({model.id})",
        expected_local=local,
        digest=channel_pin_set_digest(ref, local or 0, canonical),
    )


async def clear_provider_pin(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    expected_local: int,
) -> None:
    """Clear the channel's provider pin; `expected_local` is the pin the actor read."""
    await require_channel_admin(sessionmaker, actor, channel_id)
    if actor.account_id is None:
        raise ChannelChangeRefused(NEEDS_ADMIN, kind="forbidden")
    ref = ChannelRef(tenant_id=str(actor.tenant_id), platform=platform, channel_id=channel_id)
    async with sessionmaker.begin() as session:
        pin = await provider_pin(
            session, tenant_id=actor.tenant_id, platform=platform, channel_id=channel_id
        )
        if pin is None or pin.local != expected_local:
            raise StaleChannelValue("provider_pin", pin.local if pin is not None else None)
        await clear_channel_backend(
            session,
            ref,
            actor=BackendActor(actor.tenant_id, actor.account_id, actor.subject),
            expected=pin,
        )
        await _record(session, actor, platform, channel_id, "provider_pin", pin_json(pin), None)
        await after_write(session, actor, True)


async def set_provider_pin(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    value: str,
    offer: ModelOffer,
    expected_local: int | None,
) -> ConfigRevision:
    """Pin the channel to the catalog model `value` (`provider:id`); `expected_local` is the
    pin the actor read, None for none. Every agent answers here on it until it is cleared.
    """
    await require_channel_admin(sessionmaker, actor, channel_id)
    if actor.account_id is None:
        raise ChannelChangeRefused(NEEDS_ADMIN, kind="forbidden")
    model = pin_target(value, offer)
    selection = agent_selection(model.provider, model.id)
    ref = ChannelRef(tenant_id=str(actor.tenant_id), platform=platform, channel_id=channel_id)
    async with sessionmaker.begin() as session:
        before = await provider_pin(
            session, tenant_id=actor.tenant_id, platform=platform, channel_id=channel_id
        )
        if (before.local if before is not None else None) != expected_local:
            raise StaleChannelValue("provider_pin", before.local if before is not None else None)
        try:
            written = await set_channel_backend(
                session,
                ref,
                BackendConfig(
                    backend=selection.backend, profile=selection.profile, model=selection.model
                ),
            )
        except (BackendUnsupported, InvalidConfig) as exc:
            raise ChannelChangeRefused(
                "That model can't be pinned here. Nothing was changed.", kind="invalid"
            ) from exc
        await _record(
            session,
            actor,
            platform,
            channel_id,
            "provider_pin",
            pin_json(before),
            pin_json(written),
        )
        await after_write(session, actor, True)
    return written


# ---------- Channel copy ----------


async def retire_channel_copy(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    name: str,
    default: DeploymentDefault,
    expected_ma_agent_id: str | None = None,
) -> ArchivedCopy:
    """Archive this channel's own copy `name`; raises `ChannelCopyArchiveRefused` as it does.

    The copy must have been made for `channel_id`; another channel's copy is refused.
    """
    await require_channel_admin(sessionmaker, actor, channel_id)
    archived = await archive_channel_copy(
        client,
        sessionmaker,
        tenant_id=actor.tenant_id,
        name=name,
        closing_channel_id=channel_id,
        subject=actor.subject,
        default=default,
        expected_ma_agent_id=expected_ma_agent_id,
    )
    async with sessionmaker.begin() as session:
        await _record(session, actor, platform, channel_id, "channel_copy", name, None)
        await after_write(session, actor, True)
    return archived


# ---------- Workspace default agent ----------


async def set_workspace_default_agent(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    agent_name: str | None,
    agent_names: Sequence[str] = (),
    expected: Expected[str | None] | None = None,
) -> ValueChange[str | None]:
    """Set (None: clear) the agent every channel without its own default uses."""
    await require_channel_admin(sessionmaker, actor, None)
    async with sessionmaker.begin() as session:
        await lock_access_policy(session, tenant_id=actor.tenant_id)
        policy = await load_access_policy(session, tenant_id=actor.tenant_id)
        row = await get_scope(session, scope=TenantScopeRef(tenant_id=actor.tenant_id))
        current = row.agent_name if row is not None else None
        if expected is not None and expected.value != current:
            raise StaleChannelValue("default_agent", current)
        if agent_name is not None:
            names = tuple(dict.fromkeys((agent_name, *agent_names)))
            refusal = binding_refusal(policy, agent_names=names, channel_id=None)
            if refusal is not None:
                raise refused_binding(refusal, agent_name)
        prior = await write_workspace_default(
            session,
            tenant_id=actor.tenant_id,
            platform=platform,
            agent_name=agent_name,
            actor_account_id=actor.account_id,
            surface=actor.surface,
            set_by_admin=True,
        )
        await after_write(session, actor, prior != agent_name)
    return ValueChange(prior, agent_name)


# ---------- Thread overrides ----------

ThreadOverrideKind = Literal["participation", "progress_plans", "thread_rule", "handoff"]
_THREAD_FEATURES: tuple[ThreadOverrideKind, ...] = ("participation", "progress_plans")


@dataclass(frozen=True)
class ThreadOverride:
    thread_id: str
    kind: ThreadOverrideKind
    value: str
    """The mode, the rule's readers and writers, or the agent a thread was handed to."""


async def list_thread_overrides(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str, channel_id: str
) -> list[ThreadOverride]:
    """Every thread under `channel_id` with its own setting, one entry per setting."""
    rows = await list_feature_values(
        session, tenant_id=tenant_id, keys=_THREAD_FEATURES, tier="thread", channel_id=channel_id
    )
    rows.sort(key=lambda row: row.thread_key)
    found = [
        ThreadOverride(row.thread_key, kind, row.value)
        for kind in _THREAD_FEATURES
        for row in rows
        if row.key == kind
    ]
    policy = await load_access_policy(session, tenant_id=tenant_id)
    for key in await _thread_rule_keys(session, tenant_id, platform, channel_id, policy):
        rule = channel_rule(policy, key)
        found.append(ThreadOverride(key, "thread_rule", f"{rule.readers}/{rule.writers}"))
    for binding in await bindings.list_handoff_bindings(
        session, tenant_id=tenant_id, platform=platform, parent_channel_id=channel_id
    ):
        if bindings.answers_here(binding, binding.thread_id):
            found.append(ThreadOverride(binding.thread_id, "handoff", binding.responder_name))
    return found


async def _thread_rule_keys(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    policy: TenantAccessPolicy,
) -> list[str]:
    """Thread rule keys under `channel_id`: Slack's carry it, Discord's name it as parent."""
    keys = [k for k in policy.channel_rules if k != channel_id]
    if platform == "slack":
        return sorted(k for k in keys if k.startswith(f"{channel_id}:"))
    if platform != "discord" or not keys:
        return []
    children = {
        row.channel_id
        for row in await list_channel_names(session, tenant_id=tenant_id, platform=platform)
        if row.parent_id == channel_id
    }
    return sorted(k for k in keys if k in children)


async def clear_thread_override(
    sessionmaker: async_sessionmaker[AsyncSession],
    actor: ChannelActor,
    *,
    platform: str,
    channel_id: str,
    thread_id: str,
    kind: ThreadOverrideKind,
) -> None:
    """Drop one thread's own setting so it follows its channel again. Admins only."""
    await require_channel_admin(sessionmaker, actor, channel_id)
    async with sessionmaker.begin() as session:
        listed = await list_thread_overrides(
            session, tenant_id=actor.tenant_id, platform=platform, channel_id=channel_id
        )
        match = next((o for o in listed if o.thread_id == thread_id and o.kind == kind), None)
        if match is None:
            raise StaleChannelValue(kind, None)
        if kind in _THREAD_FEATURES:
            await clear_feature_value(
                session,
                tenant_id=actor.tenant_id,
                target=FeatureTarget("thread", channel_id=channel_id, thread_key=thread_id),
                key=kind,
            )
        elif kind == "thread_rule":
            await lock_access_policy(session, tenant_id=actor.tenant_id)
            policy, base = await load_access_policy_to_change(session, tenant_id=actor.tenant_id)
            await set_access_policy(
                session,
                tenant_id=actor.tenant_id,
                policy=with_channel_rule(policy, thread_id, OPEN_RULE),
                base=base,
            )
        else:
            await bindings.update_lifecycle(
                session,
                tenant_id=actor.tenant_id,
                platform=platform,
                parent_channel_id=channel_id,
                thread_id=thread_id,
                archived=True,
            )
        setting = {
            "participation": "thread_participation",
            "progress_plans": "thread_progress_plans",
            "thread_rule": "thread_rule",
            "handoff": "thread_handoff",
        }[kind]
        await record_change(
            session,
            tenant_id=actor.tenant_id,
            platform=platform,
            channel_id=channel_id,
            setting=setting,  # pyright: ignore[reportArgumentType]
            before={"thread": thread_id, "value": match.value},
            after=None,
            actor_account_id=actor.account_id,
            surface=actor.surface,
        )
        await after_write(session, actor, True)


async def _record(
    session: AsyncSession,
    actor: ChannelActor,
    platform: str,
    channel_id: str | None,
    setting: Literal["provider_pin", "channel_copy"],
    before: object,
    after: object,
) -> None:
    await record_change(
        session,
        tenant_id=actor.tenant_id,
        platform=platform,
        channel_id=channel_id or WORKSPACE_ID,
        setting=setting,
        before=before,  # pyright: ignore[reportArgumentType]
        after=after,  # pyright: ignore[reportArgumentType]
        actor_account_id=actor.account_id,
        surface=actor.surface,
    )


__all__ = [
    "ConfirmNeeded",
    "ThreadOverride",
    "ValueChange",
    "add_skill",
    "clear_provider_pin",
    "pin_target",
    "preview_provider_pin",
    "set_provider_pin",
    "clear_thread_override",
    "list_thread_overrides",
    "PinPreview",
    "pin_json",
    "provider_pin",
    "remove_skill",
    "retire_channel_copy",
    "set_environment",
    "set_tool_rule",
    "set_workspace_default_agent",
    "tool_server_url",
]
