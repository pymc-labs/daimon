"""Centralized config reads: three-tier resolution and single-scope raw reads."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from typing import Literal, cast

from daimon.core._models import (
    Account,
    AgentHelper,
    ChannelConfig,
    Routine,
    TenantConfig,
    ThreadAgentBinding,
    ThreadSession,
    UserConfig,
)
from daimon.core.errors import UserFacingError
from daimon.core.scope import (
    ChannelConfigRow,
    ChannelScopeRef,
    DeploymentDefault,
    ResolvedConfig,
    ScopeContext,
    ScopeRef,
    TenantConfigRow,
    UserConfigRow,
    UserScopeRef,
    is_agent_reachable,
    merge,
)
from daimon.core.stores.domain import ThreadAgentBindingRow
from daimon.core.stores.thread_agent_bindings import get_binding
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession


async def resolve(
    session: AsyncSession,
    *,
    context: ScopeContext,
    default: DeploymentDefault,
) -> ResolvedConfig:
    channel_row: ChannelConfigRow | None = None
    if context.channel_id is not None:
        channel_row = await _fetch_channel(
            session,
            tenant_id=context.tenant_id,
            channel_id=context.channel_id,
        )

    tenant_row = await _fetch_tenant(session, tenant_id=context.tenant_id)
    config = merge(channel=channel_row, tenant=tenant_row, default=default)
    if (
        context.platform is not None
        and context.channel_id is not None
        and context.thread_id is not None
    ):
        binding = await get_binding(
            session,
            tenant_id=context.tenant_id,
            platform=context.platform,
            parent_channel_id=context.channel_id,
            thread_id=context.thread_id,
        )
        if (
            binding is not None
            and binding.kind == "web"
            and (context.account_id is None or context.account_id != binding.creator_account_id)
        ):
            # A web chat answers only the person who started it.
            raise UserFacingError("This chat belongs to someone else. Start a new chat.")
        if binding is not None and binding.kind == "owner":
            if context.account_id is None:
                # No requester to check: never route to a private copy (fail closed);
                # the channel's own agent stands.
                return config
            if context.account_id != binding.creator_account_id:
                # Someone's private copy answers only them: nobody else's turn (or
                # session) ever runs on it.
                raise UserFacingError(
                    f"This thread belongs to someone's private copy ({binding.responder_name}). "
                    "Ask me in the channel or a new thread."
                )
            from daimon.core.ma_identity import derive_agent_uuid
            from daimon.core.stores import agent_owners

            still_owner = await agent_owners.is_owner(
                session,
                context.tenant_id,
                derive_agent_uuid(
                    tenant_id=context.tenant_id, ma_agent_id=binding.responder_ma_agent_id
                ),
                context.account_id,
            )
            if not still_owner:
                # Ownership moved (or was cleared) since the hand-off: the copy is no
                # longer this person's to talk to here.
                raise UserFacingError(
                    "This conversation's private copy changed owner, so it can't answer "
                    "here any more. Start a new conversation."
                )
        if (
            binding is not None
            and binding.kind == "handoff"
            and not binding.deleted
            and config.agent_name is not None
            and await _helper_holding_its_agents_thread(
                session, context=context, binding=binding, place_agent_name=config.agent_name
            )
        ):
            # A helper works inside its agent's turn and never holds that agent's
            # conversation: such a hand-off is left over from a helper's provider
            # switch, so the thread's own agent (this place's) answers again.
            binding = None
        if binding is not None:
            if binding.deleted:
                raise UserFacingError(
                    "This setup conversation was deleted. Open a new setup conversation."
                    if binding.kind == "setup"
                    else "This conversation was deleted. Start again in a new conversation."
                )
            config = config.model_copy(
                update={
                    "agent_name": binding.responder_name,
                    "agent_name_tier": "thread",
                    "responder_ma_agent_id": binding.responder_ma_agent_id,
                    "configuration_target_ma_agent_id": binding.configuration_target_ma_agent_id,
                    "configuration_target_name": binding.configuration_target_name,
                    "thread_binding_id": binding.id,
                    "thread_binding_kind": binding.kind,
                }
            )
    if context.helper is not None:
        # The thread's own checks above still apply: a helper runs only where the
        # turn that asked it could run.
        config = config.model_copy(
            update={
                "agent_name": context.helper.name,
                "agent_name_tier": "thread",
                "responder_ma_agent_id": context.helper.ma_agent_id,
                "configuration_target_ma_agent_id": None,
                "configuration_target_name": None,
                "thread_binding_id": None,
                "thread_binding_kind": "helper",
            }
        )
    return config


async def _helper_holding_its_agents_thread(
    session: AsyncSession,
    *,
    context: ScopeContext,
    binding: ThreadAgentBindingRow,
    place_agent_name: str,
) -> bool:
    """Whether this hand-off names a helper of the agent this place routes to, written
    while it was already that agent's helper, in a thread that agent answered itself.

    Each check keeps a deliberate hand-off: one made before the agent took the other on
    as a helper, to a helper of some other agent, or in a thread the place's agent never
    answered (its own session snapshot names it)."""
    owners = select(AgentHelper.agent_id).where(
        AgentHelper.tenant_id == context.tenant_id,
        AgentHelper.helper_agent_id == binding.responder_ma_agent_id,
        AgentHelper.created_at <= binding.updated_at,
    )
    answered = await session.scalar(
        select(ThreadSession.id)
        .where(
            ThreadSession.tenant_id == context.tenant_id,
            ThreadSession.platform == context.platform,
            ThreadSession.thread_id == context.thread_id,
            ThreadSession.ma_agent_id.in_(owners),
            # The snapshot keeps the native name, which may carry the tenant prefix.
            ThreadSession.effective_config["agent_name"].astext.in_(
                (place_agent_name, f"{str(context.tenant_id)[:8]}-{place_agent_name}")
            ),
        )
        .limit(1)
    )
    return answered is not None


async def list_environment_picks(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> list[tuple[str, str | None]]:
    """`(environment name, channel id)` for each pick; the channel is None for the tenant's."""
    channels = await session.execute(
        select(ChannelConfig.environment_name, ChannelConfig.channel_id).where(
            ChannelConfig.tenant_id == tenant_id, ChannelConfig.environment_name.is_not(None)
        )
    )
    tenant = await session.scalar(
        select(TenantConfig.environment_name).where(TenantConfig.tenant_id == tenant_id)
    )
    picks: list[tuple[str, str | None]] = [(n, c) for n, c in channels.tuples() if n is not None]
    if tenant is not None:
        picks.append((tenant, None))
    return picks


async def list_channels_picking_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_names: Collection[str]
) -> list[str]:
    """The channels in one tenant whose own pick names any of `agent_names`."""
    rows = await session.execute(
        select(ChannelConfig.channel_id).where(
            ChannelConfig.tenant_id == tenant_id, ChannelConfig.agent_name.in_(agent_names)
        )
    )
    return list(rows.scalars())


async def get_scope(
    session: AsyncSession, *, scope: ScopeRef
) -> UserConfigRow | ChannelConfigRow | TenantConfigRow | None:
    if isinstance(scope, UserScopeRef):
        return await _fetch_user(session, account_id=scope.account_id)
    if isinstance(scope, ChannelScopeRef):
        return await _fetch_channel(
            session,
            tenant_id=scope.tenant_id,
            channel_id=scope.channel_id,
        )
    # TenantScopeRef is the only remaining variant.
    return await _fetch_tenant(session, tenant_id=scope.tenant_id)


async def list_propagations_for_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
) -> tuple[TenantConfigRow | None, list[ChannelConfigRow]]:
    """Return the tenant-scope row (if any) and all channel-scope rows for one tenant.

    Maps ORM -> Pydantic at the boundary. Used by the Discord /propagate +
    /unpropagate panels to render the cross-channel cascade. Lives inside the
    store because the ORM models (`ChannelConfig`, `TenantConfig`) are private to
    `daimon.core.stores.**` per the import-linter ORM-privacy contract — adapters
    consume only Pydantic rows.
    """
    tenant_row = await _fetch_tenant(session, tenant_id=tenant_id)

    ch_stmt = (
        select(ChannelConfig)
        .where(ChannelConfig.tenant_id == tenant_id)
        .order_by(ChannelConfig.channel_id.asc())
    )
    ch_orms = (await session.execute(ch_stmt)).scalars().all()
    ch_rows = [
        ChannelConfigRow(
            tenant_id=ch.tenant_id,
            channel_id=ch.channel_id,
            agent_name=ch.agent_name,
            environment_name=ch.environment_name,
            agent_name_set_by_account_id=ch.agent_name_set_by_account_id,
            agent_name_set_at=ch.agent_name_set_at,
            agent_name_set_by_admin=ch.agent_name_set_by_admin,
            mode=cast(Literal["agent", "user_active"], ch.mode),
        )
        for ch in ch_orms
    ]
    return tenant_row, ch_rows


async def is_agent_reachable_in_tenant(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_name: str,
    default: DeploymentDefault,
) -> bool:
    """Shell half of the reachability rule: answer for one tenant from the DB.

    Reads the tenant's config rows via `list_propagations_for_tenant` and feeds
    them straight into the pure `is_agent_reachable` predicate. Callers that
    already hold the config rows in memory (the Discord panel's cascade view)
    should call the pure predicate directly instead of paying for this read.
    """
    tenant_row, channel_rows = await list_propagations_for_tenant(session, tenant_id=tenant_id)
    return is_agent_reachable(agent_name, tenant=tenant_row, channels=channel_rows, default=default)


async def _fetch_user(session: AsyncSession, *, account_id: uuid.UUID) -> UserConfigRow | None:
    stmt = select(UserConfig).where(UserConfig.account_id == account_id)
    orm = (await session.execute(stmt)).scalar_one_or_none()
    if orm is None:
        return None
    return UserConfigRow(agent_name=orm.agent_name, environment_name=orm.environment_name)


async def _fetch_channel(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
) -> ChannelConfigRow | None:
    stmt = select(ChannelConfig).where(
        ChannelConfig.tenant_id == tenant_id,
        ChannelConfig.channel_id == channel_id,
    )
    orm = (await session.execute(stmt)).scalar_one_or_none()
    if orm is None:
        return None
    return ChannelConfigRow(
        tenant_id=orm.tenant_id,
        channel_id=orm.channel_id,
        agent_name=orm.agent_name,
        environment_name=orm.environment_name,
        agent_name_set_by_account_id=orm.agent_name_set_by_account_id,
        agent_name_set_at=orm.agent_name_set_at,
        agent_name_set_by_admin=orm.agent_name_set_by_admin,
        mode=cast(Literal["agent", "user_active"], orm.mode),
    )


async def _fetch_tenant(session: AsyncSession, *, tenant_id: uuid.UUID) -> TenantConfigRow | None:
    stmt = select(TenantConfig).where(TenantConfig.tenant_id == tenant_id)
    orm = (await session.execute(stmt)).scalar_one_or_none()
    if orm is None:
        return None
    return TenantConfigRow(
        tenant_id=orm.tenant_id,
        agent_name=orm.agent_name,
        environment_name=orm.environment_name,
        mode=cast(Literal["agent", "user_active"], orm.mode),
        agent_name_set_by_account_id=orm.agent_name_set_by_account_id,
        agent_name_set_at=orm.agent_name_set_at,
    )


async def has_personal_default(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_names: Collection[str]
) -> bool:
    """Whether someone in the tenant has one of `agent_names` as their personal default."""
    personal = await session.scalar(
        select(UserConfig.account_id)
        .join(Account, Account.id == UserConfig.account_id)
        .where(Account.tenant_id == tenant_id, UserConfig.agent_name.in_(agent_names))
        .limit(1)
    )
    return personal is not None


async def is_agent_shared_for_key_changes(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_names: Collection[str],
    ma_agent_id: str,
    default: DeploymentDefault,
    caller_account_id: uuid.UUID | None = None,
    caller_platform_user_id: str | None = None,
) -> bool:
    """Whether replacing or removing this agent's keys reaches other people.

    Wider than `is_agent_reachable_in_tenant`, and checked against EVERY name
    the agent answers to (its display name and its ``daimon_name`` routing
    name) so a mismatch between them cannot make a shared agent look private.
    The agent is shared when any of these holds:

    - a channel, tenant or deployment default names it, under any name;
    - a live handoff or setup thread is bound to it (by stable MA id);
    - it is someone's personal default, under any name;
    - an enabled routine runs it (by MA id, or under any name) that the caller
      did not create — the scheduler mounts the agent's keys on every fire;
    - another account has a live thread session with it (by MA id).

    The caller's own routines and sessions do not count: changing a key only
    they use reaches nobody else. A caller the gate cannot identify
    (`caller_account_id` / `caller_platform_user_id` left None) owns nothing,
    so every routine and session counts. No name at all fails closed.
    """
    names = {name for name in agent_names if name}
    if not names:
        return True
    tenant_row, channel_rows = await list_propagations_for_tenant(session, tenant_id=tenant_id)
    if any(
        is_agent_reachable(name, tenant=tenant_row, channels=channel_rows, default=default)
        for name in names
    ):
        return True
    bound = await session.scalar(
        select(ThreadAgentBinding.id)
        .where(
            ThreadAgentBinding.tenant_id == tenant_id,
            ThreadAgentBinding.responder_ma_agent_id == ma_agent_id,
            ThreadAgentBinding.deleted.is_(False),
        )
        .limit(1)
    )
    if bound is not None:
        return True
    if await has_personal_default(session, tenant_id=tenant_id, agent_names=names):
        return True
    routine_stmt = select(Routine.id).where(
        Routine.tenant_id == tenant_id,
        Routine.enabled.is_(True),
        or_(Routine.agent_id == ma_agent_id, Routine.agent_name.in_(names)),
    )
    if caller_platform_user_id is not None:
        routine_stmt = routine_stmt.where(
            Routine.created_by_user_id.is_distinct_from(caller_platform_user_id)
        )
    if await session.scalar(routine_stmt.limit(1)) is not None:
        return True
    session_stmt = select(ThreadSession.id).where(
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.ma_agent_id == ma_agent_id,
        ThreadSession.status == "live",
    )
    if caller_account_id is not None:
        session_stmt = session_stmt.where(
            ThreadSession.account_id.is_distinct_from(caller_account_id)
        )
    return await session.scalar(session_stmt.limit(1)) is not None
