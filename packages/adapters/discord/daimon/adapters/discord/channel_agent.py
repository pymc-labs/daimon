"""The agent answering in a channel, for a read made before admission names it."""

import uuid

import structlog
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.scope import ScopeContext
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from sqlalchemy.exc import SQLAlchemyError

_log = structlog.get_logger()


async def channel_agent_id(
    runtime: DiscordRuntime,
    tenant_id: uuid.UUID,
    channel_id: str,
    *,
    thread_id: str | None = None,
    requester_id: str | None = None,
    role_ids: tuple[str, ...] | None = None,
) -> str | None:
    """The provider id of the channel's configured agent, or None on a cold resolver cache
    or a failed read, so the caller reads at the channel level instead."""
    try:
        async with runtime.sessionmaker() as session:
            from daimon.core.stores.answering import person_for_request

            person = (
                await person_for_request(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=channel_id,
                    user_id=requester_id,
                    event_role_ids=role_ids,
                )
                if requester_id is not None
                else None
            )
            scope = ScopeContext(
                tenant_id=tenant_id,
                channel_id=channel_id,
                platform="discord",
                thread_id=thread_id,
                requester_present=person is not None,
                requester_internal=person.internal if person is not None else None,
                requester_role_ids=tuple(person.role_ids)
                if person is not None and person.role_ids is not None
                else None,
            )
            config = await resolve_config(
                session, context=scope, default=runtime.deployment_default
            )
    except SQLAlchemyError:
        _log.warning("channel_agent.read_failed", exc_info=True)
        return None
    if config.responder_ma_agent_id is not None:
        return config.responder_ma_agent_id
    if config.agent_name is None:
        return None
    return runtime.resolver_cache.get((tenant_id, "agent", config.agent_name))
