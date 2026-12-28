"""Read applied Spaces and decide who answers inside the caller's transaction."""

from __future__ import annotations

import uuid

from daimon.core.scope import (
    ChannelConfigRow,
    DeploymentDefault,
    ScopeContext,
    TenantConfigRow,
    answering_agent_pin,
)
from daimon.core.spaces import SpaceSpec
from daimon.core.stores.access_policy import load_access_policy, spaces_on
from daimon.core.who_answers import Answers, NoAnswer, Person, Place, Setup, who_answers
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def setup_from_rows(
    *,
    channel: ChannelConfigRow | None = None,
    workspace: TenantConfigRow | None = None,
    deployment_agent: str | None = None,
    dm_agent: str | None = None,
    web_agent: str | None = None,
    bound_agent: str | None = None,
    spaces: tuple[SpaceSpec, ...] = (),
) -> Setup:
    """Turn stored defaults already in hand into the one answer rule's inputs."""
    return Setup(
        spaces=spaces,
        room_agent=answering_agent_pin(channel.mode, channel.agent_name) if channel else None,
        workspace_agent=answering_agent_pin(workspace.mode, workspace.agent_name)
        if workspace
        else None,
        dm_agent=dm_agent,
        web_agent=web_agent,
        deployment_agent=deployment_agent,
        bound_agent=bound_agent,
    )


async def current_answer_name(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None,
    user_id: str,
    default: DeploymentDefault,
) -> str | None:
    """The queued writer's answer, for steering into a reply already running."""
    from daimon.core.stores.scoped_config_read import resolve

    async with sessions() as session:
        person = await person_for_request(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            user_id=user_id,
        )
        config = await resolve(
            session,
            context=ScopeContext(
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                thread_id=thread_id,
                requester_present=True,
                requester_internal=person.internal,
                requester_role_ids=tuple(person.role_ids) if person.role_ids is not None else None,
            ),
            default=default,
        )
        return config.agent_name


async def person_for_request(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str | None,
    user_id: str,
    event_role_ids: tuple[str, ...] | None = None,
) -> Person:
    """Use recorded membership and standing for a per-request lookup."""
    from daimon.core.channel_audience import audience_mode, person_standing
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.stores.workspace_members import member_role_ids

    roles = (
        event_role_ids
        if event_role_ids is not None
        else await member_role_ids(session, tenant_id=tenant_id, user_id=user_id)
    )
    if (
        platform != "discord"
        or await audience_mode(session, FeaturePlace(tenant_id, platform, channel_id)) != "on"
    ):
        return Person(True, frozenset(roles or ()))
    if roles is None:
        return Person(None, None)
    standing = await person_standing(
        session, tenant_id=tenant_id, user_id=user_id, event_role_ids=event_role_ids
    )
    return Person(
        None if standing == "unknown" else standing == "internal",
        frozenset(roles),
    )


async def answering(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    place: Place,
    person: Person | None,
    channel: ChannelConfigRow | None = None,
    workspace: TenantConfigRow | None = None,
    deployment_agent: str | None = None,
    dm_agent: str | None = None,
    web_agent: str | None = None,
    bound_agent: str | None = None,
) -> Answers | NoAnswer:
    """Only applied, enabled Spaces affect a person's answer."""
    spaces: tuple[SpaceSpec, ...] = ()
    if (
        person is not None
        and person.internal is False
        and place.platform == "discord"
        and await spaces_on(session, tenant_id)
    ):
        from daimon.core.spaces import spaces_of

        policy = await load_access_policy(session, tenant_id=tenant_id)
        enabled = spaces_of(
            {"spaces": policy.spaces, "excluded_room_ids": policy.excluded_room_ids}
        )
        spaces = tuple(enabled.values())
    return who_answers(
        place,
        person,
        setup_from_rows(
            channel=channel,
            workspace=workspace,
            deployment_agent=deployment_agent,
            dm_agent=dm_agent,
            web_agent=web_agent,
            bound_agent=bound_agent,
            spaces=spaces,
        ),
    )
