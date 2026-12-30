"""Read applied Spaces and decide who answers inside the caller's transaction."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, TypedDict

from daimon.core.features.staged import switch_on
from daimon.core.scope import (
    ChannelConfigRow,
    DeploymentDefault,
    ScopeContext,
    TenantConfigRow,
    answering_agent_pin,
)
from daimon.core.spaces import SpaceSpec
from daimon.core.stores.access_policy import compiled_spaces, load_access_policy
from daimon.core.who_answers import Answers, NoAnswer, Person, Place, Setup, who_answers
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.channel_audience import AudienceMode


@dataclass(frozen=True)
class AskingPerson:
    """One ordered observation of the person behind an answer read."""

    person: Person
    role_ids: tuple[str, ...] | None
    source: str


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
    event_role_ids: tuple[str, ...] | None = None,
) -> str | None:
    """The queued writer's answer, for steering into a reply already running."""
    from daimon.core.stores.scoped_config_read import resolve

    async with sessions() as session:
        evidence = await resolve_asking_person(
            session,
            tenant_id=tenant_id,
            platform=platform,
            channel_id=channel_id,
            user_id=user_id,
            event_role_ids=event_role_ids,
        )
        config = await resolve(
            session,
            context=ScopeContext(
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                thread_id=thread_id,
                requester_present=True,
                requester_internal=evidence.person.internal,
                requester_role_ids=evidence.role_ids,
            ),
            default=default,
        )
        return config.agent_name


async def resolve_asking_person(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str | None,
    user_id: str,
    event_role_ids: tuple[str, ...] | None = None,
    mode: AudienceMode | None = None,
    internal_role_ids: frozenset[str] | tuple[str, ...] | None = None,
) -> AskingPerson:
    """Choose the caller's roles, then its standing read's roles, then the mirror."""
    from daimon.core.channel_audience import audience_mode
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.stores.workspace_members import member_role_ids

    if event_role_ids is not None:
        roles = tuple(event_role_ids)
        source = "event"
    else:
        stored = await member_role_ids(session, tenant_id=tenant_id, user_id=user_id)
        if stored is not None:
            roles = tuple(stored)
            source = "mirror"
        else:
            roles = None
            source = "unknown"
    effective_mode = (
        mode or await audience_mode(session, FeaturePlace(tenant_id, platform, channel_id))
        if platform == "discord"
        else "off"
    )
    internal_roles = (
        internal_role_ids
        if internal_role_ids is not None
        else (await load_access_policy(session, tenant_id=tenant_id)).internal_role_ids
        if platform == "discord"
        else ()
    )
    return AskingPerson(
        person=person_of(
            roles,
            platform=platform,
            mode=effective_mode,
            internal_role_ids=internal_roles,
        ),
        role_ids=roles,
        source=source,
    )


def person_of(
    roles: tuple[str, ...] | list[str] | None,
    *,
    platform: str,
    mode: AudienceMode,
    internal_role_ids: frozenset[str] | tuple[str, ...] | list[str],
) -> Person:
    """Make the answer rule's person from one observation of their roles."""
    if platform != "discord" or mode != "on":
        return Person(True, frozenset(roles or ()))
    if roles is None:
        return Person(None, None)
    role_set = frozenset(roles)
    return Person(bool(role_set & set(internal_role_ids)), role_set)


class RequesterFields(TypedDict):
    requester_present: bool
    requester_internal: bool | None
    requester_role_ids: tuple[str, ...] | None


def requester_fields(person: Person | None) -> RequesterFields:
    """Use one resolved person for every scoped answer read in a request."""
    return {
        "requester_present": person is not None,
        "requester_internal": person.internal if person is not None else None,
        "requester_role_ids": (
            tuple(person.role_ids) if person is not None and person.role_ids is not None else None
        ),
    }


def person_from_fields(
    *, present: bool, internal: bool | None, role_ids: tuple[str, ...] | None
) -> Person | None:
    """Restore the already-settled person carried by a scoped answer read."""
    return Person(internal, None if role_ids is None else frozenset(role_ids)) if present else None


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
        and person.internal is not True
        and place.platform == "discord"
        and await switch_on(session, tenant_id, "spaces")
    ):
        policy = await load_access_policy(session, tenant_id=tenant_id)
        enabled = compiled_spaces(policy)
        spaces = tuple(enabled.values())
    if (
        person is not None
        and (person.internal is None or person.role_ids is None)
        and place.kind == "room"
        and not any(space.agent for space in spaces)
    ):
        # Without a role-chosen agent, missing mirrored roles cannot change the
        # old room/default answer. A role rule remains fail-closed above.
        person = None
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
