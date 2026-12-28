"""Read applied Spaces and decide who answers inside the caller's transaction."""

from __future__ import annotations

import uuid

from daimon.core.stores.access_policy import load_access_policy, spaces_on
from daimon.core.who_answers import Answers, NoAnswer, Person, Place, Setup, who_answers
from sqlalchemy.ext.asyncio import AsyncSession


async def answering(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    place: Place,
    person: Person | None,
    setup: Setup,
) -> Answers | NoAnswer:
    """Only applied, enabled Spaces affect a person's answer."""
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
        setup = Setup(
            spaces=tuple(enabled.values()),
            room_agent=setup.room_agent,
            workspace_agent=setup.workspace_agent,
            dm_agent=setup.dm_agent,
            web_agent=setup.web_agent,
            deployment_agent=setup.deployment_agent,
            bound_agent=setup.bound_agent,
        )
    return who_answers(place, person, setup)
