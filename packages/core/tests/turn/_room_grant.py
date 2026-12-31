"""A room grant for provider preparation tests with hand-built admissions."""

from __future__ import annotations

from dataclasses import replace
from uuid import UUID

from daimon.core.authz import Place, Subject, Surface, build_agent_ref
from daimon.core.turn.admission import Admission, AdmissionGrant


def with_room_grant(
    admission: Admission, *, tenant_id: UUID, channel_id: str, thread_id: str
) -> Admission:
    place = Place(channel_id=channel_id)
    return replace(
        admission,
        grant=AdmissionGrant(
            tenant_id=tenant_id,
            subject=Subject(platform_user_id="requester", verified_membership=True),
            surface=Surface.CHANNEL,
            turn_place=place,
            agent=build_agent_ref(admission.agent.name, admission.agent.metadata),
            run_place=place,
            channel_id=channel_id,
            thread_id=thread_id,
            is_dm=False,
        ),
    )
