"""Whether a routine fire into a channel shared with another organisation is held.

A routine's destination is its output's audience. When that channel is recorded
as shared (`shared_channels`), everyone in it, people from another organisation
included, reads what the routine posts. So the fire runs held to that channel
like any turn there: its memory is the channel's own store and its Daimon
credential is the held one (`daimon.core.turn_hold`). It is never run unheld.

A thread saved without its parent channel cannot be placed here; the scheduler
refuses it before any hold is decided (`routine_destination_parent_unknown`).

The hold of a fire is stored with its pending result (`routines.delivery_hold`), so
delivery does not depend on a registry that never forgets: a live fact can clear. With
`audience_hold` on, delivery uses the stored hold or the current fact, whichever is
stricter (`DeliveryGate`). A stored NULL is a legacy result: `off` and `shadow` keep today's
logic, and `on` counts it as unheld.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from daimon.core.audience_gate import audience_fact, log_shadow_refusal, read_audience_mode
from daimon.core.channel_audience import (
    AudienceMode,
    ChannelAudience,
    requester_standing,
    settled_audience,
)
from daimon.core.fire.subject import RoutineFacts
from daimon.core.membership import MembershipResolver
from daimon.core.outside_access import KEEP_GITHUB, GithubAccess
from daimon.core.outside_place import place_github
from daimon.core.rule_views import routine_destination_channel
from daimon.core.turn_hold import RequesterOrg, TurnHold
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.fire.delivery import DeliveryFacts


async def routine_hold(
    session: AsyncSession,
    row: RoutineFacts,
    *,
    platform: str,
    owner_user_id: str | None = None,
    resolver: MembershipResolver | None = None,
) -> TurnHold | None:
    """The hold this routine's fire runs under, None when its destination is not shared.

    A team room (`daimon.core.team_rooms`) is not shared for its internal people only. A
    fire names its owner with `owner_user_id`: an owner with no internal role now is held
    there, as their own turn in the room is.

    The room's audience is read once a republish of the server's facts is over
    (`settled_audience`): the wait commits `session`, which must hold only reads.
    """
    channel_id = routine_destination_channel(row)
    if channel_id is None:
        return None
    audience = await settled_audience(
        session, tenant_id=row.tenant_id, platform=platform, channel_id=channel_id, wait=True
    )
    return await _fire_hold(
        session,
        row,
        platform=platform,
        channel_id=channel_id,
        audience=audience,
        owner_user_id=owner_user_id,
        resolver=resolver,
    )


async def routine_place(
    session: AsyncSession,
    row: RoutineFacts,
    *,
    platform: str,
    owner_user_id: str | None = None,
    resolver: MembershipResolver | None = None,
    agent_name: str | None = None,
) -> tuple[TurnHold | None, GithubAccess]:
    """`routine_hold`, and the room rule's GitHub answer for the fire
    (`daimon.core.outside_access`): its destination and its owner, logged when it is not
    "keep". A routine with no destination channel is judged on its owner alone. As in
    `routine_hold`, the wait for settled facts commits `session`, which must hold only reads."""
    channel_id = routine_destination_channel(row)
    audience = (
        None
        if channel_id is None
        else await settled_audience(
            session, tenant_id=row.tenant_id, platform=platform, channel_id=channel_id, wait=True
        )
    )
    github = (
        KEEP_GITHUB
        if owner_user_id is None
        else await place_github(
            session,
            tenant_id=row.tenant_id,
            platform=platform,
            channel_id=channel_id,
            user_id=owner_user_id,
            resolver=resolver,
            audience=audience,
            agent_name=agent_name,
        )
    )
    if channel_id is None or audience is None:
        return None, github
    return (
        await _fire_hold(
            session,
            row,
            platform=platform,
            channel_id=channel_id,
            audience=audience,
            owner_user_id=owner_user_id,
            resolver=resolver,
        ),
        github,
    )


async def _fire_hold(
    session: AsyncSession,
    row: RoutineFacts,
    *,
    platform: str,
    channel_id: str,
    audience: ChannelAudience,
    owner_user_id: str | None,
    resolver: MembershipResolver | None,
) -> TurnHold | None:
    if audience.contained:
        return TurnHold(platform, channel_id, client=False)
    if (
        audience.team_by_mark
        and owner_user_id is not None
        and await requester_standing(
            session,
            tenant_id=row.tenant_id,
            user_id=owner_user_id,
            channel_id=channel_id,
            resolver=resolver,
            mode="on",
        )
        is not RequesterOrg.HOST
    ):
        return TurnHold(platform, channel_id, client=False)
    return None


async def result_is_held(
    sessionmaker: async_sessionmaker[AsyncSession],
    row: RoutineFacts,
    *,
    platform: str,
    parent_channel_id: str | None = None,
) -> bool:
    """Whether a routine's result may only be delivered inside its held channel.

    The same registry the fire read (`routine_hold`), read again at delivery.
    The registry never forgets a shared channel, so a result of a held fire is
    always held here too, and one that became shared since is held as well.
    `parent_channel_id` is the destination's parent when delivery resolved one the
    row did not record (a Discord thread). A held result goes to its destination
    and nowhere else: no direct-message fallback and no notice carrying it.
    """
    async with sessionmaker() as session:
        if await routine_hold(session, row, platform=platform) is not None:
            return True
        if parent_channel_id is None:
            return False
        parent = await settled_audience(
            session,
            tenant_id=row.tenant_id,
            platform=platform,
            channel_id=parent_channel_id,
            wait=True,
        )
        return parent.contained


def delivery_hold_value(
    hold: TurnHold | None, *, space_binding: str | None = None
) -> dict[str, Any]:
    """What `routines.delivery_hold` stores for a fire run under `hold` (None: not held)."""
    value: dict[str, Any] = (
        {"held": False}
        if hold is None
        else {
            "held": True,
            "channel_id": hold.channel_id,
            "client": hold.client,
            "relay": hold.relay,
        }
    )
    if space_binding is not None:
        value["space_binding"] = space_binding
    return value


@dataclass(frozen=True)
class StoredHold:
    """A pending result's recorded hold. `recorded` False is a legacy result (stored NULL)."""

    recorded: bool
    hold: TurnHold | None = None
    space_binding: str | None = None


def stored_delivery_hold(row: DeliveryFacts, *, platform: str) -> StoredHold:
    """The hold the fire of `row`'s pending result ran under.

    A value that cannot be read is an unheld result: a contained destination refuses it.
    """
    raw = row.delivery_hold
    if raw is None:
        return StoredHold(recorded=False)
    space_binding = raw.get("space_binding")
    space_binding = space_binding if isinstance(space_binding, str) else None
    channel_id = raw.get("channel_id")
    if raw.get("held") is True and isinstance(channel_id, str) and channel_id:
        return StoredHold(
            recorded=True,
            hold=TurnHold(
                platform,
                channel_id,
                client=raw.get("client") is True,
                relay=raw.get("relay") is True,
            ),
            space_binding=space_binding,
        )
    return StoredHold(recorded=True, space_binding=space_binding)


@dataclass(frozen=True)
class DeliveryGate:
    """How `audience_hold` shapes the delivery of one routine result or workflow post.

    `off`: nothing changes. `shadow`: what `on` would refuse is logged. `on`: a result is
    held to its destination when its fire was, and a contained destination takes only a
    held result. A legacy result (nothing recorded) keeps today's logic in `off` and `shadow`;
    `on` counts it as unheld.
    """

    sessionmaker: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    agent: str
    routine_id: uuid.UUID | None
    platform: str
    mode: AudienceMode
    stored: StoredHold

    @property
    def enforcing(self) -> bool:
        return self.mode == "on" and self.stored.recorded

    @property
    def post_hold(self) -> TurnHold | None:
        """The hold `authorize(POST)` takes: the stored one, only when it is enforced."""
        return self.stored.hold if self.enforcing else None

    def keeps_inside(self, held_today: bool) -> bool:
        """The result never leaves its destination, not even by direct message."""
        if self.stored.hold is None:
            return False
        if self.mode == "shadow" and not held_today:
            log_shadow_refusal(
                tenant_id=self.tenant_id,
                channel_id=self.stored.hold.channel_id,
                agent=self.agent,
                reason="held_result_no_direct_message",
                kind="dm_refused",
            )
        return self.enforcing

    async def audience(self, channel_id: str, parent_id: str | None) -> ChannelAudience | None:
        """The destination's fact for `authorize(POST, audience=...)`, None unless enforced.

        In `shadow` a refusal is logged. A failed read raises, so the post fails.
        """
        if not self.stored.recorded or self.mode == "off":
            return None
        return await audience_fact(
            self.sessionmaker,
            tenant_id=self.tenant_id,
            platform=self.platform,
            channel_id=channel_id,
            parent_id=parent_id,
            hold=self.stored.hold,
            agent=self.agent,
            routine_id=self.routine_id,
            mode=self.mode,
        )

    async def space_changed(self, row: DeliveryFacts) -> bool:
        """Whether the room's result would cross the Space that admitted its fire."""
        expected = self.stored.space_binding
        if expected is None:
            return False
        from daimon.core.call_place import of_routine
        from daimon.core.room_space import room_space_binding
        from daimon.core.stores.identity import find_platform_principal

        if row.created_by_user_id is None:
            return True
        async with self.sessionmaker() as db:
            principal = await find_platform_principal(
                db,
                tenant_id=row.tenant_id,
                platform=self.platform,
                external_id=row.created_by_user_id,
            )
        if principal is None:
            return True
        current = await room_space_binding(
            self.sessionmaker,
            of_routine(row, platform=self.platform, owner=principal.account_id),
            clock=lambda: datetime.now(UTC),
        )
        return current is not None and current != expected


async def delivery_gate(
    sessionmaker: async_sessionmaker[AsyncSession], row: DeliveryFacts, *, platform: str
) -> DeliveryGate:
    """The gate for delivering `row`'s pending result. A failed mode read raises."""
    destination = routine_destination_channel(row)
    mode: AudienceMode = (
        "off"
        if destination is None
        else await read_audience_mode(
            sessionmaker,
            tenant_id=row.tenant_id,
            platform=platform,
            channel_id=destination,
            routine_id=row.id,
        )
    )
    stored = stored_delivery_hold(row, platform=platform)
    if mode == "on" and not stored.recorded:
        # A result queued before the hold was recorded has no provenance: in `on` it counts
        # as unheld, so a contained or unknown destination refuses it.
        stored = StoredHold(recorded=True)
    return DeliveryGate(
        sessionmaker=sessionmaker,
        tenant_id=row.tenant_id,
        agent=row.agent_name,
        routine_id=row.id,
        platform=platform,
        mode=mode,
        stored=stored,
    )


async def workflow_delivery_gate(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    agent: str,
) -> DeliveryGate:
    """The gate for a workflow post into `channel_id`. A failed mode read raises.

    Workflow steps run unheld, so the post is recorded unheld: with `audience_hold` on, a
    channel shared with another organisation refuses it.
    """
    mode = await read_audience_mode(
        sessionmaker, tenant_id=tenant_id, platform=platform, channel_id=channel_id
    )
    return DeliveryGate(
        sessionmaker=sessionmaker,
        tenant_id=tenant_id,
        agent=agent,
        routine_id=None,
        platform=platform,
        mode=mode,
        stored=StoredHold(recorded=True),
    )
