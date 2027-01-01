"""Who can read a channel: the one question every hold reader asks.

`channel_has_outsiders` answers whether people outside the team may read a
channel. Slack and Teams use the sticky registry of shared channels (`shared_channels`):
a channel recorded as shared stays shared, and nothing here writes to the registry.
A Discord server in mode `on` uses the stored room facts instead
(`stores.audience_facts`), so a room opens again when its outsider leaves. Mode `shadow`
and mode `off` answer from the registry as before; `shadow` also carries the facts answer
in `ChannelAudience.shadow` so a caller can log what `on` would do.
`audience_mode` reads the server's `audience_hold` setting.
`requester_standing` says whether a Discord requester is HOST or OUTSIDER.

A path that decides on the audience reads it through `settled_audience`, which waits out a
republish of the server's facts before it judges. `channel_has_outsiders` is the raw read;
its other callers are listed, each with its reason, in
`packages/core/tests/test_audience_gate.py::RAW_AUDIENCE_READS`.

A reader compares the mode by `.value`, never by `.on`: `shadow` counts as on there,
and the mode `shadow` must change nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, cast

import structlog
from daimon.core.access_policy import Standing, standing_of
from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.membership import MembershipResolver
from daimon.core.stores.access_policy import internal_role_ids, load_access_policy
from daimon.core.stores.audience_facts import read_place_facts, settle_facts
from daimon.core.stores.channel_directory import list_shared_channel_ids
from daimon.core.stores.feature_values import MODE_READS_KEY
from daimon.core.stores.platform_names import get_channel_row
from daimon.core.stores.shared_channels import is_channel_shared
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workspace_members import member_role_ids
from daimon.core.teams_threads import is_group_chat
from daimon.core.turn_hold import RequesterOrg
from sqlalchemy.ext.asyncio import AsyncSession

_log = structlog.get_logger(__name__)

AudienceMode = Literal["off", "shadow", "on"]
AudienceSource = Literal["registry", "facts", "none"]
ShadowKind = Literal[
    "turn_held",
    "tool_removed",
    "outsider",
    "dm_refused",
    "private_offer",
    "memory_read_only",
    "github_withheld",
    "github_unknown",
]


@dataclass(frozen=True)
class ChannelAudience:
    """What is known about who reads a channel.

    ``contained``: outsiders may read it, or nobody can say. ``known``: the answer
    comes from a recorded fact. ``narrow``: the fail-closed value for a channel the
    answer is unknown for. ``source`` names where the answer came from.
    """

    contained: bool
    known: bool
    narrow: bool
    source: AudienceSource
    #: People with no internal role read it, and an admin's mark makes them team there.
    team_by_mark: bool = False
    #: The place is in a room an admin marked, as `read_place_facts` says: also a private thread
    #: of it, which is never `team_by_mark`. Only recorded facts say so.
    marked: bool = False
    #: In mode `shadow` on Discord: what the stored facts say. Nothing enforces it.
    shadow: ChannelAudience | None = None


async def channel_has_outsiders(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None = None,
    mode: AudienceMode | None = None,
    now: datetime | None = None,
    public_thread: bool = False,
    report_shadow: bool = True,
) -> ChannelAudience:
    """The audience of a channel (`channel_id` is the parent channel; `thread_id` a thread in it).

    Slack, Teams, and Discord in mode `off` or `shadow`: the sticky registry. A recorded
    channel is contained; one with no record is open, which is what `is_channel_shared`
    says. Discord in mode `on`: the stored room facts. An unknown room is contained and
    narrow. `mode` is the server's mode when the caller already read it; None reads it
    here (Discord only). `public_thread` is the platform's word that `thread_id` is a public
    thread: with no row of its own it then takes both facts from its parent; any other
    thread with no row is narrow. Protected readers can skip the shadow observation.
    """
    if platform == "discord":
        if mode is None:
            mode = await audience_mode(session, FeaturePlace(tenant_id, platform, channel_id))
        if mode == "on":
            return await _facts_audience(
                session,
                tenant_id=tenant_id,
                channel_id=channel_id,
                thread_id=thread_id,
                now=now,
                public_thread=public_thread,
            )
        if mode == "shadow" and report_shadow:
            # Shadow changes nothing: a failed facts read is logged and the registry answers.
            live: ChannelAudience | None = None
            try:
                async with session.begin_nested():
                    live = await _facts_audience(
                        session,
                        tenant_id=tenant_id,
                        channel_id=channel_id,
                        thread_id=thread_id,
                        now=now,
                        public_thread=public_thread,
                    )
            except Exception:
                _log.warning(
                    "audience.shadow_facts_failed", tenant_id=str(tenant_id), exc_info=True
                )
            return _registry_audience(
                await is_channel_shared(
                    session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
                ),
                shadow=live,
            )
    return _registry_audience(
        await is_channel_shared(
            session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
        )
    )


async def settled_audience(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    wait: bool,
    thread_id: str | None = None,
    mode: AudienceMode | None = None,
    public_thread: bool = False,
    budget_s: float | None = None,
) -> ChannelAudience:
    """`channel_has_outsiders`, judged only once a republish of the server's facts is over.

    A change that may alter who sees a room makes every room of the server unknown until
    the next read of the server is published, usually a second or two. Unknown counts as
    contained, so a decision read in that gap refuses what the room allows. An unknown
    answer from the stored facts (Discord in mode `on`) is therefore read again when
    `settle_facts` finds the facts usable: published since the first read, or after a wait
    for a publish it expects, of at most `budget_s` (None: `FACTS_WAIT_S`). The answer
    stands as it is: the new facts as they say, never the withdrawn ones, and contained
    while still unknown.

    `wait` says whether `session`'s transaction may end. True: it holds only reads, so the
    wait commits it and holds no connection while it sleeps (one connection at most, never
    a second beside an open transaction). False: the transaction holds a write the caller
    keeps, so nothing is waited for and the first answer is judged, unknown as contained.
    """
    audience = await channel_has_outsiders(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        mode=mode,
        public_thread=public_thread,
    )
    if not wait or audience.known or audience.source != "facts":
        return audience
    if not (await settle_facts(session, tenant_id=tenant_id, budget_s=budget_s)).usable:
        return audience
    return await channel_has_outsiders(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        mode=mode,
        public_thread=public_thread,
    )


async def teams_audience(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> ChannelAudience:
    """The audience of a Teams room with no record in the registry, from the channel's kind.

    A shared channel has members of other organizations, and a group chat may have them. Only
    a standard or private channel is its team's own; one whose kind Teams has not told us yet
    is contained and not known. Connections ask this. The turn hold does not: Teams turns are
    not held yet, and there no record means open.
    """
    if is_group_chat(channel_id):
        return ChannelAudience(contained=True, known=True, narrow=False, source="facts")
    row = await get_channel_row(
        session, tenant_id=tenant_id, platform="teams", channel_id=channel_id
    )
    kind = None if row is None else row.kind
    return ChannelAudience(
        contained=kind not in ("standard", "private"),
        known=kind in ("standard", "private", "shared"),
        narrow=False,
        source="facts",
    )


async def connection_audience(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str | None = None,
    public_thread: bool = False,
) -> ChannelAudience:
    """The audience connections go by: `settled_audience`, and in Teams the channel's kind
    where the registry does not know the room."""
    audience = await settled_audience(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        wait=True,
        thread_id=thread_id,
        public_thread=public_thread,
    )
    if platform == "teams" and not audience.known:
        return await teams_audience(session, tenant_id=tenant_id, channel_id=channel_id)
    return audience


def _registry_audience(shared: bool, *, shadow: ChannelAudience | None = None) -> ChannelAudience:
    if shared:
        return ChannelAudience(
            contained=True, known=True, narrow=False, source="registry", shadow=shadow
        )
    return ChannelAudience(contained=False, known=False, narrow=False, source="none", shadow=shadow)


async def _facts_audience(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    thread_id: str | None,
    now: datetime | None,
    public_thread: bool = False,
) -> ChannelAudience:
    """The stored facts of a room, a thread falling back to its parent channel."""
    room = thread_id if thread_id is not None and thread_id != channel_id else channel_id
    facts, marked = await read_place_facts(
        session,
        tenant_id=tenant_id,
        channel_id=room,
        now=now or datetime.now(UTC),
        parent_id=channel_id if room != channel_id else None,
        public_thread=public_thread,
    )
    return ChannelAudience(
        contained=facts.contained,
        known=facts.known,
        narrow=facts.narrow,
        source="facts",
        team_by_mark=facts.team_by_mark,
        marked=marked,
    )


async def channels_with_outsiders(
    session: AsyncSession, *, tenant_id: uuid.UUID, platform: str
) -> set[str]:
    """The channels `channel_has_outsiders` calls contained, in one read, for a channel list."""
    return await list_shared_channel_ids(session, tenant_id=tenant_id, platform=platform)


def mode_of(value: str) -> AudienceMode:
    """The `audience_hold` mode a resolved feature value means; anything else is `off`."""
    if value == "on":
        return "on"
    if value == "shadow":
        return "shadow"
    return "off"


async def audience_mode(
    session: AsyncSession, place: FeaturePlace, *, settings: Settings | None = None
) -> AudienceMode:
    """The server's `audience_hold` mode. A failed read raises: it never falls back to a mode.

    A transaction reads each server once: the policy load, the hold and the write guard share
    the answer. A new transaction, or a feature write in this one, reads it again."""
    # The setting has only deployment and workspace tiers: every room of a server shares it.
    key = (place.tenant_id, place.platform, None if settings is None else id(settings))
    held = cast(
        "tuple[object, dict[object, AudienceMode]] | None", session.info.get(MODE_READS_KEY)
    )
    transaction = session.get_transaction()
    if transaction is not None and held is not None and held[0] is transaction and key in held[1]:
        return held[1][key]
    resolved = await feature_in(session, settings, place, "audience_hold")
    mode = mode_of(resolved.value)
    transaction = session.get_transaction()  # the read itself may have begun it
    if transaction is not None:
        if held is None or held[0] is not transaction:
            held = (transaction, dict[object, AudienceMode]())
            session.info[MODE_READS_KEY] = held
        held[1][key] = mode
    return mode


def log_shadow(
    kind: ShadowKind,
    *,
    tenant_id: uuid.UUID,
    channel_id: str | None,
    agent: str | None,
    reason: str,
) -> None:
    """One `audience.shadow` event: what mode `on` would do. Ids and a reason only."""
    _log.info(
        "audience.shadow",
        kind=kind,
        tenant_id=str(tenant_id),
        channel_id=channel_id,
        agent=agent,
        reason=reason,
    )


async def requester_standing(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    channel_id: str | None = None,
    is_dm: bool = False,
    event_role_ids: Collection[str] | None = None,
    resolver: MembershipResolver | None = None,
    mode: AudienceMode | None = None,
    known: Standing | None = None,
    roles_read: list[tuple[str, ...]] | None = None,
) -> RequesterOrg:
    """HOST or OUTSIDER for a Discord requester: whether they hold an internal role.

    Sources in order: the roles in the event, the member mirror, one fresh `resolver`
    lookup (a member fetch), then OUTSIDER for this turn only. Nothing is recorded. A server with
    no `internal_role_ids` gives OUTSIDER in mode `on` (fail closed, logged) and HOST in mode
    `shadow`; mode `off` gives HOST. Mode `shadow` also logs the person it would refuse
    (`outsider`, or `dm_refused` for a private conversation). `known` is the person's
    standing already read from the same sources (`person_standing`), so they are not read
    twice.
    """
    if mode is None:
        mode = await audience_mode(session, FeaturePlace(tenant_id, "discord", channel_id))
    if mode == "off":
        return RequesterOrg.HOST
    internal_roles = (await load_access_policy(session, tenant_id=tenant_id)).internal_role_ids
    if not internal_roles:
        if mode == "on":
            # No way to tell who is internal: fail closed, and say so.
            _log.warning("audience.no_internal_roles", tenant_id=str(tenant_id))
            return RequesterOrg.OUTSIDER
        return RequesterOrg.HOST
    if known is None:
        roles = await _observed_roles(
            session,
            tenant_id=tenant_id,
            user_id=user_id,
            event_role_ids=event_role_ids,
            resolver=resolver,
            roles_read=roles_read,
        )
        known = standing_of(roles, internal_roles)
    if known == "internal":
        return RequesterOrg.HOST
    if mode == "on":
        return RequesterOrg.OUTSIDER
    log_shadow(
        "dm_refused" if is_dm else "outsider",
        tenant_id=tenant_id,
        channel_id=channel_id,
        agent=None,
        reason="no_internal_role",
    )
    return RequesterOrg.HOST


async def owner_is_outsider(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_id: str, role_ids: Collection[str]
) -> bool:
    """Whether `audience_hold` is `on` and this Discord person, whose roles were just looked up,
    holds no internal role. What Daimon sends its owner in private (a routine's result, a
    watch's report) is team work, so it does not go to someone outside the team. Mode `shadow`
    logs and allows."""
    standing = await requester_standing(
        session, tenant_id=tenant_id, user_id=user_id, is_dm=True, event_role_ids=role_ids
    )
    return standing is RequesterOrg.OUTSIDER


async def person_standing(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    event_role_ids: Collection[str] | None = None,
    resolver: MembershipResolver | None = None,
    roles_read: list[tuple[str, ...]] | None = None,
) -> Standing:
    """Whether a Discord person holds an internal role now, in any mode.

    The sources and their order are `requester_standing`'s. Unlike it, a person no source
    can answer for is `unknown`, never folded into "not internal", and the mode changes
    nothing: Report only reads the same answer as `on`. In a server with no
    `internal_role_ids` nobody is internal, so nobody is looked up. The GitHub rule reads
    this (`daimon.core.outside_access`).
    """
    internal_roles = await internal_role_ids(session, tenant_id=tenant_id)
    if not internal_roles:
        return standing_of(None, internal_roles)
    roles = await _observed_roles(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
        event_role_ids=event_role_ids,
        resolver=resolver,
        roles_read=roles_read,
    )
    return standing_of(roles, internal_roles)


async def _observed_roles(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    event_role_ids: Collection[str] | None,
    resolver: MembershipResolver | None,
    roles_read: list[tuple[str, ...]] | None,
) -> tuple[str, ...] | None:
    """The person's roles from the first source that knows, none for someone who is not in the
    server; None when no source could answer. `roles_read` is given what was found."""
    roles = (
        tuple(event_role_ids)
        if event_role_ids is not None
        else await _looked_up_roles(
            session, tenant_id=tenant_id, user_id=user_id, resolver=resolver
        )
    )
    if roles is not None and roles_read is not None:
        roles_read.append(roles)
    return roles


async def _looked_up_roles(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    resolver: MembershipResolver | None,
) -> tuple[str, ...] | None:
    """The roles the member list holds for them, else one fresh member fetch's."""
    mirrored_roles = await member_role_ids(session, tenant_id=tenant_id, user_id=user_id)
    if mirrored_roles is not None:
        return tuple(mirrored_roles)
    if resolver is None:
        return None
    try:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            return None
        found = await resolver.resolve(tenant_id, tenant.external_id, user_id, require_fresh=True)
    except Exception:
        _log.warning("audience.standing_fetch_failed", tenant_id=str(tenant_id), exc_info=True)
        return None
    if found.is_member is None:
        return None
    return tuple(found.role_ids) if found.is_member else ()


__all__ = [
    "AudienceMode",
    "ChannelAudience",
    "ShadowKind",
    "Standing",
    "audience_mode",
    "mode_of",
    "channel_has_outsiders",
    "channels_with_outsiders",
    "connection_audience",
    "log_shadow",
    "owner_is_outsider",
    "person_standing",
    "requester_standing",
    "settled_audience",
    "teams_audience",
]
