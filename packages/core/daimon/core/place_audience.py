"""The Spaces decision for a place: the one function that reads its inputs and decides.

`daimon.core.spaces.decide` is pure. This joins what it reads, as stored now: the access
policy with its revision, the `audience_hold` mode with the room facts it attaches, the
server's raw Discord facts (`stores.discord_raw_facts`) and who asks. Every reader by
place calls it (the history reads and their re-check before release, the audience modules
the Spaces build rewires) and none joins them itself.

It fails closed: an unreadable policy, missing or stale raw facts, or an unknown place
decide `unknown` and open no room (`spaces.UNREADABLE`, `spaces.STALE`); on a workspace
that names Spaces they open no Space either. It reads whatever
the switches say; its callers are what the switches gate.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from daimon.core import spaces
from daimon.core.call_place import CallPlace
from daimon.core.spaces import Audience, ReadCheck
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    audience_mode,
    load_access_policy_and_revision,
)
from daimon.core.stores.audience_facts import list_channel_facts, read_status
from daimon.core.stores.discord_raw_facts import read_raw_facts
from daimon.core.stores.identity import list_platform_principals_for_account
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class PlaceDecision:
    """What may be used and read at a place, with what it was decided on."""

    audience: Audience
    policy_rev: int | None
    """The access policy revision it read; None when the policy could not be read. A
    re-check releases a read only while this is still the latest."""
    facts_generation: int | None
    """The raw facts' generation it read; None with none written."""


async def decide_place(
    sessions: async_sessionmaker[AsyncSession],
    place: CallPlace,
    *,
    reads: ReadCheck | None = None,
    copied_threads: Mapping[str, tuple[str, int]] | None = None,
    now: datetime | None = None,
) -> Audience:
    """The Spaces decision for `place` (what `space_access.Place.decided` takes).
    `copied_threads` names threads the history copy stored before the facts listed them
    (thread id to its parent and Discord type)."""
    found = await place_decision(
        sessions, place, reads=reads, copied_threads=copied_threads, now=now
    )
    return found.audience


async def place_decision(
    sessions: async_sessionmaker[AsyncSession],
    place: CallPlace,
    *,
    reads: ReadCheck | None = None,
    copied_threads: Mapping[str, tuple[str, int]] | None = None,
    now: datetime | None = None,
) -> PlaceDecision:
    """`decide_place`, with the policy revision and facts generation it read: a re-check
    before release compares them."""
    now = now or datetime.now(UTC)
    facts, rev, generation = await place_facts(
        sessions, place, copied_threads=copied_threads, now=now
    )
    if facts is None:
        return PlaceDecision(Audience("unknown", (), (), (), spaces.UNREADABLE), None, None)
    asker = facts["asker"].get("discord")
    return PlaceDecision(spaces.decide(facts, place.spaces_call(asker, reads)), rev, generation)


async def signed_room_at(
    sessions: async_sessionmaker[AsyncSession], place: CallPlace, *, now: datetime | None = None
) -> spaces.SignedRoomClaim:
    """The signed `room` claim of a call at `place` (`spaces.signed_room_of`), decided on
    the facts `place_decision` reads, so the claim and the decision agree. A policy that
    cannot be read signs `contained`, which names no Space."""
    now = now or datetime.now(UTC)
    facts, _, _ = await place_facts(sessions, place, now=now)
    if facts is None:
        return "contained"
    return spaces.signed_room_of(facts, place.spaces_call(facts["asker"].get("discord")))


async def save_standing_at(
    sessions: async_sessionmaker[AsyncSession], place: CallPlace, *, now: datetime | None = None
) -> tuple[spaces.SaveStanding, int | None]:
    """Where a key saved at `place` may go (`spaces.save_standing`), decided on the facts
    `place_decision` reads, and the policy revision it was decided on. A policy that cannot
    be read is nowhere."""
    now = now or datetime.now(UTC)
    facts, revision, _ = await place_facts(sessions, place, now=now)
    if facts is None:
        return spaces.SaveStanding((), (), spaces.UNREADABLE), None
    call = place.spaces_call(facts["asker"].get("discord"))
    return spaces.save_standing(facts, call), revision


async def place_facts(
    sessions: async_sessionmaker[AsyncSession],
    place: CallPlace,
    *,
    copied_threads: Mapping[str, tuple[str, int]] | None = None,
    now: datetime,
) -> tuple[dict[str, Any] | None, int | None, int | None]:
    """The facts `spaces.decide` reads for `place`, the policy revision and the raw facts'
    generation. None for the facts when the policy cannot be read."""
    # An unknown place reads no room: the policy alone says whether the workspace's one
    # open Space still stands there (a workspace that names no Space) or nothing does.
    raw = await read_raw_facts(sessions, tenant_id=place.tenant_id) if place.known else None
    async with sessions() as session:
        try:
            policy, base = await load_access_policy_and_revision(session, tenant_id=place.tenant_id)
        except AccessPolicyUnreadable:
            return None, None, None
        mode = await audience_mode(session, place.tenant_id)
        room_facts, public_threads = await room_facts_for(session, place.tenant_id, mode, now)
        discord = await _asker_discord(session, place)
    facts: dict[str, Any] = {
        "now": now.isoformat(),
        "state": {"complete": False, "fresh_until": None},
        "rooms": [],
        "members": [],
        "roles": {},
        **(raw.snapshot(now) if raw is not None else {}),
        "policy": policy.model_dump(mode="json"),
        "audience_hold": mode,
        "room_facts": room_facts,
        "public_threads": public_threads,
        "copied_threads": {t: [p, k] for t, (p, k) in (copied_threads or {}).items()},
        "asker": {
            "account": None if place.person is None else str(place.person),
            "discord": discord,
        },
    }
    return facts, base.rev, None if raw is None else raw.generation


async def room_facts_for(
    session: AsyncSession, tenant_id: uuid.UUID, mode: str, now: datetime
) -> tuple[dict[str, bool], dict[str, str]]:
    """The automatic room rule's input while the hold is on: room to narrow, and each
    public thread's parent. Nothing when the hold is not on or the facts are not usable."""
    if mode != "on":
        return {}, {}
    status = await read_status(session, tenant_id=tenant_id, now=now)
    if status is None or not status.usable:
        return {}, {}
    rooms = await list_channel_facts(session, tenant_id=tenant_id)
    return (
        {room.channel_id: room.narrow for room in rooms},
        {
            room.channel_id: room.parent_id
            for room in rooms
            if room.public_thread and room.parent_id is not None
        },
    )


async def _asker_discord(session: AsyncSession, place: CallPlace) -> str | None:
    """The person's Discord id in this workspace: the asker's own on Discord, else their
    linked Discord account here, if any."""
    if place.platform == "discord" and place.asker_user_id is not None:
        return place.asker_user_id
    if place.person is None:
        return None
    principals = await list_platform_principals_for_account(session, account_id=place.person)
    return next(
        (
            p.external_id
            for p in principals
            if p.tenant_id == place.tenant_id and p.platform == "discord"
        ),
        None,
    )


__all__ = [
    "PlaceDecision",
    "decide_place",
    "place_decision",
    "place_facts",
    "save_standing_at",
    "signed_room_at",
]
