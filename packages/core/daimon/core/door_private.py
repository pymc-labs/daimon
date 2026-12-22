"""Scope and audience documents for a private read."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

import structlog
from daimon.core import spaces
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    CallerProof,
    CallerRefused,
)
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission
from daimon.core.door_document import document_person, member_space
from daimon.core.personal_access import private_history
from daimon.core.place_decision import calculate_place_in, room_maps
from daimon.core.signed_contents import is_canonical_id
from daimon.core.signed_evidence import (
    EvidenceRefused,
    evidence_base_in,
    evidence_publication_in,
    evidence_window_live,
)
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.external_ids import PersonalEmailUnreadable
from daimon.core.stores.spaces import named_space_id
from daimon_door import Document, History, LiveCaller, Person, Placed, Read, Space, UnattendedCaller
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

_NO_SPACE = CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
_UNAVAILABLE = CallerRefused("discord_access_unavailable", REFUSE_DISCORD_ACCESS_UNAVAILABLE)


@dataclass(frozen=True, slots=True)
class PrivateReadScope:
    proof: CallerProof
    server: str
    person: Person
    policy_rev: int
    spaces: tuple[Space, ...]
    history: History


async def private_read_scope(
    sessions: async_sessionmaker[AsyncSession],
    *,
    discord: DiscordAdmission,
    proof: CallerProof,
    guild_id: str,
    server: str,
    ready_by: float,
) -> PrivateReadScope | CallerRefused:
    """Resolve the member Spaces and history of a classified private caller."""
    place = proof.call_place
    if proof.place != "private" or proof.person is None:
        return _NO_SPACE
    if place.platform != "discord" or not is_canonical_id(guild_id):
        return _UNAVAILABLE

    live = await discord.read(tenant_id=place.tenant_id, guild_id=guild_id, ready_by=ready_by)
    if isinstance(live, str) or not evidence_window_live(live.ready_by):
        return _UNAVAILABLE

    timeout = asyncio.timeout_at(live.ready_by)
    try:
        async with timeout, read_only_snapshot(sessions) as session:
            base = await evidence_base_in(session, tenant_id=place.tenant_id, live=live)
            if isinstance(base, EvidenceRefused):
                return _NO_SPACE if base.reason == "space_denied" else _UNAVAILABLE
            checked_at = base.snapshot.checked_at
            publication = await evidence_publication_in(session, base=base)
            if isinstance(publication, EvidenceRefused):
                return _UNAVAILABLE
            if live.scan.preview_features:
                return _UNAVAILABLE

            asker = next(
                (member for member in publication.members if member.id == place.asker_user_id), None
            )
            if asker is None or asker.is_bot is not False:
                return _NO_SPACE
            bot = next(
                (member for member in publication.members if member.id == live.bot_user_id), None
            )
            if bot is None or bot.is_bot is not True:
                return _UNAVAILABLE

            room_facts, public_threads = room_maps(publication.rows)
            try:
                calculation = await calculate_place_in(
                    session,
                    place,
                    now=checked_at,
                    raw=publication.raw,
                    policy=base.policy,
                    mode="on",
                    room_facts=room_facts,
                    public_threads=public_threads,
                )
                if calculation.found.reason == spaces.STALE:
                    return _UNAVAILABLE
                if calculation.found.place != "private":
                    return _NO_SPACE
                attached = tuple(
                    member_space(space.name, space.settings)
                    for space in calculation.open_spaces(server)
                    if server in space.servers and space.settings is not None
                )
                if not attached:
                    return _NO_SPACE
                stored = calculation.workspace.named
                if any(
                    stored.get(space.name) != named_space_id(place.tenant_id, space.name)
                    for space in attached
                ):
                    return _UNAVAILABLE
                history = private_history(calculation, publication, bot, checked_at)
                if isinstance(history, str):
                    return _UNAVAILABLE
            except (AccessPolicyUnreadable, LookupError, ValueError):
                return _UNAVAILABLE

            try:
                person = await document_person(
                    session,
                    tenant_id=place.tenant_id,
                    account_id=proof.person,
                    platform_user_id=asker.id,
                )
            except PersonalEmailUnreadable:
                log.warning(
                    "door.address_contradictory",
                    workspace_id=base.guild_id,
                    account_id=str(proof.person),
                )
                person = Person(str(proof.person))
    except TimeoutError:
        if not timeout.expired():
            raise
        return _UNAVAILABLE

    if not evidence_window_live(live.ready_by):
        return _UNAVAILABLE
    return PrivateReadScope(proof, server, person, base.base.rev, attached, history[0])


def private_read_document(scope: PrivateReadScope) -> Document:
    """Describe a private caller's read to the attached data server."""
    caller = (
        UnattendedCaller("routine", scope.person)
        if scope.proof.caller_kind == "routine"
        else LiveCaller(scope.person)
    )
    return Document(
        scope.server,
        caller,
        Read(),
        Placed(
            "private",
            None,
            None,
            scope.policy_rev,
            scope.spaces,
            scope.history,
            all_readers_internal=False,
            private_coverage="checked",
        ),
    )
