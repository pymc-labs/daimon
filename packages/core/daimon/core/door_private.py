"""Scope and audience documents for a private read."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import structlog
from daimon.core import caller, spaces
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    CallerProof,
    CallerRefused,
    TurnEvidence,
)
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_document import document_person, member_space
from daimon.core.mcp_auth import SessionCredential
from daimon.core.mcp_identity import RelayBinding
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
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.spaces import named_space_id
from daimon_door import Document, History, LiveCaller, Person, Placed, Read, Space, UnattendedCaller
from sqlalchemy.exc import MultipleResultsFound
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
    live: LiveGuild


async def gather_live_private_evidence(
    sessions: async_sessionmaker[AsyncSession],
    *,
    credential: SessionCredential,
    agent_name: str,
    session_key: UUID,
    now: datetime,
) -> TurnEvidence:
    """Gather turn facts for a verified session credential with no routine claim."""
    turn = await caller.session_turn(
        sessions,
        RelayBinding(agent_name=agent_name, session_key=session_key, grant=credential.grant),
        tenant_id=credential.tenant_id,
        account_id=credential.account_id,
        agent_id=credential.agent_id,
        platform="discord",
        now=now,
    )
    async with sessions() as session:
        return await live_private_turn_evidence(session, credential=credential, turn=turn)


async def live_private_turn_evidence(
    session: AsyncSession, *, credential: SessionCredential, turn: caller.SessionTurn
) -> TurnEvidence:
    """Check current ownership for the Discord author of the bound private turn."""
    asker = credential.asker_user_id
    principal = None
    if asker and asker.strip():
        with suppress(MultipleResultsFound):
            principal = await find_platform_principal(
                session, tenant_id=credential.tenant_id, platform="discord", external_id=asker
            )
    return TurnEvidence(
        turn=turn,
        person=credential.account_id,
        asker_user_id=asker,
        held=credential.hold.channel_id if credential.hold else None,
        foreign_home=(
            principal is None
            or principal.account_id != credential.account_id
            or principal.foreign_home_id is not None
        ),
    )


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

            person = await private_document_person(
                session,
                tenant_id=place.tenant_id,
                account_id=proof.person,
                asker_user_id=asker.id,
                guild_id=base.guild_id,
            )
    except TimeoutError:
        if not timeout.expired():
            raise
        return _UNAVAILABLE

    if not evidence_window_live(live.ready_by):
        return _UNAVAILABLE
    return PrivateReadScope(proof, server, person, base.base.rev, attached, history[0], live)


async def private_document_person(
    session: AsyncSession, *, tenant_id: UUID, account_id: UUID, asker_user_id: str, guild_id: str
) -> Person:
    try:
        return await document_person(
            session, tenant_id=tenant_id, account_id=account_id, platform_user_id=asker_user_id
        )
    except PersonalEmailUnreadable:
        log.warning("door.address_contradictory", workspace_id=guild_id, account_id=str(account_id))
        return Person(str(account_id))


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


async def live_private_read_document(
    sessions: async_sessionmaker[AsyncSession],
    *,
    discord: DiscordAdmission,
    proof: CallerProof | CallerRefused,
    guild_id: str,
    server: str,
    ready_by: float,
) -> Document | CallerRefused:
    """Build the audience document for a live private read from fresh Discord facts."""
    if isinstance(proof, CallerRefused):
        return proof
    if proof.caller_kind != "live" or proof.place != "private":
        return _NO_SPACE

    scope = await private_read_scope(
        sessions, discord=discord, proof=proof, guild_id=guild_id, server=server, ready_by=ready_by
    )
    return scope if isinstance(scope, CallerRefused) else private_read_document(scope)
