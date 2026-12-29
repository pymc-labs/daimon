"""Scope and audience documents for a private read."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING
from uuid import UUID

import structlog
from daimon.core import caller, spaces
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef, Place, Surface
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    CallerProof,
    CallerRefused,
    TurnEvidence,
)
from daimon.core.config import Settings
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.dm_access import private_chat_refusal, private_turn_hold_refusal
from daimon.core.door_document import document_person, member_space
from daimon.core.door_operation import is_read_operation
from daimon.core.door_room import current_read_policy
from daimon.core.mcp_auth import SessionCredential
from daimon.core.membership_subject import live_member_subject
from daimon.core.personal_access import private_history
from daimon.core.place_decision import PlaceCalculation, calculate_place_in, room_maps
from daimon.core.signed_contents import is_canonical_id
from daimon.core.signed_evidence import (
    EvidenceRefused,
    certified_platform_admin,
    evidence_base_in,
    evidence_publication_in,
    evidence_window_live,
)
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
)
from daimon.core.stores.direct_messages import DirectMessageRow, get_conversation_by_scope
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.external_ids import PersonalEmailUnreadable
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.spaces import named_space_id
from daimon.core.turn.admission import AdmissionGrant, require_run_agent
from daimon.core.turn.errors import AdmissionDenied
from daimon_door import (
    CardWrite,
    Document,
    FileGrantWrite,
    GateOff,
    History,
    LiveCaller,
    ObserverCaller,
    OwnerRead,
    Person,
    Placed,
    Read,
    Space,
    UnattendedCaller,
)
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.door_hosted import HostedCredential

log = structlog.get_logger(__name__)

_NO_SPACE = CallerRefused("no_eligible_space", REFUSE_NO_ELIGIBLE_SPACE)
_NOT_A_MEMBER = CallerRefused("not_a_member", REFUSE_NO_ELIGIBLE_SPACE)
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
    asker_platform_admin: bool = False
    calculation: PlaceCalculation | None = field(default=None, repr=False)


async def live_turn_evidence(
    session: AsyncSession,
    *,
    credential: SessionCredential | HostedCredential,
    turn: caller.SessionTurn,
) -> TurnEvidence:
    """Check current ownership for the Discord author of the bound turn."""
    asker = credential.asker_user_id
    hold = credential.hold if isinstance(credential, SessionCredential) else None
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
        held=hold.channel_id if hold else None,
        foreign_home=(
            principal is None
            or principal.account_id != credential.account_id
            or principal.foreign_home_id is not None
        ),
    )


async def live_private_conversation(
    session: AsyncSession, *, origin: TurnOriginRow, guild_id: str, asker: str | None
) -> DirectMessageRow | None:
    conversation = await get_conversation_by_scope(
        session,
        tenant_id=origin.tenant_id,
        account_id=origin.account_id,
        scope_id=origin.thread_id,
    )
    if (
        conversation is None
        or conversation.platform != "discord"
        or conversation.external_user_id != asker
        or conversation.workspace_id != guild_id
        or conversation.channel_id != origin.parent_channel_id
        or conversation.claimed_at is None
        or origin.platform_message_id not in conversation.recent_message_ids
    ):
        return None
    return conversation


async def confirm_private_scope(
    session: AsyncSession, *, scope: PrivateReadScope, deadline: float
) -> TenantAccessPolicy | None:
    tenant_id = scope.proof.call_place.tenant_id
    policy = await current_read_policy(session, tenant_id=tenant_id, revision=scope.policy_rev)
    if (
        policy is None
        or not await scope.live.confirm_in(session, tenant_id, deadline=deadline)
        or not evidence_window_live(deadline)
    ):
        return None
    return policy


def require_private_reader(
    policy: TenantAccessPolicy,
    *,
    scope: PrivateReadScope,
    origin: TurnOriginRow,
    agent: AgentRef,
    cold_dm: bool,
) -> None:
    require_run_agent(
        policy, private_reader_grant(scope=scope, origin=origin, agent=agent, cold_dm=cold_dm)
    )


async def live_private_access_refusal(
    db: AsyncSession,
    settings: Settings,
    policy: TenantAccessPolicy,
    *,
    conversation: DirectMessageRow,
    grant: AdmissionGrant,
    ma_agent_id: str,
) -> str | None:
    reason = await private_chat_refusal(
        db,
        settings,
        policy,
        conversation=conversation,
        subject=grant.subject,
        resolved_roles=grant.subject.role_ids,
        agent=grant.agent,
        cold_dm=grant.cold_dm,
        unattended=grant.act_for_creator or not grant.human_invocation,
        ma_agent_id=ma_agent_id,
    )
    if reason is not None:
        return reason
    return await private_turn_hold_refusal(
        db,
        tenant_id=conversation.tenant_id,
        platform=conversation.platform,
        user_id=conversation.external_user_id,
        source_channel_id=None if conversation.is_cold else conversation.source_channel_id,
        report_shadow=False,
    )


async def require_live_private_reader(
    db: AsyncSession,
    settings: Settings,
    policy: TenantAccessPolicy,
    *,
    scope: PrivateReadScope,
    origin: TurnOriginRow,
    agent: AgentRef,
    conversation: DirectMessageRow,
) -> None:
    from daimon.core.direct_messages import SEALED_SINCE_MESSAGE, private_delivery_refusal_message
    from daimon.core.door_decision import ReadRefused

    grant = private_reader_grant(
        scope=scope, origin=origin, agent=agent, cold_dm=conversation.is_cold
    )
    reason = await live_private_access_refusal(
        db,
        settings,
        policy,
        conversation=conversation,
        grant=grant,
        ma_agent_id=origin.responder_ma_agent_id,
    )
    if reason is not None:
        message = (
            SEALED_SINCE_MESSAGE
            if reason in ("source_sealed", "dm_source_shared")
            else private_delivery_refusal_message(reason)
        )
        raise ReadRefused("access", message)
    require_run_agent(policy, grant)


def private_reader_grant(
    *,
    scope: PrivateReadScope,
    origin: TurnOriginRow,
    agent: AgentRef,
    cold_dm: bool,
) -> AdmissionGrant:
    live = scope.proof.caller_kind == "live"
    subject = live_member_subject(scope.live.snapshot.members, scope.proof.call_place.asker_user_id)
    if subject is None:
        raise AdmissionDenied(reason="invoker_not_allowed")
    subject = replace(
        subject,
        is_admin=(
            live
            and origin.role is Role.ADMIN
            and scope.asker_platform_admin
            and not origin.sender_foreign
            and not origin.shared_channel
        ),
    )
    return AdmissionGrant(
        tenant_id=origin.tenant_id,
        subject=subject,
        surface=Surface.DM,
        turn_place=Place(),
        agent=agent,
        run_place=Place(),
        channel_id=origin.parent_channel_id,
        thread_id=origin.thread_id,
        is_dm=True,
        cold_dm=cold_dm,
        act_for_creator=not live,
        human_invocation=live,
        platform="discord",
    )


async def private_read_scope(
    sessions: async_sessionmaker[AsyncSession],
    *,
    discord: DiscordAdmission,
    proof: CallerProof,
    guild_id: str,
    server: str,
    ready_by: float,
    check_draft_rules: bool = False,
) -> PrivateReadScope | CallerRefused:
    """Resolve the member Spaces and history of a classified private caller."""
    live = await private_live(discord, proof=proof, guild_id=guild_id, ready_by=ready_by)
    if isinstance(live, CallerRefused):
        return live
    timeout = asyncio.timeout_at(live.ready_by)
    try:
        async with timeout, read_only_snapshot(sessions) as session:
            return await private_scope_in(
                session, live=live, proof=proof, server=server, keep_rules=check_draft_rules
            )
    except TimeoutError:
        if not timeout.expired():
            raise
        return _UNAVAILABLE


async def private_live(
    discord: DiscordAdmission, *, proof: CallerProof, guild_id: str, ready_by: float
) -> LiveGuild | CallerRefused:
    place = proof.call_place
    if proof.place != "private" or proof.person is None:
        return _NO_SPACE
    if place.platform != "discord" or not is_canonical_id(guild_id):
        return _UNAVAILABLE

    live = await discord.read(tenant_id=place.tenant_id, guild_id=guild_id, ready_by=ready_by)
    if isinstance(live, str) or not evidence_window_live(live.ready_by):
        return _UNAVAILABLE
    return live


async def private_scope_in(
    session: AsyncSession,
    *,
    live: LiveGuild,
    proof: CallerProof,
    server: str,
    keep_rules: bool = False,
) -> PrivateReadScope | CallerRefused:
    """Resolve the scope in the caller's own fresh read-only snapshot."""
    place = proof.call_place
    if proof.place != "private" or proof.person is None:
        return _NO_SPACE
    base = await evidence_base_in(session, tenant_id=place.tenant_id, live=live)
    if isinstance(base, EvidenceRefused):
        return _NO_SPACE if base.reason == "space_denied" else _UNAVAILABLE
    checked_at = base.checked_at
    publication = await evidence_publication_in(session, base=base)
    if isinstance(publication, EvidenceRefused):
        return _UNAVAILABLE
    if live.scan.preview_features:
        return _UNAVAILABLE

    asker = next(
        (member for member in publication.members if member.id == place.asker_user_id), None
    )
    if asker is None or asker.is_bot is not False:
        if asker is None and keep_rules and proof.caller_kind == "live":
            return _NOT_A_MEMBER
        return _NO_SPACE
    bot = next((member for member in publication.members if member.id == live.bot_user_id), None)
    if bot is None or bot.is_bot is not True:
        return _UNAVAILABLE

    asker_platform_admin = proof.caller_kind == "live" and certified_platform_admin(
        asker, raw=publication.raw.facts
    )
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
    if not evidence_window_live(live.ready_by):
        return _UNAVAILABLE
    return PrivateReadScope(
        proof,
        server,
        person,
        base.base.rev,
        attached,
        history[0],
        live,
        asker_platform_admin=asker_platform_admin,
        calculation=calculation if keep_rules else None,
    )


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


def has_verified_company_email(person: Person) -> bool:
    return person.email is not None and person.email_how == "imported"


_READ = Read()


def private_read_document(
    scope: PrivateReadScope,
    operation: Read | OwnerRead | GateOff | CardWrite | FileGrantWrite = _READ,
    *,
    test_run: bool = False,
) -> Document:
    """Describe a private caller's call to the attached data server. A run names its person
    only on a read, and a workflow's `test_run` is signed as one that only reads."""
    kind, person = scope.proof.caller_kind, scope.person
    if kind == "live":
        caller = LiveCaller(person)
    elif test_run:
        caller = ObserverCaller("run", person)
    else:
        caller = UnattendedCaller(kind, person if is_read_operation(operation) else None)
    return Document(
        scope.server,
        caller,
        operation,
        Placed(
            "private",
            None,
            None,
            scope.policy_rev,
            scope.spaces,
            scope.history,
            all_readers_internal=False,
            private_coverage="checked" if is_read_operation(operation) else None,
        ),
    )
