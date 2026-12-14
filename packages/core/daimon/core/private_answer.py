"""The Private answer offer in a contained room (`audience_hold`, BUILD-PLAN C4).

A room that people outside the team can read gets an answer with internal sources
left out. An internal asker there is offered a Private answer: the same question, run
again as a new DM turn with no source and no room history. This module decides two
things on the stored facts and the asker's standing as they are now:

- `offer_private_answer`: whether the room shows the offer after a turn.
- `private_answer_refusal`: whether a press of the offer may start the DM turn.

Mode `off` reads nothing and offers nothing. Mode `shadow` logs `private_offer` where
mode `on` would show the offer, and shows nothing. A narrow room never offers: narrow
rooms are closed to DMs and private answers. An offer the press would certainly refuse
is not shown either (`audience.private_offer_skipped`): DMs are off on the server, or
the agent may not answer this person in a DM (a channel's own agent never does).

Both read the room once a republish of the server's facts is over (`settled_audience`).
The wait commits the caller's session, which must hold only reads.

A tool that held content back from a place for its asker says so (`record_withheld`), and
the offer then shows in that room too, with its own line, whatever the `audience_hold` mode
and whatever the room's stored facts say: what was held back is the asker's own, and the
press only asks their own question again in their own DM. The history store keeps the note
(`WITHHELD`), only while the workspace's `history_search` switch is On, and only on a chat
app with an offer (`held_back_offer`). The offer reads both settings in one read
(`offer_settings`); with both Off it reads nothing else.

One rule says what the offer is on each chat app (`held_back_offer`): "Private answer (only
me)" where the chat app can answer the asker alone where they asked, else "Start private
conversation (in DM)", which asks the same question again as a new DM turn. No chat app
answers a turn to the asker alone in place yet (`ANSWERS_IN_PLACE`); Discord starts the DM
conversation. Slack and Teams have no offer (`NO_OFFER`; the reasons are in the parity test).
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, Literal, Protocol

import structlog
from daimon.core.authz import Action, AgentRef, authorize, build_subject
from daimon.core.channel_audience import (
    AudienceMode,
    audience_mode,
    log_shadow,
    mode_of,
    requester_standing,
    settled_audience,
)
from daimon.core.features.snapshot import FeaturePlace, features_in
from daimon.core.features.staged import switch_on
from daimon.core.membership import MembershipResolver
from daimon.core.stores import history
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.turn_hold import RequesterOrg
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.call_place import CallPlace

_log = structlog.get_logger(__name__)


@dataclass(frozen=True)
class Withheld:
    """Content a tool held back from the room an answer shows in, for one asker."""

    tenant_id: uuid.UUID
    platform: str
    room_id: str
    """The room or thread the answer shows in."""
    asker_user_id: str
    """The asker's user id on `platform`."""


class WithheldLog(Protocol):
    """Where tools' withholdings are kept until the offer is made."""

    async def record(self, session: AsyncSession, note: Withheld) -> None: ...

    async def withheld(self, session: AsyncSession, note: Withheld) -> bool:
        """Whether something was held back there for that asker, recently enough to offer."""
        ...


@dataclass(frozen=True)
class HeldBackOffer:
    """What a room shows its asker when an answer left something out for them."""

    label: str
    """The button."""
    in_place: bool
    """The press answers the asker alone where they asked; else it starts a DM conversation."""


ONLY_ME: Final = HeldBackOffer("Private answer (only me)", in_place=True)
IN_DM: Final = HeldBackOffer("Start private conversation (in DM)", in_place=False)
WITHHELD_LINE: Final = "Some of the answer was left out because other people can read this room."
"""The offer's line for content held back from a room anyone may be in."""

ANSWERS_IN_PLACE: Final[frozenset[str]] = frozenset()
"""Chat apps that can answer a turn to its asker alone where they asked: none yet. A
Discord ephemeral follow-up or a Slack ephemeral message would need a turn output that
posts privately, which no adapter has."""
STARTS_IN_DM: Final[frozenset[str]] = frozenset({"discord"})
"""Chat apps whose press asks the same question again as a new DM turn of the asker."""
NO_OFFER: Final[frozenset[str]] = frozenset({"slack", "teams"})
"""Chat apps with no offer: a deliberate gap, each with its reason in
`tests/parity/test_held_back_offer_gaps.py`. Slack's tools are not placed, so nothing is held
back there; Teams has no offer card or DM start."""


def held_back_offer(platform: str) -> HeldBackOffer | None:
    """The one rule for what a room offers on `platform` when an answer left something out
    for its asker; None where no offer can be made (`NO_OFFER`)."""
    if platform in ANSWERS_IN_PLACE:
        return ONLY_ME
    if platform in STARTS_IN_DM:
        return IN_DM
    return None


_PERSON_KEYS: Final[Mapping[str, str]] = MappingProxyType({"discord": "discord::"})
"""How the history store names a chat app's user, as erasure finds them there."""


class HistoryNotes:
    """`WithheldLog` in the history store (`history.note_withheld`): a note says where and
    for whom, never what. A note gives an offer only within the hour, and only once. The
    hour bounds the offer, not storage: older notes are deleted the next time a note is
    written for the workspace or that note is taken, so an abandoned note stays until then,
    also after `history_search` is turned off. Erasure removes a person's notes."""

    def __init__(self, schema: str | None = None) -> None:
        self.schema = schema
        """The store's schema; None is the history store's own."""

    async def record(self, session: AsyncSession, note: Withheld) -> None:
        prefix = _PERSON_KEYS.get(note.platform)
        if prefix is None:
            return
        await history.note_withheld(
            session,
            tenant_id=note.tenant_id,
            room=f"{note.platform}:{note.room_id}",
            asker=prefix + note.asker_user_id,
            schema=self.schema,
        )

    async def withheld(self, session: AsyncSession, note: Withheld) -> bool:
        """Takes the note and commits: the offer's session holds only reads."""
        prefix = _PERSON_KEYS.get(note.platform)
        if prefix is None:
            return False
        taken = await history.take_withheld(
            session,
            tenant_id=note.tenant_id,
            room=f"{note.platform}:{note.room_id}",
            asker=prefix + note.asker_user_id,
            schema=self.schema,
        )
        await session.commit()
        return taken


WITHHELD: WithheldLog | None = HistoryNotes()
"""Where tools' withholdings are kept; None keeps nothing."""


async def record_withheld(session: AsyncSession, place: CallPlace) -> bool:
    """A tool held content back from `place` for its asker. True when it was kept: a log
    is set, the place is a known room with a known asker on a chat app with an offer
    (`held_back_offer`), and the workspace's `history_search` switch is On."""
    room = place.speaks_in
    if WITHHELD is None or not place.known or room is None or place.asker_user_id is None:
        return False
    if held_back_offer(place.platform) is None:
        return False
    if not await switch_on(session, place.tenant_id, "history_search"):
        return False
    note = Withheld(place.tenant_id, place.platform, room, place.asker_user_id)
    await WITHHELD.record(session, note)
    return True


async def content_withheld(
    session: AsyncSession, note: Withheld, *, history_search: bool | None = None
) -> bool:
    """Whether a tool held content back there for that asker; the note is taken, and the
    session committed. False with no log set or with the `history_search` switch not On;
    `history_search` is the switch when the caller already read it."""
    if WITHHELD is None:
        return False
    if history_search is None:
        history_search = await switch_on(session, note.tenant_id, "history_search")
    if not history_search:
        return False
    return await WITHHELD.withheld(session, note)


@dataclass(frozen=True)
class OfferSettings:
    """The two settings the offer after a room turn depends on."""

    mode: AudienceMode
    """The server's `audience_hold` mode."""
    history_search: bool
    """Whether the workspace's `history_search` switch is On."""


async def offer_settings(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> OfferSettings:
    """The `audience_hold` mode and the `history_search` switch at a Discord room, in one
    read. Both have only deployment and workspace tiers, so the room changes neither."""
    found = await features_in(
        session,
        None,
        FeaturePlace(tenant_id, "discord", channel_id),
        ("audience_hold", "history_search"),
    )
    return OfferSettings(
        mode_of(found["audience_hold"].value), found["history_search"].value == "on"
    )


OfferReason = Literal["contained", "withheld"]
"""Why a room offers: people outside the team can see it, or a tool held content back."""

OfferSkip = Literal["dms_off", "agent_no_dms"]
"""Why an offer the press would refuse is not shown: DMs are off on the server, or the
agent may not answer this person in a DM."""

PrivateAnswerRefusal = Literal["unavailable", "not_internal", "narrow", "dms_off"]
"""Why a press cannot start a Private answer: the mode is not `on`, the presser holds
no internal role, the room is narrow, or DMs are off."""


async def offer_private_answer(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    channel_id: str,
    thread_id: str | None,
    settings: OfferSettings,
    agent: str | None,
    agent_ref: AgentRef,
    event_role_ids: Collection[str] | None = None,
    resolver: MembershipResolver | None = None,
) -> OfferReason | None:
    """Why the room shows the Private answer offer to `user_id` (Discord only); None when it
    does not. `settings` come from `offer_settings`.

    "withheld" when a tool held content back from this asker there (`content_withheld`,
    whose note this takes): in every mode and whatever the room's facts, so Report only
    changes nothing a person sees. "contained" in mode `on` for a contained room that is
    not narrow, when the asker holds an internal role. Either only when the press would not
    certainly be refused (`offer_skip`, with the agent as its rules name it, `agent_ref`).
    Mode `shadow` logs `private_offer` where `on` would offer for a contained room, and
    offers nothing for it. With both settings Off this reads nothing.
    """
    mode = settings.mode
    note = Withheld(tenant_id, "discord", thread_id or channel_id, user_id)
    if await content_withheld(session, note, history_search=settings.history_search):
        return (
            "withheld"
            if await _may_offer(session, tenant_id, user_id, channel_id, agent, agent_ref)
            else None
        )
    if mode == "off":
        return None
    audience = await settled_audience(
        session,
        tenant_id=tenant_id,
        platform="discord",
        channel_id=channel_id,
        thread_id=thread_id,
        mode=mode,
        wait=True,
    )
    facts = audience if mode == "on" else audience.shadow
    if facts is None or facts.narrow or not facts.contained:
        return None
    standing = await requester_standing(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
        channel_id=channel_id,
        event_role_ids=event_role_ids,
        # Shadow changes nothing: no member fetch for a log line.
        resolver=resolver if mode == "on" else None,
        mode="on",
    )
    if standing is not RequesterOrg.HOST:
        return None
    if not await _may_offer(session, tenant_id, user_id, channel_id, agent, agent_ref):
        return None
    if mode == "shadow":
        log_shadow(
            "private_offer",
            tenant_id=tenant_id,
            channel_id=channel_id,
            agent=agent,
            reason="room_contained",
        )
        return None
    return "contained"


async def _may_offer(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    user_id: str,
    channel_id: str,
    agent: str | None,
    agent_ref: AgentRef,
) -> bool:
    """Whether the press may pass as things stand; a skip is logged with its reason."""
    skip = await offer_skip(session, tenant_id=tenant_id, user_id=user_id, agent=agent_ref)
    if skip is not None:
        _log.info(
            "audience.private_offer_skipped",
            tenant_id=str(tenant_id),
            channel_id=channel_id,
            agent=agent,
            reason=skip,
        )
    return skip is None


async def offer_skip(
    session: AsyncSession, *, tenant_id: uuid.UUID, user_id: str, agent: AgentRef
) -> OfferSkip | None:
    """Why a press would certainly be refused as things stand; None when it may pass.

    The press's own static checks: DMs on for the server, then the agent's DM rule as
    the DM admission asks it (no admin standing). The press asks both again, since
    either can change in between.
    """
    if not await dm_enabled(session, tenant_id=tenant_id):
        return "dms_off"
    policy = await load_access_policy(session, tenant_id=tenant_id)
    subject = build_subject(is_admin=False, platform_user_id=user_id)
    if not authorize(
        policy, subject=subject, action=Action.DIRECT_MESSAGE, agent=agent, recipient_id=user_id
    ):
        return "agent_no_dms"
    return None


async def private_answer_refusal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    user_id: str,
    channel_id: str,
    thread_id: str | None,
    mode: AudienceMode,
    event_role_ids: Collection[str] | None = None,
    resolver: MembershipResolver | None = None,
) -> PrivateAnswerRefusal | None:
    """Why a press of the offer cannot start a Private answer now; None when it can.

    It reads again the mode, the asker's standing and the room. A narrow room is closed
    to private answers. The server must allow DMs. A room that is open again still
    gives the answer: it is a new DM with no source, which the asker could start anyway.
    """
    if mode != "on":
        return "unavailable"
    standing = await requester_standing(
        session,
        tenant_id=tenant_id,
        user_id=user_id,
        channel_id=channel_id,
        event_role_ids=event_role_ids,
        resolver=resolver,
        mode=mode,
    )
    if standing is not RequesterOrg.HOST:
        return "not_internal"
    audience = await settled_audience(
        session,
        tenant_id=tenant_id,
        platform="discord",
        channel_id=channel_id,
        thread_id=thread_id,
        mode=mode,
        wait=True,
    )
    if audience.narrow:
        return "narrow"
    if not await dm_enabled(session, tenant_id=tenant_id):
        return "dms_off"
    return None


async def withheld_answer_refusal(
    session: AsyncSession, *, tenant_id: uuid.UUID
) -> PrivateAnswerRefusal | None:
    """Why a press of an offer made for content held back cannot start the DM conversation now;
    None when it can. The workspace's `history_search` switch must still be On and the
    server must allow DMs; the DM start then checks the person as any DM does."""
    if not await switch_on(session, tenant_id, "history_search"):
        return "unavailable"
    if not await dm_enabled(session, tenant_id=tenant_id):
        return "dms_off"
    return None


async def read_mode(
    session: AsyncSession, *, tenant_id: uuid.UUID, channel_id: str
) -> AudienceMode:
    """The server's `audience_hold` mode at a Discord room."""
    return await audience_mode(session, FeaturePlace(tenant_id, "discord", channel_id))


__all__ = [
    "ANSWERS_IN_PLACE",
    "IN_DM",
    "NO_OFFER",
    "ONLY_ME",
    "STARTS_IN_DM",
    "WITHHELD",
    "WITHHELD_LINE",
    "HeldBackOffer",
    "HistoryNotes",
    "OfferSettings",
    "OfferReason",
    "OfferSkip",
    "PrivateAnswerRefusal",
    "Withheld",
    "WithheldLog",
    "content_withheld",
    "held_back_offer",
    "record_withheld",
    "offer_skip",
    "offer_private_answer",
    "offer_settings",
    "private_answer_refusal",
    "read_mode",
    "withheld_answer_refusal",
]
