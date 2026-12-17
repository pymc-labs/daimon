"""Connection requests as cards in chat: one to each admin who may decide, and the answer to
the person who asked.

The words and the rules live here once. `follow_connection_requests` sends the cards and the
answers by private message; an adapter hands each press to `press`, which decides as the person
who pressed, so the core's rules and refusals apply unchanged. No card place is stored: the
pressed card shows the outcome, and a card of a request someone else decided answers so on
press.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Final, Literal
from urllib.parse import urlsplit

import structlog
from daimon.core.config import Settings, env_admits
from daimon.core.connections import inbox, requests, words
from daimon.core.connections.inbox import Asked
from daimon.core.connections.model import Actor, Deps, Refused
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.stores import connection_requests as queue
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connections import SkillsMode
from daimon.core.web_links import TenantLinks, WebAt
from daimon.core.workflows import publish_asks, views
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: A card button: `cnr:<request id>:<action>`. `review` and `free` approve a first share and
#: set what skills do; `approve` approves any other request.
CUSTOM_ID_PATTERN: Final[str] = r"cnr:(?P<id>[0-9a-f-]{36}):(?P<action>approve|review|free|decline)"
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)
Action = Literal["approve", "review", "free", "decline"]
_SKILLS: Final[dict[Action, SkillsMode]] = {"review": "review", "free": "free"}

OFF: Final = "Connections are off in this workspace. An admin can turn them on."
UNAVAILABLE: Final = "This card is unavailable. Open the connection requests in the web app."
GONE: Final = "This request is gone. Nothing changed."

#: Sends a card to one person privately: `(workspace, chat user id, card)`, where it went.
CardSender = Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]]

_ASKS: Final[dict[str, str]] = {
    "share": "Share a connection",
    "agent": "Share an agent",
    "changes": "Let a connection make more changes",
    "tools": "Review new tools",
    "skills": "Review new skills",
}
_DETAIL: Final[dict[str, str]] = {
    "share": "Share with",
    "changes": "Setting",
    "tools": "New tools",
    "skills": "New skills",
}


def parse_custom_id(custom_id: str) -> tuple[uuid.UUID, Action] | None:
    match = _CUSTOM_ID.fullmatch(custom_id)
    if match is None:
        return None
    return uuid.UUID(match["id"]), match["action"]  # pyright: ignore[reportReturnType]


def _id(request_id: uuid.UUID, action: Action) -> str:
    return f"cnr:{request_id}:{action}"


def _card(
    headline: str, facts: tuple[str, ...] = (), buttons: tuple[CardButton, ...] = ()
) -> PostedCard:
    return PostedCard(
        kind="workflow", state="applied", headline=headline, facts=facts, buttons=buttons
    )


def _ask(entry: Asked) -> str:
    kind = (
        "agent"
        if entry.request.kind == "share" and entry.connection is None
        else entry.request.kind
    )
    return _ASKS[kind]


def _facts(entry: Asked, *, asker: str | None, who: str | None, owner: str | None) -> list[str]:
    conn = entry.connection
    facts = [f"Asked by {asker}"] if asker else []
    if conn is None:
        facts.append(f"Agent: {entry.name}")
    else:
        facts += [
            f"Connection: {conn.name}",
            f"Address: {urlsplit(conn.url).hostname}",
            f"Sign-in: {words.SIGN_IN[conn.sign_in]}",
        ]
        if conn.sign_in == "key":
            facts.append(
                f"Others would use {owner}'s key" if owner else "Others would use the saved key"
            )
    if what := inbox.detail(entry, who=who):
        facts.append(f"{_DETAIL[entry.request.kind]}: {what}")
    return facts


def request_card(
    entry: Asked,
    *,
    asker: str | None,
    who: str | None,
    owner: str | None,
    web: TenantLinks | None,
) -> PostedCard:
    """An admin's card: what is asked and the facts a decision needs. `asker` is None for a
    review Daimon raised, `who` names the person a share is for, `owner` is whose key a `key`
    connection holds. A first share offers both approvals; they differ in what skills do."""
    rid = entry.request.id
    approve = (
        tuple(
            CardButton(
                label=f"Approve, skills: {words.SKILLS[mode].lower()}",
                style="primary" if mode == "review" else "secondary",
                custom_id=_id(rid, action),
            )
            for action, mode in _SKILLS.items()
        )
        if entry.first_share
        else (CardButton(label="Approve", style="primary", custom_id=_id(rid, "approve")),)
    )
    url = None if web is None else web.mcp_server()
    return _card(
        f"🔐 {_ask(entry)}",
        tuple(_facts(entry, asker=asker, who=who, owner=owner)),
        (
            *(() if url is None else (CardButton(label="Open in web", style="link", url=url),)),
            CardButton(label="Decline", style="secondary", custom_id=_id(rid, "decline")),
            *approve,
        ),
    )


def outcome_card(
    entry: Asked,
    decider: str,
    *,
    approved: bool,
    skills: SkillsMode | None,
    unsynced: tuple[str, ...],
    who: str | None = None,
) -> PostedCard:
    """What the pressed card shows once decided: who decided, and what."""
    facts = _facts(entry, asker=None, who=who, owner=None)
    facts.append(f"{'Approved' if approved else 'Declined'} by {decider}.")
    if approved and skills is not None:
        facts.append(f"Skills: {words.SKILLS[skills].lower()}")
    if unsynced:
        facts.append(words.UNSYNCED)
    return _card(f"{'✅' if approved else '🚫'} {_ask(entry)}", tuple(facts))


async def enabled(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings | None,
    tenant_id: uuid.UUID,
    platform: str,
) -> bool:
    """Whether the workspace has connections on."""
    async with sm() as session:
        place = FeaturePlace(tenant_id=tenant_id, platform=platform)
        return (await feature_in(session, settings, place, "connections")).on


async def press(
    deps: Deps,
    settings: Settings | None,
    actor: Actor,
    custom_id: str,
    *,
    web: TenantLinks | None = None,
) -> PostedCard | Refused:
    """Decide the request a card names, as `actor` (their admin standing read now). The card
    shown in place of the pressed one; a refusal, to show only the presser, leaves it."""
    parsed = parse_custom_id(custom_id)
    if parsed is None:
        return Refused(UNAVAILABLE)
    request_id, action = parsed
    tenant_id = actor.person.tenant_id
    if not await enabled(deps.sessions, settings, tenant_id, actor.person.platform):
        return Refused(OFF)
    entry = await inbox.asked(deps.sessions, tenant_id, request_id)
    if entry is None:
        return Refused(GONE)
    skills = _SKILLS.get(action)
    decided = await requests.decide(
        deps, actor, request_id, approve=action != "decline", skills=skills
    )
    if isinstance(decided, Refused):
        return decided
    async with deps.sessions() as session:
        who = await _who(session, entry)
        (decider,) = await publish_asks.names_of(session, tenant_id, [actor.person.account_id])
    return outcome_card(
        entry,
        decider,
        approved=action != "decline",
        skills=skills,
        unsynced=decided.unsynced,
        who=who,
    )


async def _who(session: AsyncSession, entry: Asked) -> str | None:
    """The name of the person a share is for."""
    share = entry.share
    if share is None or share.audience != "person" or share.person_id is None:
        return None
    (name,) = await publish_asks.names_of(session, entry.request.tenant_id, [share.person_id])
    return name


async def follow_connection_requests(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    links: WebAt,
    now: datetime,
) -> int:
    """One round: send each new request to its admins (`publish_asks.reviewers`) by private
    message, and tell each requester of a decided request, wherever it was decided. A request
    whose round fails is tried again next round, and the others go on. Workspaces with
    connections off get nothing."""
    async with sm.begin() as session:
        fresh = await queue.claim_uncarded(session, platform=platform, now=now)
        decided = await queue.claim_untold(session, platform=platform, now=now)
    moved = 0
    for request in fresh:
        moved += await _isolated(
            sm, request, "carded_at", _send_request(sm, settings, request, platform, send, links)
        )
    for request in decided:
        moved += await _isolated(
            sm, request, "told_at", _tell_outcome(sm, settings, request, platform, send)
        )
    return moved


async def _isolated(
    sm: async_sessionmaker[AsyncSession],
    request: ConnectionRequestRow,
    claim: Literal["carded_at", "told_at"],
    work: Awaitable[int],
) -> int:
    """One request's round; a failure gives its claim back and never stops the others."""
    try:
        return await work
    except Exception as err:
        # Boundary: chat APIs and reads; the next round tries this request again.
        log.warning(
            "connection.request_round_failed", request_id=str(request.id), error=type(err).__name__
        )
        async with sm.begin() as session:
            await queue.unclaim(session, request.id, claim)
        return 0


async def _send_request(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    request: ConnectionRequestRow,
    platform: str,
    send: CardSender,
    links: WebAt,
) -> int:
    if not await enabled(sm, settings, request.tenant_id, platform):
        return 0
    entry = await inbox.asked(sm, request.tenant_id, request.id)
    if entry is None or entry.request.state != "open":
        return 0
    async with sm() as session:
        admins = await publish_asks.reviewers(
            session, settings, request.tenant_id, request.requested_by
        )
        asker, owner = None, None
        if request.requested_by is not None:
            (asker,) = await publish_asks.names_of(
                session, request.tenant_id, [request.requested_by]
            )
        if entry.connection is not None and entry.connection.added_by is not None:
            (owner,) = await publish_asks.names_of(
                session, request.tenant_id, [entry.connection.added_by]
            )
        who = await _who(session, entry)
    card = request_card(
        entry, asker=asker, who=who, owner=owner, web=await links(request.tenant_id, None, None)
    )
    sent = 0
    for admin in admins:
        try:
            await send(request.tenant_id, admin.platform_user_id, card)
        except Exception as err:
            # Boundary: a chat API call; the request still waits in the web app.
            log.warning("connection.request_card_failed", error=type(err).__name__)
            continue
        sent += 1
    return sent


async def _tell_outcome(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    request: ConnectionRequestRow,
    platform: str,
    send: CardSender,
) -> int:
    """The decision, by private message, to the requester where they asked on this platform
    and the workspace and the deployment allow one."""
    user = request.requester_platform_user_id
    if request.requester_platform != platform or user is None:
        return 0
    if not await enabled(sm, settings, request.tenant_id, platform):
        return 0
    entry = await inbox.asked(sm, request.tenant_id, request.id)
    async with sm() as session:
        dm = await views.dm_platform(session, request.tenant_id)
    if (
        entry is None
        or dm != platform
        or not env_admits(settings.direct_message_policies, request.tenant_id, user)
    ):
        return 0
    mark = "✅" if request.state == "approved" else "🚫"
    card = _card(f"{mark} {inbox.told(request, entry.name)}")
    try:
        return int(await send(request.tenant_id, user, card) is not None)
    except Exception as err:
        # Boundary: a chat API call; the web app still shows the decision.
        log.warning("connection.request_answer_failed", error=type(err).__name__)
        return 0


__all__ = [
    "CUSTOM_ID_PATTERN",
    "GONE",
    "OFF",
    "UNAVAILABLE",
    "Action",
    "CardSender",
    "enabled",
    "follow_connection_requests",
    "outcome_card",
    "parse_custom_id",
    "press",
    "request_card",
]
