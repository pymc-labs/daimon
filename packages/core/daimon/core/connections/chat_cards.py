"""Connection requests as cards in chat: one to each admin who may decide, the answer to the
person who asked, and a note to the person a share names.

The words and the rules live here once. `follow_connection_requests` sends the cards, the
answers and the notes by private message; an adapter hands each press to `press`, which
decides as the person who pressed, so the core's rules and refusals apply unchanged. No card
place is stored: the pressed card shows the outcome, and a card of a request someone else
decided answers so on press.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from functools import partial
from typing import Final, Literal, Protocol

import structlog
from daimon.core.config import Settings, env_admits
from daimon.core.connections import inbox, requests, run_cards, words
from daimon.core.connections.access import NO_CODING_TOOL_SIGN_IN
from daimon.core.connections.deps import hub_address
from daimon.core.connections.inbox import Asked
from daimon.core.connections.model import RETRY_AFTER, Actor, Deps, Refused, shown_host
from daimon.core.connections.move_notices import tell_admins
from daimon.core.defaults.ma_index import find_agent_by_derived_uuid
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.stores import connection_moves as moves
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connection_run_asks as run_asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connection_run_asks import RunAskRow
from daimon.core.stores.connections import ShareRow, SkillsMode
from daimon.core.web_links import TenantLinks, WebAt
from daimon.core.workflows import publish_asks, views
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: A card button: `cnr:<request id>:<action>`. `review` and `free` approve a first share and
#: set what skills do; `approve` approves any other request.
CUSTOM_ID_PATTERN: Final[str] = (
    r"cnr:(?P<id>[0-9a-f-]{36}):(?P<action>approve|review|free|decline|allow|later)"
)
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)
Action = Literal["approve", "review", "free", "decline", "allow", "later"]
_SKILLS: Final[dict[Action, SkillsMode]] = {"review": "review", "free": "free"}

OFF: Final = "Connections are off here. An admin can turn them on."
UNAVAILABLE: Final = "This card is unavailable. Open the connection requests in the web app."
GONE: Final = "This request is gone. Nothing changed."
NO_ADMIN: Final = "Ask an admin to ask Daimon for the open connection requests."
USE_IT: Final = "Use it from your coding tool."
#: Where coding tools have no sign-in: a connection is used through an agent there.
USE_IT_IN_CHAT: Final = "Ask an agent here to use it."
#: How long a request waits for its cards before the requester is told no admin can get it.
TELL_AFTER: Final = timedelta(hours=1)

#: Sends a card to one person privately: `(workspace, chat user id, card)`, where it went.
CardSender = Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]]

_ASKS: Final[dict[str, str]] = {
    "share": "Share a connection",
    "tools": "Review new tools",
    "skills": "Review new skills",
}
#: A chat message holds about 4,000 characters; a longer card is never sent.
_LIST_CHARS: Final = 1000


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
    if entry.request.kind == "share" and entry.connection is None:
        return "Share an agent"
    return _ASKS[entry.request.kind]


def _facts(entry: Asked, *, asker: str | None, who: str | None, owner: str | None) -> list[str]:
    conn = entry.connection
    facts = [f"Asked by {asker}"] if asker else []
    if conn is None:
        facts.append(f"Agent: {entry.name}")
    else:
        facts += [
            f"Connection: {conn.name}",
            f"Server: {shown_host(conn)}",
            f"Sign-in: {words.SIGN_IN[conn.sign_in]}",
        ]
        if conn.sign_in == "key":
            facts.append(
                f"Others would use {owner}'s key" if owner else "Others would use the saved key"
            )
    if entry.request.kind == "share":
        facts.append(f"Share with: {inbox.audience(entry, who=who)}")
        facts += map(_fit, inbox.tool_lines(inbox.TOOLS_IT_APPROVES, entry.tools))
    elif entry.request.kind == "tools":
        facts += map(_fit, inbox.tool_lines("New tools", entry.tools))
    elif what := inbox.detail(entry, who=who):
        facts.append(f"New skills: {_fit(what)}")
    return facts


def _fit(names: str) -> str:
    """A list of tools or skills cut to what a card can carry; the web app shows the rest."""
    return names if len(names) <= _LIST_CHARS else names[: _LIST_CHARS - 1].rstrip() + "…"


def request_card(
    entry: Asked,
    *,
    asker: str | None,
    who: str | None,
    owner: str | None,
    web: TenantLinks | None,
    used_by: Sequence[str] = (),
) -> PostedCard:
    """An admin's card: what is asked and the facts a decision needs. `asker` is None for a
    review Daimon raised, `who` names the person a share is for, `owner` is whose key a `key`
    connection holds. A first share offers both approvals; they differ in what skills do.
    `used_by` are the agents that used a server nobody can say who could use
    (`connections.move`): the admin lets everyone here use it, picks people in the web app,
    or leaves it with nobody for now."""
    rid = entry.request.id
    if used_by:
        url = None if web is None else web.connections()
        choose = () if url is None else (CardButton(label="Choose", style="link", url=url),)
        later = CardButton(label="Not now", style="secondary", custom_id=_id(rid, "decline"))
        everyone = CardButton(label="Everyone here", style="primary", custom_id=_id(rid, "approve"))
        return _card(
            f"{' and '.join(used_by)} used {entry.name}. Who may use it?",
            tuple(map(_fit, inbox.tool_lines(inbox.TOOLS_IT_APPROVES, entry.tools))),
            (*choose, later, everyone),
        )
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
    url = None if web is None else web.connections()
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
    who: str | None = None,
) -> PostedCard:
    """What the pressed card shows once decided: who decided, and what."""
    facts = _facts(entry, asker=None, who=who, owner=None)
    facts.append(f"{'Approved' if approved else 'Declined'} by {decider}.")
    if not approved and entry.request.payload.get("moved"):
        facts.append("Nobody can use it until an admin shares it.")
    if approved and skills is not None:
        facts.append(f"Skills: {words.SKILLS[skills].lower()}")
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
    if action in ("allow", "later"):
        return await run_cards.press(deps, settings, actor, request_id, action)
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
    deps: Deps,
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    links: WebAt,
    now: datetime,
) -> int:
    """One round, by private message: each new request to its admins
    (`publish_asks.reviewers`), each decision to its requester wherever it was decided, and
    each share to the one person it names. A failed send is tried again next round, and one that
    cannot go out yet (connections off, no admin to reach) later; the others go on."""
    sm = deps.sessions
    async with sm.begin() as session:
        fresh = await queue.claim_uncarded(session, platform=platform, now=now)
        decided = await queue.claim_untold(session, platform=platform, now=now)
        shares = await store.claim_untold_shares(session, platform=platform, now=now)
        runs = await run_asks.claim_uncarded(session, platform=platform, now=now)
    moved = 0
    for ask in runs:
        moved += await _isolated(
            sm,
            _tell_run(deps, settings, ask, platform, send),
            partial(run_asks.unclaim, ask_id=ask.id),
            now,
        )
    for request in fresh:
        moved += await _isolated(
            sm,
            _send_request(sm, settings, request, platform, send, links, now),
            partial(queue.unclaim, request_id=request.id, claim="carded_at"),
            now,
        )
    for request in decided:
        moved += await _isolated(
            sm,
            _tell_outcome(sm, settings, request, platform, send),
            partial(queue.unclaim, request_id=request.id, claim="told_at"),
            now,
        )
    for share in shares:
        moved += await _isolated(
            sm,
            _tell_share(deps, settings, share, platform, send),
            partial(store.unclaim_share, share_id=share.id),
            now,
        )
    return moved + await tell_admins(
        sm, settings, platform=platform, send=send, links=links, now=now
    )


async def _tell_run(
    deps: Deps, settings: Settings, ask: RunAskRow, platform: str, send: CardSender
) -> int | None:
    """What a routine, watch or workflow lacks of its owner's yes, to the person it is for."""
    if not await enabled(deps.sessions, settings, ask.tenant_id, platform):
        return None
    return await run_cards.tell(deps, settings, ask, platform, send)


class _GiveBack(Protocol):
    def __call__(self, session: AsyncSession, *, retry_at: datetime | None) -> Awaitable[None]: ...


async def _isolated(
    sm: async_sessionmaker[AsyncSession],
    work: Awaitable[int | None],
    give_back: _GiveBack,
    now: datetime,
) -> int:
    """One item's round. A failure gives its claim back for the next round, and None (it
    cannot go out yet) for a try after `RETRY_AFTER`; neither stops the others."""
    try:
        done = await work
    except Exception as err:
        # Boundary: chat APIs and reads; the next round tries this one again.
        log.warning("connection.request_round_failed", error=type(err).__name__)
        retry_at = None
    else:
        if done is not None:
            return done
        retry_at = now + RETRY_AFTER
    async with sm.begin() as session:
        await give_back(session, retry_at=retry_at)
    return 0


async def _send_request(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    request: ConnectionRequestRow,
    platform: str,
    send: CardSender,
    links: WebAt,
    now: datetime,
) -> int | None:
    if not await enabled(sm, settings, request.tenant_id, platform):
        return None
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
        used_by = await _used_by(session, request)
    card = request_card(
        entry,
        asker=asker,
        who=who,
        owner=owner,
        web=await links(request.tenant_id, None, None),
        used_by=used_by,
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
    if sent:
        return sent
    if admins and now - request.created_at < TELL_AFTER:
        return None  # the cards go out on a later try
    async with sm.begin() as session:
        first = await queue.mark_no_admin(session, request.id, now)
    if first:
        headline = f"🔐 No admin can get your request about {entry.name} by private message."
        card = _card(headline, (NO_ADMIN,))
        if await _tell_requester(sm, settings, request, platform, send, card) is None:
            async with sm.begin() as session:  # the send failed: tell them on a later try
                await queue.unmark_no_admin(session, request.id)
    return None


async def _used_by(session: AsyncSession, request: ConnectionRequestRow) -> list[str]:
    """The agents whose server became the connection, where the move asks who may use it."""
    if not request.payload.get("moved") or request.connection_id is None:
        return []
    rows = await moves.list_moves(
        session, tenant_id=request.tenant_id, connection_id=request.connection_id
    )
    return sorted({row.agent_name for row in rows})


async def _tell_outcome(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    request: ConnectionRequestRow,
    platform: str,
    send: CardSender,
) -> int | None:
    """The decision, to the requester."""
    if request.requester_platform != platform:
        return 0
    if not await enabled(sm, settings, request.tenant_id, platform):
        return None
    entry = await inbox.asked(sm, request.tenant_id, request.id)
    if entry is None:
        return 0
    mark = "✅" if request.state == "approved" else "🚫"
    card = _card(f"{mark} {inbox.told(request, entry.name)}")
    return await _tell_requester(sm, settings, request, platform, send, card) or 0


async def _tell_requester(
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    request: ConnectionRequestRow,
    platform: str,
    send: CardSender,
    card: PostedCard,
) -> int | None:
    """A card, by private message, to the requester where they asked on this platform and
    the workspace and the deployment allow one. 0 where none is allowed, None when the send
    failed."""
    user = request.requester_platform_user_id
    if request.requester_platform != platform or user is None:
        return 0
    async with sm() as session:
        dm = await views.dm_platform(session, request.tenant_id)
    if dm != platform or not env_admits(settings.direct_message_policies, request.tenant_id, user):
        return 0
    try:
        return int(await send(request.tenant_id, user, card) is not None)
    except Exception as err:
        # Boundary: a chat API call; the web app still shows the request.
        log.warning("connection.request_answer_failed", error=type(err).__name__)
        return None


def shared_card(
    name: str, *, agent: bool, address: str | None, platform: str | None = None
) -> PostedCard:
    """What the person a share names reads: what is shared, and where they use it."""
    what = "The agent" if agent else "The connection"
    if platform in NO_CODING_TOOL_SIGN_IN:
        return _card(f"🔗 {what} {name} is shared with you.", () if agent else (USE_IT_IN_CHAT,))
    facts = (USE_IT, *(() if address is None else (f"Address to add to it: {address}",)))
    return _card(f"🔗 {what} {name} is shared with you.", facts)


async def _tell_share(
    deps: Deps, settings: Settings, share: ShareRow, platform: str, send: CardSender
) -> int | None:
    """A share, by private message, to the one person it names where one reaches them."""
    sm, tenant_id = deps.sessions, share.tenant_id
    if not await enabled(sm, settings, tenant_id, platform):
        return None
    async with sm() as session:
        user = await views.requester_dm(
            session, settings.direct_message_policies, tenant_id, share.person_id
        )
        conn = (
            await store.get_connection(
                session, tenant_id=tenant_id, connection_id=share.connection_id
            )
            if share.connection_id is not None
            else None
        )
    agent = (
        await find_agent_by_derived_uuid(
            deps.client, tenant_id=tenant_id, agent_id=share.agent_id, records=sm
        )
        if share.agent_id is not None
        else None
    )
    name = conn.name if conn is not None else agent.name if agent is not None else None
    if user is None or name is None:
        log.info("connection.share_not_told", share_id=str(share.id), reached=user is not None)
        return 0
    card = shared_card(
        name,
        agent=agent is not None,
        address=hub_address(settings, platform),
        platform=platform,
    )
    try:
        return int(await send(tenant_id, user, card) is not None)
    except Exception as err:
        # Boundary: a chat API call; the share works whether or not this arrives.
        log.warning("connection.share_tell_failed", error=type(err).__name__)
        return 0


__all__ = [
    "CUSTOM_ID_PATTERN",
    "GONE",
    "NO_ADMIN",
    "OFF",
    "RETRY_AFTER",
    "UNAVAILABLE",
    "Action",
    "CardSender",
    "enabled",
    "follow_connection_requests",
    "outcome_card",
    "parse_custom_id",
    "press",
    "request_card",
    "shared_card",
]
