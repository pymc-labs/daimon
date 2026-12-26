"""Connection requests as cards in chat: one to each admin picked for it (`messages`), and the
answer to the person who asked. Each card ends with a "Stop these" button.

The words and the rules live here once. `follow_connection_requests` sends the cards and the
answers by private message; an adapter hands each press to `press`, which
decides as the person who pressed, so the core's rules and refusals apply unchanged. No card
place is stored: the pressed card shows the outcome, and a card of a request someone else
decided answers so on press.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from functools import partial
from typing import Final, Protocol

import structlog
from daimon.core.config import Settings, env_admits
from daimon.core.connections import inbox, messages, requests, run_cards, words
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.inbox import Asked
from daimon.core.connections.model import RETRY_AFTER, Actor, Deps, Refused, shown_host
from daimon.core.connections.presser import Presser, actor_of
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connection_run_asks as run_asks
from daimon.core.stores.connection_requests import ConnectionRequestRow
from daimon.core.stores.connection_run_asks import RunAskRow
from daimon.core.stores.connections import ConnectionToolRow
from daimon.core.web_links import TenantLinks, WebAt
from daimon.core.workflows import publish_asks, views
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: A card button: `cnr:<request or ask id>:<action>`, and `cnr:<workspace id>:stop-<kind>` for
#: "Stop these", the last of each card.
_ACTIONS: Final = "|".join(["approve", "decline", "allow", "later", *messages.STOPS])
CUSTOM_ID_PATTERN: Final[str] = (
    rf"{run_cards.CARD_PREFIX}(?P<id>[0-9a-f-]{{36}}):(?P<action>{_ACTIONS})"
)
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)

OFF: Final = "Connections are off here. An admin can turn them on."
UNAVAILABLE: Final = "This card is unavailable. Open the connection requests in the web app."
GONE: Final = "This request is gone. Nothing changed."

#: Sends a card to one person privately: `(workspace, chat user id, card)`, where it went.
CardSender = Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]]

_ASKS: Final[dict[str, str]] = {
    "share": "Share a connection",
    "tools": "Review new tools",
    "skills": "Review new skills",
}
#: A chat message holds about 4,000 characters; a longer card is never sent. A list on a card is
#: cut to `_LIST_CHARS`, and a card split in parts holds `_PART_CHARS` of facts each.
_LIST_CHARS: Final = 1000
_PART_CHARS: Final = 3000
CANNOT_SHOW_ALL: Final = (
    "Some tools that would get full access are not shown here. Approve it in the web app."
)


def parse_custom_id(custom_id: str) -> tuple[uuid.UUID, str] | None:
    match = _CUSTOM_ID.fullmatch(custom_id)
    if match is None:
        return None
    return uuid.UUID(match["id"]), match["action"]


def _ask(entry: Asked) -> str:
    if entry.request.kind == "share" and entry.connection is None:
        return "Share an agent"
    return _ASKS[entry.request.kind]


def _more(count: int, what: str) -> str:
    return f"And {count} more {what}{'' if count == 1 else 's'}."


def _tools(tools: Sequence[ConnectionToolRow], label: str, whole: bool) -> tuple[list[str], bool]:
    """The tool lines of a card and whether it left out a tool that would get full access."""
    if whole:
        return inbox.tool_line_parts(label, tools, _LIST_CHARS), False
    shown = inbox.tools_shown(label, tools, _LIST_CHARS)
    more = [_more(shown.more, "tool")] if shown.more else []
    return [*shown.lines, *more], shown.full_cut


def _facts(
    entry: Asked, *, asker: str | None, who: str | None, owner: str | None, whole: bool = False
) -> tuple[list[str], bool]:
    """What a card says and whether it left out a tool that would get full access. `whole`
    leaves nothing out: a list goes on over several facts."""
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
    kind = entry.request.kind
    if kind == "share":
        facts.append(f"Share with: {inbox.audience(entry, who=who)}")
    if kind in ("share", "tools"):
        listed, cut = _tools(
            entry.tools, inbox.TOOLS_IT_APPROVES if kind == "share" else "New tools", whole
        )
        return facts + listed, cut
    if kind == "skills":
        first, *rest = inbox.whole_names([s.name for s in entry.skills], _LIST_CHARS) or [[]]
        facts.append(f"New skills: {', '.join(first)}")
        if left := sum(map(len, rest)):
            facts.append(_more(left, "skill"))
    return facts, False


def _in_parts(headline: str, facts: list[str], buttons: tuple[CardButton, ...]) -> list[PostedCard]:
    """A card too long for one message as several; the buttons are on the last."""
    parts: list[list[str]] = [[]]
    for fact in facts:
        if parts[-1] and sum(map(len, parts[-1])) + len(fact) > _PART_CHARS:
            parts.append([])
        parts[-1].append(fact)
    if len(parts) == 1:
        return [run_cards.card(headline, tuple(facts), buttons)]
    return [
        run_cards.card(
            f"{headline} ({i} of {len(parts)})", tuple(part), buttons if i == len(parts) else ()
        )
        for i, part in enumerate(parts, 1)
    ]


def request_cards(
    entry: Asked,
    *,
    asker: str | None,
    who: str | None,
    owner: str | None,
    web: TenantLinks | None,
) -> list[PostedCard]:
    """An admin's card: what is asked and the facts a decision needs. `asker` is None for a
    review Daimon raised, `who` names the person a share is for, `owner` is whose key a `key`
    connection holds. A card never hides a tool that would get full access behind its approval:
    with one left out, Approve is only in the web app, and with no web app the card is several
    messages that show all, the buttons on the last."""
    rid = entry.request.id
    stop = run_cards.stop_button(
        entry.request.tenant_id, "share" if entry.request.kind == "share" else "review"
    )
    url = None if web is None else web.connections()
    headline = f"🔐 {_ask(entry)}"
    make = partial(_facts, entry, asker=asker, who=who, owner=owner)
    approve = CardButton(
        label="Approve", style="primary", custom_id=run_cards.custom_id(rid, "approve")
    )
    lead = () if url is None else (CardButton(label="Open in web", style="link", url=url),)
    facts, cut = make(whole=False)
    decline = CardButton(
        label="Decline", style="secondary", custom_id=run_cards.custom_id(rid, "decline")
    )
    if not cut:
        return [run_cards.card(headline, tuple(facts), (*lead, decline, approve, stop))]
    if url is not None:
        return [run_cards.card(headline, (*facts, CANNOT_SHOW_ALL), (*lead, decline, stop))]
    facts, _ = make(whole=True)
    return _in_parts(headline, facts, (decline, approve, stop))


def outcome_card(
    entry: Asked,
    decider: str,
    *,
    approved: bool,
    who: str | None = None,
) -> PostedCard:
    """What the pressed card shows once decided: who decided, and what."""
    facts, _ = _facts(entry, asker=None, who=who, owner=None)
    facts.append(f"{'Approved' if approved else 'Declined'} by {decider}.")
    return run_cards.card(f"{'✅' if approved else '🚫'} {_ask(entry)}", tuple(facts))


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
    presser: Actor | Presser,
    custom_id: str,
) -> PostedCard | Refused:
    """Decide the request a card names, as `presser` pressed (their admin standing read now). The
    card shown in place of the pressed one; a refusal, to show only the presser, leaves it."""
    parsed = parse_custom_id(custom_id)
    if parsed is None:
        return Refused(UNAVAILABLE)
    actor = await actor_of(deps.sessions, presser)
    request_id, action = parsed
    tenant_id = actor.person.tenant_id
    if (kind := messages.STOPS.get(action)) is not None:
        async with deps.sessions.begin() as session:
            await messages.stop(session, tenant_id, actor.person.account_id, kind)
        web = settings is not None and settings.web is not None
        return Refused(messages.stopped(web=web), notice=True)
    if not await enabled(deps.sessions, settings, tenant_id, actor.person.platform):
        return Refused(OFF)
    if action in ("allow", "later"):
        return await run_cards.press(deps, actor, request_id, action)
    entry = await inbox.asked(deps.sessions, tenant_id, request_id)
    if entry is None:
        return Refused(GONE)
    decided = await requests.decide(deps, actor, request_id, approve=action != "decline")
    if isinstance(decided, Refused):
        return decided
    async with deps.sessions() as session:
        who = await _who(session, entry)
        (decider,) = await publish_asks.names_of(session, tenant_id, [actor.person.account_id])
    return outcome_card(entry, decider, approved=action != "decline", who=who)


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
    """One round, by private message: what a run lacks to whom `run_cards.tell` says, each new
    request to the admins picked for it (`messages`), and each decision to its requester wherever
    it was decided. One that fails or cannot go out yet (connections off) is tried again for a
    while (`queue.TELL_FOR`); the others go on. Whoever turned a kind off gets none of it."""
    sm = deps.sessions
    async with sm.begin() as session:
        fresh = await queue.claim_uncarded(session, platform=platform, now=now)
        decided = await queue.claim_untold(session, platform=platform, now=now)
        runs = await run_asks.claim_uncarded(session, platform=platform, now=now)
    moved = 0
    for ask in runs:
        moved += await _isolated(
            sm,
            _tell_run(deps, settings, ask, platform, send),
            partial(run_asks.unclaim, ask_id=ask.id),
            partial(run_asks.sent, ask_id=ask.id),
            now,
        )
    for request in fresh:
        moved += await _isolated(
            sm,
            _send_request(sm, settings, request, platform, send, links),
            partial(queue.unclaim, request_id=request.id, claim="carded_at"),
            partial(queue.sent, request_id=request.id),
            now,
        )
    for request in decided:
        moved += await _isolated(
            sm,
            _tell_outcome(sm, settings, request, platform, send),
            partial(queue.unclaim, request_id=request.id, claim="told_at"),
            partial(queue.sent, request_id=request.id),
            now,
        )
    return moved


def follower(
    connections: Callable[[], CallDeps | None],
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    links: WebAt,
    workflow_round: Callable[[], Awaitable[int]],
    resume: Callable[[], Awaitable[int]] | None = None,
) -> Callable[[], Awaitable[int]]:
    """One round of the workflow cards, one of the presses a dead process kept where the
    platform keeps them (`resume`), then one of the connection requests, for the delivery
    poller. Without connections set up, the workflow cards alone."""

    async def once() -> int:
        moved = await workflow_round()
        if (deps := connections()) is None:
            return moved
        if resume is not None:
            moved += await resume()
        return moved + await follow_connection_requests(
            deps.changes,
            settings,
            platform=platform,
            send=send,
            links=links,
            now=datetime.now(UTC),
        )

    return once


async def _tell_run(
    deps: Deps, settings: Settings, ask: RunAskRow, platform: str, send: CardSender
) -> int | None:
    """What a routine, watch or workflow lacks of its owner's yes, to the person it is for."""
    if not await enabled(deps.sessions, settings, ask.tenant_id, platform):
        return None
    return await run_cards.tell(deps, settings, ask, platform, send)


class _GiveBack(Protocol):
    def __call__(self, session: AsyncSession, *, retry_at: datetime | None) -> Awaitable[None]: ...


class _Sent(Protocol):
    def __call__(self, session: AsyncSession) -> Awaitable[None]: ...


async def _isolated(
    sm: async_sessionmaker[AsyncSession],
    work: Awaitable[int | None],
    give_back: _GiveBack,
    sent: _Sent,
    now: datetime,
) -> int:
    """One item's round. A failure gives its claim back for the next round, and None (it
    did not go out) for a try after `RETRY_AFTER`; neither stops the others. Done, the claim
    is marked sent: one never marked, as the process ended, is claimed again after
    `CLAIM_LAPSES`."""
    try:
        done = await work
    except Exception as err:
        # Boundary: chat APIs and reads; the next round tries this one again.
        log.warning("connection.request_round_failed", error=type(err).__name__)
        retry_at = None
    else:
        if done is not None:
            async with sm.begin() as session:
                await sent(session)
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
) -> int | None:
    """A new request to the people to tell of it. With none it waits in the list, and is not
    sent to anyone later."""
    if request.payload.get("moved"):  # the move messages nobody; it waits in the list
        return 0
    if not await enabled(sm, settings, request.tenant_id, platform):
        return None
    entry = await inbox.asked(sm, request.tenant_id, request.id)
    if entry is None or entry.request.state != "open":
        return 0
    async with sm() as session:
        users = await messages.admins_to_tell(
            session,
            settings,
            request.tenant_id,
            "share" if request.kind == "share" else "review",
            raised=request.created_at,
        )
        if not users:
            return 0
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
    cards = request_cards(
        entry,
        asker=asker,
        who=who,
        owner=owner,
        web=await links(request.tenant_id, None, None),
    )
    sent = 0
    for user in users:
        try:
            for card in cards:
                await send(request.tenant_id, user, card)
        except Exception as err:
            # Boundary: a chat API call; the request still waits in the web app.
            log.warning("connection.request_card_failed", error=type(err).__name__)
            continue
        sent += 1
    return sent or None  # tried again later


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
    async with sm() as session:
        if not await messages.wants(session, request.requested_by, "answers"):
            return 0
    mark = "✅" if request.state == "approved" else "🚫"
    card = run_cards.card(
        f"{mark} {inbox.told(request, entry.name)}",
        (),
        (run_cards.stop_button(request.tenant_id, "answers"),),
    )
    return await _tell_requester(sm, settings, request, platform, send, card)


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


__all__ = [
    "CUSTOM_ID_PATTERN",
    "GONE",
    "OFF",
    "RETRY_AFTER",
    "UNAVAILABLE",
    "CardSender",
    "enabled",
    "follow_connection_requests",
    "follower",
    "outcome_card",
    "parse_custom_id",
    "press",
    "request_cards",
]
