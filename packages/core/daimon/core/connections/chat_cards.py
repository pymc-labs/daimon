"""The private card a routine, watch or workflow sends for a connection it may not use.

A run nobody attends cannot press a card, so the first one that lacks its owner's yes sends them
this one, once: their press is the same yes as anywhere else (`approval`). Where the run has no
owner, the admins picked for that are told once instead (`messages.admins_to_tell`). A person who
turned the message off gets none, and every message ends with the button "Stop these". `follower`
sends them, and an adapter hands each press to `press`; a second press shows what the first
decided.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

import structlog
from daimon.core.config import Settings
from daimon.core.confirmation import card_words
from daimon.core.connections import approval, messages, sign_in
from daimon.core.connections.access import reachable
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import RETRY_AFTER, Actor, Deps, Reach, Refused, shown_host
from daimon.core.connections.people import person_of
from daimon.core.connections.presser import Presser, actor_of
from daimon.core.cron_words import routine_phrase
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.mcp_oauth.handshake import INVITE_BUTTON_LABEL
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.rule_views import routine_destination_channel
from daimon.core.stores import connection_run_asks as asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_run_asks import RunAskRow
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.platform_names import get_channel_row
from daimon.core.stores.routines import get_routine
from daimon.core.stores.watches import get_watch
from daimon.core.stores.workflows import get_workflow
from daimon.core.workflows import views
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: A card button: `cnr:<ask id>:allow` or `:later`, and `cnr:<workspace id>:stop-<kind>` for
#: "Stop these", the last of each card. An older card's button is answered too.
CARD_PREFIX: Final = "cnr:"
CUSTOM_ID_PATTERN: Final[str] = rf"{CARD_PREFIX}(?P<id>[0-9a-f-]{{36}}):(?P<action>[a-z-]+)"
_CUSTOM_ID = re.compile(CUSTOM_ID_PATTERN)

OFF: Final = "Connections are off here. An admin can turn them on."
UNAVAILABLE: Final = "This card is unavailable. Ask for the connection in chat."
GONE: Final = "This is gone. Nothing changed."
NOT_YOURS: Final = "Only the person this runs for can answer this."
ASK_THEM: Final = "Whoever it runs for is gone. Give it an owner in the web app, or stop it."
SIGN_IN: Final = "Sign in to {name}, and you are done: {link}"

#: Sends a card to one person privately: `(workspace, chat user id, card)`, where it went.
CardSender = Callable[[uuid.UUID, str, PostedCard], Awaitable[object | None]]


@dataclass(frozen=True, slots=True)
class Task:
    """The routine, watch or workflow of an ask, in a person's words."""

    name: str
    where: str | None = None


def _named(link: str, platform: str) -> str:
    """A sign-in link behind a name, since its address fills the screen. A Teams toast is plain
    text, so it shows the address."""
    if platform == "teams":
        return link
    if platform == "slack":
        return f"<{link}|{INVITE_BUTTON_LABEL}>"
    return f"[{INVITE_BUTTON_LABEL}]({link})"


def parse_custom_id(custom_id: str) -> tuple[uuid.UUID, str] | None:
    match = _CUSTOM_ID.fullmatch(custom_id)
    return None if match is None else (uuid.UUID(match["id"]), match["action"])


def custom_id(card_id: uuid.UUID, action: str) -> str:
    return f"{CARD_PREFIX}{card_id}:{action}"


def _card(
    headline: str, facts: tuple[str, ...] = (), buttons: tuple[CardButton, ...] = ()
) -> PostedCard:
    return PostedCard(
        kind="workflow", state="applied", headline=headline, facts=facts, buttons=buttons
    )


def stop_button(tenant_id: uuid.UUID, kind: messages.Kind) -> CardButton:
    """The last button of every message: it turns that kind off for the person who presses it. It
    names the workspace, not what the message was about, so it works after that is deleted."""
    return CardButton(
        label="Stop these",
        style="secondary",
        custom_id=custom_id(tenant_id, next(a for a, k in messages.STOPS.items() if k == kind)),
    )


def shared_facts(reach: Reach) -> tuple[str, ...]:
    """Whose connection it is and where it goes, for every card that asks for a yes. "Server" is
    the chat's own word on a Discord DM's cards, so where it goes is its address."""
    by = (f"Shared by {card_words(reach.shared_by, limit=80)}",) if reach.shared_by else ()
    return (*by, f"Address: {shown_host(reach.connection)}")


def ask_card(ask: RunAskRow, task: Task, reach: Reach) -> PostedCard:
    """The card a run's owner gets: what to use, for what, and where its answers go. Where they
    sign in to it themselves and have not, it asks for that: the press shows them their link."""
    signing = approval.needs_sign_in(reach)
    return _card(
        f"🔐 {'Sign in to' if signing else 'Use'} {reach.connection.name}?",
        (
            f"For: {task.name}",
            *((f"Its answers go to {task.where}.",) if task.where else ()),
            *shared_facts(reach),
        ),
        (
            CardButton(
                label="Sign in" if signing else "Use it",
                style="primary",
                custom_id=custom_id(ask.id, "allow"),
            ),
            CardButton(label="Not now", style="secondary", custom_id=custom_id(ask.id, "later")),
            stop_button(ask.tenant_id, "routines"),
        ),
    )


def ownerless_card(tenant_id: uuid.UUID, task: Task, connection: str) -> PostedCard:
    """What the admins picked for it are told once of a run with nobody to say yes."""
    return _card(
        f"🔐 {task.name} cannot use {connection}",
        (ASK_THEM,),
        (stop_button(tenant_id, "ownerless"),),
    )


def outcome_card(connection: str, *, allowed: bool) -> PostedCard:
    """What the pressed card shows once answered."""
    if allowed:
        return _card(f"✅ {approval.ALLOWED.format(name=connection)}")
    return _card(
        f"🚫 Not now: {connection} is not used for you",
        ("To use it later, ask for it in chat.",),
    )


def routine_name(row: RoutineRow) -> str:
    """What people call the routine: its title, or when it runs."""
    return row.name or routine_phrase(row.cron_expr, row.timezone)


async def _where_of(session: AsyncSession, row: RoutineRow, platform: str) -> str:
    """Where a routine's answers go, in a person's words."""
    channel = routine_destination_channel(row)
    if channel is None:
        return "you in a private message"
    room = await get_channel_row(
        session, tenant_id=row.tenant_id, platform=platform, channel_id=channel
    )
    if room is None or room.status != "named":
        return "its channel"
    return f"#{card_words(room.name, limit=80)}"


async def task_of(session: AsyncSession, ask: RunAskRow, platform: str) -> Task | None:
    """The ask's task in words, None when it is gone."""
    try:
        place = uuid.UUID(ask.place_id)
    except ValueError:
        return None
    if ask.kind == "routine":
        routine = await get_routine(session, place, tenant_id=ask.tenant_id)
        if routine is None:
            return None
        return Task(routine_name(routine), await _where_of(session, routine, platform))
    if ask.kind == "watch":
        watch = await get_watch(session, place)
        return None if watch is None else Task(f"{watch.agent_name}'s watch")
    flow = await get_workflow(session, tenant_id=ask.tenant_id, workflow_id=place)
    return None if flow is None else Task(flow.name)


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
    deps: CallDeps,
    settings: Settings | None,
    presser: Actor | Presser,
    custom_id: str,
) -> PostedCard | Refused:
    """Answer the card as whoever pressed it: the card shown in place of the pressed one, or a
    refusal, to show only the presser, which leaves it. Where they have yet to sign in, the
    answer is their own link, for them alone."""
    parsed = parse_custom_id(custom_id)
    if parsed is None:
        return Refused(UNAVAILABLE)
    sm, (card_id, action) = deps.changes.sessions, parsed
    actor = await actor_of(sm, presser)
    person = actor.person
    if (kind := messages.STOPS.get(action)) is not None:
        async with sm.begin() as session:
            await messages.stop(session, person.tenant_id, person.account_id, kind)
        web = settings is not None and settings.web is not None
        return Refused(messages.stopped(web=web), notice=True)
    if action not in ("allow", "later"):
        return Refused(UNAVAILABLE)
    if not await enabled(sm, settings, person.tenant_id, person.platform):
        return Refused(OFF)
    async with sm() as session:
        ask = await asks.get_ask(session, card_id)
        conn = (
            None
            if ask is None
            else await store.get_connection(
                session, tenant_id=ask.tenant_id, connection_id=ask.connection_id
            )
        )
    if ask is None or conn is None:
        return Refused(GONE)
    if (ask.tenant_id, ask.account_id) != (person.tenant_id, person.account_id):
        return Refused(NOT_YOURS)
    now = deps.changes.clock()
    reaches = await reachable(sm, person, now=now)
    reach = next((r for r in reaches if r.connection.id == conn.id), None)
    if action == "later":
        if reach is not None and not reach.needs_yes:
            return outcome_card(conn.name, allowed=True)
        async with sm.begin() as session:
            await asks.decline(session, ask.id)
        return outcome_card(conn.name, allowed=False)
    if reach is not None and approval.needs_sign_in(reach):
        link = await sign_in.start_sign_in(deps, actor, conn.id)
        return (
            link
            if isinstance(link, Refused)
            else Refused(
                SIGN_IN.format(name=conn.name, link=_named(link, person.platform)), notice=True
            )
        )
    done = await approval.approve(sm, person, conn.id, now=now)
    return done if isinstance(done, Refused) else outcome_card(conn.name, allowed=True)


async def _tell(
    deps: Deps, settings: Settings, ask: RunAskRow, platform: str, send: CardSender
) -> int | None:
    """One ask's message, to its owner or, where it has none, to the admins picked for it. 0 where
    nobody is to be told, can be reached or has to say yes any more, None to try again later."""
    sm = deps.sessions
    if not await enabled(sm, settings, ask.tenant_id, platform):
        return None
    async with sm() as session:
        task = await task_of(session, ask, platform)
        conn = await store.get_connection(
            session, tenant_id=ask.tenant_id, connection_id=ask.connection_id
        )
        owner = await person_of(session, ask.tenant_id, ask.account_id)
        if owner is not None and await messages.left(session, ask.tenant_id, owner.account_id):
            owner = None
    if task is None or conn is None:
        return 0
    if ask.state == "failed":
        card = ownerless_card(ask.tenant_id, task, conn.name)
        async with sm() as session:
            told = await messages.admins_to_tell(
                session, settings, ask.tenant_id, "ownerless", raised=ask.created_at
            )
        users = [each.user for each in told]
    else:
        reaches = () if owner is None else await reachable(sm, owner, now=deps.clock())
        reach = next((r for r in reaches if r.connection.id == conn.id and r.needs_yes), None)
        if owner is None or reach is None:
            return 0
        card = ask_card(ask, task, reach)
        async with sm() as session:
            user = await views.requester_dm(
                session, settings.direct_message_policies, ask.tenant_id, owner.account_id
            )
            wanted = await messages.wants(session, owner.account_id, "routines")
        users = [] if user is None or not wanted else [user]
    sent = 0
    for user in users:
        try:
            sent += int(await send(ask.tenant_id, user, card) is not None)
        except Exception as err:
            # Boundary: a chat API call; they can still say yes in chat or the web app.
            log.warning("connection.run_card_failed", error=type(err).__name__)
    return sent if sent or not users else None


async def follow(
    deps: Deps, settings: Settings, *, platform: str, send: CardSender, now: datetime
) -> int:
    """One round: each new ask's message. One that fails is tried again the next round, one that
    cannot go out yet (connections off, a send that failed) after `RETRY_AFTER`, both for
    `asks.TELL_FOR`; the others go on. One never marked sent, as the process ended, is claimed
    again after `CLAIM_LAPSES`."""
    sm = deps.sessions
    async with sm.begin() as session:
        claimed = await asks.claim_uncarded(session, platform=platform, now=now)
    moved = 0
    for ask in claimed:
        sent, retry_at = None, now + RETRY_AFTER
        try:
            sent = await _tell(deps, settings, ask, platform, send)
        except Exception as err:
            # Boundary: chat APIs and reads; the next round tries this one again.
            log.warning("connection.run_card_round_failed", error=type(err).__name__)
            retry_at = None
        async with sm.begin() as session:
            if sent is None:
                await asks.unclaim(session, ask.id, retry_at=retry_at)
            else:
                await asks.sent(session, ask.id)
        moved += sent or 0
    return moved


def follower(
    connections: Callable[[], CallDeps | None],
    settings: Settings,
    *,
    platform: str,
    send: CardSender,
    workflow_round: Callable[[], Awaitable[int]],
    resume: Callable[[], Awaitable[int]] | None = None,
) -> Callable[[], Awaitable[int]]:
    """One round of the workflow cards, one of the presses a dead process kept where the
    platform keeps them (`resume`), then one of what runs lack, for the delivery poller. Without
    connections set up, the workflow cards alone."""

    async def once() -> int:
        moved = await workflow_round()
        if (deps := connections()) is None:
            return moved
        if resume is not None:
            moved += await resume()
        return moved + await follow(
            deps.changes, settings, platform=platform, send=send, now=datetime.now(UTC)
        )

    return once


__all__ = [
    "CARD_PREFIX",
    "CUSTOM_ID_PATTERN",
    "GONE",
    "OFF",
    "UNAVAILABLE",
    "CardSender",
    "ask_card",
    "custom_id",
    "enabled",
    "follow",
    "follower",
    "outcome_card",
    "ownerless_card",
    "parse_custom_id",
    "press",
    "routine_name",
    "shared_facts",
    "stop_button",
]
