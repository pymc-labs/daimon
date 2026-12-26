"""The cards of a routine, watch or workflow and its owner's yes to a connection.

A run nobody attends cannot press a card, so the first one that lacks the yes sends its owner
this card, once: `follow` sends it by private message with the other connection cards
(`chat_cards.follow_connection_requests`), and the press comes back through `chat_cards.press`
into `press` here. Only the person it runs for may answer; a second press shows what the first
decided. When they cannot use the connection any more, they are told once, and with no owner left
the admins picked for it are (`messages.admins_to_tell`). A person who turned the message off is
told nothing. Every message ends with the button "Stop these".
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Final, Literal

import structlog
from daimon.core.config import Settings
from daimon.core.connections import messages, standing
from daimon.core.connections.access import reachable
from daimon.core.connections.model import Actor, Deps, Person, Refused
from daimon.core.connections.people import person_of
from daimon.core.posted_controls import CardButton, PostedCard
from daimon.core.stores import connection_run_asks as asks
from daimon.core.stores import connections as store
from daimon.core.stores.connection_run_asks import RunAskRow
from daimon.core.stores.routines import get_routine
from daimon.core.stores.watches import get_watch
from daimon.core.stores.workflows import get_workflow
from daimon.core.stores.workspace_members import list_chat_standings
from daimon.core.workflows import views
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.connections.chat_cards import CardSender

log = structlog.get_logger(__name__)

RunAction = Literal["allow", "later"]
GONE: Final = "This is gone. Nothing changed."
NOT_YOURS: Final = "Only the person this runs for can answer this."
ASK_AN_ADMIN: Final = "Ask an admin to share it with you again."
ASK_THEM: Final = "Ask them, or an admin, to share it again, or stop this."
LATER: Final = "To allow it later, ask {agent} in chat."


class Task:
    """The routine, watch or workflow of an ask, in a person's words."""

    def __init__(self, name: str, agent: str | None, where: str | None) -> None:
        self.name, self.agent, self.where = name, agent, where


#: A card button of this feature: `cnr:<request or ask id>:<action>`.
CARD_PREFIX: Final = "cnr:"


def card(
    headline: str, facts: tuple[str, ...] = (), buttons: tuple[CardButton, ...] = ()
) -> PostedCard:
    return PostedCard(
        kind="workflow", state="applied", headline=headline, facts=facts, buttons=buttons
    )


def custom_id(card_id: uuid.UUID, action: str) -> str:
    return f"{CARD_PREFIX}{card_id}:{action}"


def stop_button(tenant_id: uuid.UUID, kind: messages.Kind) -> CardButton:
    """The last button of every message: it turns that kind off for the person who presses it. It
    names the workspace, not what the message was about, so it works after that is deleted."""
    return CardButton(
        label="Stop these",
        style="secondary",
        custom_id=custom_id(tenant_id, next(a for a, k in messages.STOPS.items() if k == kind)),
    )


def ask_card(ask: RunAskRow, task: Task, connection: str) -> PostedCard:
    """The card a run's owner gets: what to allow, and where its answers go."""
    return card(
        f"🔐 Let {task.name} use your {connection}?",
        (f"Its answers go to {task.where}.",) if task.where else (),
        (
            CardButton(label="Allow", style="primary", custom_id=custom_id(ask.id, "allow")),
            CardButton(label="Not now", style="secondary", custom_id=custom_id(ask.id, "later")),
            stop_button(ask.tenant_id, "routines"),
        ),
    )


def lost_card(tenant_id: uuid.UUID, task: Task, connection: str, *, owner: bool) -> PostedCard:
    """What the owner, or the admins picked for it where there is none, are told once: it cannot
    use it."""
    return card(
        f"🔐 {task.name} cannot use {connection} any more",
        (standing.LOST.format(name=connection), ASK_AN_ADMIN if owner else ASK_THEM),
        (stop_button(tenant_id, "routines" if owner else "ownerless"),),
    )


def outcome_card(task: Task, connection: str, *, allowed: bool) -> PostedCard:
    """What the pressed card shows once answered."""
    if allowed:
        return card(f"✅ {task.name} can use your {connection}")
    return card(
        f"🚫 Not now: {task.name} cannot use your {connection}",
        (LATER.format(agent=task.agent),) if task.agent else (),
    )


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
        where = await standing.where_of(session, routine, platform)
        return Task(standing.routine_name(routine), routine.agent_name, where)
    if ask.kind == "watch":
        watch = await get_watch(session, place)
        return (
            None if watch is None else Task(f"{watch.agent_name}'s watch", watch.agent_name, None)
        )
    flow = await get_workflow(session, tenant_id=ask.tenant_id, workflow_id=place)
    return None if flow is None else Task(flow.name, None, None)


async def press(
    deps: Deps, actor: Actor, ask_id: uuid.UUID, action: RunAction
) -> PostedCard | Refused:
    """Answer the card of an ask, as `actor`: only the person it runs for may. Allowing it
    again, or after saying not now, writes the yes; a second press only shows the answer."""
    sm, person = deps.sessions, actor.person
    async with sm() as session:
        ask = await asks.get_ask(session, ask_id)
        task = None if ask is None else await task_of(session, ask, person.platform)
        conn = (
            None
            if ask is None
            else await store.get_connection(
                session, tenant_id=ask.tenant_id, connection_id=ask.connection_id
            )
        )
    if ask is None or task is None or conn is None:
        return Refused(GONE)
    if ask.account_id != person.account_id or ask.tenant_id != person.tenant_id:
        return Refused(NOT_YOURS)
    if ask.state == "allowed" or (action == "later" and ask.state == "declined"):
        return outcome_card(task, conn.name, allowed=ask.state == "allowed")
    if action == "later":
        async with sm.begin() as session:
            await asks.settle(
                session, tenant_id=ask.tenant_id, account_id=person.account_id,
                agent_id=ask.agent_id, kind=ask.kind, place_id=ask.place_id,
                connection_id=conn.id, state="declined",
            )  # fmt: skip
        return outcome_card(task, conn.name, allowed=False)
    reaches = await reachable(sm, person, now=deps.clock())
    if conn.id not in {reach.connection.id for reach in reaches}:
        return Refused(standing.LOST.format(name=conn.name))
    async with sm.begin() as session:
        await standing.allow(
            session, tenant_id=ask.tenant_id, account_id=person.account_id,
            agent_id=ask.agent_id, kind=ask.kind, place_id=ask.place_id,
            connection_ids=[conn.id],
        )  # fmt: skip
    return outcome_card(task, conn.name, allowed=True)


async def _left(session: AsyncSession, person: Person) -> bool:
    """The workspace's member list is known and no longer has them."""
    key = (person.tenant_id, person.account_id)
    standing_of = (await list_chat_standings(session, people=[key])).get(key)
    return standing_of is not None and standing_of.synced and not standing_of.member


async def tell(
    deps: Deps,
    settings: Settings,
    ask: RunAskRow,
    platform: str,
    send: CardSender,
) -> int | None:
    """One ask's message: the card to its owner while they wait to answer, and once they cannot
    use the connection any more, the notice to them, or to the admins picked for it with no owner
    left. 0 where nobody is to be told or can be reached or the task is gone, None to try again
    later."""
    sm = deps.sessions
    async with sm() as session:
        task = await task_of(session, ask, platform)
        conn = await store.get_connection(
            session, tenant_id=ask.tenant_id, connection_id=ask.connection_id
        )
        owner = await person_of(session, ask.tenant_id, ask.account_id)
        if owner is not None and await _left(session, owner):
            owner = None
    if task is None or conn is None:
        async with sm.begin() as session:
            await asks.delete_one(
                session, kind=ask.kind, place_id=ask.place_id, connection_id=ask.connection_id
            )
        return 0
    state = ask.state
    if owner is None and state == "pending":  # nobody left to ask
        return 0
    if state == "failed" and owner is not None:
        still = {reach.connection.id for reach in await reachable(sm, owner, now=deps.clock())}
        if conn.id in still:  # they reach it again another way: they are asked, not told
            async with sm.begin() as session:
                await asks.settle(
                    session, tenant_id=ask.tenant_id, account_id=owner.account_id,
                    agent_id=ask.agent_id, kind=ask.kind, place_id=ask.place_id,
                    connection_id=conn.id, state="pending",
                )  # fmt: skip
            state = "pending"
    async with sm() as session:
        if owner is not None:
            user = await views.requester_dm(
                session, settings.direct_message_policies, ask.tenant_id, owner.account_id
            )
            wanted = await messages.wants(session, owner.account_id, "routines")
            users = [] if user is None or not wanted else [user]
        else:
            users = await messages.admins_to_tell(session, settings, ask.tenant_id, "ownerless")
    card = (
        ask_card(ask, task, conn.name)
        if state == "pending"
        else lost_card(ask.tenant_id, task, conn.name, owner=owner is not None)
    )
    sent = 0
    for user in users:
        try:
            sent += int(await send(ask.tenant_id, user, card) is not None)
        except Exception as err:
            # Boundary: a chat API call; the web app still shows what the task lacks.
            log.warning("connection.run_card_failed", error=type(err).__name__)
    return sent if sent or not users else None


__all__ = [
    "ASK_AN_ADMIN",
    "GONE",
    "NOT_YOURS",
    "RunAction",
    "Task",
    "ask_card",
    "custom_id",
    "lost_card",
    "outcome_card",
    "press",
    "stop_button",
    "task_of",
    "tell",
]
