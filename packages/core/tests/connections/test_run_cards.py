"""A routine that lacks its owner's yes asks them once, by card, and only they can answer."""

from __future__ import annotations

import uuid
from datetime import timedelta

from daimon.core._models import ConnectionRunAsk
from daimon.core.connections import chat_cards, requests, run_cards, standing
from daimon.core.connections.model import Actor, Done, Refused
from daimon.core.stores import connection_run_asks
from daimon.core.stores.connection_run_asks import AskState
from daimon.core.stores.routines import create_routine
from daimon.testing.stored_rows import list_for_place
from sqlalchemy import select, update

from .conftest import AGENT_ID, NOW, World
from .test_chat_cards import _chat


async def _routine(world: World, owner: Actor, *, whose: Actor | None = None) -> str:
    """A routine of `owner`'s that lacks the yes for a connection `whose` added."""
    added = await requests.add(
        world.deps,
        whose or owner,
        name="Linear",
        url="https://linear.example.com/mcp",
        sign_in="none",
    )
    assert isinstance(added, Done) and added.connection is not None
    async with world.deps.sessions.begin() as session:
        routine = await create_routine(
            session, tenant_id=world.tenant_id, created_by_user_id=None, agent_id=AGENT_ID,
            agent_name="helper", cron_expr="0 9 * * 1", timezone_="UTC",
            trigger_message="report", name="Weekly report",
        )  # fmt: skip
        assert await connection_run_asks.open_ask(
            session, tenant_id=world.tenant_id, account_id=owner.person.account_id,
            agent_id=AGENT_ID, kind="routine", place_id=str(routine.id),
            connection_id=added.connection.id,
        )  # fmt: skip
    return str(routine.id)


async def _ask(world: World, place: str) -> connection_run_asks.RunAskRow:
    async with world.deps.sessions() as session:
        (ask,) = await connection_run_asks.list_for_task(session, kind="routine", place_id=place)
    return ask


async def _yes(world: World, place: str) -> int:
    async with world.deps.sessions() as session:
        return len(await list_for_place(session, kind="routine", place_id=place))


async def _state(world: World, place: str, state: AskState, *, owner: Actor | None) -> None:
    ask = await _ask(world, place)
    async with world.deps.sessions.begin() as session:
        await connection_run_asks.settle(
            session, tenant_id=ask.tenant_id,
            account_id=None if owner is None else owner.person.account_id,
            agent_id=ask.agent_id, kind="routine", place_id=place,
            connection_id=ask.connection_id, state=state,
        )  # fmt: skip


async def test_the_owner_is_asked_once_and_their_press_is_the_yes(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)

    assert await chat.round() == 1 and await chat.round() == 0, "once, not once a run"
    ((user, card),) = chat.sent
    assert user == "u2", "the owner only"
    assert card.headline == "🔐 Let Weekly report use your Linear?"
    assert [b.label for b in card.buttons] == ["Allow", "Not now", "Stop these"]
    allow, later, _ = (b.custom_id or "" for b in card.buttons)
    assert await _yes(world, place) == 0

    other = await chat_cards.press(world.deps, None, world.other_member, allow)
    assert other == Refused(run_cards.NOT_YOURS)
    assert await _yes(world, place) == 0 and (await _ask(world, place)).state == "pending"

    done = await chat_cards.press(world.deps, None, world.member, allow)
    assert not isinstance(done, Refused) and done.headline.startswith("✅")
    again = await chat_cards.press(world.deps, None, world.member, allow)
    assert again == done, "a second press shows the same"
    ignored = await chat_cards.press(world.deps, None, world.member, later)
    assert ignored == done, "and a late Not now does not take it back"
    assert await _yes(world, place) == 1 and (await _ask(world, place)).state == "allowed"


async def test_not_now_leaves_it_unallowed_and_allow_still_works_after(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    await chat.round()
    allow, later, _ = (b.custom_id or "" for b in chat.sent[0][1].buttons)

    declined = await chat_cards.press(world.deps, None, world.member, later)
    assert not isinstance(declined, Refused) and declined.headline.startswith("🚫")
    assert declined.facts == ("To allow it later, ask helper in chat.",)
    assert await chat_cards.press(world.deps, None, world.member, later) == declined
    assert await _yes(world, place) == 0 and (await _ask(world, place)).state == "declined"
    await chat.round()
    assert len(chat.sent) == 1, "a run does not ask again"

    done = await chat_cards.press(world.deps, None, world.member, allow)
    assert not isinstance(done, Refused) and done.headline.startswith("✅")
    assert await _yes(world, place) == 1


async def test_an_owner_who_cannot_use_the_connection_cannot_allow_it(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.other_member, whose=world.member)
    await chat.round()
    (_, card) = chat.sent[0]

    refused = await chat_cards.press(
        world.deps, None, world.other_member, card.buttons[0].custom_id or ""
    )

    assert refused == Refused("The person this runs for cannot use Linear any more.")
    assert await _yes(world, place) == 0, "no yes, so nothing opens"
    assert refused.text == standing.LOST.format(name="Linear")


async def test_a_press_for_a_task_that_is_gone_changes_nothing(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    await chat.round()
    allow = chat.sent[0][1].buttons[0].custom_id or ""
    async with world.deps.sessions.begin() as session:
        await connection_run_asks.delete_for_task(session, kind="routine", place_id=place)

    assert await chat_cards.press(world.deps, None, world.member, allow) == Refused(run_cards.GONE)
    bogus = f"cnr:{uuid.uuid4()}:allow"
    assert await chat_cards.press(world.deps, None, world.member, bogus) == Refused(run_cards.GONE)
    assert await _yes(world, place) == 0


async def test_an_owner_who_lost_the_connection_is_told_once(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.other_member, whose=world.member)
    await chat.round()
    chat.sent.clear()
    await _state(world, place, "failed", owner=world.other_member)

    assert await chat.round() == 1 and await chat.round() == 0
    ((user, card),) = chat.sent
    assert user == "u3"
    assert card.headline == "🔐 Weekly report cannot use Linear any more"
    assert card.facts == (
        "The person this runs for cannot use Linear any more.",
        "Ask an admin to share it with you again.",
    )
    assert [b.label for b in card.buttons] == ["Stop these"]


async def test_with_no_owner_left_nobody_is_told(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    await chat.round()
    chat.sent.clear()
    await _state(world, place, "failed", owner=None)

    assert (await chat.round(), await chat.round(NOW + timedelta(days=8))) == (0, 0)
    assert not chat.sent, "not the admins either"
    assert (await _ask(world, place)).state == "failed", "the task's page still shows it"


async def test_an_owner_who_reaches_it_again_is_asked_not_told(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    await chat.round()
    chat.sent.clear()
    await _state(world, place, "failed", owner=world.member)

    assert await chat.round() == 1
    ((_, card),) = chat.sent
    assert card.headline == "🔐 Let Weekly report use your Linear?"
    assert (await _ask(world, place)).state == "pending"


async def test_a_task_that_is_gone_is_never_told(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    async with world.deps.sessions.begin() as session:
        await session.execute(
            update(ConnectionRunAsk).where(ConnectionRunAsk.place_id == place).values(place_id="x")
        )

    assert await chat.round() == 0 and not chat.sent
    async with world.deps.sessions() as session:
        assert not (await session.scalars(select(ConnectionRunAsk))).all()
