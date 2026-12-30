"""A run that lacks its owner's yes asks them once, by card, and only they can answer. Nothing
else about connections messages anyone but the admins picked for a task with no owner."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

from daimon.core import stores
from daimon.core._models import ConnectionRunAsk, PlatformPrincipal
from daimon.core.connections import approval, chat_cards, manage, review
from daimon.core.connections.model import GONE, Actor, Done, Refused
from daimon.core.connections.presser import Presser
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connection_approvals, connection_moves, connection_run_asks
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import create_routine
from daimon.testing.connection_server import run_asks
from daimon.testing.shared_connections import moved_row
from daimon.testing.workflows import make_settings
from sqlalchemy import select, update

from .conftest import AGENT_ID, NOW, World, calls_of


class Chat:
    def __init__(self, world: World) -> None:
        self.world = world
        self.sent: list[tuple[str, PostedCard]] = []
        self.failing = False
        self.settings = make_settings()

    async def _send(self, _: uuid.UUID, user: str, card: PostedCard) -> object:
        if self.failing:
            raise RuntimeError("chat is down")
        self.sent.append((user, card))
        return object()

    async def round(self, now: datetime = NOW) -> int:
        return await chat_cards.follow(
            self.world.deps, self.settings, platform="discord", send=self._send, now=now
        )

    async def ids(self) -> tuple[str, str, str]:
        """The three buttons of the one card, after a round that sent it."""
        assert await self.round() == 1
        allow, later, stop = (b.custom_id or "" for b in self.sent[-1][1].buttons)
        return allow, later, stop


async def chat_of(world: World) -> Chat:
    """Every person linked on Discord, the admins holding the role, connections on."""
    async with world.deps.sessions.begin() as session:
        await set_dm_enabled(session, tenant_id=world.tenant_id, enabled=True)
        for actor in (world.admin, world.other_admin, world.member, world.other_member):
            person = actor.person
            session.add(
                PlatformPrincipal(
                    tenant_id=person.tenant_id, platform="discord",
                    external_id=person.platform_user_id, account_id=person.account_id,
                )
            )  # fmt: skip
        for actor in (world.admin, world.other_admin):
            await set_role(session, actor.person.account_id, Role.ADMIN)
    await connections(world, "on")
    return Chat(world)


async def connections(world: World, value: str) -> None:
    async with world.deps.sessions.begin() as session:
        await set_feature_value(
            session, tenant_id=world.tenant_id, target=FeatureTarget("workspace"),
            key="connections", value=value, set_by=None, surface="chat",
        )  # fmt: skip


async def linear(world: World) -> uuid.UUID:
    """A connection the admin added and shared with everyone."""
    added = await manage.add(
        world.deps, world.admin, name="Linear", url="https://linear.example.com/mcp", sign_in="none"
    )
    assert isinstance(added, Done) and added.connection is not None
    shared = await manage.share(
        world.deps, world.admin, added.connection.id, audience="everyone"
    )  # fmt: skip
    assert isinstance(shared, Done)
    return added.connection.id


async def routine(world: World, owner: Actor | None, connection_id: uuid.UUID) -> str:
    """A routine of `owner`'s, or nobody's, that lacks the yes for the connection."""
    async with world.deps.sessions.begin() as session:
        made = await create_routine(
            session, tenant_id=world.tenant_id, created_by_user_id=None, agent_id=AGENT_ID,
            agent_name="helper", cron_expr="0 9 * * 1", timezone_="UTC",
            trigger_message="report", name="Weekly report",
        )  # fmt: skip
        await connection_run_asks.open_ask(
            session, tenant_id=world.tenant_id, agent_id=AGENT_ID, kind="routine",
            account_id=None if owner is None else owner.person.account_id,
            place_id=str(made.id), connection_id=connection_id,
        )  # fmt: skip
    return str(made.id)


async def _state(world: World, place: str) -> str:
    async with world.deps.sessions() as session:
        [ask] = await run_asks(session, kind="routine", place_id=place)
    return ask.state


async def _yes(world: World, who: Actor, connection_id: uuid.UUID) -> bool:
    async with world.deps.sessions() as session:
        return connection_id in await connection_approvals.of_person(
            session, tenant_id=world.tenant_id, account_id=who.person.account_id
        )


async def test_the_owner_is_asked_once_and_their_press_is_the_yes(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    place = await routine(world, world.member, conn)
    allow, later, _ = await chat.ids()
    assert await chat.round() == 0, "once, not once a run"
    ((user, card),) = chat.sent
    assert user == "u2", "the owner only"
    assert card.headline == "🔐 Use Linear?"
    assert card.facts == (
        "For: Weekly report",
        "Its answers go to you in a private message.",
        "Address: linear.example.com",
    )
    assert [b.label for b in card.buttons] == ["Use it", "Not now", "Stop these"]

    other = await chat_cards.press(calls_of(world), None, world.other_member, allow)
    assert other == Refused(chat_cards.NOT_YOURS)
    assert not await _yes(world, world.member, conn) and await _state(world, place) == "pending"

    done = await chat_cards.press(calls_of(world), None, world.member, allow)
    assert not isinstance(done, Refused) and done.headline.startswith("✅")
    again = await chat_cards.press(calls_of(world), None, world.member, allow)
    assert again == done, "a second press shows the same"
    ignored = await chat_cards.press(calls_of(world), None, world.member, later)
    assert ignored == done, "and a late Not now does not take it back"
    assert await _yes(world, world.member, conn) and await _state(world, place) == "allowed"

    await routine(world, world.member, conn)
    assert await chat.round() == 0, "a run after the yes has nothing to ask"


async def test_not_now_asks_no_more_and_the_yes_still_works_after(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    place = await routine(world, world.member, conn)
    allow, later, _ = await chat.ids()

    declined = await chat_cards.press(calls_of(world), None, world.member, later)
    assert not isinstance(declined, Refused) and declined.headline.startswith("🚫")
    assert await chat_cards.press(calls_of(world), None, world.member, later) == declined
    assert not await _yes(world, world.member, conn) and await _state(world, place) == "declined"
    await routine(world, world.member, conn)
    assert await chat.round() == 0, "nor does another of their tasks ask"

    done = await chat_cards.press(calls_of(world), None, world.member, allow)
    assert not isinstance(done, Refused) and await _yes(world, world.member, conn)


async def test_a_yes_from_an_old_card_counts_again_after_a_stop(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    allow, _, _ = await chat.ids()
    await chat_cards.press(calls_of(world), None, world.member, allow)
    sm, person = world.deps.sessions, world.member.person
    assert isinstance(await approval.stop(sm, person, conn, now=NOW), Done)
    assert not await _yes(world, world.member, conn)
    await chat_cards.press(calls_of(world), None, world.member, allow)
    assert await _yes(world, world.member, conn), "what the card says is so"


async def test_not_now_on_an_answered_card_shows_what_is_so_now(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    place = await routine(world, world.member, conn)
    allow, later, _ = await chat.ids()
    await chat_cards.press(calls_of(world), None, world.member, allow)
    sm, person = world.deps.sessions, world.member.person
    assert isinstance(await approval.stop(sm, person, conn, now=NOW), Done)

    shown = await chat_cards.press(calls_of(world), None, world.member, later)
    assert not isinstance(shown, Refused) and shown.headline.startswith("🚫"), "the yes is gone"
    assert await _state(world, place) == "declined"


async def test_an_owner_who_does_not_have_the_connection_is_told_nothing_and_cannot_allow_it(
    world: World,
) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    allow, _, _ = await chat.ids()
    async with world.deps.sessions.begin() as session:
        for share in await store.list_shares(session, tenant_id=world.tenant_id):
            await store.drop_share(session, tenant_id=world.tenant_id, share_id=share.id)

    assert await chat_cards.press(calls_of(world), None, world.member, allow) == Refused(GONE)
    assert not await _yes(world, world.member, conn)
    await routine(world, world.other_member, conn)
    assert await chat.round() == 0, "no text names what they do not have"


async def test_a_press_for_a_task_that_is_gone_changes_nothing(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    place = await routine(world, world.member, conn)
    allow, _, _ = await chat.ids()
    async with world.deps.sessions.begin() as session:
        await connection_run_asks.delete_for_task(session, kind="routine", place_id=place)

    for button in (allow, f"cnr:{uuid.uuid4()}:allow"):
        pressed = await chat_cards.press(calls_of(world), None, world.member, button)
        assert pressed == Refused(chat_cards.GONE)
    assert not await _yes(world, world.member, conn)


async def test_the_task_of_a_card_is_read_when_it_goes_out(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    place = await routine(world, world.member, conn)
    async with world.deps.sessions.begin() as session:
        await session.execute(
            update(ConnectionRunAsk).where(ConnectionRunAsk.place_id == place).values(place_id="x")
        )
    assert await chat.round() == 0 and not chat.sent, "the task is gone"


async def test_a_press_is_who_the_chat_app_says(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    allow, _, _ = await chat.ids()

    def pressed(user: str) -> Presser:
        return Presser(world.tenant_id, "discord", user, "123", admin=True)

    settings = make_settings()
    admin = await chat_cards.press(calls_of(world), settings, pressed("u0"), allow)
    assert admin == Refused(chat_cards.NOT_YOURS), "an admin answers for nobody else"
    owner = await chat_cards.press(calls_of(world), settings, pressed("u2"), allow)
    assert isinstance(owner, PostedCard) and await _yes(world, world.member, conn)


async def test_a_press_in_a_private_message_finds_its_workspace(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    async with world.deps.sessions() as session:
        for button in await chat.ids():
            parsed = chat_cards.parse_custom_id(button)
            assert parsed is not None
            assert await connection_run_asks.tenant_of(session, parsed[0]) == world.tenant_id
        assert await connection_run_asks.tenant_of(session, uuid.uuid4()) is None


async def test_sharing_a_new_tool_and_the_move_message_nobody(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    named = world.member.person.account_id
    shared = await manage.share(world.deps, world.admin, conn, audience="person", person_id=named)
    assert isinstance(shared, Done)
    async with world.deps.sessions.begin() as session:
        row = await store.get_connection(session, tenant_id=world.tenant_id, connection_id=conn)
        assert row is not None
        await review.note_listing(session, row, [{"name": "look"}])
        await connection_moves.save(
            session, moved_row(tenant_id=world.tenant_id, connection_id=conn)
        )

    assert (await chat.round(), await chat.round(NOW + timedelta(days=8))) == (0, 0)
    assert not chat.sent


async def test_a_failed_send_is_tried_again_and_sent_once(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    chat.failing = True
    assert await chat.round() == 0
    chat.failing = False
    assert await chat.round() == 0, "not in every round"
    later = NOW + chat_cards.RETRY_AFTER
    assert [await chat.round(later), await chat.round(later + timedelta(hours=1))] == [1, 0]


async def test_a_card_claimed_before_the_process_ended_is_sent_after_a_while_and_only_once(
    world: World,
) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    async with world.deps.sessions.begin() as session:
        claimed = await connection_run_asks.claim_uncarded(session, platform="discord", now=NOW)
    assert len(claimed) == 1, "claimed, and the process ended before it sent"

    assert await chat.round(NOW + stores.CLAIM_LAPSES - timedelta(seconds=1)) == 0, "not yet"
    assert await chat.round(NOW + stores.CLAIM_LAPSES) == 1
    assert await chat.round(NOW + 3 * stores.CLAIM_LAPSES) == 0, "sent, so never again"
    assert len(chat.sent) == 1


async def test_a_card_held_while_connections_are_off_goes_out_when_on_but_not_for_ever(
    world: World,
) -> None:
    chat, conn = await chat_of(world), await linear(world)
    await routine(world, world.member, conn)
    await connections(world, "off")
    assert await chat.round() == 0
    await connections(world, "on")
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 1

    await routine(world, world.other_member, conn)
    async with world.deps.sessions.begin() as session:
        for ask in await session.scalars(select(ConnectionRunAsk)):
            ask.created_at -= connection_run_asks.TELL_FOR
    assert await chat.round(NOW + timedelta(days=8)) == 0 and len(chat.sent) == 1
