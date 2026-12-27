"""Who gets the private messages of Connections: nobody until an admin picks, and anyone can stop."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from daimon.core.config import DirectMessagePolicy, Settings
from daimon.core.connections import chat_cards, messages
from daimon.core.connections.messages import AdminKind, Kind
from daimon.core.connections.model import ADMIN_ONLY, Actor, Done, Refused
from daimon.core.stores import connections as store
from daimon.core.stores import message_choices
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.workspace_members import replace_members
from daimon.testing.connection_server import run_asks
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.workflows import make_settings

from .conftest import NOW, World, calls_of
from .test_chat_cards import Chat, chat_of, linear, routine

SETTINGS = make_settings()


async def _pick(
    world: World, kind: AdminKind, who: Actor, by: Actor | None = None
) -> Done | Refused:
    async with world.deps.sessions.begin() as session:
        return await messages.pick(
            session, SETTINGS, by or world.admin, kind, who.person.account_id
        )


async def _turn(
    world: World, who: Actor, kind: Kind, *, on: bool, settings: Settings = SETTINGS
) -> Done | Refused:
    async with world.deps.sessions.begin() as session:
        return await messages.turn(session, settings, who, kind, on=on)


async def _sent(chat: Chat) -> list[str]:
    """Who the next round tells of a new task with no owner."""
    chat.sent.clear()
    async with chat.world.deps.sessions() as session:
        found = await store.list_connections(session, tenant_id=chat.world.tenant_id)
    await routine(chat.world, None, found[0].id if found else await linear(chat.world))
    await chat.round()
    return sorted(user for user, _ in chat.sent)


async def test_a_task_with_no_owner_goes_only_to_the_admins_picked_for_it(world: World) -> None:
    chat = await chat_of(world)
    assert await _sent(chat) == [], "nobody is picked"
    await _pick(world, "publish", world.admin)
    await _pick(world, "ownerless", world.other_admin)
    assert await chat.round(NOW + timedelta(days=8)) == 0, "what came up before is never sent"

    assert await _sent(chat) == ["u1"]
    [(_, card)] = chat.sent
    assert card.headline == "🔐 Weekly report cannot use Linear"
    assert [b.label for b in card.buttons] == ["Stop these"]
    stop = chat_cards.parse_custom_id(card.buttons[0].custom_id or "")
    assert stop == (world.tenant_id, "stop-ownerless")


async def test_a_publish_request_goes_to_the_admins_picked_and_never_to_the_person_it_is_from(
    world: World,
) -> None:
    await chat_of(world)
    assert isinstance(await _pick(world, "publish", world.admin), Done)
    later = datetime.now(UTC) + timedelta(days=1)
    mine = world.admin.person.account_id
    async with world.deps.sessions() as session:
        told = await messages.admins_to_tell(
            session, SETTINGS, world.tenant_id, "publish", raised=later
        )
        own = await messages.admins_to_tell(
            session, SETTINGS, world.tenant_id, "publish", raised=later, leaving=mine
        )
        other = await messages.admins_to_tell(
            session, SETTINGS, world.tenant_id, "ownerless", raised=later
        )
    assert told == [messages.Recipient(mine, "u0")], "the admin picked for it"
    assert own == [], "not the person who asked"
    assert other == [], "picked for one kind is not picked for another"
    assert messages.LABELS["publish"] == "Publish requests"


async def test_an_admin_who_left_the_workspace_gets_nothing(world: World) -> None:
    chat = await chat_of(world)
    await _pick(world, "ownerless", world.other_admin)
    async with world.deps.sessions.begin() as session:
        await replace_members(
            session, tenant_id=world.tenant_id, members={"u0": True}, workspace_name="W", now=NOW
        )
    assert await _sent(chat) == []
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.admin)
        found = await messages.addable(session, world.admin, "ownerless", query="", limit=9)
    assert shown is not None and shown.who is not None and shown.who[0].people == []
    assert world.other_admin.person.account_id not in {account_id for account_id, _ in found}


async def test_a_persons_own_off_beats_being_picked_also_after_being_picked_again(
    world: World,
) -> None:
    chat = await chat_of(world)
    await _pick(world, "ownerless", world.admin)
    await _turn(world, world.admin, "ownerless", on=False)
    assert await _sent(chat) == []

    again = await _pick(world, "ownerless", world.admin, by=world.other_admin)
    assert isinstance(again, Done) and "turned these off" in again.text
    assert await _sent(chat) == []

    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.other_admin)
    assert shown is not None and shown.who is not None
    assert [(p.account_id, p.off) for p in shown.who[0].people] == [
        (world.admin.person.account_id, True)
    ], "an admin sees that they turned it off"

    await _turn(world, world.admin, "ownerless", on=True)
    assert await _sent(chat) == ["u0"]


async def test_a_member_who_turns_an_admin_kind_on_is_told_that_only_admins_get_it(
    world: World,
) -> None:
    assert await _turn(world, world.member, "ownerless", on=True) == Refused(messages.ADMIN_ONLY)
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.member)
    assert shown is not None and not any(m.on for m in shown.mine if m.kind == "ownerless")


async def test_an_admin_who_cannot_be_messaged_cannot_turn_an_admin_kind_on(world: World) -> None:
    await chat_of(world)
    none = SETTINGS.model_copy(
        update={"direct_message_policies": {world.tenant_id: DirectMessagePolicy(mode="disabled")}}
    )
    refused = await _turn(world, world.admin, "ownerless", on=True, settings=none)
    assert isinstance(refused, Refused) and "cannot get private messages" in refused.text
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.admin)
    assert shown is not None and not any(m.on for m in shown.mine if m.kind == "ownerless")

    off = await _turn(world, world.admin, "ownerless", on=False, settings=none)
    assert isinstance(off, Done), "off is always theirs"
    assert isinstance(await _turn(world, world.admin, "ownerless", on=True), Done)


async def test_someone_who_is_no_admin_any_more_gets_nothing(world: World) -> None:
    chat = await chat_of(world)
    await _pick(world, "ownerless", world.other_admin)
    async with world.deps.sessions.begin() as session:
        await set_role(session, world.other_admin.person.account_id, Role.USER)
    assert await _sent(chat) == []


async def test_an_admin_changes_nothing_in_another_workspace(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        other = await make_tenant(session)
        theirs = (await make_account(session, tenant=other)).id
        await message_choices.change(
            session, tenant_id=other.id, account_id=theirs, kind="ownerless", picked=True
        )
        await messages.drop(session, world.admin, "ownerless", theirs)
        await messages.stop(session, world.tenant_id, theirs, "ownerless")
        [kept] = await message_choices.of_kind(session, tenant_id=other.id, kind="ownerless")
    assert (kept.account_id, kept.off) == (theirs, False)


async def test_a_member_cannot_pick_and_only_an_admin_can_be_picked(world: World) -> None:
    await chat_of(world)
    assert await _pick(world, "ownerless", world.member, by=world.member) == Refused(ADMIN_ONLY)
    refused = await _pick(world, "ownerless", world.other_member)
    assert isinstance(refused, Refused) and "not an admin" in refused.text
    async with world.deps.sessions.begin() as session:
        assert await messages.drop(
            session, world.member, "ownerless", world.admin.person.account_id
        ) == Refused(ADMIN_ONLY)


async def test_stop_these_turns_the_kind_off_for_the_presser_only(world: World) -> None:
    chat = await chat_of(world)
    await _pick(world, "ownerless", world.admin)
    await _pick(world, "ownerless", world.other_admin)
    assert await _sent(chat) == ["u0", "u1"]
    stop = chat.sent[0][1].buttons[-1].custom_id or ""

    pressed = await chat_cards.press(calls_of(world), SETTINGS, world.admin, stop)
    assert pressed == Refused(messages.stopped(web=False), notice=True)
    assert await chat_cards.press(calls_of(world), SETTINGS, world.admin, stop) == pressed
    assert pressed.text == ("You won't get these any more. To turn them on again, ask Daimon."), (
        "no web app, so no web app named"
    )
    assert await _sent(chat) == ["u1"], "the other admin still gets it"
    async with world.deps.sessions() as session:
        mine = await messages.overview(session, world.admin)
    assert mine is not None
    assert {m.kind: m.on for m in mine.mine} == {
        "ownerless": False, "publish": False, "routines": True,
    }  # fmt: skip


async def test_your_routines_off_sends_nothing_and_stop_these_turns_it_off(world: World) -> None:
    chat, conn = await chat_of(world), await linear(world)
    first = await routine(world, world.member, conn)
    _, _, stop = await chat.ids()
    assert (await chat_cards.press(calls_of(world), None, world.member, stop)) == Refused(
        messages.stopped(web=False), notice=True
    )

    await routine(world, world.member, conn)
    assert await chat.round() == 0
    async with world.deps.sessions() as session:
        [ask] = await run_asks(session, kind="routine", place_id=first)
    assert ask.state == "pending", "it still lacks the yes"
