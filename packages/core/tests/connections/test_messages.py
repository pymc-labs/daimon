"""Who gets the private messages of Connections: nobody until an admin picks, and anyone can stop."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from daimon.core._models import ConnectionRequest
from daimon.core.config import DirectMessagePolicy, Settings
from daimon.core.connections import chat_cards, messages, requests
from daimon.core.connections.messages import AdminKind, Kind
from daimon.core.connections.model import ADMIN_ONLY, Actor, Decided, Done, Refused
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import message_choices
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.workspace_members import replace_members
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.workflows import make_settings

from .conftest import NOW, World
from .test_chat_cards import _chat, _connections, _share_request
from .test_run_cards import _ask, _routine, _state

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


async def _tools_waiting(world: World) -> None:
    from daimon.core.connections import review

    added = await requests.add(
        world.deps, world.admin, name="Wiki", url="https://wiki.example.com/mcp", sign_in="none"
    )
    assert isinstance(added, Done) and added.connection is not None
    named = world.member.person.account_id
    shared = await requests.share(
        world.deps, world.admin, added.connection.id, audience="person", person_id=named
    )
    assert isinstance(shared, Done)
    async with world.deps.sessions.begin() as session:
        await review.note_listing(session, added.connection, [{"name": "look"}])


async def test_only_the_picked_admins_get_only_the_kind_they_are_picked_for(world: World) -> None:
    chat = await _chat(world)
    assert isinstance(await _pick(world, "share", world.admin), Done)
    assert isinstance(await _pick(world, "review", world.other_admin), Done)
    await _share_request(world)
    await _tools_waiting(world)

    assert await chat.round() == 2
    got = sorted((user, card.headline) for user, card in chat.sent)
    assert got == [("u0", "🔐 Share a connection"), ("u1", "🔐 Review new tools")]
    assert all(card.buttons[-1].label == "Stop these" for _, card in chat.sent)


async def test_a_publish_request_goes_to_the_admins_picked_and_never_to_the_person_it_is_from(
    world: World,
) -> None:
    await _chat(world)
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
            session, SETTINGS, world.tenant_id, "share", raised=later
        )
    assert told == [messages.Recipient(mine, "u0")], "the admin picked for it"
    assert own == [], "not the person who asked"
    assert other == [], "picked for one kind is not picked for another"
    assert messages.LABELS["publish"] == "Publish requests"


async def test_a_request_made_while_nobody_is_picked_is_never_sent_later(world: World) -> None:
    """Not before the first round, nor after one, nor once connections are on again."""
    chat = await _chat(world)
    request_id = await _share_request(world)
    await _pick(world, "share", world.admin)
    await _connections(world, "off")
    assert await chat.round() == 0, "held back while connections are off"
    await _connections(world, "on")

    assert await chat.round(NOW + timedelta(days=8)) == 0 and not chat.sent
    async with world.deps.sessions() as session:
        assert len(await queue.list_open(session, tenant_id=world.tenant_id)) == 1

    async with world.deps.sessions.begin() as session:
        asked = await session.get_one(ConnectionRequest, request_id)
        await queue.open_request(
            session, tenant_id=world.tenant_id, kind="share", connection_id=asked.connection_id,
            share_id=asked.share_id, payload={"more": True}, requested_by=asked.requested_by,
        )  # fmt: skip
    assert await chat.round(NOW + timedelta(days=8)) == 1, "what changed since the pick is new"


async def test_a_picked_admins_card_that_fails_or_waits_is_tried_again_and_sent_once(
    world: World,
) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.admin)
    await _share_request(world)
    chat.failing = True
    assert await chat.round() == 0
    chat.failing = False
    await _connections(world, "off")
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 0
    await _connections(world, "on")

    later = NOW + 2 * chat_cards.RETRY_AFTER
    assert [await chat.round(later), await chat.round(later + timedelta(hours=1))] == [1, 0]
    assert [user for user, _ in chat.sent] == ["u0"]


async def test_what_cannot_go_out_is_not_tried_for_ever(world: World) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.admin)
    request_id = await _share_request(world)
    await _connections(world, "off")
    assert await chat.round() == 0
    async with world.deps.sessions.begin() as session:
        asked = await session.get_one(ConnectionRequest, request_id)
        asked.created_at -= queue.TELL_FOR
    await _connections(world, "on")

    assert await chat.round(NOW + timedelta(days=8)) == 0 and not chat.sent


async def test_an_admin_who_left_the_workspace_gets_nothing(world: World) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.other_admin)
    async with world.deps.sessions.begin() as session:
        await replace_members(
            session, tenant_id=world.tenant_id, members={"u0": True}, workspace_name="W", now=NOW
        )
    await _share_request(world)

    assert await chat.round() == 0 and not chat.sent
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.admin)
        found = await messages.addable(session, world.admin, "share", query="", limit=9)
    assert shown is not None and shown.who is not None and shown.who[0].people == []
    assert world.other_admin.person.account_id not in {account_id for account_id, _ in found}


async def test_a_persons_own_off_beats_being_picked_also_after_being_picked_again(
    world: World,
) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.admin)
    await _turn(world, world.admin, "share", on=False)
    await _share_request(world)
    assert await chat.round() == 0 and not chat.sent

    again = await _pick(world, "share", world.admin, by=world.other_admin)
    assert isinstance(again, Done) and "turned these off" in again.text
    await _share_request(world)
    assert await chat.round() == 0 and not chat.sent

    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.other_admin)
    assert shown is not None and shown.who is not None
    assert [(p.account_id, p.off) for p in shown.who[0].people] == [
        (world.admin.person.account_id, True)
    ], "an admin sees that they turned it off"

    await _turn(world, world.admin, "share", on=True)
    await _share_request(world)
    assert await chat.round() == 1


async def test_a_member_who_turns_an_admin_kind_on_is_told_that_only_admins_get_it(
    world: World,
) -> None:
    assert await _turn(world, world.member, "share", on=True) == Refused(messages.ADMIN_ONLY)
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.member)
    assert shown is not None and not any(m.on for m in shown.mine if m.kind == "share")


async def test_an_admin_who_cannot_be_messaged_cannot_turn_an_admin_kind_on(world: World) -> None:
    await _chat(world)
    none = SETTINGS.model_copy(
        update={"direct_message_policies": {world.tenant_id: DirectMessagePolicy(mode="disabled")}}
    )
    refused = await _turn(world, world.admin, "share", on=True, settings=none)
    assert isinstance(refused, Refused) and "cannot get private messages" in refused.text
    async with world.deps.sessions() as session:
        shown = await messages.overview(session, world.admin)
    assert shown is not None and not any(m.on for m in shown.mine if m.kind == "share")

    off = await _turn(world, world.admin, "share", on=False, settings=none)
    assert isinstance(off, Done), "off is always theirs"
    assert isinstance(await _turn(world, world.admin, "share", on=True), Done)


async def test_someone_who_is_no_admin_any_more_gets_nothing(world: World) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.other_admin)
    async with world.deps.sessions.begin() as session:
        await set_role(session, world.other_admin.person.account_id, Role.USER)
    await _share_request(world)

    assert await chat.round() == 0 and not chat.sent


async def test_an_admin_changes_nothing_in_another_workspace(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        other = await make_tenant(session)
        theirs = (await make_account(session, tenant=other)).id
        await message_choices.change(
            session, tenant_id=other.id, account_id=theirs, kind="share", picked=True
        )
        await messages.drop(session, world.admin, "share", theirs)
        await messages.stop(session, world.tenant_id, theirs, "share")
        [kept] = await message_choices.of_kind(session, tenant_id=other.id, kind="share")
    assert (kept.account_id, kept.off) == (theirs, False)


async def test_a_member_cannot_pick_and_only_an_admin_can_be_picked(world: World) -> None:
    await _chat(world)
    assert await _pick(world, "share", world.member, by=world.member) == Refused(ADMIN_ONLY)
    refused = await _pick(world, "share", world.other_member)
    assert isinstance(refused, Refused) and "not an admin" in refused.text
    async with world.deps.sessions.begin() as session:
        assert await messages.drop(
            session, world.member, "share", world.admin.person.account_id
        ) == Refused(ADMIN_ONLY)


async def test_stop_these_turns_the_kind_off_for_the_presser_only(world: World) -> None:
    chat = await _chat(world)
    await _pick(world, "share", world.admin)
    await _pick(world, "share", world.other_admin)
    request_id = await _share_request(world)
    await chat.round()
    stop = next(
        b.custom_id or ""
        for u, c in chat.sent
        if u == "u0"
        for b in c.buttons
        if b.label == "Stop these"
    )

    pressed = await chat_cards.press(world.deps, make_settings(), world.admin, stop)
    assert pressed == Refused(messages.stopped(web=False)), "the same on a second press"
    assert await chat_cards.press(world.deps, make_settings(), world.admin, stop) == pressed
    assert isinstance(pressed, Refused) and pressed.notice
    assert pressed.text == ("You won't get these any more. To turn them on again, ask Daimon."), (
        "no web app, so no web app named"
    )

    await _share_request(world)
    chat.sent.clear()
    await chat.round()
    assert [u for u, _ in chat.sent] == ["u1"], "the other admin still gets it"
    decided = await chat_cards.press(
        world.deps, make_settings(), world.other_admin, f"cnr:{request_id}:approve"
    )
    assert not isinstance(decided, Refused), "the card still decides"
    async with world.deps.sessions() as session:
        mine = await messages.overview(session, world.admin)
    assert mine is not None
    assert {m.kind: m.on for m in mine.mine} == {
        "share": False, "review": False, "ownerless": False, "publish": False, "answers": True,
        "routines": True,
    }  # fmt: skip


async def test_answers_off_sends_nothing_and_the_request_is_still_listed(world: World) -> None:
    chat = await _chat(world)
    await _turn(world, world.member, "answers", on=False)
    request_id = await _share_request(world)
    other = await requests.add(
        world.deps,
        world.other_member,
        name="Wiki",
        url="https://wiki.example.com/mcp",
        sign_in="none",
    )
    assert isinstance(other, Done) and other.connection is not None
    asked = await requests.share(
        world.deps, world.other_member, other.connection.id, audience="everyone"
    )
    assert not isinstance(asked, Refused)
    for decided in (request_id, asked.request.id):
        assert isinstance(
            await requests.decide(world.deps, world.admin, decided, approve=False), Decided
        )

    assert await chat.round() == 1, "the one whose answers are on"
    assert [user for user, _ in chat.sent] == ["u3"]
    async with world.deps.sessions() as session:
        assert not await queue.claim_untold(
            session, platform="discord", now=NOW + timedelta(days=1)
        )


async def test_your_routines_off_sends_nothing_and_stop_these_turns_it_off(world: World) -> None:
    chat = await _chat(world)
    await _routine(world, world.member)
    assert await chat.round() == 1
    stop = chat.sent[0][1].buttons[-1].custom_id or ""
    assert (await chat_cards.press(world.deps, None, world.member, stop)) == Refused(
        messages.stopped(web=False), notice=True
    )

    place = await _routine(world, world.member)
    chat.sent.clear()
    assert await chat.round() == 0 and not chat.sent
    assert (await _ask(world, place)).state == "pending", "it still lacks the yes"


async def test_a_task_with_no_owner_goes_to_the_admins_picked_for_it(world: World) -> None:
    chat = await _chat(world)
    place = await _routine(world, world.member)
    await chat.round()
    chat.sent.clear()
    await _pick(world, "ownerless", world.other_admin)
    await _state(world, place, "failed", owner=None)

    assert await chat.round() == 1
    [(user, card)] = chat.sent
    assert user == "u1" and card.headline == "🔐 Weekly report cannot use Linear any more"
    assert [b.label for b in card.buttons] == ["Stop these"]
    stop = chat_cards.parse_custom_id(card.buttons[0].custom_id or "")
    assert stop == (world.tenant_id, "stop-ownerless")
    async with world.deps.sessions() as session:
        assert await queue.tenant_of(session, world.tenant_id) == world.tenant_id, (
            "found by the workspace, so it works once the task is deleted"
        )
