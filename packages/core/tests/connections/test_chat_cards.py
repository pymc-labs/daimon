"""Connection requests reach the admins by private message and the requester hears the answer."""

from __future__ import annotations

import dataclasses
import uuid
from datetime import datetime, timedelta

from daimon.core import stores
from daimon.core._models import ConnectionRequest, PlatformPrincipal
from daimon.core.connections import chat_cards, inbox, requests
from daimon.core.connections.model import ADMIN_ONLY, Actor, Decided, Done, Refused, Waiting
from daimon.core.connections.presser import Presser
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connection_moves
from daimon.core.stores import connection_requests as queue
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import Audience, ConnectionToolRow, Level, ToolKind
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.identity import find_platform_principal, mark_principal_foreign
from daimon.core.web_links import TenantLinks
from daimon.testing.shared_connections import moved_row
from daimon.testing.workflows import make_settings
from sqlalchemy import update

from .conftest import NOW, World


class _Chat:
    def __init__(self, world: World) -> None:
        self.world = world
        self.sent: list[tuple[str, PostedCard]] = []
        self.broken = False
        self.down = False
        self.requester_down = False

    async def _send(self, _: uuid.UUID, user: str, card: PostedCard) -> object:
        if self.down and (user != "u2" or self.requester_down):
            raise RuntimeError("the chat is down")
        self.sent.append((user, card))
        return object()

    async def _links(self, *_: object) -> TenantLinks | None:
        if self.broken:
            self.broken = False
            raise RuntimeError("the web links failed")
        return None

    async def round(self, now: datetime = NOW) -> int:
        return await chat_cards.follow_connection_requests(
            self.world.deps,
            make_settings(),
            platform="discord",
            send=self._send,
            links=self._links,
            now=now,
        )


async def _chat(world: World) -> _Chat:
    """Every person linked on Discord, the admins holding the role, connections on."""
    async with world.deps.sessions.begin() as session:
        await set_dm_enabled(session, tenant_id=world.tenant_id, enabled=True)
        for actor in (world.admin, world.other_admin, world.member, world.other_member):
            person = actor.person
            session.add(
                PlatformPrincipal(
                    tenant_id=person.tenant_id,
                    platform="discord",
                    external_id=person.platform_user_id,
                    account_id=person.account_id,
                )
            )
    await _admins(world, Role.ADMIN)
    await _connections(world, "on")
    return _Chat(world)


async def _admins(world: World, role: Role) -> None:
    async with world.deps.sessions.begin() as session:
        for actor in (world.admin, world.other_admin):
            await set_role(session, actor.person.account_id, role)


async def _connections(world: World, value: str) -> None:
    async with world.deps.sessions.begin() as session:
        await set_feature_value(
            session,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="connections",
            value=value,
            set_by=None,
            surface="chat",
        )


async def _share_request(world: World) -> uuid.UUID:
    added = await requests.add(
        world.deps, world.member, name="Docs", url="https://docs.example.com/mcp", sign_in="none"
    )
    assert isinstance(added, Done) and added.connection is not None
    asked = await requests.share(world.deps, world.member, added.connection.id, audience="everyone")
    assert isinstance(asked, Waiting)
    return asked.request.id


async def test_a_new_request_sends_each_admin_one_card_and_is_not_sent_again(world: World) -> None:
    chat = await _chat(world)
    request_id = await _share_request(world)

    assert await chat.round() == 2
    assert sorted(user for user, _ in chat.sent) == ["u0", "u1"], "each admin, not the asker"
    card = chat.sent[0][1]
    assert [b.label for b in card.buttons] == ["Decline", "Approve"]
    assert all(str(request_id) in (b.custom_id or "") for b in card.buttons)

    assert await chat.round() == 0
    assert len(chat.sent) == 2


async def test_the_press_of_a_guest_of_another_workspace_decides_nothing(world: World) -> None:
    """Whatever the chat app calls them, a guest is no admin here; the same press by an admin
    who is at home decides."""
    await _chat(world)
    request_id = await _share_request(world)
    person = world.admin.person
    async with world.deps.sessions.begin() as session:
        principal = await find_platform_principal(
            session, tenant_id=person.tenant_id, platform="discord", external_id="u0"
        )
        assert principal is not None
        await mark_principal_foreign(session, principal_id=principal.id, home_id="other-workspace")
    approve = f"cnr:{request_id}:approve"

    def pressed(user: str) -> Presser:
        return Presser(person.tenant_id, "discord", user, "123", admin=True)

    guest = await chat_cards.press(world.deps, make_settings(), pressed("u0"), approve)
    assert guest == Refused(ADMIN_ONLY), "a guest"
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, request_id)
    assert entry is not None and entry.request.state == "open"

    home = await chat_cards.press(world.deps, make_settings(), pressed("u1"), approve)
    assert isinstance(home, PostedCard) and "Approved by" in home.facts[-1]


async def test_a_server_nobody_can_decide_about_asks_who_may_use_it(world: World) -> None:
    """The move opened the request, so the card names the agents and one press shares it."""
    chat = await _chat(world)
    request_id = await _share_request(world)
    async with world.deps.sessions.begin() as session:
        request = await session.get_one(ConnectionRequest, request_id)
        request.payload, request.requested_by = {"moved": True}, None
        for agent in ("helper", "reader"):
            row = moved_row(
                tenant_id=world.tenant_id,
                agent_id=f"agent_{agent}",
                agent_name=agent,
                name="docs",
                connection_id=request.connection_id,
            )
            await connection_moves.save(session, row)

    assert await chat.round() == 4, "each admin, the question and the list of what moved"
    asked = "helper and reader used Docs. Who may use it?"
    [card, _] = [card for _, card in chat.sent if card.headline == asked]
    assert card.buttons[-1].label == "Everyone here"
    assert chat_cards.parse_custom_id(card.buttons[-1].custom_id or "") == (request_id, "approve")

    said = await chat_cards.press(
        world.deps, make_settings(), world.admin, card.buttons[-2].custom_id or ""
    )
    assert card.buttons[-2].label == "Not now" and isinstance(said, PostedCard)
    assert said.facts[-1] == "Nobody can use it until an admin shares it."


async def test_a_failed_round_is_tried_again(world: World) -> None:
    chat = await _chat(world)
    await _share_request(world)
    chat.broken = True

    assert await chat.round() == 0 and not chat.sent
    assert await chat.round() == 2, "the request got its claim back"


async def test_a_card_claimed_before_the_process_ended_is_sent_after_a_while_and_only_once(
    world: World,
) -> None:
    chat = await _chat(world)
    await _share_request(world)
    async with world.deps.sessions.begin() as session:
        claimed = await queue.claim_uncarded(session, platform="discord", now=NOW)
    assert len(claimed) == 1, "claimed, and the process ended before it sent"

    assert await chat.round(NOW + stores.CLAIM_LAPSES - timedelta(seconds=1)) == 0, "not yet"
    assert await chat.round(NOW + stores.CLAIM_LAPSES) == 2
    assert len(chat.sent) == 2
    assert await chat.round(NOW + 3 * stores.CLAIM_LAPSES) == 0, "sent, so never again"
    assert len(chat.sent) == 2


async def test_a_decision_tells_the_requester_once(world: World) -> None:
    chat = await _chat(world)
    request_id = await _share_request(world)
    await chat.round()
    chat.sent.clear()

    decided = await requests.decide(
        world.deps, world.admin, request_id, approve=True, skills="review"
    )
    assert isinstance(decided, Decided)

    assert await chat.round() == 1
    [(user, card)] = chat.sent
    assert user == "u2" and card.headline == "✅ Your request to share Docs was approved."
    assert await chat.round() == 0


async def test_the_card_of_an_operators_server_never_shows_its_address(world: World) -> None:
    request_id = await _share_request(world)
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, request_id)
    assert entry is not None and entry.connection is not None
    conn = entry.connection.model_copy(
        update={"signed_server": "records", "url": "https://records.example.com/mcp?key=secret"}
    )

    [card] = chat_cards.request_cards(
        dataclasses.replace(entry, connection=conn), asker=None, who=None, owner=None, web=None
    )

    assert "Server: records" in card.facts
    assert not any("secret" in fact or "example.com" in fact for fact in card.facts)


def _tool(name: str, level: Level = "ask", kind: ToolKind = "read") -> ConnectionToolRow:
    return ConnectionToolRow(
        tenant_id=uuid.uuid4(), connection_id=uuid.uuid4(), name=name, digest=name, kind=kind,
        level=level, snapshot={}, reviewed_by=None, reviewed_at=None, noted_at=NOW,
    )  # fmt: skip


async def _asked_with(world: World, tools: list[ConnectionToolRow]) -> inbox.Asked:
    request_id = await _share_request(world)
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, request_id)
    assert entry is not None
    return dataclasses.replace(entry, tools=tuple(tools))


def _card_text(card: PostedCard) -> str:
    return "\n".join(card.facts)


async def test_a_card_cuts_a_list_too_long_to_send_and_says_how_many_are_left(
    world: World,
) -> None:
    long = [_tool(f"read_item_{i:03d}_" + "x" * 20) for i in range(60)]
    entry = await _asked_with(world, long)

    [card] = chat_cards.request_cards(entry, asker=None, who=None, owner=None, web=None)

    shown = _card_text(card)
    assert sum(map(len, card.facts)) < 4000 and "…" not in shown
    left = 60 - shown.count("read_item_")
    assert left > 0 and f"And {left} more tools." in card.facts
    assert [b.label for b in card.buttons] == ["Decline", "Approve"], (
        "none of them gets full access"
    )


async def test_a_card_that_cannot_show_a_tool_with_full_access_offers_approval_only_on_the_web(
    world: World,
) -> None:
    safe = [_tool(f"read_item_{i:03d}_" + "x" * 20, "ask") for i in range(60)]
    full = [_tool(f"write_item_{i:03d}_" + "x" * 20, "full", "change") for i in range(60)]
    entry = await _asked_with(world, [*safe, *full])
    web = TenantLinks(
        base="https://app.example.com",
        tenant_id=world.tenant_id,
        modules=frozenset({"integrations"}),
        admin=True,
    )

    [card] = chat_cards.request_cards(entry, asker=None, who=None, owner=None, web=web)

    assert chat_cards.CANNOT_SHOW_ALL in card.facts
    assert [b.label for b in card.buttons] == ["Open in web", "Decline"], "no Approve"

    cards = chat_cards.request_cards(entry, asker=None, who=None, owner=None, web=None)

    assert len(cards) > 1 and all(len(_card_text(c)) < 4000 for c in cards)
    assert [b.label for c in cards for b in c.buttons] == ["Decline", "Approve"]
    assert cards[-1].buttons and not any(c.buttons for c in cards[:-1]), "on the last"
    every = "\n".join(map(_card_text, cards))
    assert all(tool.name in every for tool in [*safe, *full]), "all of them are shown"
    assert "more tool" not in every


async def test_with_no_admin_to_reach_the_request_waits_and_its_requester_is_told_once(
    world: World,
) -> None:
    chat = await _chat(world)
    await _admins(world, Role.USER)
    await _share_request(world)

    assert await chat.round() == 0 and await chat.round() == 0
    [(user, card)] = chat.sent
    assert user == "u2", "the requester"
    assert card.headline == "🔐 No admin can get your request about Docs by private message."
    assert card.facts == ("Ask an admin to ask Daimon for the open connection requests.",)

    chat.sent.clear()
    await _admins(world, Role.ADMIN)
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 2, "the card was not marked sent"
    assert sorted(user for user, _ in chat.sent) == ["u0", "u1"]


async def test_cards_that_fail_to_send_tell_the_requester_only_after_an_hour(
    world: World,
) -> None:
    chat = await _chat(world)
    request_id = await _share_request(world)
    async with world.deps.sessions.begin() as session:
        await session.execute(
            update(ConnectionRequest)
            .where(ConnectionRequest.id == request_id)
            .values(created_at=NOW)
        )
    chat.down = True
    assert await chat.round() == 0
    chat.down = False
    assert not chat.sent, "nobody is told while the cards are tried again"

    chat.down = True
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 0
    chat.down = False
    assert not chat.sent

    chat.down = chat.requester_down = True
    assert await chat.round(NOW + chat_cards.TELL_AFTER) == 0
    assert not chat.sent, "the requester's card failed"
    chat.requester_down = False
    assert await chat.round(NOW + 2 * chat_cards.TELL_AFTER) == 0
    chat.down = False
    [(user, card)] = chat.sent
    assert user == "u2" and card.headline.startswith("🔐 No admin can get your request")


async def test_a_card_and_an_answer_held_while_connections_are_off_go_out_when_on(
    world: World,
) -> None:
    chat = await _chat(world)
    request_id = await _share_request(world)
    await _connections(world, "off")
    assert await chat.round() == 0
    await _connections(world, "on")
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 2, "the card kept its claim"

    await _connections(world, "off")
    decided = await requests.decide(world.deps, world.admin, request_id, approve=True)
    assert isinstance(decided, Decided)
    assert await chat.round(NOW + chat_cards.RETRY_AFTER) == 0
    await _connections(world, "on")
    assert await chat.round(NOW + 2 * chat_cards.RETRY_AFTER) == 1, "so did the answer"


async def test_the_person_a_share_names_is_told_once_and_nobody_else(world: World) -> None:
    chat = await _chat(world)
    added = await requests.add(
        world.deps,
        world.other_member,
        name="Docs",
        url="https://docs.example.com/mcp",
        sign_in="none",
    )
    assert isinstance(added, Done) and added.connection is not None
    conn = added.connection.id
    each: tuple[tuple[Audience, Actor | None], ...] = (
        ("everyone", None),
        ("person", world.admin),
        ("person", world.member),
    )
    for audience, person in each:
        shared = await requests.share(
            world.deps, world.admin, conn, audience=audience,
            person_id=person and person.person.account_id,
        )  # fmt: skip
        assert isinstance(shared, Done)

    assert await chat.round() == 1 and await chat.round() == 0
    [(user, card)] = chat.sent
    assert user == "u2", "only the member it names; not everyone, not the admin who shared"
    assert card == chat_cards.shared_card("Docs", agent=False, address=None)
    assert card.headline == "🔗 The connection Docs is shared with you."
    assert chat_cards.shared_card(
        "Docs", agent=True, address="https://h.example.com/mcp"
    ).facts == (
        "Use it from your coding tool.",
        "Address to add to it: https://h.example.com/mcp",
    )
    for agent, facts in ((False, ("Ask an agent here to use it.",)), (True, ())):
        there = chat_cards.shared_card("Docs", agent=agent, address=None, platform="teams")
        assert there.facts == facts, "Teams has no sign-in for coding tools"
