"""Connection requests reach the admins by private message and the requester hears the answer."""

from __future__ import annotations

import dataclasses
import uuid
from datetime import datetime

import pytest
from daimon.core._models import ConnectionRequest, PlatformPrincipal
from daimon.core.connections import chat_cards, inbox, requests, review
from daimon.core.connections.model import Decided, Done, Waiting
from daimon.core.posted_controls import PostedCard
from daimon.core.stores import connections as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import ToolNote
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import CredentialRequestRow, FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.web_links import TenantLinks
from daimon.testing.workflows import make_settings
from sqlalchemy import update

from .conftest import NOW, World


class _Chat:
    def __init__(self, world: World) -> None:
        self.world = world
        self.sent: list[tuple[str, PostedCard]] = []
        self.under: list[tuple[str, PostedCard]] = []
        self.thread_gone = False
        self.broken = False
        self.down = False
        self.requester_down = False

    async def _send(self, _: uuid.UUID, user: str, card: PostedCard) -> object:
        if self.down and (user != "u2" or self.requester_down):
            raise RuntimeError("the chat is down")
        self.sent.append((user, card))
        return object()

    async def _under(self, form: CredentialRequestRow, card: PostedCard) -> object | None:
        if self.thread_gone:
            raise RuntimeError("the thread is gone")
        self.under.append((form.token, card))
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
            under=self._under,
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
    assert [b.label for b in card.buttons] == [
        "Decline",
        "Approve, skills: wait for review",
        "Approve, skills: flow freely",
    ]
    assert all(str(request_id) in (b.custom_id or "") for b in card.buttons)

    assert await chat.round() == 0
    assert len(chat.sent) == 2


async def test_a_failed_round_is_tried_again(world: World) -> None:
    chat = await _chat(world)
    await _share_request(world)
    chat.broken = True

    assert await chat.round() == 0 and not chat.sent
    assert await chat.round() == 2, "the request got its claim back"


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

    card = chat_cards.request_card(
        dataclasses.replace(entry, connection=conn), asker=None, who=None, owner=None, web=None
    )

    assert "Server: records" in card.facts
    assert not any("secret" in fact or "example.com" in fact for fact in card.facts)


async def test_a_card_cuts_a_list_too_long_to_send(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    request_id = await _share_request(world)
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, request_id)
    assert entry is not None
    entry = dataclasses.replace(entry, request=entry.request.model_copy(update={"kind": "tools"}))
    monkeypatch.setattr(inbox, "detail", lambda *_, **__: "search (read), " * 400)

    card = chat_cards.request_card(entry, asker=None, who=None, owner=None, web=None)

    assert sum(map(len, card.facts)) < 4000 and card.facts[-1].endswith("…")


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
    for audience, person in (("everyone", None), ("person", world.admin), ("person", world.member)):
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


@pytest.mark.parametrize("thread_gone", [False, True])
async def test_an_admin_who_connected_it_approves_the_tools_under_their_card(
    world: World, thread_gone: bool
) -> None:
    chat = await _chat(world)
    chat.thread_gone = thread_gone
    added = await requests.add(
        world.deps, world.admin, name="Docs", url="https://docs.example.com/mcp", sign_in="none"
    )
    assert isinstance(added, Done) and added.connection is not None
    conn, person = added.connection, world.admin.person
    async with world.deps.sessions.begin() as session:
        form = await create_credential_request(
            session, token="form", kind="connect", tenant_id=world.tenant_id,
            agent_id=uuid.uuid4(), account_id=person.account_id, target=conn.name,
            mcp_server_url=conn.url, connection_id=conn.id, platform="discord",
            requester_platform_user_id=person.platform_user_id, channel_id="c-1",
            expires_at=NOW, idempotency_key=uuid.uuid4(),
            target_ma_agent_id=None, target_name=None, requested_work=None,
        )  # fmt: skip
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("find", "d1", "read", {})],
        )  # fmt: skip
        assert await review.ask_admins(session, conn, form_id=form.token)
    await chat.round()
    assert [token for token, _ in chat.under] == ([] if thread_gone else ["form"])
    assert sorted(user for user, _ in chat.sent) == (["u0", "u1"] if thread_gone else [])
    assert await chat.round() == 0
