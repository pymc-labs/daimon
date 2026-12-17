"""Connection requests reach the admins by private message and the requester hears the answer."""

from __future__ import annotations

import dataclasses
import uuid

from daimon.core._models import PlatformPrincipal
from daimon.core.connections import chat_cards, inbox, requests
from daimon.core.connections.model import Decided, Done, Waiting
from daimon.core.posted_controls import PostedCard
from daimon.core.stores.accounts import set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.web_links import TenantLinks
from daimon.testing.workflows import make_settings

from .conftest import NOW, World


class _Chat:
    def __init__(self, world: World) -> None:
        self.world = world
        self.sent: list[tuple[str, PostedCard]] = []
        self.broken = False

    async def _send(self, _: uuid.UUID, user: str, card: PostedCard) -> object:
        self.sent.append((user, card))
        return object()

    async def _links(self, *_: object) -> TenantLinks | None:
        if self.broken:
            self.broken = False
            raise RuntimeError("the web links failed")
        return None

    async def round(self) -> int:
        return await chat_cards.follow_connection_requests(
            self.world.deps.sessions,
            make_settings(),
            platform="discord",
            send=self._send,
            links=self._links,
            now=NOW,
        )


async def _chat(world: World) -> _Chat:
    """Every person linked on Discord, the admins holding the role, connections on."""
    async with world.deps.sessions.begin() as session:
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
            if actor.admin:
                await set_role(session, person.account_id, Role.ADMIN)
        await set_dm_enabled(session, tenant_id=world.tenant_id, enabled=True)
        await set_feature_value(
            session,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="connections",
            value="on",
            set_by=None,
            surface="chat",
        )
    return _Chat(world)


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
