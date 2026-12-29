"""Workflow cards on Discord: the confirmation reads back as shown and the follower edits."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord.checks import PressRefused
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.workflow_cards import (
    RunFormModal,
    WorkflowCardControl,
    _dm_presser,  # pyright: ignore[reportPrivateUsage]
    card_editor,
    card_sender,
    card_text,
    web_at,
)
from daimon.core.config import WebSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.workflows import chat_cards
from daimon.core.workflows.chat_cards import ChatPlace, Presser
from daimon.testing.discord_surface import DiscordSurfaceHarness
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import mock_settings
from daimon.testing.workflows import make_publish_request, make_world
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs


async def test_a_posted_confirmation_reads_back_and_the_card_is_edited_in_place() -> None:
    harness = DiscordSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    thread = harness.thread
    inputs = {"email": "jane@example.com", "n": 3}
    card = chat_cards.confirm_card(uuid.uuid4(), "Lead", 1, inputs, None)
    sent = await thread.send(view=build_card_view(card))
    assert chat_cards.confirmed_inputs(card_text(sent.components), frozenset(inputs)) == inputs

    async def fetch(channel_id: int) -> object:
        assert channel_id == thread.id, "the card's own channel"
        return thread

    place = ChatPlace("discord", str(thread.id), str(sent.id))
    await card_editor(fetch, place, chat_cards.starting_card("Lead"))
    [shown] = harness.gateway.surviving_messages()
    assert "Lead" in shown.payload_json and "Run" not in shown.component_labels


async def test_a_workflow_card_links_the_web_only_where_web_awareness_is_on(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = mock_settings()
    settings.web = WebSettings(public_url="https://app.example.com/")  # type: ignore[arg-type]
    runtime = cast(
        DiscordRuntime,
        SimpleNamespace(
            settings=settings,
            sessionmaker=db_session_factory,
            deployment_default=DeploymentDefault(),
            anthropic=None,
            resolver_cache=new_resolver_cache(),
        ),
    )

    async def no_fetch(channel_id: int) -> object:
        raise AssertionError("a press carries its channel")

    links = web_at(runtime, no_fetch)
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("channel", channel_id="100"),
            key="web_awareness",
            value="off",
            set_by=None,
            surface="chat",
        )
    assert await links(tenant.id, "100", "300") is None, "Off at the channel"
    assert await links(tenant.id, "101", "301") is not None, "another channel stays linked"


class _Response:
    def __init__(self, order: list[str]) -> None:
        self.order, self.done = order, False

    def is_done(self) -> bool:
        return self.done

    async def defer(self) -> None:
        self.order.append("defer")
        self.done = True

    async def edit_message(self, **_: object) -> None:
        self.order.append("edit_message")


async def test_a_publish_press_defers_before_its_checks_and_an_expired_one_is_logged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """X01: a publish's checks can outlast Discord's three seconds, so the press defers
    first and edits the card after; an interaction gone meanwhile is logged, not raised."""
    order: list[str] = []

    async def press(*_: object, **__: object) -> chat_cards.Pressed:
        order.append("press")
        return chat_cards.Pressed(card=chat_cards.notice("Published"))

    async def edit_original_response(**_: object) -> None:
        order.append("edit_original")
        raise discord.NotFound(cast("Any", SimpleNamespace(status=404, reason="gone")), "gone")

    monkeypatch.setattr(chat_cards, "press", press)
    runtime = SimpleNamespace(sessionmaker=None, settings=None, anthropic=None)
    channel = SimpleNamespace(id=5)
    interaction = SimpleNamespace(
        client=SimpleNamespace(runtime=runtime, _channel_by_id=None),
        guild_id=1, channel=channel, channel_id=5, user=SimpleNamespace(id=7),
        message=SimpleNamespace(channel=channel, id=9, components=[]),
        response=_Response(order), edit_original_response=edit_original_response,
    )  # fmt: skip
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{uuid.uuid4()}:publish:1")
    with capture_logs() as logs:
        await WorkflowCardControl(button).callback(cast("Any", interaction))
    assert order == ["defer", "press", "edit_original"], order
    assert any(e.get("rule") == "discord_interaction_window" for e in logs), logs


async def test_a_request_press_in_a_dm_reads_membership_and_admin_standing_now(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """As a GitHub request's DM press: someone who left the server is refused, and the
    member's admin standing is read now rather than trusted from what was stored."""
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", workspace_id="123")
    async with world.sm.begin() as session:
        request = await publish_requests.open_request(
            session,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            revision=1,
            spec={"name": "T"},
            note="",
            grants=[],
            requested_by=world.owner,
        )
    approve = f"wfc:{request.id}:approve"
    found = Membership(is_member=False)

    async def member(_tenant: uuid.UUID, _guild: str, user: str) -> Membership:
        assert user == "7", "the presser"
        return found

    runtime = SimpleNamespace(
        sessionmaker=db_session_factory,
        turn_deps=SimpleNamespace(membership_resolver=CachedMembershipResolver(member)),
    )
    interaction = SimpleNamespace(
        guild_id=None,
        user=SimpleNamespace(id=7),
        client=SimpleNamespace(get_guild=dict[int, object]().get),
    )

    async def presser() -> Presser | None:
        return await _dm_presser(cast("Any", interaction), cast("Any", runtime), approve, None)

    with pytest.raises(PressRefused, match="no longer in"):
        await presser()
    found = Membership()
    with pytest.raises(PressRefused, match="Try again in a minute"):
        await presser()
    for administrator in (False, True):
        found = Membership(is_member=True, is_admin=administrator)
        pressed = await presser()
        assert pressed is not None and pressed.admin is administrator, pressed


async def test_a_press_that_cannot_go_on_in_a_dm_says_so_under_the_card(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", workspace_id="123")
    edits: list[dict[str, Any]] = []

    async def edit(**sent: Any) -> None:
        edits.append(sent)

    channel = SimpleNamespace(id=5)
    runtime = SimpleNamespace(
        sessionmaker=world.sm, settings=world.settings, anthropic=None,
        deployment_default=DeploymentDefault(), resolver_cache=new_resolver_cache(),
    )  # fmt: skip
    message = SimpleNamespace(
        channel=channel, id=9, components=[], content="Approve the publish?",
        flags=SimpleNamespace(components_v2=False),
    )  # fmt: skip
    interaction = SimpleNamespace(
        client=SimpleNamespace(runtime=runtime, _channel_by_id=None, guilds=[]),
        guild_id=None, channel=channel, channel_id=5, user=SimpleNamespace(id=7), message=message,
        response=SimpleNamespace(is_done=lambda: False, defer=AsyncMock()),
        original_response=AsyncMock(return_value=message), edit_original_response=edit,
    )  # fmt: skip
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{uuid.uuid4()}:decline")
    await WorkflowCardControl(button).callback(cast("Any", interaction))
    [shown] = edits
    assert shown["content"].startswith("Approve the publish?"), "the card stays"
    assert "Press the button again in a minute." in shown["content"], "and says what to do"
    assert "view" not in shown, "with its buttons"


async def test_a_request_card_in_a_dm_names_its_server_when_sent_and_edited(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", workspace_id="123")
    client = cast("Any", SimpleNamespace(guilds=[SimpleNamespace(id=123, name="Acme")]))
    shown: list[str] = []

    async def show(**sent: Any) -> Any:
        shown.append(" ".join(getattr(c, "content", "") for c in sent["view"].walk_children()))
        return SimpleNamespace(channel=SimpleNamespace(id=5), id=9)

    class Dm(discord.DMChannel):
        def __init__(self) -> None: ...

        send = staticmethod(show)

        def get_partial_message(self, message_id: int, /) -> Any:
            return SimpleNamespace(edit=show)

    dm = Dm()

    async def open_dm(*_: int) -> Any:
        return dm

    card = chat_cards.starting_card("Coffee order")
    place = await card_sender(world.sm, open_dm, client=client)(world.tenant_id, "7", card)
    assert place is not None, "the card was sent"
    await card_editor(open_dm, place, card, client=client, tenant_id=world.tenant_id)
    assert ["Server: Acme" in s for s in shown] == [True, True], shown


@pytest.mark.parametrize("dm", [False, True], ids=["guild", "dm"])
async def test_decline_opens_a_what_to_change_box_and_its_submit_declines_with_that_comment(
    db_session: AsyncSession, dm: bool
) -> None:
    """Decline must answer with its modal first, so it is not deferred or checked against
    the server's members; the modal's submit defers, reads admin standing, then declines
    with what was typed, and the card shows it. Request cards land in a DM."""
    world, request = await make_publish_request(
        db_session, platform="discord", workspace_id="123", member_user="70", admin_user="7"
    )
    order: list[str] = []
    modals: list[RunFormModal] = []
    response = _Response(order)

    async def send_modal(modal: RunFormModal) -> None:
        order.append("modal")
        modals.append(modal)

    async def edit_original_response(**sent: Any) -> None:
        order.append(" ".join(getattr(c, "content", "") for c in sent["view"].walk_children()))

    async def no_channel(_: int) -> None:
        return None

    looked_up: list[str] = []

    async def member(_tenant: uuid.UUID, _guild: str, user: str) -> Membership:
        looked_up.append(user)
        return Membership(is_member=True, is_admin=True)

    runtime = SimpleNamespace(
        sessionmaker=world.sm, settings=world.settings, anthropic=None,
        deployment_default=DeploymentDefault(), resolver_cache=new_resolver_cache(),
        turn_deps=SimpleNamespace(membership_resolver=CachedMembershipResolver(member)),
    )  # fmt: skip
    channel = SimpleNamespace(id=5)
    guild = SimpleNamespace(id=123, name="Acme")
    interaction = SimpleNamespace(
        client=SimpleNamespace(runtime=runtime, _channel_by_id=no_channel, get_guild={123: guild}.get, guilds=[guild]),
        guild_id=None if dm else 123, channel=channel, channel_id=5, user=SimpleNamespace(id=7),
        message=SimpleNamespace(channel=channel, id=9, components=[]),
        response=response, edit_original_response=edit_original_response,
    )  # fmt: skip
    response.send_modal = send_modal  # type: ignore[attr-defined]
    button = discord.ui.Button[discord.ui.LayoutView](custom_id=f"wfc:{request.id}:decline")
    await WorkflowCardControl(button).callback(cast("Any", interaction))
    [modal] = modals
    box = modal.inputs[chat_cards.COMMENT_KEY]
    assert order == ["modal"] and box.label == "What to change", order
    assert not looked_up, "opening the box reads no member"
    box._refresh_state(cast("Any", None), cast("Any", {"value": "Sign the webhook first."}))  # pyright: ignore[reportPrivateUsage]
    await modal.on_submit(cast("Any", interaction))
    assert order[1] == "defer" and "Sign the webhook first." in order[2], order
    assert ("Server: Acme" in order[2]) is dm, "a DM names the server, also once decided"
    assert looked_up == (["7"] if dm else []), "a DM reads the member's standing on submit"
    async with world.sm() as session:
        decided = await publish_requests.latest_request(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert decided is not None and decided.comment == "Sign the webhook first.", decided
