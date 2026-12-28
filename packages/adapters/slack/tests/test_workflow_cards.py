"""Workflow cards on Slack: the confirmation reads back as shown and the run card is edited."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.slack import workflow_cards
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.config import WebSettings
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.workflow_publish_requests import PublishRequestRow
from daimon.core.workflows import chat_cards
from daimon.testing.factories import make_tenant
from daimon.testing.platform_surface import PlatformMessageCapture
from daimon.testing.settings_mock import mock_settings
from daimon.testing.slack_surface import OfflineSlackClient, SlackSurfaceHarness
from daimon.testing.workflows import NOW, World, make_publish_request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_a_posted_confirmation_reads_back_and_the_card_is_edited_in_place() -> None:
    harness = SlackSurfaceHarness(evidence_id="wf", session_id="s", root_turn_id="r")
    chat = workflow_cards._Chat(harness.client, "C_QA", "U_QA", "1699999999.000001")  # pyright: ignore[reportPrivateUsage]
    inputs = {"email": "jane@example.com", "note": "a & b"}
    place = await chat.post(chat_cards.confirm_card(uuid.uuid4(), "Lead", 1, inputs, None))
    posted = harness.recorder.payload(place.message_id)
    keys = frozenset(inputs)
    assert chat_cards.confirmed_inputs(workflow_cards.card_text(posted["blocks"]), keys) == inputs
    await chat.edit(place, chat_cards.starting_card("Lead"))
    edited = harness.recorder.payload(place.message_id)
    assert "Lead" in edited["text"] and "go:" not in str(edited["blocks"])


def test_the_run_form_names_its_form_and_where_the_run_card_goes() -> None:
    spec: dict[str, Any] = {
        "name": "Lead",
        "inputs": {"required": ["email"], "properties": {"email": {}}},
    }
    form = chat_cards.run_form(uuid.uuid4(), spec, limit=workflow_cards.FORM_LIMIT)
    assert form is not None
    view = workflow_cards.form_view(form, "C1", None)
    assert view["callback_id"] == workflow_cards.FORM_CALLBACK_ID
    assert [b["block_id"] for b in view["blocks"]] == ["email"]
    assert form.submit_id in view["private_metadata"]


async def test_a_workflow_card_links_the_web_only_where_web_awareness_is_on(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    settings = mock_settings()
    settings.web = WebSettings(public_url="https://app.example.com/")  # type: ignore[arg-type]
    runtime = cast(
        SlackRuntime,
        SimpleNamespace(
            settings=settings,
            sessionmaker=db_session_factory,
            deployment_default=DeploymentDefault(),
            anthropic=None,
            resolver_cache=new_resolver_cache(),
        ),
    )
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await set_feature_value(
            db,
            tenant_id=tenant.id,
            target=FeatureTarget("channel", channel_id="C1"),
            key="web_awareness",
            value="off",
            set_by=None,
            surface="chat",
        )
    links = workflow_cards.web_at(runtime)
    assert await links(tenant.id, "C1", "1700.1") is None, "Off at the channel"
    assert await links(tenant.id, "C2", None) is not None, "another channel stays linked"


class _Dms(OfflineSlackClient):
    """An offline client per private message, picked by the channel each call names; the
    modals it was asked to open are kept."""

    def __init__(self, *users: str) -> None:
        self.dms = {u: SlackSurfaceHarness(evidence_id=u, session_id="s", root_turn_id="r", channel=u) for u in users}  # fmt: skip
        for dm in self.dms.values():
            dm.recorder.thread_id = None  # a DM has no thread
        super().__init__(self.dms[users[0]].recorder)
        self.opened: list[dict[str, Any]] = []
        self.said: list[str] = []

    async def chat_postEphemeral(self, **fields: Any) -> Any:  # SDK method name
        self.said.append(str(fields))

    async def api_call(self, api_method: str, *, json: Any = None, **kw: Any) -> Any:
        return await self.dms[json["channel"]].client.api_call(api_method, json=json, **kw)

    async def views_open(self, *, view: Any, **_: Any) -> Any:
        self.opened.append(view)

    def shown(self, user: str) -> PlatformMessageCapture:
        *_, message = self.dms[user].recorder.surviving_messages()  # the latest
        return message


class _Asked:
    """A request waiting on admin `UA`, whose card was sent to their DM."""

    def __init__(
        self, world: World, client: _Dms, runtime: SlackRuntime, request: PublishRequestRow
    ) -> None:
        self.world, self.client, self.runtime, self.request = world, client, runtime, request
        self.card: Any = None

    async def follow(self) -> int:
        return await chat_cards.follow_requests(
            self.world.sm, self.world.settings, platform="slack",
            send=workflow_cards.card_sender(self.runtime),
            edit=workflow_cards.card_editor(self.runtime),
            links=workflow_cards.web_at(self.runtime), now=NOW,
        )  # fmt: skip

    async def click_decline(self) -> None:
        payload = {
            "team": {"id": "T1"}, "user": {"id": "UA"}, "channel": {"id": "UA"}, "trigger_id": "t",
            "container": {"message_ts": self.card.message_id},
            "actions": [{"action_id": f"wfc:{self.request.id}:decline"}],
        }  # fmt: skip
        await workflow_cards.handle_workflow_click(self.runtime, payload)

    async def submit(self, comment: str) -> None:
        state = {"values": {"comment": {"v": {"value": comment}}}}
        view = self.client.opened[-1] | {"state": state}
        await workflow_cards.submit_job(
            self.runtime, {"team": {"id": "T1"}, "user": {"id": "UA"}, "view": view}
        )()


async def _asked(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, standing: AsyncMock
) -> _Asked:
    world, request = await make_publish_request(
        db_session, platform="slack", workspace_id="T1", member_user="UM", admin_user="UA"
    )
    client = _Dms("UA", "UM")
    monkeypatch.setattr(workflow_cards, "resolve_web_client", AsyncMock(return_value=client))
    monkeypatch.setattr(workflow_cards, "resolve_admin_status", standing)
    runtime = cast(
        SlackRuntime,
        SimpleNamespace(
            sessionmaker=world.sm,
            settings=world.settings,
            anthropic=None,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
        ),
    )
    asked = _Asked(world, client, runtime, request)
    assert await asked.follow() == 2, "the admin and whose agent asked get a card"
    asked.card = client.shown("UA")
    return asked


async def test_a_request_card_is_sent_declined_with_a_comment_and_shows_the_outcome(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An admin's DM gets the request card; Decline opens its comment box, whose submit
    declines with what was typed, reading admin standing at the submit. The card shows the
    outcome, and so does the card of the member whose agent asked, with the comment."""
    standing = AsyncMock(return_value=True)
    asked = await _asked(db_session, monkeypatch, standing)
    assert asked.card.control_labels == ("Decline", "Approve", "Stop these"), asked.card
    await asked.click_decline()
    [view] = asked.client.opened
    assert view["submit"]["text"] == "Decline" and view["blocks"][0]["optional"], view
    assert standing.await_count == 0, "the box opens before any admin lookup"
    await asked.submit("Sign the webhook first.")
    assert standing.await_count == 1, "the submit reads admin standing now"
    assert "not published" in asked.client.shown("UA").payload_json, "the submit edits the card"
    assert await asked.follow() == 3, "both cards show the outcome, and the member gets a DM"
    assert await asked.follow() == 0, "each hears once"
    for user in ("UA", "UM"):
        shown = asked.client.shown(user).payload_json
        assert "not published" in shown and "Sign the webhook first." in shown, (user, shown)
    await asked.click_decline()
    assert len(asked.client.opened) == 1, "a stale card's Decline opens no form"
    assert standing.await_count == 1, "and reads no admin standing"
    assert "not published" in asked.client.shown("UA").payload_json, "it shows the outcome"


async def test_a_decline_submitted_by_someone_who_is_not_an_admin_now_is_refused(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = await _asked(db_session, monkeypatch, AsyncMock(return_value=False))
    await asked.click_decline()
    await asked.submit("No")
    [said] = asked.client.said
    assert "This workflow is gone, or it is not shared with you." in said, said
    assert "asks to publish" in asked.client.shown("UA").payload_json, "the request stays open"


async def test_a_decline_that_fails_after_the_modal_closed_tells_the_admin(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = await _asked(db_session, monkeypatch, AsyncMock(side_effect=RuntimeError("slack")))
    await asked.click_decline()
    await asked.submit("No")
    [said] = asked.client.said
    assert chat_cards.UNAVAILABLE in said, said
