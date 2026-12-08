"""Presses on Daimon's own cards in Slack: the press carries who, where and which card.

The last test presses a stored owner card through the core, on real Postgres."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from cryptography.fernet import Fernet, MultiFernet
from daimon.adapters.slack import own_cards as module
from daimon.core import host_calls
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.presentation import NOTEBOOK_AFTER
from daimon.core.described.table import TABLE
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.host_calls import APPROVED_TEXT, WAITING_TEXT, CallPress, card_custom_id
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import host_call_cards
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.settings_mock import bare_settings
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import FakeSlackWebClient

_TEAM = "T1"
_USER = "U1"


def _payload(action_id: str) -> dict[str, Any]:
    return {
        "team": {"id": _TEAM},
        "user": {"id": _USER},
        "channel": {"id": "C1"},
        "container": {"message_ts": "1700.2", "thread_ts": "1700.1"},
        "actions": [{"action_id": action_id}],
    }


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    web = MagicMock()
    web.chat_update = AsyncMock()
    web.chat_postEphemeral = AsyncMock()
    monkeypatch.setattr(module, "resolve_web_client", AsyncMock(return_value=web))
    return web


async def test_a_closing_press_names_the_clicker_message_and_tenant_and_edits_the_card(
    monkeypatch: pytest.MonkeyPatch, client: MagicMock
) -> None:
    """Core checks requester, message and tenant, so the handler passes exactly those."""
    pressed = AsyncMock(return_value=CallPress(APPROVED_TEXT, closed=True, approved=True))
    monkeypatch.setattr(host_calls, "press_host_call", pressed)
    card_id = uuid.uuid4()
    runtime = SimpleNamespace(sessionmaker=None, settings=object(), wake_bell=WakeBell())

    await module.handle_own_card_click(
        runtime,  # pyright: ignore[reportArgumentType]
        _payload(card_custom_id(card_id, "approve")),
    )

    assert pressed.await_args is not None, "the press reached the core"
    kwargs = pressed.await_args.kwargs
    assert (kwargs["clicker"], kwargs["message_id"], kwargs["card_id"]) == (
        _USER,
        "1700.2",
        card_id,
    ), "the press names the clicker, the card's message and the card"
    assert kwargs["tenant_id"] == derive_tenant_uuid(platform="slack", workspace_id=_TEAM)
    assert (kwargs["settings"], kwargs["platform"]) == (runtime.settings, "slack"), (
        "the off switch is read from this process's settings, for Slack"
    )
    assert kwargs["bell"] is runtime.wake_bell, "the press rings this process's wake poller"
    assert client.chat_update.await_args.kwargs["ts"] == "1700.2", "the card itself is edited"
    assert APPROVED_TEXT in str(client.chat_update.await_args.kwargs["blocks"]), "shows outcome"


@pytest.mark.parametrize(
    ("press", "said"),
    [(None, module.NOT_YOURS), (CallPress(WAITING_TEXT, closed=False), WAITING_TEXT)],
)
async def test_a_press_that_closes_nothing_answers_only_the_presser(
    monkeypatch: pytest.MonkeyPatch, client: MagicMock, press: CallPress | None, said: str
) -> None:
    """Someone else's press, or one the core refused, leaves the card as it is."""
    monkeypatch.setattr(host_calls, "press_host_call", AsyncMock(return_value=press))

    await module.handle_own_card_click(
        SimpleNamespace(sessionmaker=None, settings=None, wake_bell=WakeBell()),  # pyright: ignore[reportArgumentType]
        _payload(card_custom_id(uuid.uuid4(), "deny")),
    )

    assert client.chat_update.await_count == 0, "the card is untouched"
    kwargs = client.chat_postEphemeral.await_args.kwargs
    assert (kwargs["user"], said in str(kwargs)) == (_USER, True), "only the presser hears why"


async def test_a_failed_press_still_answers_the_presser(
    monkeypatch: pytest.MonkeyPatch, client: MagicMock
) -> None:
    """A crash in the press must not leave the click hanging."""
    monkeypatch.setattr(host_calls, "press_host_call", AsyncMock(side_effect=RuntimeError))

    await module.handle_own_card_click(
        SimpleNamespace(sessionmaker=None, settings=None, wake_bell=WakeBell()),  # pyright: ignore[reportArgumentType]
        _payload(card_custom_id(uuid.uuid4(), "approve")),
    )

    assert module.UNAVAILABLE in str(client.chat_postEphemeral.await_args.kwargs), "told why"


def test_only_call_and_switch_ids_route_here() -> None:
    """Every other action id keeps its own handler."""
    assert module.is_own_card_action("hcc:x") and module.is_own_card_action("bsw:x"), "routed"
    assert not module.is_own_card_action("dcf:x"), "a tool confirmation is not ours"


_WAKES = "select reason, requested_work from task_continuations"


async def _owner_card(sessions: async_sessionmaker[AsyncSession], fernet: MultiFernet) -> uuid.UUID:
    """A notebook's card on the owner's rule, posted as message 1700.2 for `_USER`, in a
    workspace whose bot token is installed."""
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        await upsert_slack_bot_token(
            session, team_id=_TEAM, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
        account = await make_account(session, tenant=tenant)
        created = await host_call_cards.create_card(
            session, tenant_id=tenant.id, origin_id=uuid.uuid4(), requester_account_id=account.id,
            requester_platform_user_id=_USER, platform="slack", channel_id="C1",
            thread_id="1700.1", executing_agent_id=uuid.uuid4(), executing_ma_agent_id="agent",
            agent_name="Researcher", tool_name="publish", args_digest="d", reference={
                "args": {"what": "notebook", "slug": "q3-forecast"}, "digest": 2,
                "part": "notebook", "revision": TABLE["publish"].revision, "rule": "owner",
                "off_switch": None,
            }, expires_at=now + timedelta(minutes=10),
        )  # fmt: skip
        assert created is not None
        await host_call_cards.mark_posted(session, card_id=created.row.id, message_id="1700.2")
    return created.row.id


def _sent(slack: FakeSlackWebClient, method: str) -> list[str]:
    """What each call to the Slack method `method` sent, in order."""
    return [
        str(call.kwargs)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
        for (_, url), calls in slack.mock.requests.items()
        if str(url) == f"https://slack.com/api/{method}"
        for call in calls
    ]


async def _rang(bell: WakeBell) -> bool:
    """Whether `bell` was rung, read without waiting: a ring returns at once."""
    try:
        async with asyncio.timeout(0):
            await bell.wait(60)
    except TimeoutError:
        return False
    return True


async def test_an_owner_cards_press_approves_refuses_a_wrong_person_and_rings_the_bell(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: FakeSlackWebClient,
) -> None:
    """A notebook's card on the owner's rule, pressed through the core and Slack's own client
    over a faked transport: someone else's press is told why and wakes nothing; the asker's
    edits the card, queues the wake with the card's own words and rings the bell."""
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    card_id = await _owner_card(db_session_factory, fernet)
    bell = WakeBell()
    runtime = SimpleNamespace(
        sessionmaker=db_session_factory, settings=bare_settings(), wake_bell=bell,
        fernet=fernet, slack_http=None,
    )  # fmt: skip
    wrong = {**_payload(card_custom_id(card_id, "approve")), "user": {"id": "U2"}}

    await module.handle_own_card_click(runtime, wrong)  # pyright: ignore[reportArgumentType]

    assert [
        module.NOT_YOURS in sent for sent in _sent(fake_slack_web_client, "chat.postEphemeral")
    ] == [True]
    assert _sent(fake_slack_web_client, "chat.update") == [] and not await _rang(bell)

    await module.handle_own_card_click(runtime, _payload(card_custom_id(card_id, "approve")))  # pyright: ignore[reportArgumentType]

    [edited] = _sent(fake_slack_web_client, "chat.update")
    assert APPROVED_TEXT in edited and "1700.2" in edited, edited
    assert await _rang(bell), "the press rings this process's wake poller"
    async with db_session_factory() as session:
        queued = (await session.execute(text(_WAKES))).all()
    assert [tuple(row) for row in queued] == [("confirmed_call", NOTEBOOK_AFTER)]
