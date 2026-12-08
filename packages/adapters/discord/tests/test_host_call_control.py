"""The host call card's buttons: the press carries who, where and which card, and the card shows the outcome.

The last test presses a stored owner card through the core, on real Postgres."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.notice_card import build_notice_embed
from daimon.adapters.discord.posted_controls import host_call as module
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.presentation import NOTEBOOK_AFTER
from daimon.core.described.table import TABLE
from daimon.core.host_calls import (
    APPROVED_TEXT,
    DENIED_TEXT,
    CallPress,
    card_custom_id,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import host_call_cards
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.settings_mock import bare_settings
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_GUILD = 1234
_USER = 42
_MESSAGE = 777


def _control(action: str = "approve") -> module.HostCallControl:
    custom_id = card_custom_id(uuid.uuid4(), action)  # pyright: ignore[reportArgumentType]
    return module.HostCallControl(discord.ui.Button(label=action, custom_id=custom_id))  # pyright: ignore[reportArgumentType]


def _interaction() -> MagicMock:
    interaction = MagicMock()
    interaction.guild = SimpleNamespace(id=_GUILD)
    interaction.user = SimpleNamespace(id=_USER)
    interaction.message = MagicMock()
    interaction.message.id = _MESSAGE
    interaction.message.edit = AsyncMock()
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.client.runtime = MagicMock()
    return interaction


def _card_text(interaction: MagicMock) -> str:
    view = interaction.message.edit.await_args.kwargs["view"]
    return str([getattr(item, "content", "") for item in view.walk_children()])


def test_the_control_reads_its_card_and_action_from_the_custom_id() -> None:
    """A button survives a restart: the card and the action come back from its custom id."""
    card_id = uuid.uuid4()
    control = module.HostCallControl(
        discord.ui.Button(label="Deny", custom_id=card_custom_id(card_id, "deny"))  # pyright: ignore[reportArgumentType]
    )
    assert (control.card_id, control.press) == (card_id, "deny"), "id and action are read back"
    with pytest.raises(ValueError):
        module.HostCallControl(discord.ui.Button(label="x", custom_id="invalid:nope"))  # pyright: ignore[reportArgumentType]


async def test_a_press_names_the_clicker_the_message_and_the_servers_tenant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The core checks requester, message and tenant, so the handler must pass exactly those."""
    pressed = AsyncMock(return_value=CallPress(APPROVED_TEXT, closed=True, approved=True))
    monkeypatch.setattr(module, "press_host_call", pressed)
    control = _control("approve")
    interaction = _interaction()

    await control.callback(interaction)

    assert pressed.await_args is not None, "the press reached the core"
    kwargs = pressed.await_args.kwargs
    assert kwargs["clicker"] == str(_USER), "the clicker is the Discord user"
    assert kwargs["message_id"] == str(_MESSAGE), "the card is the message that was clicked"
    assert kwargs["tenant_id"] == derive_tenant_uuid(
        platform="discord", workspace_id=str(_GUILD)
    ), "the tenant is this server's"
    assert (kwargs["card_id"], kwargs["action"]) == (control.card_id, "approve"), (
        "the button's call"
    )
    runtime = interaction.client.runtime
    assert (kwargs["settings"], kwargs["platform"]) == (runtime.settings, "discord"), (
        "the off switch is read from this process's settings, for Discord"
    )
    assert kwargs["bell"] is runtime.wake_bell, "the press rings this process's wake poller"


async def test_someone_elses_press_is_answered_privately_and_the_card_stays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A press that is not the requester's, or not this message or tenant, comes back empty."""
    monkeypatch.setattr(module, "press_host_call", AsyncMock(return_value=None))
    interaction = _interaction()

    await _control().callback(interaction)

    interaction.followup.send.assert_awaited_once_with(
        embed=build_notice_embed(module.NOT_YOURS), ephemeral=True
    )
    interaction.message.edit.assert_not_awaited()


@pytest.mark.parametrize(
    ("action", "press", "shown"),
    [
        ("approve", CallPress(APPROVED_TEXT, closed=True, approved=True), APPROVED_TEXT),
        ("deny", CallPress(DENIED_TEXT, closed=True, approved=False), DENIED_TEXT),
    ],
)
async def test_an_answered_card_is_edited_to_what_happened_without_buttons(
    monkeypatch: pytest.MonkeyPatch, action: str, press: CallPress, shown: str
) -> None:
    """Approve and Deny each replace the buttons with the outcome."""
    monkeypatch.setattr(module, "press_host_call", AsyncMock(return_value=press))
    interaction = _interaction()

    await _control(action).callback(interaction)

    interaction.message.edit.assert_awaited_once()
    assert shown in _card_text(interaction), "the card says what was decided"
    view = interaction.message.edit.await_args.kwargs["view"]
    assert not [i for i in view.walk_children() if isinstance(i, discord.ui.Button)], (
        "an answered card has no buttons left"
    )


async def test_a_press_that_does_not_close_the_card_answers_privately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """E.g. the cards were turned off: only the presser hears, the card stays as it is."""
    press = CallPress("These cards are off right now.", closed=False)
    monkeypatch.setattr(module, "press_host_call", AsyncMock(return_value=press))
    interaction = _interaction()

    await _control().callback(interaction)

    interaction.followup.send.assert_awaited_once_with(
        embed=build_notice_embed(press.text, neutral=True), ephemeral=True
    )
    interaction.message.edit.assert_not_awaited()


async def test_a_failed_press_is_reported_privately(monkeypatch: pytest.MonkeyPatch) -> None:
    """A press that errors answers the click instead of leaving it hanging."""
    monkeypatch.setattr(module, "press_host_call", AsyncMock(side_effect=RuntimeError("boom")))
    interaction = _interaction()

    await _control().callback(interaction)

    interaction.followup.send.assert_awaited_once_with(
        embed=build_notice_embed(module.UNAVAILABLE), ephemeral=True
    )


async def test_a_press_with_no_server_or_message_is_unavailable() -> None:
    """A click outside a server's message cannot be tied to a card."""
    interaction = _interaction()
    interaction.guild = None

    await _control().callback(interaction)

    interaction.response.send_message.assert_awaited_once_with(
        embed=build_notice_embed(module.UNAVAILABLE), ephemeral=True
    )


_WAKES = "select reason, requested_work from task_continuations"


async def _owner_card(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    """A notebook's card on the owner's rule, posted as message `_MESSAGE` for `_USER`."""
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(_GUILD))
        account = await make_account(session, tenant=tenant)
        created = await host_call_cards.create_card(
            session, tenant_id=tenant.id, origin_id=uuid.uuid4(), requester_account_id=account.id,
            requester_platform_user_id=str(_USER), platform="discord", channel_id="c",
            thread_id="t", executing_agent_id=uuid.uuid4(), executing_ma_agent_id="agent",
            agent_name="Researcher", tool_name="publish", args_digest="d", reference={
                "args": {"what": "notebook", "slug": "q3-forecast"}, "digest": 2,
                "part": "notebook", "revision": TABLE["publish"].revision, "rule": "owner",
                "off_switch": None,
            }, expires_at=now + timedelta(minutes=10),
        )  # fmt: skip
        assert created is not None
        await host_call_cards.mark_posted(session, card_id=created.row.id, message_id=str(_MESSAGE))
    return created.row.id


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
) -> None:
    """A notebook's card on the owner's rule, pressed through the core: someone else's
    press leaves it and wakes nothing; the asker's closes it, queues the wake with the
    card's own words and rings this process's bell."""
    card_id = await _owner_card(db_session_factory)
    interaction = _interaction()
    bell = WakeBell()
    interaction.client.runtime = SimpleNamespace(
        sessionmaker=db_session_factory, settings=bare_settings(), wake_bell=bell
    )
    control = module.HostCallControl(
        discord.ui.Button(label="Approve", custom_id=card_custom_id(card_id, "approve"))
    )
    interaction.user = SimpleNamespace(id=_USER + 1)

    await control.callback(interaction)

    interaction.followup.send.assert_awaited_once_with(
        embed=build_notice_embed(module.NOT_YOURS), ephemeral=True
    )
    interaction.message.edit.assert_not_awaited()
    assert not await _rang(bell)
    interaction.user = SimpleNamespace(id=_USER)

    await control.callback(interaction)

    assert APPROVED_TEXT in _card_text(interaction), "the card says it runs"
    assert await _rang(bell), "the press rings this process's wake poller"
    async with db_session_factory() as session:
        queued = (await session.execute(text(_WAKES))).all()
    assert [tuple(row) for row in queued] == [("confirmed_call", NOTEBOOK_AFTER)]
