"""/share-secret keeps no share without a posted card, Reveal shows the value only once,
and a held share is sent only by its sender."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace as NS
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from cryptography.fernet import Fernet
from daimon.adapters.discord.commands import share_secret as cmd
from daimon.core import secret_share_flow as flow
from daimon.core import secret_shares as words
from daimon.core.config import Settings
from daimon.core.discord_card import component_text
from daimon.core.stores import secret_shares as store
from daimon.core.stores.secret_shares import Reveal, ShareView
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SHARE = ShareView(uuid.uuid4(), "1", "2", "Prod DB", "9", "8", datetime.now(UTC))
TENANT = uuid.uuid4()


class _Tx:
    """A session whose transaction records how it ended."""

    def __init__(self) -> None:
        self.failed: list[BaseException | None] = []

    def __call__(self) -> _Tx:
        return self

    def begin(self) -> _Tx:
        return self

    async def __aenter__(self) -> _Tx:
        return self

    async def __aexit__(self, kind: Any, exc: BaseException | None, tb: Any) -> bool:
        self.failed.append(exc)
        return False


def _runtime(tx: _Tx) -> Any:
    return MagicMock(sessionmaker=tx)


@pytest.fixture
def on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(flow, "sharing_refusal", AsyncMock(return_value=None))


async def _share(tx: _Tx, recipient: Any) -> tuple[str, bool]:
    return await cmd.share(
        _runtime(tx),
        uuid.uuid4(),
        sender="1",
        recipient=recipient,
        label="Prod DB",
        value="s3cret",
        agent_id=None,
    )


@pytest.mark.usefixtures("on")
async def test_a_closed_dm_deletes_the_share(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store, "create_share", AsyncMock(return_value=SHARE))
    set_card, delete = AsyncMock(), AsyncMock()
    monkeypatch.setattr(store, "set_share_card", set_card)
    monkeypatch.setattr(store, "delete_share", delete)
    forbidden = discord.Forbidden(MagicMock(status=403, reason="x"), "closed")
    recipient = NS(id=2, guild=NS(name="Acme"), send=AsyncMock(side_effect=forbidden))
    tx = _Tx()
    assert await _share(tx, recipient) == (words.dm_closed_text("2"), False)
    assert tx.failed[0] is None, "the share was committed before the send"
    assert delete.await_args is not None and delete.await_args.args[1] == SHARE.id
    set_card.assert_not_awaited()


@pytest.mark.usefixtures("on")
async def test_the_card_names_the_secret_but_never_holds_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(store, "create_share", AsyncMock(return_value=SHARE))
    set_card = AsyncMock()
    monkeypatch.setattr(store, "set_share_card", set_card)
    recipient = NS(
        id=2, guild=NS(name="Acme"), send=AsyncMock(return_value=NS(id=8, channel=NS(id=9)))
    )
    text, ok = await _share(_Tx(), recipient)
    assert ok and text == words.shared_text(recipient="2", label="Prod DB")
    card = recipient.send.await_args.kwargs["view"]
    (container,) = card.to_components()
    assert "accent_color" not in container or container["accent_color"] is None
    words_on_card = "\n".join(component_text([container]))
    assert "Prod DB" in words_on_card and "s3cret" not in str(container)
    assert "in **Acme**" in words_on_card, "the card says which server it is from"
    (row,) = (c for c in container["components"] if c["type"] == 1)
    (button,) = row["components"]
    assert button["label"] == "Reveal"
    assert button["custom_id"].endswith(f":{SHARE.id}"), "the button names this share"
    assert set_card.await_args is not None and set_card.await_args.args[1] == SHARE.id
    assert set_card.await_args.kwargs == {"channel_id": "9", "message_id": "8"}


async def test_sharing_off_stores_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(flow, "sharing_refusal", AsyncMock(return_value=words.OFF))
    create = AsyncMock()
    monkeypatch.setattr(store, "create_share", create)
    assert await _share(_Tx(), NS(id=2)) == (words.OFF, False)
    create.assert_not_awaited()


def _click(user_id: int) -> Any:
    interaction = MagicMock()
    interaction.client.runtime = _runtime(_Tx())
    interaction.user.id = user_id
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.message.edit = AsyncMock()
    return interaction


def _reply(interaction: Any) -> dict[str, Any]:
    return interaction.followup.send.await_args.kwargs


@pytest.fixture
def found(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store, "get_share", AsyncMock(return_value=SHARE))


@pytest.mark.usefixtures("on", "found")
async def test_reveal_shows_the_value_privately_and_leaves_only_the_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(store, "reveal_share", AsyncMock(return_value=Reveal(SHARE, "s3cret")))
    interaction = _click(2)
    await cmd.reveal(interaction, TENANT, SHARE.id)
    reply = _reply(interaction)
    assert reply["ephemeral"] is True and "s3cret" in "\n".join(
        component_text(reply["view"].to_components())
    )
    card = interaction.message.edit.await_args.kwargs
    assert card["content"] is None and card["embeds"] == [], "the edit clears the old message"
    assert "s3cret" not in "\n".join(component_text(card["view"].to_components()))
    assert not [c for c in card["view"].to_components()[0]["components"] if c["type"] == 1], (
        "the record has no button"
    )
    assert "You revealed **Prod DB** from <@1>" in "\n".join(
        component_text(card["view"].to_components())
    )


@pytest.mark.usefixtures("on", "found")
async def test_anyone_else_is_refused_and_the_card_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    refused = Reveal(SHARE, refusal="not_recipient")
    monkeypatch.setattr(store, "reveal_share", AsyncMock(return_value=refused))
    interaction = _click(3)
    await cmd.reveal(interaction, TENANT, SHARE.id)
    assert (
        "\n".join(component_text(_reply(interaction)["view"].to_components()))
        == words.REVEAL_REFUSALS["not_recipient"]
    )
    interaction.message.edit.assert_not_awaited()


@pytest.mark.usefixtures("found")
async def test_a_reveal_rechecks_the_switch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(flow, "sharing_refusal", AsyncMock(return_value=words.DMS_OFF))
    reveal = AsyncMock()
    monkeypatch.setattr(store, "reveal_share", reveal)
    interaction = _click(2)
    await cmd.reveal(interaction, TENANT, SHARE.id)
    assert "\n".join(component_text(_reply(interaction)["view"].to_components())) == words.DMS_OFF
    reveal.assert_not_awaited()


async def test_the_click_defers_before_anything_reads_the_share(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []
    interaction = _click(2)
    interaction.response.defer = AsyncMock(side_effect=lambda **_: order.append("defer"))
    monkeypatch.setattr(cmd, "reveal", AsyncMock(side_effect=lambda *_: order.append("reveal")))
    button = cmd.SecretShareRevealButton(tenant_id=str(TENANT), share_id=str(SHARE.id))
    await button.callback(interaction)
    assert order == ["defer", "reveal"]
    assert interaction.response.defer.await_args.kwargs["ephemeral"] is True


@pytest.mark.usefixtures("on", "found")
async def test_only_the_sender_sends_a_held_share(monkeypatch: pytest.MonkeyPatch) -> None:
    confirm = AsyncMock(return_value=Reveal(SHARE))
    monkeypatch.setattr(store, "confirm_share", confirm)
    post = AsyncMock()
    monkeypatch.setattr(flow, "post_card", post)
    interaction = _click(1)
    await cmd.confirm(interaction, TENANT, SHARE.id)
    assert confirm.await_args is not None and confirm.await_args.kwargs["sender"] == "1"
    post.assert_awaited_once()
    assert "<@2>" in "\n".join(component_text(_reply(interaction)["view"].to_components()))

    confirm.return_value = Reveal(SHARE, refusal="not_sender")
    post.reset_mock()
    other = _click(3)
    await cmd.confirm(other, TENANT, SHARE.id)
    assert (
        "\n".join(component_text(_reply(other)["view"].to_components()))
        == words.REVEAL_REFUSALS["not_sender"]
    )
    post.assert_not_awaited()


async def test_a_share_sent_from_the_senders_dm_names_its_server(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = async_sessionmaker(
        bind=committing_sessionmaker.kw["bind"],
        expire_on_commit=False,
        info={"crypto_keys": (Fernet.generate_key().decode(),)},
    )
    async with sessions.begin() as session:
        tenant = await make_tenant(session, workspace_id="77")
        held = await store.create_share(
            session,
            tenant_id=tenant.id,
            platform="discord",
            sender="1",
            recipient="2",
            label="Prod DB",
            value="s3cret",
            now=datetime.now(UTC),
            key_name="PROD_DB",
            awaiting_sender=True,
        )
    assert held is not None
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
            "anthropic": {"api_key": "test"},
            "features": {"secret_sharing": "on"},
        }
    )
    interaction = _click(1)
    interaction.guild = None  # Send is pressed in the sender's DM
    interaction.client.runtime = NS(sessionmaker=sessions, settings=settings)
    interaction.client.get_guild = {77: NS(name="Acme")}.get
    recipient = NS(send=AsyncMock(return_value=NS(id=8, channel=NS(id=9))))
    interaction.client.fetch_user = AsyncMock(return_value=recipient)
    await cmd.confirm(interaction, tenant.id, held.id)
    assert recipient.send.await_args is not None, "the recipient got the card"
    card = recipient.send.await_args.kwargs["view"]
    assert "<@1> shared **Prod DB** with you in **Acme**." in "\n".join(
        component_text(card.to_components())
    )


@pytest.mark.usefixtures("found")
async def test_a_failed_reveal_reply_keeps_the_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(flow, "sharing_refusal", AsyncMock(return_value=None))
    monkeypatch.setattr(store, "reveal_share", AsyncMock(return_value=Reveal(SHARE, "s3cret")))
    tx = _Tx()
    interaction = _click(2)
    interaction.client.runtime = _runtime(tx)
    interaction.followup.send = AsyncMock(side_effect=RuntimeError("discord is down"))
    with pytest.raises(RuntimeError):
        await cmd.reveal(interaction, TENANT, SHARE.id)
    assert isinstance(tx.failed[0], RuntimeError), "the claim rolled back with the failed send"
    interaction.message.edit.assert_not_awaited()


async def test_the_command_reads_the_feature_for_the_channels_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    refusal = AsyncMock(return_value=words.OFF)
    monkeypatch.setattr(flow, "sharing_refusal", refusal)
    monkeypatch.setattr(cmd, "channel_agent_selection", AsyncMock(return_value=("ag_1", None)))
    monkeypatch.setattr(cmd, "resolve_tenant_for_interaction", AsyncMock(return_value=TENANT))
    interaction = _click(1)
    interaction.channel_id = 5
    interaction.response.send_message = AsyncMock()
    cog = cmd.ShareSecretCog(MagicMock())
    run = cmd.ShareSecretCog.share_secret.callback.__wrapped__  # pyright: ignore[reportFunctionMemberAccess, reportUnknownMemberType, reportUnknownVariableType]
    await run(cog, interaction, NS(id=2, bot=False), "Prod DB")  # pyright: ignore[reportUnknownVariableType]
    assert refusal.await_args is not None and refusal.await_args.kwargs["agent_id"] == "ag_1"
