"""`/privacy` start to end on real rows, mostly in a direct message, where it finds every
server the person has an account in."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import discord
import pytest
from daimon.adapters.discord.commands.privacy import PrivacyCog
from daimon.adapters.discord.privacy_panel.cascade import CascadePreviewView
from daimon.adapters.discord.privacy_panel.modal import DeleteConfirmModal
from daimon.adapters.discord.privacy_panel.view import PrivacyCard
from daimon.core.config import Settings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import accounts
from daimon.core.stores.domain import TenantRow
from daimon.core.stores.identity import list_platform_principals_for_user
from daimon.core.stores.tenants import get_tenant, set_provision_status
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_platform_principal,
    make_tenant,
    make_usage_event,
    relink_platform_principal,
)
from discord.ext import commands
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .conftest import (
    USER_ID,
    _assert_said,
    _buttons,
    _draws,
    _find_button,
    _make_panel,
    _make_press,
    _make_preview,
    _make_runtime,
    _text,
)

ACME, BETA, LEFT = 101, 103, 104
CONFIRM = "🗑 I understand — confirm"
STALE = (
    "I couldn't verify that this is still your account. "
    "Nothing was deleted by this request. Open Privacy again."
)
Sessions = async_sessionmaker[AsyncSession]


@pytest.fixture
def sm(db_clean: None, db_committing_engine: AsyncEngine) -> Sessions:
    return async_sessionmaker(db_committing_engine, expire_on_commit=False)


def _bot(sm: Sessions, **names: str) -> MagicMock:
    """The bot, in the servers `names` gives by id: g101="Acme"."""
    guilds = {101: "Acme", 103: "Beta"} | {int(key[1:]): name for key, name in names.items()}
    runtime: Any = _make_runtime()
    runtime.sessionmaker = sm
    runtime.anthropic = None
    runtime.settings = Settings(  # pyright: ignore[reportCallIssue]
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
    )

    def get_guild(guild_id: int) -> MagicMock | None:
        if guild_id not in guilds:
            return None
        guild = MagicMock(spec=discord.Guild)
        guild.name = guilds[guild_id]
        return guild

    bot = MagicMock(spec=commands.Bot, runtime=runtime)
    bot.get_guild = get_guild
    return bot


async def _server(session: AsyncSession, guild_id: int) -> TenantRow:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
    return await make_tenant(session, id=tenant_id, workspace_id=str(guild_id))


async def _tenant(session: AsyncSession, guild_id: int) -> TenantRow:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(guild_id))
    tenant = await get_tenant(session, tenant_id)
    assert tenant is not None
    return tenant


async def _join(session: AsyncSession, tenant: TenantRow, account: Any = None) -> uuid.UUID:
    """Give the test person an account in `tenant`: a new one, or `account`."""
    principal = await make_platform_principal(
        session, platform="discord", external_id=str(USER_ID), tenant=tenant, account=account
    )
    return principal.account_id


async def _joined(sm: Sessions, *guild_ids: int) -> list[uuid.UUID]:
    """A separate account in each server, the first one used last."""
    async with sm.begin() as session:
        tenants = [await _server(session, guild_id) for guild_id in guild_ids]
        ids = [await _join(session, tenant) for tenant in tenants]
    async with sm.begin() as session:
        await make_usage_event(session, tenant=tenants[0], platform_user_id=str(USER_ID))
    return ids


async def _exists(sm: Sessions, account_id: uuid.UUID) -> bool:
    async with sm() as session:
        return await accounts.account_exists(session, account_id=account_id)


async def _run(bot: MagicMock, *, guild_id: int | None = None) -> tuple[MagicMock, Any]:
    """Run /privacy; the command's press and the card it answered with."""
    it = _make_press(guild_id=guild_id, client=bot)
    await PrivacyCog(bot).privacy.callback(PrivacyCog(bot), it)  # pyright: ignore[reportCallIssue, reportArgumentType]
    it.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    (sent,) = it.followup.send.await_args_list
    assert sent.kwargs["ephemeral"] is True
    return it, sent.kwargs["view"]


async def _press(
    bot: MagicMock, card: PrivacyCard, label: str, *, guild_id: int | None = None
) -> MagicMock:
    it = _make_press(card, guild_id=guild_id, client=bot)
    assert await card.interaction_check(it)
    await _find_button(card, label).callback(it)
    return it


def _picker(card: discord.ui.LayoutView) -> list[discord.ui.Select[Any]]:
    return [item for item in card.walk_children() if isinstance(item, discord.ui.Select)]


async def _pick(bot: MagicMock, card: PrivacyCard, server: str) -> MagicMock:
    it = _make_press(card, guild_id=None, client=bot)
    (picker,) = [p for p in _picker(card) if server in [o.label for o in p.options]]
    (picked,) = [o.value for o in picker.options if o.label == server]
    picker._values = [picked]  # type: ignore[attr-defined]  # as Discord's press fills it
    await picker.callback(it)
    return it


async def _preview(bot: MagicMock, card: PrivacyCard, *, guild_id: int | None = None) -> Any:
    it = await _press(bot, card, "🗑 Delete…", guild_id=guild_id)
    preview = _draws(it)[-1]
    assert isinstance(preview, CascadePreviewView)
    return preview


async def _form(
    bot: MagicMock, preview: PrivacyCard, *, guild_id: int | None = None
) -> DeleteConfirmModal:
    it = await _press(bot, preview, CONFIRM, guild_id=guild_id)
    return it.response.send_modal.await_args.args[0]


async def _submit(
    bot: MagicMock,
    form: DeleteConfirmModal,
    typed: str = "example-user",
    *,
    guild_id: int | None = None,
    user_id: int = USER_ID,
) -> MagicMock:
    form.name_in = SimpleNamespace(value=typed)  # type: ignore[assignment]
    it = _make_press(form.card, guild_id=guild_id, client=bot, user_id=user_id)
    await form.on_submit(it)
    return it


async def test_deleting_one_server_leaves_the_other_untouched(sm: Sessions) -> None:
    acme, beta = await _joined(sm, ACME, BETA)
    bot = _bot(sm)
    _, panel = await _run(bot)
    assert _text(panel).startswith("## 🔒 Your data in Acme\n")
    (picker,) = _picker(panel)
    assert [(o.label, o.default) for o in picker.options] == [("Acme", True), ("Beta", False)]

    picked = await _pick(bot, panel, "Beta")
    (panel_beta,) = _draws(picked)
    assert _text(panel_beta).startswith("## 🔒 Your data in Beta\n")
    assert [o.default for o in _picker(panel_beta)[0].options] == [False, True]

    preview = await _preview(bot, panel_beta)
    assert "Your data in **Beta** will be deleted. Your data in other servers stays." in _text(
        preview
    )
    form = await _form(bot, preview)
    assert "This deletes your data in **Beta**." in [
        item.content for item in form.walk_children() if isinstance(item, discord.ui.TextDisplay)
    ]
    done = await _submit(bot, form)
    receipt = _draws(done)[-1]
    assert "account in Beta has been deleted." in _text(receipt)
    assert _buttons(receipt) == []
    assert (await _exists(sm, acme), await _exists(sm, beta)) == (True, False)

    _, again = await _run(bot)
    assert _text(again).startswith("## 🔒 Your data in Acme\n")
    assert _picker(again) == [], "one server needs no dropdown"


async def test_the_server_this_conversation_is_with_comes_first(sm: Sessions) -> None:
    _, beta = await _joined(sm, ACME, BETA)
    async with sm.begin() as session:
        await make_dm_conversation(
            session,
            tenant=await _tenant(session, BETA),
            account_id=beta,
            route_key="555",
            external_user_id=str(USER_ID),
        )
    _, panel = await _run(_bot(sm))
    assert _text(panel).startswith("## 🔒 Your data in Beta\n")


async def test_one_account_in_two_servers_is_one_entry_that_names_both(sm: Sessions) -> None:
    async with sm.begin() as session:
        acme, beta = await _server(session, ACME), await _server(session, BETA)
        account = await make_account(session, tenant=acme)
        await _join(session, acme, account)
        await _join(session, beta, account)
    async with sm.begin() as session:
        await make_usage_event(session, tenant=acme, platform_user_id=str(USER_ID))
    bot = _bot(sm)
    _, panel = await _run(bot)
    assert _text(panel).startswith("## 🔒 Your data in Acme and Beta\n")
    assert _picker(panel) == []
    preview = await _preview(bot, panel)
    assert (
        "Your data in **Acme** and **Beta** will be deleted. These servers share one account."
        in _text(preview)
    )
    done = await _submit(bot, await _form(bot, preview))
    assert "account in Acme and Beta has been deleted." in _text(_draws(done)[-1])
    async with sm() as session:
        assert not await list_platform_principals_for_user(
            session, platform="discord", external_id=str(USER_ID)
        )


@pytest.mark.parametrize("change", ["replaced", "gone", "reaches another server"])
async def test_an_account_that_changed_since_it_was_shown_is_not_deleted(
    sm: Sessions, change: str
) -> None:
    (shown,) = await _joined(sm, ACME)
    bot = _bot(sm)
    _, panel = await _run(bot)
    form = await _form(bot, await _preview(bot, panel))
    async with sm.begin() as session:
        (principal,) = await list_platform_principals_for_user(
            session, platform="discord", external_id=str(USER_ID)
        )
        if change == "reaches another server":
            other = await _server(session, BETA)
            account = await accounts.get_account(session, shown)
            await _join(session, other, account)
            newer = shown
        else:
            newer = (await make_account(session, tenant=await _tenant(session, ACME))).id
            await relink_platform_principal(session, principal=principal, account_id=newer)
            if change == "gone":
                await accounts.delete_account(session, account_id=shown)
    told = await _submit(bot, form)
    end = _draws(told)[-1]
    assert _text(end).startswith(STALE)
    assert _buttons(end) == []
    assert await _exists(sm, newer)
    assert await _exists(sm, shown) is (change != "gone")


async def test_only_the_person_who_opened_it_can_act(sm: Sessions) -> None:
    (acme,) = await _joined(sm, ACME)
    bot = _bot(sm)
    _, panel = await _run(bot)
    preview = await _preview(bot, panel)
    form = await _form(bot, preview)
    for card in (panel, preview):
        other = _make_press(card, user_id=999, guild_id=None, client=bot)
        assert not await card.interaction_check(other)
        assert "Only the command invoker" in _text(
            other.response.send_message.await_args.kwargs["view"]
        )
    submitted = await _submit(bot, form, user_id=999)
    assert _text(submitted.response.send_message.await_args.kwargs["view"]) == STALE
    assert await _exists(sm, acme)


async def test_a_server_the_bot_has_left_is_listed_by_a_reference_and_deleted(
    sm: Sessions,
) -> None:
    _, left = await _joined(sm, ACME, LEFT)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(LEFT))
    await set_provision_status(sm, tenant_id=tenant_id, archive=True)
    name = f"Unnamed server #{tenant_id.hex[:8]}"
    bot = _bot(sm)
    _, panel = await _run(bot)
    (panel_left,) = _draws(await _pick(bot, panel, name))
    assert _text(panel_left).startswith(f"## 🔒 Your data in {name}\n")
    await _submit(bot, await _form(bot, await _preview(bot, panel_left)))
    assert not await _exists(sm, left)


async def test_two_servers_with_one_name_are_told_apart(sm: Sessions) -> None:
    await _joined(sm, ACME, BETA)
    _, panel = await _run(_bot(sm, g103="ACME"))
    first, second = [o.label for o in _picker(panel)[0].options]
    assert (first[:6], second[:6]) == ("Acme #", "ACME #") and first[5:] != second[5:]


async def test_a_failed_read_says_it_could_not_check() -> None:
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/x")
    for guild_id in (None, ACME):
        _, card = await _run(_bot(async_sessionmaker(engine)), guild_id=guild_id)
        text = _text(card)
        assert text.startswith("I couldn't check what is stored about you.\n\nTry again")
        assert "no daimon account" not in text
    await engine.dispose()


async def test_looking_creates_nothing(sm: Sessions) -> None:
    _, card = await _run(_bot(sm))
    assert "You have no daimon account." in _text(card)
    async with sm() as session:
        assert not await list_platform_principals_for_user(
            session, platform="discord", external_id=str(USER_ID)
        )


async def test_more_servers_than_one_dropdown_holds(sm: Sessions) -> None:
    ids = [1000 + n for n in range(27)]
    await _joined(sm, *ids)
    bot = _bot(sm, **{f"g{i}": f"Server {i}" for i in ids})
    _, panel = await _run(bot)
    assert [len(p.options) for p in _picker(panel)] == [25, 2]
    last = _picker(panel)[1].options[1].label
    (picked,) = _draws(await _pick(bot, panel, last))
    assert _text(picked).startswith(f"## 🔒 Your data in {last}\n")


@pytest.mark.parametrize("guild_id", [None, ACME])
async def test_export_shows_the_summary_and_goes_back(sm: Sessions, guild_id: int | None) -> None:
    await _joined(sm, ACME, BETA)
    bot = _bot(sm)
    _, panel = await _run(bot, guild_id=guild_id)
    if guild_id is not None:
        assert _text(panel).startswith("## 🔒 Your data\n"), "a server's panel is about it alone"
        assert _picker(panel) == []
    (export,) = _draws(await _press(bot, panel, "📤 Export", guild_id=guild_id))
    where = "\n-# in Acme" if guild_id is None else ""
    assert _text(export) == (
        f"## 📤 Privacy export (summary){where}\ndaimon holds:\n- **1** linked account"
    )
    (back,) = _draws(await _press(bot, export, "◀ Back", guild_id=guild_id))
    assert (_text(back), _buttons(back)) == (_text(panel), _buttons(panel))


@pytest.mark.parametrize("guild_id", [None, ACME])
async def test_a_wrong_username_is_said_and_can_be_corrected(
    sm: Sessions, guild_id: int | None
) -> None:
    (acme,) = await _joined(sm, ACME)
    bot = _bot(sm)
    _, panel = await _run(bot, guild_id=guild_id)
    preview = await _preview(bot, panel, guild_id=guild_id)
    if guild_id is not None:
        assert "will be deleted." not in _text(preview), "a server's preview reads as before"
    wrong = await _submit(
        bot, await _form(bot, preview, guild_id=guild_id), "maya", guild_id=guild_id
    )
    _assert_said(
        wrong,
        preview,
        "That isn't your username, so nothing was deleted.\n\n"
        "To try again, press confirm and type `example-user`.",
    )
    assert await _exists(sm, acme)
    await _submit(bot, await _form(bot, preview, guild_id=guild_id), guild_id=guild_id)
    assert not await _exists(sm, acme)


async def test_done_and_a_timeout_remove_the_message_but_not_a_result(sm: Sessions) -> None:
    await _joined(sm, ACME)
    bot = _bot(sm)
    done = await _press(bot, (await _run(bot))[1], "✓ Done")
    done.delete_original_response.assert_awaited_once_with()

    opened, panel = await _run(bot)
    await panel.on_timeout()
    opened.delete_original_response.assert_awaited_once_with()

    drew = await _press(bot, panel, "🗑 Delete…")
    preview: Any = _draws(drew)[-1]
    assert panel.is_finished(), "its idle time would delete the preview"
    form = await _form(bot, preview)
    await preview.on_timeout()
    drew.delete_original_response.assert_awaited_once_with()

    submitted = await _submit(bot, form)
    assert "has been deleted." in _text(_draws(submitted)[-1])
    assert preview.is_finished(), "its idle time would delete the result"
    submitted.delete_original_response.assert_not_awaited()


async def test_a_form_left_open_deletes_nothing_and_keeps_the_result(sm: Sessions) -> None:
    await _joined(sm, ACME)
    bot = _bot(sm)
    preview = await _preview(bot, (await _run(bot))[1])
    first, second = await _form(bot, preview), await _form(bot, preview)
    await _submit(bot, first)
    late = await _submit(bot, second)
    assert _draws(late) == []
    assert _text(late.response.send_message.await_args.kwargs["view"]) == (
        "This form is no longer open, so it deleted nothing.\n\nRun /privacy to start again."
    )


async def test_the_form_opens_for_the_longest_username() -> None:
    for user_name, label in (
        ("example-user", "Type 'example-user' to confirm"),
        ("m" * 32, "Type your username to confirm"),  # Discord takes 45 characters
    ):
        panel = _make_panel(user_name=user_name)
        card = CascadePreviewView(panel, preview=_make_preview(), scope=())
        form = DeleteConfirmModal(panel, card=card)
        assert (form.name_in.label, form.name_in.placeholder) == (label, user_name)
