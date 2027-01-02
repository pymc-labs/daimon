"""Workflow cards on Discord: presses, the run form, `/workflows`, the run card editor and
mention starts.

Every decision is `daimon.core.workflows.chat_cards`, as the person who pressed; this module
only reads the press, shows the answer and posts or edits the cards.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Self, cast

import structlog
from daimon.adapters.discord.checks import PressRefused, card_presser, is_member_guild_admin
from daimon.adapters.discord.names import server_name_of
from daimon.adapters.discord.posted_controls.view import build_card_view
from daimon.adapters.discord.press import tell_presser
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.config import Settings
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.posted_controls import PostedCard, dm_card
from daimon.core.stores.tenants import get_tenant
from daimon.core.thread_naming import strip_mentions
from daimon.core.web_links import Assignment, TenantLinks, WebAt, links_at, panel_links
from daimon.core.workflows import chat_cards, mentions
from daimon.core.workflows.chat_cards import ChatPlace, Presser, RunForm
from daimon.core.workflows.mentions import Mention
from daimon.core.workflows.runs import Sessions
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.bot import DaimonBot

log = structlog.get_logger()

#: A Discord modal holds at most five text inputs.
FORM_LIMIT = 5
_NONE = discord.AllowedMentions.none()
#: A press in a direct message that Daimon failed on, or whose presser it could not check.
_NOT_DONE: Final = (
    "Daimon could not finish this, or could not check that you are still in the server. Press "
    "the button again in a minute. If this happens again, ask an admin or an owner."
)

ChannelFetcher = Callable[[int], Awaitable[object]]


async def _dm_presser(
    interaction: discord.Interaction, runtime: DiscordRuntime, custom_id: str, comment: str | None
) -> Presser | None:
    """A press in a private message, as its card's workspace's. The presser must still be in
    that server; a decision also carries their admin standing there now. A press that may open
    a form is let through without that read, which could outlast Discord's three seconds:
    `_answer` and the form's submit read it before anything is done."""
    tenant_id = await chat_cards.tenant_of(runtime.sessionmaker, custom_id)
    if tenant_id is None:
        return None
    parsed = chat_cards.parse_custom_id(custom_id)
    if parsed is not None and parsed[1] in chat_cards.FORM_ACTIONS and comment is None:
        return Presser(tenant_id, "discord", str(interaction.user.id))
    who = await card_presser(interaction, runtime, tenant_id)
    decides = chat_cards.decides(custom_id, comment=comment)
    return Presser(tenant_id, "discord", who.user_id, admin=who.admin if decides else None)


def _presser(
    interaction: discord.Interaction, custom_id: str = "", comment: str | None = None
) -> Presser | None:
    if interaction.guild_id is None:
        return None
    tenant = derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))
    channel = interaction.channel
    in_thread = isinstance(channel, discord.Thread)
    member, admin = interaction.user, None
    if isinstance(member, discord.Member) and chat_cards.decides(custom_id, comment=comment):
        admin = is_member_guild_admin(member, guild_owner_id=member.guild.owner_id)
    return Presser(
        tenant,
        "discord",
        str(interaction.user.id),
        channel_id=str(channel.parent_id) if in_thread else str(interaction.channel_id),
        thread_id=str(channel.id) if in_thread else None,
        admin=admin,
    )


def web_at(runtime: DiscordRuntime, fetch_channel: ChannelFetcher) -> WebAt:
    """The web links a workflow card may offer at a channel or thread, where `web_awareness`
    is On there. A channel id that is a thread resolves to its parent channel."""

    async def at(
        tenant_id: uuid.UUID, channel_id: str | None, thread_id: str | None
    ) -> TenantLinks | None:
        if thread_id is None and channel_id is not None and channel_id.isdigit():
            try:
                found = await fetch_channel(int(channel_id))
            except discord.HTTPException:
                found = None  # Unknown: treated as a plain channel.
            if isinstance(found, discord.Thread):
                channel_id, thread_id = str(found.parent_id), channel_id
        return await links_at(
            runtime.sessionmaker,
            runtime.settings,
            FeaturePlace.of(tenant_id, "discord", channel_id, thread_id),
            panel_links(runtime.settings.web, tenant_id, admin=False),
            Assignment(runtime.deployment_default, runtime.anthropic, runtime.resolver_cache),
        )

    return at


def card_text(components: Sequence[Any]) -> str:
    """The text a posted card shows, read back from its components."""
    parts: list[str] = []
    for component in components:
        if isinstance(component, discord.components.TextDisplay):
            parts.append(component.content)
        parts.append(card_text(getattr(component, "children", ())))
    return "\n\n".join(p for p in parts if p)


async def card_editor(
    fetch_channel: ChannelFetcher,
    place: ChatPlace,
    card: PostedCard,
    *,
    client: discord.Client | None = None,
    tenant_id: uuid.UUID | None = None,
) -> None:
    """Edit the card at `place`; the follower calls it at most every few seconds. In a direct
    message it names the server of `tenant_id`."""
    channel = await fetch_channel(int(place.channel_id))
    if not isinstance(channel, discord.abc.Messageable):
        return
    if client is not None and tenant_id is not None and isinstance(channel, discord.DMChannel):
        card = dm_card(card, server_name_of(client, tenant_id))
    message = cast(Any, channel).get_partial_message(int(place.message_id))
    await message.edit(view=build_card_view(card), allowed_mentions=_NONE)


def card_sender(
    sm: Sessions,
    open_dm: Callable[[int, int], Awaitable[discord.abc.Messageable]],
    *,
    client: discord.Client | None = None,
) -> chat_cards.CardSender:
    """A publish request card to one admin, in a direct message, if still a server member."""

    async def send(tenant_id: uuid.UUID, user: str, card: PostedCard) -> ChatPlace | None:
        async with sm() as session:
            tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            return None
        dm = await open_dm(int(tenant.external_id), int(user))
        if client is not None:
            card = dm_card(card, server_name_of(client, tenant_id))
        sent = await dm.send(view=build_card_view(card), allowed_mentions=_NONE)
        return ChatPlace("discord", str(sent.channel.id), str(sent.id))

    return send


def _expired(custom_id: str) -> None:
    log.info(
        "workflow_card.press_expired",
        custom_id=custom_id,
        reason="interaction_gone",
        rule="discord_interaction_window",
    )


async def _say(interaction: discord.Interaction, text: str, link: str | None = None) -> None:
    await tell_presser(interaction, f"{text}\n{link}" if link else text)


async def _open(
    interaction: discord.Interaction,
    tenant_id: uuid.UUID,
    run: Callable[..., Awaitable[str | None]],
) -> None:
    """Post a run card in the pressed card's channel and start the run on it."""
    channel = interaction.channel
    bot = cast("DaimonBot", interaction.client)
    if not isinstance(channel, discord.abc.Messageable):
        await _say(interaction, chat_cards.UNAVAILABLE)
        return

    async def post(card: PostedCard) -> ChatPlace:
        if interaction.guild_id is None:
            card = dm_card(card, server_name_of(bot, tenant_id))
        sent = await channel.send(view=build_card_view(card), allowed_mentions=_NONE)
        return ChatPlace("discord", str(sent.channel.id), str(sent.id))

    async def edit(place: ChatPlace, card: PostedCard) -> None:
        fetch = bot._channel_by_id  # pyright: ignore[reportPrivateUsage]
        await card_editor(fetch, place, card, client=bot, tenant_id=tenant_id)

    refusal = await run(post=post, edit=edit)
    if refusal:
        await _say(interaction, refusal)


class RunFormModal(discord.ui.Modal):
    """A workflow's inputs, typed in; submitting posts a run card and starts the run. Decline's
    comment box (`chat_cards.decline_form`) sends its press again with what was typed."""

    def __init__(self, form: RunForm) -> None:
        super().__init__(title=form.title, custom_id=form.submit_id, timeout=600)
        self.form = form
        self.inputs: dict[str, discord.ui.TextInput[Self]] = {}
        for field in form.fields:
            hint = " or ".join(field.choices) if field.choices else None
            box: discord.ui.TextInput[Self] = discord.ui.TextInput(
                label=field.label,
                required=field.required,
                default=field.default or None,
                placeholder=(hint or "")[:100] or None,
                max_length=min(field.max_length or 4000, 4000),
                style=discord.TextStyle.short if field.kind != "text" else discord.TextStyle.long,
            )
            self.inputs[field.key] = box
            self.add_item(box)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if chat_cards.parse_custom_id(self.form.submit_id) is not None:
            comment = self.inputs[chat_cards.COMMENT_KEY].value
            await press_card(interaction, self.form.submit_id, comment=comment)
            return
        bot = cast("DaimonBot", interaction.client)
        runtime = bot.runtime
        await interaction.response.defer()
        try:
            presser = _presser(interaction) or await _dm_presser(
                interaction, runtime, self.form.submit_id, None
            )
        except PressRefused as refused:
            await _say(interaction, str(refused))
            return
        if presser is None:
            await _say(interaction, chat_cards.UNAVAILABLE)
            return
        submitted = await chat_cards.submit_form(
            runtime.sessionmaker,
            runtime.settings,
            presser=presser,
            form_id=self.form.submit_id,
            raw={key: box.value for key, box in self.inputs.items()},
            limit=FORM_LIMIT,
            client=runtime.anthropic,
        )
        if isinstance(submitted, str):
            await _say(interaction, submitted)
            return
        env, form, inputs = submitted

        async def run(**io: Any) -> None:  # noqa: ANN401 - post and edit
            await chat_cards.open_run(
                env,
                form.workflow_id,
                inputs,
                test=form.test,
                name=form.title,
                links=web_at(runtime, bot._channel_by_id),  # pyright: ignore[reportPrivateUsage]
                **io,
            )

        await _open(interaction, presser.tenant_id, run)


class WorkflowCardControl(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.LayoutView]],
    template=chat_cards.CUSTOM_ID_PATTERN,
):
    """A button on a workflow card, rebuilt from its custom_id after restarts."""

    def __init__(self, button: discord.ui.Button[discord.ui.LayoutView]) -> None:
        super().__init__(button)

    @classmethod
    async def from_custom_id(
        cls,
        interaction: discord.Interaction,
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls(discord.ui.Button(label=getattr(item, "label", None), custom_id=match[0]))

    async def callback(self, interaction: discord.Interaction) -> None:
        await press_card(interaction, self.item.custom_id or "")


async def press_card(
    interaction: discord.Interaction, custom_id: str, *, comment: str | None = None
) -> None:
    """A press on a workflow card, or Decline's comment box sent (`comment`), answered on
    the card."""
    bot = cast("DaimonBot", interaction.client)
    parsed = chat_cards.parse_custom_id(custom_id)
    # A form must be a press's first answer; any other is deferred before its checks
    # (a publish's, or a member lookup, take seconds), past Discord's three-second window.
    if parsed is not None and (parsed[1] not in chat_cards.FORM_ACTIONS or comment is not None):
        try:
            await interaction.response.defer()
        except discord.NotFound:
            _expired(custom_id)
            return
    message = interaction.message
    failed = _NOT_DONE if interaction.guild_id is None else chat_cards.UNAVAILABLE
    try:
        presser = _presser(interaction, custom_id, comment) or await _dm_presser(
            interaction, bot.runtime, custom_id, comment
        )
    except PressRefused as refused:
        await _say(interaction, str(refused))
        return
    if presser is None or message is None:
        await _say(interaction, failed)
        return
    runtime = bot.runtime
    try:
        pressed = await chat_cards.press(
            runtime.sessionmaker,
            runtime.settings,
            presser=presser,
            custom_id=custom_id,
            place=ChatPlace("discord", str(message.channel.id), str(message.id)),
            links=web_at(runtime, bot._channel_by_id),  # pyright: ignore[reportPrivateUsage]
            card_text=card_text(message.components),
            form_limit=FORM_LIMIT,
            client=runtime.anthropic,
            comment=comment,
        )
    except Exception:
        # Boundary: a failed press must answer the presser, not leave the click hanging.
        log.exception("workflow_card.press_failed", custom_id=custom_id)
        await _say(interaction, failed)
        return
    try:
        await _answer(interaction, pressed, presser)
    except discord.NotFound:
        _expired(custom_id)


async def _answer(
    interaction: discord.Interaction, pressed: chat_cards.Pressed, presser: Presser
) -> None:
    bot = cast("DaimonBot", interaction.client)
    runtime = bot.runtime
    if pressed.form is not None:
        await interaction.response.send_modal(RunFormModal(pressed.form))
    elif pressed.card is not None:
        card = pressed.card
        if interaction.guild_id is None:
            card = dm_card(card, server_name_of(bot, presser.tenant_id))
        view = build_card_view(card)
        if interaction.response.is_done():
            await interaction.edit_original_response(view=view, allowed_mentions=_NONE)
        else:
            await interaction.response.edit_message(view=view, allowed_mentions=_NONE)
    elif pressed.start is not None:
        if not interaction.response.is_done():
            await interaction.response.defer()
        workflow_id, test = pressed.start
        if interaction.guild_id is None:
            try:  # The press was let through as one that could open a form.
                await card_presser(interaction, runtime, presser.tenant_id)
            except PressRefused as refused:
                await _say(interaction, str(refused))
                return

        async def run(**io: Any) -> str | None:  # noqa: ANN401 - post and edit
            return await chat_cards.open_pressed(
                runtime.sessionmaker,
                runtime.settings,
                presser,
                workflow_id,
                test=test,
                links=web_at(runtime, bot._channel_by_id),  # pyright: ignore[reportPrivateUsage]
                client=runtime.anthropic,
                **io,
            )

        await _open(interaction, presser.tenant_id, run)
    else:
        await _say(interaction, pressed.say or chat_cards.UNAVAILABLE, pressed.link)


class WorkflowPicker(discord.ui.Select[discord.ui.LayoutView]):
    """The `/workflows` list: picking one shows its card in place."""

    def __init__(self, rows: list[tuple[str, str, str]]) -> None:
        options = [discord.SelectOption(label=n, value=i, description=s) for i, n, s in rows]
        super().__init__(
            custom_id=chat_cards.PICK_ID, placeholder="Pick a workflow", options=options
        )

    async def callback(self, interaction: discord.Interaction) -> None:
        bot = cast("DaimonBot", interaction.client)
        presser = _presser(interaction)
        if presser is None:
            await _say(interaction, chat_cards.UNAVAILABLE)
            return
        runtime = bot.runtime
        card = await chat_cards.pick(
            runtime.sessionmaker,
            runtime.settings,
            presser,
            self.values[0],
            web_at(runtime, bot._channel_by_id),  # pyright: ignore[reportPrivateUsage]
        )
        await interaction.response.edit_message(view=build_card_view(card), allowed_mentions=_NONE)


async def workflows_panel(
    sm: async_sessionmaker[AsyncSession], settings: Settings, interaction: discord.Interaction
) -> tuple[discord.ui.LayoutView | None, str | None]:
    """The panel for the person who asked, or the refusal to show them."""
    presser = _presser(interaction)
    if presser is None:
        return None, chat_cards.UNAVAILABLE
    listed = await chat_cards.list_for(sm, settings, presser)
    if isinstance(listed, str):
        return None, listed
    view = build_card_view(chat_cards.notice(chat_cards.panel_headline(listed)))
    if rows := chat_cards.panel_rows(listed):
        row: discord.ui.ActionRow[discord.ui.LayoutView] = discord.ui.ActionRow()
        row.add_item(WorkflowPicker(rows))
        view.add_item(row)
    view.timeout = 600
    return view, None


__all__ = [
    "FORM_LIMIT",
    "RunFormModal",
    "WorkflowCardControl",
    "card_editor",
    "card_text",
    "listens_for",
    "press_card",
    "web_at",
    "workflows_panel",
]


def _mention(message: discord.Message) -> Mention | None:
    """A tag of Daimon as a workflow sees it; None for one no workflow listens to."""
    channel = message.channel
    guild = message.guild
    if guild is None or message.author.bot:
        return None
    thread = channel if isinstance(channel, discord.Thread) else None
    return Mention(
        tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(guild.id)),
        platform="discord",
        author=str(message.author.id),
        message_id=str(message.id),
        text=strip_mentions(message.content),
        channel_id=str(thread.parent_id if thread else channel.id),
        thread_id=str(thread.id) if thread else None,
        files=tuple(a.filename for a in message.attachments),
        link=message.jump_url,
        thread_link=thread.jump_url if thread else None,
    )


async def listens_for(runtime: DiscordRuntime, message: discord.Message) -> bool:
    """Whether a workflow listens for this tag of Daimon, whoever wrote it. Starts nothing."""
    mention = _mention(message)
    return mention is not None and await mentions.listens_for(
        runtime.sessionmaker, runtime.settings, mention, datetime.now(UTC)
    )


async def claim_mention(
    runtime: DiscordRuntime,
    message: discord.Message,
    fetch_channel: ChannelFetcher,
    *,
    may_start: Callable[[], bool] = lambda: True,
) -> bool:
    """Start the workflow a tag of Daimon triggers here; True when it did (no turn follows).
    `may_start`: see `mentions.claim_mention`."""
    if (mention := _mention(message)) is None:
        return False
    claimed = await mentions.claim_mention(
        runtime.sessionmaker,
        runtime.settings,
        mention,
        web_at(runtime, fetch_channel),
        datetime.now(UTC),
        may_start=may_start,
    )
    if claimed is None:
        return False
    if claimed.card is not None:
        sent = await message.reply(view=build_card_view(claimed.card), allowed_mentions=_NONE)
        if claimed.run_id is not None:
            place = ChatPlace("discord", str(sent.channel.id), str(sent.id))
            await chat_cards.show_on_card(runtime.sessionmaker, claimed.run_id, place)
    return True
