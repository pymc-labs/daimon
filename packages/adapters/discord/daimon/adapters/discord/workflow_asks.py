"""A workflow ask's buttons, its answer form and typed answers on Discord.

`AskButton` is a dynamic item (`wfa:` ids, see `daimon.core.workflows.answers`), so a press
dispatches after a restart; Answer and a reject open `AskModal`. `claim_message` is what the
message handlers run before admitting a turn. An answer that settles the ask shows on the
question itself at once, in the words the queued update writes on every copy. The rules are
core's: the press or reply is checked against the ask posted as that message, and Discord's
channel access is the outer boundary.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final, Self, cast
from uuid import UUID

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import tell_presser
from daimon.core.delivery import PLATFORM_LIMITS, fit
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.membership import Membership
from daimon.core.message_split import split_fenced
from daimon.core.outbound.mentions import RenderedPost
from daimon.core.stores import workflow_waits
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.thread_naming import strip_mentions
from daimon.core.workflows import answers
from daimon.core.workflows.answers import Attachment
from daimon.core.workflows.delivery import is_direct, post_text
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.runtime import DiscordRuntime

__all__ = [
    "AskButton",
    "answered_before",
    "ask_view",
    "awaits",
    "claim_message",
    "post_words",
    "settled_words",
]

log = structlog.get_logger(__name__)
LIMITS = PLATFORM_LIMITS["discord"]
MAX_CHARS = 2000
_NONE = discord.AllowedMentions.none()
#: What a reply in a direct message reads when Daimon failed on it.
_NOT_READ: Final = (
    "Your message was not read, because Daimon had a problem. Send it again in a minute. "
    "If this happens again, tell an admin or an owner."
)


async def post_words(
    sm: async_sessionmaker[AsyncSession],
    client: discord.Client | None,
    row: DeliveryRow,
    *,
    link: str | None = None,
    lines: Sequence[str] = (),
) -> RenderedPost:
    """A workflow post's words on Discord; a direct message's name its server."""
    server = None
    if client is not None and is_direct(row):
        async with sm() as session:
            tenant = await get_tenant(session, row.tenant_id)
        server = None if tenant is None else server_name(client, tenant.external_id)
    return await post_text(sm, row, "discord", link=link, lines=lines, server=server)


def settled_words(text: str) -> str:
    """What the message with an ask's buttons reads once it is over. A question too long for
    one message keeps its start on the ones before, as when it was posted."""
    return split_fenced(text, MAX_CHARS, word_boundary=True)[-1]


def _runtime(interaction: discord.Interaction) -> DiscordRuntime:
    return cast("Any", interaction.client).runtime


async def _asked_in(
    runtime: DiscordRuntime, client: discord.Client, message_id: str, user_id: int
) -> tuple[UUID, ...] | str:
    """The server of the question at `message_id` in a direct message, while the person is in
    it; none when no question is there, or why this person cannot answer it."""
    async with runtime.sessionmaker() as session:
        tenant_id = await workflow_waits.tenant_of_post(
            session, platform="discord", message_id=message_id
        )
        tenant = None if tenant_id is None else await get_tenant(session, tenant_id)
    if tenant is None:
        return ()
    resolver = runtime.turn_deps.membership_resolver
    found = (
        Membership()
        if resolver is None
        else await resolver.resolve(tenant.id, tenant.external_id, str(user_id))
    )
    server = server_name(client, tenant.external_id) or "the server this question is from"
    if found.is_member is None:
        return (
            f"Your answer was not saved, because Daimon could not check that you are in {server}. "
            "Try again in a minute."
        )
    if not found.is_member:
        return f"You are no longer in {server}, so you can't answer this."
    return (tenant.id,)


async def _failed(interaction: discord.Interaction, err: Exception) -> None:
    log.exception("workflow_ask.press_failed", err_type=type(err).__name__)
    await tell_presser(interaction, answers.NOT_SAVED)


async def _press(
    interaction: discord.Interaction,
    at: answers.Pressed,
    route: str,
    *,
    values: dict[str, JsonValue] | None = None,
    comment: str | None = None,
) -> None:
    """Take the press, answer the ask with it, and show the result where the person looks:
    on the question when it is over, else as a line or notice for them."""
    runtime = _runtime(interaction)
    try:
        # Silent everywhere: an answer needs no message beside the question.
        await interaction.response.defer()
        if at.tenant_ids is None:
            where = await _asked_in(runtime, interaction.client, at.message_id, interaction.user.id)
            if isinstance(where, str):
                await tell_presser(interaction, where)
                return
            at = replace(at, tenant_ids=where)
        claimed = await answers.press(
            runtime.sessionmaker,
            runtime.settings,
            at=at,
            author=str(interaction.user.id),
            route=route,
            values=values,
            comment=comment,
        )
    except Exception as err:  # named boundary: a failed press still answers the person
        await _failed(interaction, err)
        return
    if claimed.update is None:
        await tell_presser(interaction, claimed.text or answers.NOT_SAVED)
        return
    try:
        words = await post_words(runtime.sessionmaker, interaction.client, claimed.update)
        await interaction.edit_original_response(
            content=settled_words(words.text), view=None, allowed_mentions=_NONE
        )
    except Exception as err:  # named boundary: the answer is saved and its update queued
        log.warning("workflow_ask.edit_failed", err_type=type(err).__name__)


class AskModal(discord.ui.Modal):
    """An ask's answer: one text box, a form's fields, or a reject's reason."""

    def __init__(self, form: answers.AskForm, *, route: str, at: answers.Pressed) -> None:
        super().__init__(title=form.title or "Answer")
        self._route = route
        self._at = at
        self._inputs: dict[str, discord.ui.TextInput[AskModal]] = {}
        self._picks: dict[str, discord.ui.Select[AskModal]] = {}
        for box in fit(form.fields, LIMITS.fields, what="fields", platform="discord"):
            if box.choices:
                choices = fit(box.choices, LIMITS.choices, what="choices", platform="discord")
                pick: discord.ui.Select[AskModal] = discord.ui.Select(
                    options=[discord.SelectOption(label=c[:100]) for c in choices],
                    min_values=1 if box.required else 0,
                    required=box.required,
                )
                self._picks[box.name] = pick
                self.add_item(discord.ui.Label(text=box.title[:45] or box.name, component=pick))
                continue
            text: discord.ui.TextInput[AskModal] = discord.ui.TextInput(
                label=box.title[:45] or box.name,
                style=discord.TextStyle.paragraph,
                max_length=min(box.max_length or 4000, LIMITS.text, 4000),
                required=box.required,
            )
            self._inputs[box.name] = text
            self.add_item(text)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        values = {name: str(box.value or "") for name, box in self._inputs.items()}
        values |= {name: (pick.values or [""])[0] for name, pick in self._picks.items()}
        sent, comment = answers.form_answer(self._route, values)
        await _press(interaction, self._at, self._route, values=sent, comment=comment)


class AskButton(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.View]],
    template=r"wfa:(?P<wait>[0-9a-f-]{36}):(?P<route>[\w-]{1,64})",
):
    """One of an ask's buttons, rebuilt from its id alone."""

    def __init__(self, button: answers.Button | None = None, *, custom_id: str = "") -> None:
        super().__init__(
            discord.ui.Button(
                style=discord.ButtonStyle.primary
                if button and button.primary
                else discord.ButtonStyle.secondary,
                label=button.label[:80] if button else "Answer",
                custom_id=button.custom_id if button else custom_id,
            )
        )

    @classmethod
    async def from_custom_id(  # type: ignore[override]  # discord.py's ClientT is a free TypeVar
        cls,
        interaction: discord.Interaction,
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        return cls(custom_id=match.string)

    async def callback(self, interaction: discord.Interaction) -> None:  # type: ignore[override]
        # Dynamic-item dispatch swallows errors, so this boundary answers the press itself.
        try:
            parsed = answers.parse_action(self.item.custom_id or "")
            if parsed is None or interaction.message is None:
                return
            wait_id, route = parsed
            message = interaction.message
            guild = None if interaction.guild is None else str(interaction.guild.id)
            at = answers.Pressed(
                platform="discord",
                tenant_ids=None
                if guild is None
                else (derive_tenant_uuid(platform="discord", workspace_id=guild),),
                channel_id=str(message.channel.id),
                message_id=str(message.id),
                wait_id=wait_id,
            )
            form = await answers.ask_form(_runtime(interaction).sessionmaker, at=at, route=route)
            if form is not None and form.fields:
                await interaction.response.send_modal(AskModal(form, route=route, at=at))
                return
        except Exception as err:
            await _failed(interaction, err)
            return
        await _press(interaction, at, route)


def ask_view(ask: dict[str, Any]) -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    # The primary button is the last, and a cut keeps it.
    buttons = fit(
        answers.buttons(ask), LIMITS.routes, what="routes", platform="discord", keep_last=True
    )
    for button in buttons:
        view.add_item(AskButton(button))
    return view


def _files(runtime: DiscordRuntime, message: discord.Message) -> answers.Ingest | None:
    """The message's attachments as Files API refs, read when it answers an ask."""
    attached = [a for a in message.attachments if 0 < a.size <= answers.MAX_FILE_BYTES][
        : answers.MAX_FILES
    ]
    if not attached:
        return None

    async def ingest() -> list[dict[str, JsonValue]]:
        read: list[Attachment] = []
        for attachment in attached:
            try:
                content = await attachment.read()
            except discord.HTTPException as err:
                log.warning("workflow_ask.file_read_failed", err_type=type(err).__name__)
                continue
            mime = attachment.content_type or "application/octet-stream"
            read.append(Attachment(attachment.filename, mime.split(";")[0], content))
        return await answers.ingest_files(runtime.anthropic, read)

    return ingest


async def claim_message(
    runtime: DiscordRuntime,
    message: discord.Message,
    tenant_ids: tuple[Any, ...],
    client: discord.Client | None = None,
) -> bool:
    """Answer an ask with `message` when it is in an ask's thread or replies to an ask. In a
    direct message (`client`) `_claim_direct` does it, for the server the question is from.

    True when the message was the ask's (answered, refused or hinted): no turn follows."""
    if message.author.bot:
        return False
    reference = message.reference
    reply_to = None if reference is None else reference.message_id
    if client is not None:
        return reply_to is not None and await _claim_direct(runtime, message, reply_to, client)
    claimed = await _claim(runtime, message, tenant_ids, reply_to, _files(runtime, message))
    if claimed is None:
        return False
    if claimed.text is not None:
        await message.reply(view=notice_card(claimed.text), allowed_mentions=_NONE)
    return True


async def _claim(
    runtime: DiscordRuntime,
    message: discord.Message,
    tenant_ids: tuple[UUID, ...],
    reply_to: int | None,
    files: answers.Ingest | None,
) -> answers.Claimed | None:
    return await answers.claim_reply(
        runtime.sessionmaker, runtime.settings, _reply(message, tenant_ids, reply_to, files)
    )


def _reply(
    message: discord.Message,
    tenant_ids: tuple[UUID, ...],
    reply_to: int | None,
    files: answers.Ingest | None,
) -> answers.Reply:
    in_thread = isinstance(message.channel, discord.Thread)
    return answers.Reply(
        platform="discord",
        tenant_ids=tenant_ids,
        author=str(message.author.id),
        message_id=str(message.id),
        text=strip_mentions(message.content),
        thread_id=str(message.channel.id) if in_thread else None,
        reply_to=None if reply_to is None else str(reply_to),
        files=files,
        edited=message.edited_at is not None,
    )


async def answered_before(
    runtime: DiscordRuntime, message: discord.Message, tenant_id: UUID
) -> bool:
    """Whether a server's `message` answered an ask already. Offers it to none."""
    reference = message.reference
    reply_to = None if reference is None else reference.message_id
    return await answers.answered_before(
        runtime.sessionmaker, _reply(message, (tenant_id,), reply_to, None)
    )


async def awaits(runtime: DiscordRuntime, message: discord.Message, tenant_id: UUID) -> bool:
    """Whether `claim_message` would take a server's `message`. Decides nothing."""
    reference = message.reference
    reply_to = None if reference is None else reference.message_id
    return await answers.awaits_reply(
        runtime.sessionmaker, _reply(message, (tenant_id,), reply_to, None)
    )


async def _claim_direct(
    runtime: DiscordRuntime, message: discord.Message, reply_to: int, client: discord.Client
) -> bool:
    """A reply in a direct message: the question it settles changes at once, and the person
    reads why when it, or one of its files, was not saved."""
    replied = None if message.reference is None else message.reference.resolved
    if isinstance(replied, discord.Message) and replied.reference is not None:
        # A reminder is itself a reply to its question.
        reply_to = replied.reference.message_id or reply_to
    ingest = _files(runtime, message)
    saved: list[dict[str, JsonValue]] = []

    async def files() -> list[dict[str, JsonValue]]:
        saved.extend([] if ingest is None else await ingest())
        return saved

    try:
        where = await _asked_in(runtime, client, str(reply_to), message.author.id)
        claimed = (
            answers.Claimed("refused", where)
            if isinstance(where, str)
            else await _claim(runtime, message, where, reply_to, ingest and files)
        )
    except Exception as err:  # named boundary: a reply that failed still hears back
        log.exception("workflow_ask.reply_failed", err_type=type(err).__name__)
        claimed = answers.Claimed("refused", _NOT_READ)
    if claimed is None:
        return False
    said = [claimed.text] if claimed.text else []
    sent = len(message.attachments)
    if claimed.status == "answered" and len(saved) < sent:
        said.append(
            f"{sent - len(saved)} of {sent} files did not go with your answer. An answer takes "
            f"up to {answers.MAX_FILES} files of {answers.MAX_FILE_BYTES // 1_000_000} MB each."
        )
    if said:
        await message.reply(view=notice_card("\n".join(said)), allowed_mentions=_NONE)
    if claimed.update is not None:
        try:
            words = await post_words(runtime.sessionmaker, client, claimed.update)
            asked = cast("discord.DMChannel", message.channel).get_partial_message(
                int(claimed.update.target["message_id"])
            )
            await asked.edit(content=settled_words(words.text), view=None, allowed_mentions=_NONE)
        except Exception as err:  # named boundary: the answer is saved and its update queued
            log.warning("workflow_ask.edit_failed", err_type=type(err).__name__)
    return True
