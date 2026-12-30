"""Discord's `ConfirmationHook`: post a confirmation card, wait for its button.

The card's words and states come from `daimon.core.posted_controls.confirmation`;
this module only draws them as a components-v2 `LayoutView` with Approve and
Deny, and turns the click into a `ConfirmationAnswer`.

The view is non-persistent: the turn waiting on the answer lives in
this process, so a live View instance holds the future and no custom_id or
`DynamicItem` registration is needed. If the process restarts, the turn that
was waiting dies with it and the card's buttons simply stop answering.
"""

from __future__ import annotations

import asyncio
import re
import secrets
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import nullcontext
from dataclasses import replace
from functools import partial
from time import monotonic
from typing import TYPE_CHECKING, Any

import structlog
from daimon.adapters.discord.card import card_view, notice_card
from daimon.adapters.discord.origin import interaction_origin
from daimon.adapters.discord.press import (
    acknowledge,
    pressed_in_dm,
    tell_expired,
    tell_presser,
)
from daimon.core.authz import Subject
from daimon.core.confirmation import (
    ApprovedConfirmation,
    ConfirmationAnswer,
    ConfirmationHook,
    ConfirmationPrompt,
    asked_by_line,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.membership import Membership
from daimon.core.outbound.opt_out import untag_opted_out
from daimon.core.posted_controls.confirmation import (
    EXPIRED_MESSAGE,
    NO_LONGER_PENDING_MESSAGE,
    NOT_YOURS_MESSAGE,
    ConfirmationCard,
    ConfirmationCardState,
    ConfirmationHow,
    build_confirmation_card,
)
from daimon.core.posted_controls.lifecycle import (
    STILL_WAITING_MESSAGE,
    Unsend,
    check_confirmation_admin,
    edit_card_within,
    queue_card_edit,
    settle_local_admin_confirmation,
    settle_local_confirmation,
    wait_local_confirmation,
)
from daimon.core.posted_controls.tool_rule_confirmation import (
    ASK_ADMIN_MESSAGE,
    ONLY_ADMIN_MESSAGE,
    SAVE_FAILED_MESSAGE,
    STALE_RULE_MESSAGE,
    RuleReader,
    SaveResult,
    allowed_rule_scope,
    rule_reader,
    save_always_allow,
    save_and_present,
    snapshot_tool_rule,
    start_rule_save,
)
from daimon.core.turn.output import audience_output_check
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.runtime import DiscordRuntime
    from daimon.core.turn.admission import Admission

__all__ = ["build_confirmation_view", "confirmation_requester", "discord_confirmation_hook"]

log = structlog.get_logger(__name__)

#: Most time a card edit may take while retiring it.
RETIRE_TIMEOUT_S = 2.0
INTERACTION_TOKEN_LIFETIME_S = 15 * 60
#: Details are sent as at most this many ephemeral messages of Discord's size.
DETAILS_PAGE_LIMIT = 2000
DETAILS_MAX_PAGES = 4
#: The most text a card can hold (Discord counts 4,000 across a card), with room to spare.
CARD_TEXT_LIMIT = 3800
DETAILS_UNAVAILABLE_MESSAGE = "Details unavailable; deny and retry with shorter evidence."
LEAD_DETAILS_REFUSED_MESSAGE = "You can't read this lead, so its details aren't shown."

#: Whether the clicker may read the lead behind a card's Details.
type LeadDetailsCheck = Callable[[ConfirmationPrompt, str], Awaitable[tuple[str, ...]]]


def _body(card: ConfirmationCard) -> list[str]:
    lines = [f"**{_safe_text(card.headline)}**"]
    if line := asked_by_line(card.asked_by):
        lines.append(f"-# {_safe_text(line)}")
    if card.body:
        lines.append(_safe_text(card.body))
    if card.consequence:
        lines.append(_safe_text(card.consequence))
    return lines


def _safe_text(value: str) -> str:
    """Keep tool-provided words literal in Discord text displays and replies."""
    escaped = discord.utils.escape_mentions(discord.utils.escape_markdown(value))
    return re.sub(r"<#(?=\d+>)", "<#\u200b", escaped)


def details_pages(lines: tuple[str, ...]) -> list[str] | None:
    """Escaped Details split on line boundaries into Discord-sized pages; None past the cap.

    Escaping comes first, so no page grows past the limit when it is sent. A
    line longer than a page fills pages of its own, never cut between a
    backslash and the character it escapes.
    """
    pages: list[str] = []
    current = ""
    for line in (_safe_text(line) for line in lines):
        while len(line) > DETAILS_PAGE_LIMIT:
            cut = DETAILS_PAGE_LIMIT
            run = len(line[:cut]) - len(line[:cut].rstrip("\\"))
            if run % 2:
                cut -= 1
            if current:
                pages.append(current)
                current = ""
            pages.append(line[:cut])
            line = line[cut:]
        joined = f"{current}\n{line}" if current else line
        if len(joined) <= DETAILS_PAGE_LIMIT:
            current = joined
            continue
        pages.append(current)
        current = line
    if current:
        pages.append(current)
    return pages if len(pages) <= DETAILS_MAX_PAGES else None


def _footer(card: ConfirmationCard, prompt: ConfirmationPrompt) -> str | None:
    if card.footer is None:
        return None
    return card.footer.format(
        requester=f"<@{prompt.requester_platform_user_id}>",
        actor=f"<@{card.answered_by_platform_user_id}>",
        expires=f"<t:{int(prompt.expires_at.timestamp())}:R>",
    )


class _ConfirmationView(discord.ui.LayoutView):
    """One card; resolves `answer` on the requester's first click."""

    def __init__(
        self,
        card: ConfirmationCard,
        prompt: ConfirmationPrompt,
        answer: asyncio.Future[ConfirmationAnswer] | None,
        check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None,
        rule_factory: async_sessionmaker[AsyncSession] | None = None,
        rule_subject: RuleReader | None = None,
        lead_details: LeadDetailsCheck | None = None,
        note: str | None = None,
    ) -> None:
        super().__init__(timeout=None)
        self._prompt = prompt
        self._lead_details = lead_details
        self._answer = answer
        self._check_admin = check_admin
        self._rule_factory = rule_factory
        self._rule_subject = rule_subject
        self._card = card
        self._note = note
        self.posted_message: discord.Message | None = None
        self.retired = False
        #: The posted card's ordering key for `edit_card_within`; set once the
        #: card is sent, before anyone can click it.
        self.card_key: object = ("discord-view", id(self))
        #: The room-audience check (`audience_hold`), set with the card: its edit on an answer
        #: carries the agent's text again.
        self.audience_check: AudienceCheck | None = None
        #: Made once, and every drawing lays out these: the ones on screen keep working when
        #: the edit that shows a new drawing never lands.
        self._buttons: list[discord.ui.Button[discord.ui.LayoutView]] = []
        self._toggle: discord.ui.Button[discord.ui.LayoutView] | None = None
        if card.state == "pending":
            self._make_buttons()
        self._draw()

    def _make_buttons(self) -> None:
        prompt = self._prompt
        yes, no = prompt.answers
        secondary = discord.ButtonStyle.secondary
        self._add_button(yes, discord.ButtonStyle.success, self._on_approve)
        self._add_button(
            no, secondary if prompt.buttons else discord.ButtonStyle.danger, self._on_deny
        )
        if self._card.allow_always:
            self._add_button("Always allow", secondary, self._on_always)
        # An admin card and one with its own buttons show all they have above them.
        if not prompt.admin and prompt.buttons is None:
            self._toggle = self._add_button("Details", secondary, self._on_details)

    def _add_button(
        self,
        label: str,
        style: discord.ButtonStyle,
        callback: Callable[[discord.Interaction], Coroutine[Any, Any, None]],
    ) -> discord.ui.Button[discord.ui.LayoutView]:
        button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
            style=style, label=label
        )
        button.callback = callback  # type: ignore[method-assign]  # per-instance callback
        self._buttons.append(button)
        return button

    def _draw(self, *, details: bool = False) -> None:
        """Lay the card out; `details` shows the prompt's details in it, with a way back."""
        card, prompt = self._card, self._prompt
        self.clear_items()
        # No accent: the bold headline ("Approved", "Denied") says the state.
        container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container()
        for text in _body(card):
            container.add_item(discord.ui.TextDisplay(text))
        # Shown in every state: what was approved stays inspectable on the card.
        if prompt.visible_lines:
            container.add_item(
                discord.ui.TextDisplay("\n".join(_safe_text(line) for line in prompt.visible_lines))
            )
        if prompt.admin:
            for text in card.detail_lines:
                container.add_item(discord.ui.TextDisplay(_safe_text(text)))
        elif details:
            container.add_item(
                discord.ui.TextDisplay("\n".join(map(_safe_text, prompt.detail_lines)))
            )
        if self._buttons:
            container.add_item(discord.ui.Separator())
            if self._toggle is not None:
                self._toggle.label = "Back" if details else "Details"
                self._toggle.callback = self._on_back if details else self._on_details
            container.add_item(discord.ui.ActionRow(*self._buttons))
        footer = _footer(card, prompt)
        if footer is not None:
            for line in footer.splitlines():
                container.add_item(discord.ui.TextDisplay(f"-# {line}"))
        if self._note is not None:
            container.add_item(discord.ui.TextDisplay(f"-# {self._note}"))
        self.add_item(container)

    def _text_length(self) -> int:
        return sum(
            len(item.content)
            for item in self.walk_children()
            if isinstance(item, discord.ui.TextDisplay)
        )

    def pending_requester(self) -> str | None:
        """The requester while this card still waits for an answer, else None."""
        if self._answer is None or self.is_finished():
            return None
        return self._prompt.requester_platform_user_id

    async def _on_approve(self, interaction: discord.Interaction) -> None:
        await self._settle(interaction, "approved")

    async def _on_deny(self, interaction: discord.Interaction) -> None:
        await self._settle(interaction, "denied")

    async def _on_always(self, interaction: discord.Interaction) -> None:
        clicked_at = monotonic()
        reference = self._prompt.tool_rule
        clicker = str(interaction.user.id)
        if reference is None or self._rule_factory is None or self._rule_subject is None:
            await tell_presser(interaction, NO_LONGER_PENDING_MESSAGE)
            return
        await interaction.response.defer()
        try:
            # Where the click came from is the origin; the card never names it.
            subject = replace(
                await self._rule_subject(clicker, None),
                origin_channel_ids=interaction_origin(interaction),
            )
            scope = allowed_rule_scope(reference, subject)
        except Exception:
            scope = None
            subject = Subject()
        if scope is None:
            message = ONLY_ADMIN_MESSAGE
            if clicker == self._prompt.requester_platform_user_id:
                message += "\n" + ASK_ADMIN_MESSAGE
            await tell_presser(interaction, message)
            return
        if refusal := settle_local_admin_confirmation(self._prompt, self._answer):
            await tell_presser(interaction, refusal)
            return

        async def present(result: SaveResult) -> None:
            if result == "saved" and not self.retired:
                how: ConfirmationHow = "always" if scope == "agent" else "channel"
                self._queue_always_answer(interaction, clicker, how, clicked_at)

        save = start_rule_save(
            save_and_present(
                save_always_allow(
                    self._rule_factory,
                    reference=reference,
                    scope=scope,
                    subject=subject,
                    clicker=clicker,
                    reload_subject=self._rule_subject,
                ),
                present,
            )
        )
        self.stop()
        try:
            self._queue_always_answer(interaction, clicker, "once", clicked_at)
        except Exception:
            log.warning("tool_confirmation.answer_edit_failed", exc_info=True)
        result = await asyncio.shield(save)
        if result != "saved" and monotonic() - clicked_at < INTERACTION_TOKEN_LIFETIME_S:
            failure = STALE_RULE_MESSAGE if result == "stale" else SAVE_FAILED_MESSAGE
            if pressed_in_dm(interaction) is None:
                await tell_presser(interaction, failure)
            else:
                # The card already shows the answer: the failure rides on it.
                self._queue_always_answer(interaction, clicker, "once", clicked_at, note=failure)

    def _queue_always_answer(
        self,
        interaction: discord.Interaction,
        clicker: str,
        how: ConfirmationHow,
        clicked_at: float,
        note: str | None = None,
    ) -> None:
        if self.retired:
            return
        answered = build_confirmation_card(
            self._prompt,
            state="approved",
            answered_by_platform_user_id=clicker,
            how=how,
            direct=pressed_in_dm(interaction) is not None,
        )
        view = _ConfirmationView(answered, self._prompt, answer=None, note=note)

        async def send() -> None:
            if self.retired:
                return
            check = self.audience_check
            if check is not None and not await _audience_allows(check):
                return
            if self.retired:
                return
            mentions = discord.AllowedMentions.none()
            if monotonic() - clicked_at >= INTERACTION_TOKEN_LIFETIME_S:
                message = self.posted_message
                if message is None:
                    log.info("tool_confirmation.always_edit_token_expired")
                    return
                await message.edit(view=view, allowed_mentions=mentions)
                return
            await interaction.edit_original_response(view=view, allowed_mentions=mentions)

        queue_card_edit(
            send(),
            card_key=self.card_key,
            failure_errors=(discord.HTTPException,),
            failed_event="tool_confirmation.answer_edit_failed",
        )

    async def _on_details(self, interaction: discord.Interaction) -> None:
        none = discord.AllowedMentions.none()
        deferred = self._prompt.lead_intake_id is not None
        lines = self._prompt.detail_lines
        if not deferred and pressed_in_dm(interaction) is not None:
            # One person, one conversation: the details open in the card when they fit.
            self._draw(details=True)
            if self._text_length() <= CARD_TEXT_LIMIT:
                await interaction.response.edit_message(view=self, allowed_mentions=none)
                return
            self._draw()
        if deferred:
            lines = ()
            # A lead's evidence is read under the lead's own readers, by whoever clicks.
            await acknowledge(interaction)
            try:
                if self._lead_details is None:
                    raise PermissionError("missing lead reader")
                lines = await self._lead_details(self._prompt, str(interaction.user.id))
            except LookupError:
                await tell_presser(interaction, "This lead is no longer available.")
                return
            except Exception:
                lines = ()
            if not lines:
                await tell_presser(interaction, LEAD_DETAILS_REFUSED_MESSAGE)
                return
        pages = details_pages(lines)
        if pages is None:
            cards = [notice_card(DETAILS_UNAVAILABLE_MESSAGE)]
        else:
            cards = [notice_card(page) for page in (pages or ["No additional details."])]
        try:
            for index, card in enumerate(cards):
                if index == 0 and not deferred:
                    await interaction.response.send_message(
                        view=card, ephemeral=True, allowed_mentions=none
                    )
                else:
                    await interaction.followup.send(
                        view=card, ephemeral=True, allowed_mentions=none
                    )
        except discord.HTTPException:
            log.warning("tool_confirmation.details_failed")

    async def _on_back(self, interaction: discord.Interaction) -> None:
        self._draw()
        await interaction.response.edit_message(
            view=self, allowed_mentions=discord.AllowedMentions.none()
        )

    async def authorize(self, clicker: str, answer: ConfirmationAnswer) -> str | None:
        """Take `clicker`'s answer through every check a click runs; the refusal, or None.

        The admin re-check (with the card's own digest) first, then requester,
        expiry and single use. None means the answer was taken.
        """
        refusal = await check_confirmation_admin(self._prompt, clicker, self._check_admin, answer)
        if refusal is not None:
            return refusal
        return settle_local_confirmation(self._prompt, self._answer, clicker, answer)

    async def _settle(self, interaction: discord.Interaction, answer: ConfirmationAnswer) -> None:
        refusal = await self.authorize(str(interaction.user.id), answer)
        if refusal is not None:
            if refusal == NOT_YOURS_MESSAGE:
                refusal = refusal.format(requester=f"<@{self._prompt.requester_platform_user_id}>")
            if refusal == EXPIRED_MESSAGE:
                await tell_expired(interaction, refusal)
            else:
                await tell_presser(interaction, refusal)
            return
        # Answered: nothing on this card listens any more.
        self.stop()
        check = self.audience_check
        if check is not None:
            await interaction.response.defer()
        if self.retired:
            return

        async def send() -> None:
            if self.retired:
                return
            answered = build_confirmation_card(
                self._prompt,
                state=answer,
                answered_by_platform_user_id=str(interaction.user.id),
                how="once" if self._prompt.tool_rules_enabled else None,
                direct=pressed_in_dm(interaction) is not None,
            )
            view = _ConfirmationView(answered, self._prompt, answer=None)
            mentions = discord.AllowedMentions.none()
            if check is None:
                await interaction.response.edit_message(view=view, allowed_mentions=mentions)
                return
            if not await _audience_allows(check):
                if not self.retired:
                    await tell_presser(interaction, AUDIENCE_CARD_NOTE)
                return
            if self.retired:
                return
            await interaction.edit_original_response(view=view, allowed_mentions=mentions)

        await edit_card_within(
            send(),
            card_key=self.card_key,
            budget_s=RETIRE_TIMEOUT_S,
            failure_errors=(discord.HTTPException,),
            failed_event="tool_confirmation.answer_edit_failed",
        )


def build_confirmation_view(
    card: ConfirmationCard,
    prompt: ConfirmationPrompt,
    answer: asyncio.Future[ConfirmationAnswer] | None = None,
) -> discord.ui.LayoutView:
    """The components-v2 view for `card`; buttons only while pending."""
    return _ConfirmationView(card, prompt, answer)


def confirmation_requester(view: object) -> str | None:
    """Who may answer `view`, when it is a live, unanswered confirmation card.

    None for any other view, so the staging confirm click (`confirm_click`) can only
    press Confirm cards that are still waiting.
    """
    return view.pending_requester() if isinstance(view, _ConfirmationView) else None


async def tenant_guild(
    client: discord.Client,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    db: AsyncSession | None = None,
) -> discord.Guild | None:
    """The Discord server a tenant stands for, or None when it can't be found."""
    from daimon.core.stores.tenants import get_tenant

    source = sessionmaker() if db is None else nullcontext(db)
    async with source as session:
        tenant = await get_tenant(session, tenant_id)
    if tenant is None or tenant.platform != "discord" or not tenant.external_id.isdigit():
        return None
    guild_id = int(tenant.external_id)
    guild = client.get_guild(guild_id)
    if guild is not None:
        return guild
    try:
        return await client.fetch_guild(guild_id)
    except discord.HTTPException:
        return None


def discord_confirmation_hook(
    channel: discord.abc.Messageable,
    *,
    runtime: DiscordRuntime | None = None,
    admission: Admission | None = None,
    tenant_id: uuid.UUID | None = None,
    account_id: uuid.UUID | None = None,
    prepare_admin: Callable[[ConfirmationPrompt], Awaitable[ConfirmationPrompt]] | None = None,
    check_admin: Callable[[ConfirmationPrompt, str], Awaitable[str | None]] | None = None,
    client: discord.Client | None = None,
) -> ConfirmationHook:
    """A hook that posts each prompt's card into `channel` (the turn's thread).

    The clicker's admin role is read live from the server the turn belongs to:
    the thread's or text channel's own server, or for a DM the tenant's server,
    which needs `client`. Anywhere else, or a DM without `client`, the clicker
    counts as no admin.
    """

    card_check = _card_audience_check(channel, runtime, tenant_id, admission)
    direct = isinstance(channel, discord.DMChannel)

    async def role_guild(db: AsyncSession | None = None) -> discord.Guild | None:
        if isinstance(channel, (discord.Thread, discord.TextChannel)):
            return channel.guild
        if (
            not isinstance(channel, discord.DMChannel)
            or client is None
            or runtime is None
            or tenant_id is None
        ):
            return None
        return await tenant_guild(client, runtime.sessionmaker, tenant_id, db=db)

    if runtime is not None:
        from daimon.core.channel_backend import (
            NO_CAPTURE,
            backend_selection_enabled,
            make_backend_service,
        )

        if backend_selection_enabled(runtime.settings.turn):
            from daimon.adapters.discord.bot import requester_role
            from daimon.core.confirmation import backend_switch_callbacks
            from daimon.core.stores.domain import Role
            from mux.contracts.ids import ChannelRef

            if tenant_id is None or account_id is None:
                raise ValueError("Backend confirmation requires an admitted account and tenant")

            async def current_platform_admin(clicker: str) -> bool:
                guild = await role_guild()
                if guild is None:
                    return False
                role, _ = await requester_role(guild, clicker)
                return role is Role.ADMIN

            # The admin cards set the allowed providers or clear a pin: no agent source.
            prepare_admin, check_admin = backend_switch_callbacks(
                make_backend_service(
                    runtime.sessionmaker,
                    runtime.settings.turn,
                    capture_source=NO_CAPTURE,
                    deployment=runtime.settings,
                ),
                sessionmaker=runtime.sessionmaker,
                tenant_id=tenant_id,
                account_id=account_id,
                current_platform_admin=current_platform_admin,
                # A channel-pin card clears only the channel this turn runs in.
                pin_channel=ChannelRef(
                    tenant_id=str(tenant_id),
                    platform="discord",
                    channel_id=admission.origin_channel_id,
                )
                if admission is not None and admission.origin_channel_id is not None
                else None,
            )

    rule_factory = runtime.sessionmaker if runtime is not None else None

    async def lead_details(prompt: ConfirmationPrompt, clicker: str) -> tuple[str, ...]:
        from daimon.adapters.discord.lead_access import require_lead_readable

        fernet = runtime.turn_deps.fernet if runtime is not None else None
        resolver = runtime.turn_deps.membership_resolver if runtime is not None else None
        if (
            runtime is None
            or fernet is None
            or resolver is None
            or tenant_id is None
            or prompt.lead_intake_id is None
            or not isinstance(channel, (discord.Thread, discord.TextChannel))
        ):
            raise PermissionError("missing lead reader")
        return await require_lead_readable(
            sessionmaker=runtime.sessionmaker,
            fernet=fernet,
            resolver=resolver,
            tenant_id=tenant_id,
            channel=channel,
            user_id=clicker,
            intake_id=prompt.lead_intake_id,
        )

    async def read_membership(clicker: str, db: AsyncSession) -> Membership:
        from daimon.adapters.discord.bot import requester_membership
        from daimon.core.stores.tenants import get_tenant

        if tenant_id is None:
            return Membership()
        guild = await role_guild(db)
        if guild is None:
            return Membership()
        tenant = await get_tenant(db, tenant_id)
        if tenant is None or tenant.external_id != str(guild.id):
            return Membership()
        return await requester_membership(guild, clicker)

    rule_subject = rule_reader(
        rule_factory,
        tenant_id=tenant_id,
        platform="discord",
        read_membership=read_membership,
    )

    async def _qa_auto_approve(
        view: _ConfirmationView, prompt: ConfirmationPrompt
    ) -> ApprovedConfirmation | None:
        """On staging, answer a QA bot's own card as that bot; None posts the normal card."""
        from daimon.adapters.discord import qa_auto_approve as qa

        requester = prompt.requester_platform_user_id
        try:
            enabled = await qa.enabled_for(getattr(runtime, "settings", None), requester)
        except Exception:
            # The gate never breaks a card: any failure is a normal card.
            log.exception("discord.qa_auto_approve_gate_failed")
            enabled = False
        if not enabled:
            return None
        guild = getattr(channel, "guild", None)
        audit = partial(
            qa.audit,
            rule_factory,
            tenant_id=tenant_id
            if tenant_id is not None
            else derive_tenant_uuid(platform="discord", workspace_id=str(guild.id))
            if isinstance(guild, discord.Guild)
            else None,
            prompt=prompt,
            channel_id=getattr(channel, "id", None),
        )
        if prompt.lasting_public_link:
            await audit(outcome="denied", reason="manual: publishes a lasting public link")
            return None
        refusal = await view.authorize(requester, "approved")
        if refusal is not None:
            # Exactly what the requester's own click would get: no answer taken.
            await audit(outcome="denied", reason=f"refused: {refusal}")
            return None
        view.stop()
        answered = build_confirmation_card(
            prompt,
            state="approved",
            answered_by_platform_user_id=requester,
            how="once" if prompt.tool_rules_enabled else None,
            direct=direct,
        )
        try:
            if card_check is not None:
                await card_check()
            message = await channel.send(
                view=_ConfirmationView(answered, prompt, answer=None, note=qa.NOTE),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except BaseException as exc:
            # Approved, but the card never showed: say so, then fail as a post would.
            await audit(outcome="error", reason=f"card not posted: {type(exc).__name__}")
            raise
        view.card_key = ("discord", message.id)

        async def retire_unsent() -> None:
            view.retired = True
            await _retire(message, prompt, "stopped", note=qa.NOTE, check=card_check)

        try:
            await audit(outcome="allowed", reason="auto-approved for QA")
        except BaseException:
            await retire_unsent()
            raise

        return ApprovedConfirmation(answer="approved", retire_unsent=retire_unsent)

    async def _confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer | ApprovedConfirmation:
        if prompt.admin:
            if prepare_admin is None or check_admin is None:
                return "denied"
            prompt = await prepare_admin(prompt)
        if prompt.tool_rule is not None and rule_factory is not None:
            prompt = await snapshot_tool_rule(prompt, rule_factory)
        loop = asyncio.get_running_loop()
        answer: asyncio.Future[ConfirmationAnswer] = loop.create_future()
        pending = build_confirmation_card(
            prompt,
            state="pending",
            token=secrets.token_urlsafe(12),
            allow_always=prompt.tool_rule is not None,
            direct=direct,
        )
        view = _ConfirmationView(
            pending, prompt, answer, check_admin, rule_factory, rule_subject, lead_details
        )
        if (approved := await _qa_auto_approve(view, prompt)) is not None:
            return approved
        if card_check is not None:
            # The card carries what the agent wrote: it takes the same gate as an answer.
            await card_check()
        view.audience_check = card_check
        message = await channel.send(view=view, allowed_mentions=discord.AllowedMentions.none())
        view.card_key = ("discord", message.id)
        view.posted_message = message

        async def retire(state: ConfirmationCardState) -> None:
            view.retired = True
            await _retire(message, prompt, state, check=card_check)

        async def remind() -> Unsend:
            # Once, after a while: the requester is pinged in the card's own thread.
            if direct:
                # Nobody else is there to tell apart, so nobody is named.
                reminder = await message.reply(
                    view=card_view(STILL_WAITING_MESSAGE),
                    allowed_mentions=discord.AllowedMentions.none(),
                    mention_author=False,
                )
                return reminder.delete
            who = f"<@{prompt.requester_platform_user_id}>"
            if runtime is not None and tenant_id is not None:
                # Someone who asked never to be tagged is named, not pinged.
                untagged = await untag_opted_out(
                    runtime.sessionmaker, tenant_id=tenant_id, platform="discord", text=who
                )
            else:
                untagged = who
            # The mention rides in the card's text; allowed_mentions still decides the ping.
            reminder = await message.reply(
                view=card_view(f"{untagged} {STILL_WAITING_MESSAGE}"),
                allowed_mentions=discord.AllowedMentions(
                    users=untagged == who, roles=False, everyone=False, replied_user=False
                ),
                mention_author=False,
            )
            return reminder.delete

        result = await wait_local_confirmation(
            prompt, answer, stop=view.stop, retire=retire, remind=remind
        )
        if result == "approved":

            async def retire_unsent() -> None:
                await retire("stopped")

            return ApprovedConfirmation(answer="approved", retire_unsent=retire_unsent)
        return result

    return _confirm


AudienceCheck = Callable[[], Awaitable[None]]

AUDIENCE_CARD_NOTE = (
    "People outside the team can now read this channel, so this card was not updated."
)


async def _audience_allows(check: AudienceCheck) -> bool:
    """False when the card's room may no longer take the agent's text, or cannot be checked."""
    try:
        await check()
    except Exception as exc:
        log.info("tool_confirmation.audience_refused", error_type=type(exc).__name__)
        return False
    return True


def _card_audience_check(
    channel: discord.abc.Messageable,
    runtime: DiscordRuntime | None,
    tenant_id: uuid.UUID | None,
    admission: Admission | None,
) -> AudienceCheck | None:
    """The room-audience check (`audience_hold`) for cards posted into `channel`, the turn's room.

    None where there is no room to check, or no turn to hold: a direct message, and a hook
    built without its runtime, tenant or admission.
    """
    if runtime is None or tenant_id is None or admission is None:
        return None
    # A hand-built admission has no mode: it is off, like a server that never set it.
    if getattr(admission, "audience_mode", "off") == "off":
        return None
    if isinstance(channel, discord.Thread):
        room, thread = str(channel.parent_id), str(channel.id)
    elif isinstance(channel, discord.TextChannel):
        room, thread = str(channel.id), None
    else:
        return None
    return audience_output_check(
        runtime.sessionmaker,
        tenant_id=tenant_id,
        platform="discord",
        channel_id=room,
        thread_id=thread,
        hold=admission.hold,
        agent=admission.agent.name,
        mode=admission.audience_mode,
    )


async def _retire(
    message: discord.Message,
    prompt: ConfirmationPrompt,
    state: ConfirmationCardState,
    *,
    note: str | None = None,
    check: AudienceCheck | None = None,
) -> None:
    async def send() -> None:
        card = build_confirmation_card(
            prompt, state=state, direct=isinstance(message.channel, discord.DMChannel)
        )
        view = _ConfirmationView(card, prompt, answer=None, note=note)
        if check is not None and not await _audience_allows(check):
            return
        await message.edit(view=view, allowed_mentions=discord.AllowedMentions.none())

    await edit_card_within(
        send(),
        card_key=("discord", message.id),
        budget_s=RETIRE_TIMEOUT_S,
        failure_errors=(discord.HTTPException,),
        failed_event="tool_confirmation.retire_failed",
    )
