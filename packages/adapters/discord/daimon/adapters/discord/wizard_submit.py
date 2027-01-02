"""`WizardSubmitButton` -- the isolated dispatch entry point for a wizard's
Submit tap, plus `run_wizard_submit_turn`, the resumed turn it spawns.

This is the only part of the wizard feature that spends the operator's money,
and the only part that can double-spend it. Every other tap in this feature
(`daimon.adapters.discord.wizard`) writes state and re-renders; a Submit tap
additionally claims the row exactly once and starts a billed turn, so it gets
its own `discord.ui.DynamicItem` template (`SUBMIT_CUSTOM_ID_TEMPLATE`) and
its own module rather than sharing `WizardNavButton`'s dispatch.

Three things are load-bearing about the submit dispatch:

1. **The acknowledgement comes before the row lookup and the turn, and the
   turn is never awaited from inside `callback`.** discord.py wraps a `DynamicItem`
   callback in a bare catch-and-log (verified against the installed
   `discord/ui/view.py`, same as every other class in this adapter's short
   list of persistent dynamic items). A turn can run for minutes; awaiting
   it here would hold the interaction open until it finished and would let
   any failure inside it vanish silently behind a message that already says
   "submitted". `DaimonBot._spawn` gives the turn its own tracked
   background task with its own failure logging instead.

2. **The claim is one predicated UPDATE statement, not a read-then-write,
   and the spawn follows it immediately.** `try_claim_submit`'s own row lock
   is what makes two concurrent Submit taps produce exactly one winner --
   the loser's WHERE clause simply matches zero rows. No advisory lock, no
   read-your-own-write race window. The claim is also irreversible, which is
   why nothing that can fail is allowed between it and the spawn: the
   collapse re-render runs AFTER the hand-off and swallows its own
   `HTTPException`, so a transient Discord failure on a cosmetic edit can
   never consume a submission without running the turn it claimed.

3. **The collapsed screen carries no interactive components.** Once a row's
   status flips to submitted, `to_screen` returns the collapsed screen
   (`button_rows=()`), so a submitted form's message can never be tapped
   again -- there is nothing left on it to dispatch a tap to.

The two gates a wizard turn DOES share with the mention path: `bot.draining`
(checked in `callback`, before the one-shot claim, so a refused submit leaves
a form that is still tappable after the restart) and the turn slots in
`bot.turn_queue` (claimed, or queued for, and released in
`run_wizard_submit_turn`, because a wizard turn costs the same upstream
capacity as a mention turn).

Accepted limitation, deliberately not addressed here: a submit-spawned turn
does not participate in the mention path's per-thread `_processing`/`_pending`
queueing (`bot.py`'s `_drain_pending_for_thread`). That queue only mention
turns feed and drain; half-registering a wizard turn into it would strand
mentions that arrive while the wizard turn runs, with nothing left to drain
them. The practical effect is that a wizard turn and a mention turn can run
concurrently against the same thread's session -- an accepted trade-off, not
a bug, for the first cut of this feature. The shutdown drain still counts,
waits for and finally cancels a wizard turn like any other: the whole
submitted operation registers in `TurnDeps.running_turns`, which
`_drain_and_close` reads alongside `_processing`. A turn cancelled that way
keeps its thread marker for the next process's orphan sweep. If the session
dies under both turns at once, dead-session recovery (`core.turn.run`) runs
under the per-thread preparation lock, so the second turn adopts the first
one's replacement and the thread still has one live session.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any, Self, cast

import anthropic as _anthropic
import sentry_sdk
import structlog
from daimon.adapters.discord.bot import (
    DaimonBot,
    _channel_protection_state,  # pyright: ignore[reportPrivateUsage]  # the same may-post decision the mention path makes
    _resolve_category,  # pyright: ignore[reportPrivateUsage]  # the same category lookup the mention path passes to admit()
    admission_refusal_message,
)
from daimon.adapters.discord.card import card_edit, notice_card
from daimon.adapters.discord.checks import is_member_guild_admin, member_role_ids
from daimon.adapters.discord.errors import (
    NOT_SET_UP_NOTICE,
    SETUP_OUT_OF_DATE_NOTICE,
    generate_request_id,
    render_error,
)
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle, SendFn
from daimon.adapters.discord.outsiders import is_public_thread
from daimon.adapters.discord.post_transport import DiscordPostTransport
from daimon.adapters.discord.press import tell_expired, tell_presser
from daimon.adapters.discord.provider_actions import (
    discord_provider_action_hook,
    provider_action_options,
)
from daimon.adapters.discord.request_guard import while_wanted
from daimon.adapters.discord.thread_send import safe_thread_send
from daimon.adapters.discord.tool_confirmation import discord_confirmation_hook
from daimon.adapters.discord.turn_card_recovery import (
    post_initial_turn_card,
    retire_terminal_turn_card,
)
from daimon.adapters.discord.turn_posts import TurnPostRecorder
from daimon.adapters.discord.views import CancelView
from daimon.adapters.discord.wizard import (
    _authorize_tap,  # pyright: ignore[reportPrivateUsage]  # shared requester-only gate the sibling dispatch classes use -- reused verbatim so authorization logic exists in exactly one place
    _load_row,  # pyright: ignore[reportPrivateUsage]  # shared row loader the sibling dispatch classes use -- reused verbatim
    _reconstruct_row,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.discord.wizard_render import build_wizard_view
from daimon.core.agent_identity import (
    AgentIdentity,
    identity_enabled_for,
    is_builtin_agent,
    resolve_agent_identity,
)
from daimon.core.channel_audience import requester_standing
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.errors import DaimonError
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.platform_words import words_for
from daimon.core.stores.domain import Role, WizardSessionRow
from daimon.core.stores.tenants import get_turn_cap
from daimon.core.stores.thread_sessions import (
    update_watermark,
)
from daimon.core.stores.wizard_session import try_claim_submit
from daimon.core.turn.admission import AdmissionDenied, MissingTurnConfigError, admit
from daimon.core.turn.bookkeeping import TurnMarker, release_turn_marker, write_turn_marker
from daimon.core.turn.ceiling import turn_deadline
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.outcomes import finish_with_error, observe_turn, record_refusal
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.protection import ProtectionState
from daimon.core.turn.run import RunOutcome, run_prepared_turn
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.slots import QUEUE_TIMED_OUT_TEXT, wait_for_ticket
from daimon.core.turn_queue import TurnTicket
from daimon.core.wizard.answers import format_answer_block
from daimon.core.wizard.apply import apply
from daimon.core.wizard.render import to_screen
from daimon.core.wizard.spec import WizardSpec
from daimon.core.wizard.state import (
    SUBMIT_CUSTOM_ID_TEMPLATE,
    ActionKind,
    WizardAction,
    WizardState,
    WizardStatus,
    build_custom_id,
)
from mux.errors import MuxError
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord.ext import commands

_log = structlog.get_logger()

_CALLBACK_FAILED = "Something went wrong.\n\nTry again."
_CHECK_FAILED = "Something went wrong.\n\nTry again."
_DRAINING = "Daimon is restarting.\n\nPress Submit again in a minute."
_OVER_CAP = (
    f"Your answers were recorded, but this {words_for('discord').space} has too many "
    "chats at once right now -- ask again in the thread in a moment."
)


class WizardSubmitButton(
    discord.ui.DynamicItem[discord.ui.Button[discord.ui.LayoutView]],
    template=SUBMIT_CUSTOM_ID_TEMPLATE,
):
    """Dispatches the Submit tap. Registered ONCE as a class (not per-button)
    via `client.add_dynamic_items` in `bot.py`'s `setup_hook`, alongside
    `WizardNavButton`/`WizardSelect`. Authorization and lifecycle rejection
    are the SAME requester-only gate `WizardNavButton`/`WizardSelect` use
    (imported from `wizard.py`, not re-implemented) -- see this module's and
    `wizard.py`'s docstrings for why `from_custom_id`/`interaction_check`/
    `callback` each catch their own exceptions."""

    def __init__(
        self, *, short_id: str, wizard_row: WizardSessionRow | None, lookup_timed_out: bool = False
    ) -> None:
        button: discord.ui.Button[discord.ui.LayoutView] = discord.ui.Button(
            style=discord.ButtonStyle.success,
            label="Submit",
            custom_id=build_custom_id(short_id, "submit"),
        )
        super().__init__(button)
        self.short_id = short_id
        self.wizard_row = wizard_row
        self.lookup_timed_out = lookup_timed_out

    @classmethod
    async def from_custom_id(  # type: ignore[override]  # discord.py's ClientT is a free TypeVar; this adapter only ever runs DaimonBot
        cls,
        interaction: discord.Interaction[commands.Bot],
        item: discord.ui.Item[Any],
        match: re.Match[str],
        /,
    ) -> Self:
        short_id = match["short_id"]
        bot = cast(DaimonBot, interaction.client)
        wizard_row, timed_out = await _reconstruct_row(bot, short_id, interaction, defer=True)
        return cls(short_id=short_id, wizard_row=wizard_row, lookup_timed_out=timed_out)

    async def interaction_check(  # type: ignore[override]  # see from_custom_id
        self, interaction: discord.Interaction[commands.Bot], /
    ) -> bool:
        try:
            if self.lookup_timed_out:
                return False
            return await _authorize_tap(self.wizard_row, interaction)
        except Exception as err:
            # dynamic-item dispatch is an adapter boundary (see module docstring); discord.py's own
            # dispatcher swallows anything raised here
            _log.exception("wizard_submit.interaction_check_failed", err_type=type(err).__name__)
            await tell_presser(interaction, _CHECK_FAILED)
            return False

    async def callback(  # type: ignore[override]  # see from_custom_id
        self, interaction: discord.Interaction[commands.Bot]
    ) -> None:
        try:
            row = self.wizard_row
            if row is None:
                return
            bot = cast(DaimonBot, interaction.client)

            # Reconstruction already deferred this tap; directly constructed
            # items still need an acknowledgement before the claim.
            if not interaction.response.is_done():
                await interaction.response.defer()

            spec = WizardSpec.model_validate(row.spec)
            state = WizardState(
                short_id=row.id,
                current_step=row.current_step,
                answers=row.answers,
                status=WizardStatus(row.status),
            )
            submitted = apply(state, spec, WizardAction(kind=ActionKind.SUBMIT))

            if submitted.status is not WizardStatus.SUBMITTED:
                # A stale tap that is not at the review screen -- `apply`
                # already refused it (returned `state` unchanged). Re-render
                # whatever screen the row is actually on; no claim, no turn.
                await interaction.edit_original_response(
                    view=build_wizard_view(to_screen(spec, submitted)),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                return

            if bot.draining:
                # Checked BEFORE the claim: the claim is one-shot, so
                # refusing here leaves the form intact and tappable once a
                # fresh process picks it up. The mention path rejects the
                # same way in `on_message`.
                await tell_presser(interaction, _DRAINING)
                return

            now = datetime.now(UTC)
            async with bot.runtime.sessionmaker() as session, session.begin():
                claimed = await try_claim_submit(
                    session,
                    short_id=row.id,
                    answers=submitted.answers,
                    current_step=submitted.current_step,
                    expected_updated_at=row.updated_at,
                    now=now,
                )
                if stopped := bot.draining:
                    # Asked once more before the commit: a stop that began during the claim
                    # must not spend the form either.
                    await session.rollback()

            if stopped:
                await tell_presser(interaction, _DRAINING)
                return
            if claimed is not None:
                # The claim is the point of no return, so the turn it paid
                # for is handed off IMMEDIATELY after it -- nothing that can
                # fail may sit between the two. A concurrent tap that lost
                # the claim spawns nothing: a second turn here would be a
                # second billed turn.
                bot._spawn(  # pyright: ignore[reportPrivateUsage]  # DaimonBot's tracked fire-and-forget helper; see module docstring point 1 for why the turn must never be awaited here
                    run_wizard_submit_turn(
                        bot=bot, interaction=interaction, row=claimed, spec=spec, state=submitted
                    )
                )
                displayed_state = submitted
            else:
                # A navigation/edit tap or another submit may have changed
                # the row after this callback loaded it. Re-read so a stale
                # submit cannot hide a committed edit behind a button-free
                # summary or display an abandoned row as submitted.
                latest = await _load_row(bot, row.id)
                if latest is None:
                    await tell_presser(interaction, "This form is no longer available.")
                    return
                displayed_state = WizardState(
                    short_id=latest.id,
                    current_step=latest.current_step,
                    answers=latest.answers,
                    status=WizardStatus(latest.status),
                )
                if (
                    displayed_state.status is WizardStatus.ABANDONED
                    or latest.expires_at <= datetime.now(UTC)
                ):
                    await tell_expired(interaction, "This form has expired.")
                    return

            # Collapse to the read-only, button-free summary regardless of
            # who won the claim -- see the module docstring, point 2. A fresh
            # open state stays interactive when a concurrent edit invalidated
            # this submit; a submitted state renders the collapsed summary.
            # This is cosmetic, so an edit failure cannot undo the claim.
            try:
                await interaction.edit_original_response(
                    view=build_wizard_view(to_screen(spec, displayed_state)),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            except discord.HTTPException:
                _log.exception("wizard_submit.collapse_edit_failed", short_id=row.id)
        except Exception as err:
            # dynamic-item dispatch is an adapter boundary (see module docstring); discord.py's own
            # dispatcher swallows anything raised here
            _log.exception("wizard_submit.callback_failed", err_type=type(err).__name__)
            await tell_presser(interaction, _CALLBACK_FAILED)


async def _render_wizard_turn_error(
    bot: DaimonBot,
    interaction: discord.Interaction[commands.Bot],
    *,
    tenant_id: uuid.UUID,
    rid: str,
    exc: Exception,
    post_state: ProtectionState,
    end_card: Callable[[str], Awaitable[None]] | None = None,
) -> None:
    """Sentry-tag + post a rendered error for a turn failure caught in
    `run_wizard_submit_turn`. Mirrors `bot.py`'s `_render_turn_error`.

    Takes `interaction` (not a pre-narrowed channel) because the caller sits
    inside an `except` block, where a value assigned earlier in the `try` is
    "possibly unbound" from pyright's perspective (an exception could, in
    principle, have been raised before that assignment ran) -- re-deriving
    the channel from a function parameter, which is always bound, sidesteps
    that without a runtime-meaningless `assert`.
    """
    if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
        if not post_state.may_post:
            return
        error_text = admission_refusal_message(exc.reason, bot.runtime.settings)
        if end_card is not None:
            await end_card(error_text)
            return
    else:
        with sentry_sdk.new_scope() as scope:
            scope.set_tag("rid", rid)
            scope.set_tag("tenant_id", str(tenant_id))
            scope.set_tag(
                "guild_id", str(interaction.guild_id) if interaction.guild_id is not None else ""
            )
            sentry_sdk.capture_exception(exc)
        if not post_state.may_post:
            return
        error_text = render_error(exc, request_id=rid)
    channel = interaction.channel
    if channel is None or not isinstance(channel, discord.abc.Messageable):
        return
    if isinstance(channel, discord.Thread):
        await safe_thread_send(channel, view=notice_card(error_text))
    else:
        await channel.send(view=notice_card(error_text))


async def run_wizard_submit_turn(
    *,
    bot: DaimonBot,
    interaction: discord.Interaction[commands.Bot],
    row: WizardSessionRow,
    spec: WizardSpec,
    state: WizardState,
) -> None:
    # The whole accepted operation -- slot wait, preparation, the turn and its
    # cleanup -- is in progress for the shutdown drain, not only the turn.
    with (
        bot.runtime.turn_deps.running_turns.track(),
        observe_turn(
            bot.runtime.sessionmaker,
            tenant_id=row.tenant_id,
            platform="discord",
            channel_id=str(interaction.channel_id),
        ),
    ):
        return await run_wizard_submit_turn_observed(
            bot=bot, interaction=interaction, row=row, spec=spec, state=state
        )


async def run_wizard_submit_turn_observed(
    *,
    bot: DaimonBot,
    interaction: discord.Interaction[commands.Bot],
    row: WizardSessionRow,
    spec: WizardSpec,
    state: WizardState,
) -> None:
    """The background task `WizardSubmitButton.callback` spawns after winning
    the claim. An ordinary caller of the shared admission/session-binding/run
    chokepoint (`daimon.core.turn.admission.admit`,
    `daimon.core.turn.prepare.bind_session`,
    `daimon.core.turn.run.run_prepared_turn`) -- never a private turn path --
    resuming the thread's existing session so the agent continues with the
    full history of having asked. Mirrors `bot.py`'s `_orchestrate` sequence
    rather than inventing a parallel one; carries its OWN two-tier error
    boundary (the same one `_handle_mention` uses) because nothing above a
    fire-and-forget background task will otherwise report a failure to the
    user.

    Claims a turn slot the same way `on_message` does (queueing over a cap),
    and releases it in the same `finally` that unbinds the log context: a
    wizard turn costs the same upstream capacity as a mention turn, so it must
    count against the same caps.
    """
    rid = generate_request_id()
    structlog.contextvars.bind_contextvars(rid=rid)
    ticket: TurnTicket | None = None
    end_refused_card: Callable[[str], Awaitable[None]] | None = None
    # Nothing is posted -- not even an error -- until the channel is known to
    # be one the agent may post in.
    post_state = ProtectionState.UNKNOWN
    try:
        # The form lives in the conversation the resumed turn should
        # continue -- no new thread is created here.
        channel = interaction.channel
        if channel is None or not isinstance(channel, discord.abc.Messageable):
            _log.warning("wizard_submit.no_messageable_channel", short_id=row.id)
            return

        await bot._wait_for_orphan_recovery()  # pyright: ignore[reportPrivateUsage]  # share Discord's one-shot boot recovery barrier

        if isinstance(channel, discord.Thread):
            parent_channel_id = str(channel.parent_id)
        else:
            parent_channel_id = str(channel.id)
        thread_id = str(channel.id)

        discord_settings = bot.runtime.settings.discord
        assert discord_settings is not None, (
            "run_wizard_submit_turn called without discord settings -- entrypoint must "
            "validate at boot"
        )
        cap = await get_turn_cap(
            bot.runtime.sessionmaker,
            tenant_id=row.tenant_id,
            default=discord_settings.max_concurrent_turns_per_tenant,
        )

        # --- A protected channel hears nothing: not the capacity notice below,
        # not a refusal, not the reply, not an error. The log is the trace. ---
        post_state = await _channel_protection_state(
            bot.runtime.sessionmaker, tenant_id=row.tenant_id, channel=channel
        )
        if not post_state.may_post:
            _log.info(
                "wizard_submit.skipped.channel_protected",
                short_id=row.id,
                state=post_state.value,
            )
            return

        # --- Turn slot, claimed exactly as `on_message` claims it: admission
        # with no await in between, and one matching release in this
        # function's `finally`. Over a cap the turn queues and waits behind
        # its card like a mention. Only a full queue refuses; the claim
        # already committed, so that refusal says the answers were recorded. ---
        ticket = bot.turn_queue.admit(row.tenant_id, cap=cap, channel_id=thread_id)
        if ticket is None:
            record_refusal(
                bot.runtime.sessionmaker,
                tenant_id=row.tenant_id,
                platform="discord",
                channel_id=parent_channel_id,
                thread_id=thread_id,
            )
            _log.info(
                "wizard_submit.skipped.over_cap", tenant_id=str(row.tenant_id), reason="queue_full"
            )
            await channel.send(view=notice_card(_OVER_CAP))
            return

        # --- Stage one: admission -- admit(). Same four branches
        # _orchestrate has, prefixed with a sentence saying the answers were
        # already recorded (the claim committed before this runs). ---
        # The live role, read from the interaction before admission: the
        # invoker policy's admin exemption must not rest on a stored role the
        # user may have lost since. admit() persists it for the resumed turn's
        # MCP calls. A non-Member author is treated as non-admin. ---
        author = interaction.user
        is_admin = isinstance(author, discord.Member) and is_member_guild_admin(
            author, guild_owner_id=interaction.guild.owner_id if interaction.guild else None
        )
        # The protection check above cached any parent it had to fetch.
        category_id, category_unresolved = await _resolve_category(channel, fetch=False)
        async with bot.runtime.sessionmaker() as session:
            standing = await requester_standing(
                session,
                tenant_id=row.tenant_id,
                user_id=str(interaction.user.id),
                channel_id=parent_channel_id,
                event_role_ids=member_role_ids(author)
                if isinstance(author, discord.Member)
                else None,
                resolver=bot.runtime.turn_deps.membership_resolver,
            )
        try:
            admission = await admit(
                bot.runtime.turn_deps,
                event_role_ids=(
                    tuple(member_role_ids(author)) if isinstance(author, discord.Member) else None
                ),
                origin="chat",
                tenant_id=row.tenant_id,
                requester_org=standing,
                platform="discord",
                external_user_id=str(interaction.user.id),
                channel_id=parent_channel_id,
                thread_id=thread_id,
                now=datetime.now(UTC),
                role=Role.ADMIN if is_admin else Role.USER,
                category_id=category_id,
                category_unresolved=category_unresolved,
                public_thread=is_public_thread(channel),
            )
        except MissingTurnConfigError as err:
            _log.info(
                "wizard_submit.missing_config",
                short_id=row.id,
                missing=list(err.missing),
            )
            await channel.send(view=notice_card(NOT_SET_UP_NOTICE))
            return
        except MAResolverMissError as err:
            _log.warning(
                "wizard_submit.resolver_miss",
                kind=err.kind,
                daimon_tag=err.daimon_tag,
                tenant_id=str(err.tenant_id),
            )
            await channel.send(view=notice_card(SETUP_OUT_OF_DATE_NOTICE))
            return
        except AdmissionDenied as err:
            if err.reason == "writers_none":
                # No post into a protected channel, not even a refusal.
                _log.info("wizard_submit.skipped.channel_protected", short_id=row.id)
            elif err.reason in ("invoker_not_allowed", "membership_unavailable"):
                _log.info(f"wizard_submit.skipped.{err.reason}", user_id=str(interaction.user.id))
            elif err.reason == "runs_elsewhere":
                _log.info("wizard_submit.skipped.agent_pinned_elsewhere", short_id=row.id)
            elif err.reason == "own_agents_only":
                _log.info("wizard_submit.skipped.channel_isolated", short_id=row.id)
            elif err.reason == "client_requester":
                _log.info("wizard_submit.skipped.client_requester", short_id=row.id)
            elif err.reason == "balance_depleted":
                _log.info("wizard_submit.skipped.over_balance", tenant_id=str(row.tenant_id))
            elif err.reason == "channel_budget_exceeded":
                _log.info("wizard_submit.skipped.over_channel_budget", short_id=row.id)
            elif err.reason == "allowance_exhausted":
                _log.info("wizard_submit.skipped.allowance_exhausted", short_id=row.id)
            elif err.reason == "cap_exceeded":
                _log.info("wizard_submit.skipped.over_cap", user_id=str(interaction.user.id))
            else:
                _log.info(
                    f"wizard_submit.skipped.{err.reason}",
                    short_id=row.id,
                    cause=err.cause,
                    provider=err.provider,
                    site=err.site,
                )
            if err.reason != "writers_none":
                await channel.send(
                    view=notice_card(
                        "Your answers were recorded.\n\n"
                        + admission_refusal_message(
                            err.reason,
                            bot.runtime.settings,
                            cause=err.cause,
                            provider=err.provider,
                        )
                    )
                )
            return
        is_admin = admission.is_admin

        agent = admission.agent
        session_account_id = admission.account_id
        user_message = format_answer_block(spec, state)

        # The answer goes out as the agent, through the same transport and
        # identity a mention turn uses.
        identity_enabled = identity_enabled_for(
            bot.runtime.settings, "discord", interaction.guild_id
        )
        try:
            async with bot.runtime.sessionmaker.begin() as identity_session:
                identity = await resolve_agent_identity(
                    identity_session,
                    tenant_id=row.tenant_id,
                    agent_name=agent.name,
                    display_name=admission.display_name(agent.name),
                    is_builtin=is_builtin_agent(
                        name=agent.name,
                        metadata=agent.metadata,
                        default_agent_name=bot.runtime.deployment_default.agent_name,
                    ),
                    public_base_url=bot.runtime.settings.mcp.app_root_url,
                    enabled=identity_enabled,
                    background_sessionmaker=bot.runtime.sessionmaker,
                    wait_for_face=True,
                )
        except Exception as exc:
            _log.warning("wizard_submit.identity_resolution_failed", error_type=type(exc).__name__)
            identity = AgentIdentity(name=agent.name, avatar_url=None, builtin=True)
        transport = DiscordPostTransport(
            bot,
            channel,
            name=identity.name,
            avatar_url=identity.avatar_url,
            builtin=identity.builtin,
            identity_enabled=identity_enabled,
        )

        # kwargs are forwarded verbatim to discord.py's overloaded send()/edit().
        async def _send_embed(**kwargs: Any) -> discord.Message:  # noqa: ANN401
            return await transport.send(**kwargs)

        # Recorded like a mention turn's posts, so a reply to the answer starts
        # a turn (a webhook post cannot be pinged) and its agent can tidy it.
        recorder = TurnPostRecorder(
            sessionmaker=bot.runtime.sessionmaker,
            tenant_id=row.tenant_id,
            ma_agent_id=agent.id,
            requester_id=interaction.user.id,
        )
        thread = channel if isinstance(channel, discord.Thread) else None

        def _turn_send(turn_id: uuid.UUID) -> SendFn:
            if thread is None:
                return _send_embed
            return recorder.sender(thread, turn_card_intent_id=turn_id, transport=transport)

        def _on_replacement(
            turn_id: uuid.UUID,
        ) -> Callable[[discord.Message], Awaitable[None]] | None:
            if thread is None:
                return None
            in_thread = thread
            return lambda msg: recorder.message(in_thread, msg, turn_card_intent_id=turn_id)

        async def _edit_message(
            msg: discord.Message,
            **kwargs: Any,  # noqa: ANN401
        ) -> discord.Message | None:
            # The transport can post a replacement; the lifecycle keeps whichever
            # message it returns, as the mention path does.
            return await transport.edit(msg, **kwargs)

        async def _delete_message(msg: discord.Message) -> None:
            await transport.delete(msg)

        cancel = asyncio.Event()

        def _make_lifecycle(
            turn_id: uuid.UUID, on_first_post: Callable[[discord.Message], Awaitable[None]]
        ) -> DiscordTurnLifecycle:
            return DiscordTurnLifecycle(
                may_show_failure=bot.may_show_failure,
                sessionmaker=bot.runtime.sessionmaker,
                alert_webhook_url=bot.runtime.settings.ops.alert_webhook_url,
                tenant_id=row.tenant_id,
                budget_channel_id=admission.budget_channel_id,
                requester_is_admin=is_admin,
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                send=_turn_send(turn_id),
                edit=_edit_message,
                delete=_delete_message,
                agent_name=admission.display_name(agent.name),
                in_dm=isinstance(interaction.channel, discord.DMChannel),
                fallback_active=lambda: transport.fallback_used,
                model_id=shown_model(admission).id,
                markup=bot.runtime.turn_deps.markup,
                cancel_view=CancelView(
                    allowed_user_id=interaction.user.id, cancel=cancel, turn_id=turn_id
                ),
                on_first_post=on_first_post,
                on_replacement=_on_replacement(turn_id),
            )

        # The card and its durable intent go up before the turn waits for a
        # slot, exactly as for a queued mention: the person sees "Working on
        # it…" with Stop, and a restart while it waits retires the card.
        turn_card_intent, lifecycle = await post_initial_turn_card(
            bot.runtime.sessionmaker,
            tenant_id=row.tenant_id,
            thread_id=thread_id,
            channel_id=parent_channel_id,
            make_lifecycle=_make_lifecycle,
            # Owned like the marker, so a successor's card recovery leaves a
            # live owner's card alone exactly as its orphan sweep does.
            owner_key=bot.runtime.owner_key,
        )
        bot._track_live_turn_card(turn_card_intent.id)  # pyright: ignore[reportPrivateUsage]
        lifecycle_holder: list[DiscordTurnLifecycle] = [lifecycle]

        async def _end_card(text: str, *, title: str | None = None) -> None:
            """Collapse the card of a turn that never ran, and retire its intent."""
            current = lifecycle_holder[0]
            with while_wanted(bot.may_show_failure):
                if current.message_ref is None:
                    await channel.send(view=notice_card(text, title=title))
                elif title is None:
                    await current.end_card(text)
                else:
                    await _edit_message(
                        current.message_ref, **card_edit(notice_card(text, title=title))
                    )
            await retire_terminal_turn_card(
                bot.runtime.sessionmaker,
                intent_id=turn_card_intent.id,
                expected_message_id=current.card_message_id,
                no_post_confirmed=not current.first_post_attempted,
            )

        end_refused_card = _end_card
        # Over a cap the turn waits here, behind its card, before it binds a
        # session: preparation never runs outside the caps.
        slot = await wait_for_ticket(
            ticket, cancel, sessionmaker=bot.runtime.sessionmaker, tenant_id=row.tenant_id
        )
        if slot != "started":
            await _end_card(
                {
                    "cancelled": "Send a message to start again.",
                    "timed_out": QUEUE_TIMED_OUT_TEXT,
                    "balance_depleted": admission_refusal_message(
                        "balance_depleted", bot.runtime.settings
                    ),
                }.get(slot, QUEUE_TIMED_OUT_TEXT),
                title="Stopped." if slot == "cancelled" else None,
            )
            return

        # Mirroring bot.py's mention path, the per-turn
        # ceiling clock starts here, once admission has passed and the turn
        # holds its slot, and covers session bind (bind_session) plus the
        # driver pump (run_prepared_turn) as ONE shared budget. This call
        # site had NO timeout of any kind before this phase -- the old
        # 45-minute wait_for lived only in bot.py's mention path, so a
        # wizard-submit turn could hang forever.
        turn_deadline_at = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)

        # --- Stage two: bind_session -- bind_session(). Always reuses
        # the thread's existing session: the form lives in the conversation
        # the turn should continue, so the agent resumes with the history of
        # having asked. A bind failure ends the card before the error
        # boundary below posts its notice. ---
        try:
            prepared = await bind_session(
                bot.runtime.turn_deps,
                admission,
                tenant_id=row.tenant_id,
                platform="discord",
                external_user_id=str(interaction.user.id),
                thread_id=thread_id,
                session_account_id=session_account_id,
                reuse_existing=True,
                deadline=turn_deadline_at,
            )
        except Exception as exc:
            if not (isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable"):
                await _end_card(QUEUE_TIMED_OUT_TEXT)
            raise

        _log.info(
            "wizard_submit.session_ready",
            session_id=prepared.ma_session_id,
            thread_id=thread_id,
            reused=prepared.reused,
        )

        # lifecycle_holder tracks whichever DiscordTurnLifecycle actually
        # completed the turn -- recovery_lifecycle rebuilds a fresh one
        # against a recreated session, and the watermark write below must
        # read final_message_id off THAT lifecycle, not the pre-recovery one.
        async def _reseed_user_message() -> str:
            """The answer block IS the full message -- re-seeding a
            dead-session recovery cycle sends the same block again."""
            return format_answer_block(spec, state)

        def _recovery_lifecycle(cancel_event: asyncio.Event) -> TurnLifecycle:
            new_lifecycle = DiscordTurnLifecycle(
                may_show_failure=bot.may_show_failure,
                sessionmaker=bot.runtime.sessionmaker,
                alert_webhook_url=bot.runtime.settings.ops.alert_webhook_url,
                tenant_id=row.tenant_id,
                budget_channel_id=admission.budget_channel_id,
                requester_is_admin=is_admin,
                render_tables=admission.shown("table_rendering"),
                status_reactions=admission.shown("status_reactions"),
                post_pre_tool_text=admission.shown("pre_tool_messages"),
                card_timer=admission.shown("card_timer"),
                answer_message_cap=admission.answer_message_cap,
                send=_turn_send(turn_card_intent.id),
                edit=_edit_message,
                agent_name=admission.display_name(agent.name),
                in_dm=isinstance(interaction.channel, discord.DMChannel),
                model_id=shown_model(admission).id,
                markup=bot.runtime.turn_deps.markup,
                cancel_view=CancelView(
                    allowed_user_id=interaction.user.id,
                    cancel=cancel_event,
                    turn_id=turn_card_intent.id,
                ),
                # Take over the failed attempt's message so its upstream-error
                # notice is edited into this turn's card rather than left
                # standing next to a second, successful message.
                adopt_message_ref=lifecycle.release_message_ref(),
                on_replacement=_on_replacement(turn_card_intent.id),
            )
            lifecycle_holder[0] = new_lifecycle
            return new_lifecycle

        outcome: RunOutcome | None = None
        marker: TurnMarker | None = None
        try:
            if prepared.mapping_id is not None and lifecycle.final_message_id is not None:
                marker = TurnMarker(lifecycle.final_message_id)
                await write_turn_marker(
                    bot.runtime.sessionmaker,
                    marker,
                    prepared.mapping_id,
                    now=datetime.now(UTC),
                    # A successor's orphan sweep leaves a live owner's marker alone.
                    owner_key=bot.runtime.owner_key,
                    deadline=turn_deadline_at,
                )

            _log.info(
                "wizard_submit.turn_started",
                thread_id=thread_id,
                session_id=prepared.ma_session_id,
            )
            outcome = await run_prepared_turn(
                bot.runtime.turn_deps,
                prepared,
                tenant_id=row.tenant_id,
                platform="discord",
                thread_id=thread_id,
                external_user_id=str(interaction.user.id),
                user_message=user_message,
                lifecycle=lifecycle,
                cancel=cancel,
                reseed_user_message=_reseed_user_message,
                recovery_lifecycle=_recovery_lifecycle,
                render_interval_s=2.0,
                deadline=turn_deadline_at,
                confirm_write=discord_confirmation_hook(
                    channel,
                    runtime=bot.runtime,
                    tenant_id=row.tenant_id,
                    account_id=admission.account_id,
                    admission=admission,
                    client=bot,
                ),
                # A dead-session recovery moves this turn's marker to the replacement.
                marker=marker,
                **provider_action_options(
                    prepared,
                    lambda: discord_provider_action_hook(
                        channel,
                        thread_id=thread_id,
                        channel_id=channel.id,
                    ),
                ),
            )
        finally:
            await release_turn_marker(
                bot.runtime.sessionmaker,
                bot.runtime.turn_deps.running_turns,
                marker,
                turn_finished=lifecycle_holder[0].turn_finished,
            )
            if outcome is not None:
                await retire_terminal_turn_card(
                    bot.runtime.sessionmaker,
                    intent_id=turn_card_intent.id,
                    expected_message_id=lifecycle_holder[0].card_message_id,
                    no_post_confirmed=not lifecycle_holder[0].first_post_attempted,
                )

        assert outcome is not None
        turn_state = outcome.state
        mapping_id = outcome.mapping_id
        final_lifecycle = lifecycle_holder[0]

        if turn_state.error is not None:
            _log.warning(
                "wizard_submit.turn_error",
                thread_id=thread_id,
                session_id=outcome.ma_session_id,
                kind=turn_state.error.kind,
            )
        else:
            _log.info(
                "wizard_submit.turn_completed",
                thread_id=thread_id,
                session_id=outcome.ma_session_id,
            )
            if mapping_id is not None and final_lifecycle.watermark_message_id is not None:
                async with bot.runtime.sessionmaker() as wm_session:
                    await update_watermark(
                        wm_session,
                        id=mapping_id,
                        watermark_message_id=final_lifecycle.watermark_message_id,
                        delivered_answer_chunk_ids=final_lifecycle.delivered_answer_chunk_ids,
                    )
                    await wm_session.commit()
    except (
        DaimonError,
        MuxError,
        _anthropic.APIError,
        discord.HTTPException,
        SQLAlchemyError,
    ) as exc:
        if isinstance(exc, AdmissionDenied) and exc.reason == "membership_unavailable":
            _log.info("wizard_submit.skipped.membership_unavailable", short_id=row.id)
        else:
            _log.warning(
                "wizard_submit.turn_failed",
                error=str(exc),
                short_id=row.id,
                causes=backend_refusal_causes(exc),
            )
        finish_with_error(exc)
        with while_wanted(bot.may_show_failure):
            await _render_wizard_turn_error(
                bot,
                interaction,
                tenant_id=row.tenant_id,
                rid=rid,
                exc=exc,
                post_state=post_state,
                end_card=end_refused_card,
            )
    except Exception as exc:
        # background-task adapter boundary (see module docstring); nothing above this task will
        # otherwise report the failure
        _log.exception("wizard_submit.turn_failed_unexpected", error=str(exc), short_id=row.id)
        finish_with_error(exc)
        with while_wanted(bot.may_show_failure):
            await _render_wizard_turn_error(
                bot, interaction, tenant_id=row.tenant_id, rid=rid, exc=exc, post_state=post_state
            )
    finally:
        if ticket is not None:
            ticket.release()
        structlog.contextvars.unbind_contextvars("rid")
