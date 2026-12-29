"""FeedbackReactionCog -- listens for the two vote emoji and records votes.

Discord routes `on_raw_reaction_add` through the gateway, not through the
interaction/dispatcher machinery `credential_button.py` and
`feedback_button.py` document -- but the same "adapter boundary" reasoning
applies: discord.py's event dispatcher (`Client._run_event`) catches and
logs anything a listener raises with `on_error`, which by default just
prints the traceback and moves on. Anything unhandled here vanishes with
nothing in OUR OWN structured logs, so `on_raw_reaction_add` wraps its whole
body in one broad catch-all -- the single outermost boundary in this
module. Nothing below it catches broadly.

This is a listener-only Cog, not a slash-command family, so it lives at the
adapter's top level rather than under `commands/`; `bot.py` is already well
past the size where new concerns belong inline. Local import inside
`setup_hook` avoids a cycle: this module imports `DaimonBot` at module
level, the same shape `credential_button.py` and `feedback_button.py` use.

Pipeline, cheapest and most certain gates first: (1) bot not connected yet
-- bail; (2) `vote_for_reaction`, one pure call covering the bot-self-
reaction, custom-emoji, and emoji-match gates with zero
I/O; (3) `is_bot_authored` accepts the bot id immediately; an absent author
id or a webhook author falls back to one bounded message fetch, memoized per
message id (see `_AUTHOR_CACHE_MAX_ENTRIES`),
logging its use since the gateway field could stop arriving without notice, where
a failure means the author is unverifiable and records NOTHING -- never
"assume ours"; (4) derive the tenant id (from the guild, or from the
reactor's DM conversation) and open one transaction to read the tenant, resolve a best-effort
session/account attribution, and upsert the vote; (5) on a genuinely new
down-vote, open the private follow-up (`_send_feedback_prompt`).
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Sequence
from collections.abc import Set as AbstractSet
from datetime import UTC, datetime
from typing import Any, cast

import structlog
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.card import card_rows, card_view, notice_card
from daimon.adapters.discord.feedback_button import FeedbackButton
from daimon.adapters.discord.feedback_modal import support_channel_for
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.post_transport import DiscordPostTransport, known_webhook_ids
from daimon.adapters.discord.support_escalation import (
    AnswerOrigin,
    SupportEscalateButton,
    answer_origin,
    menu_message,
    requester_is_admin,
)
from daimon.core.agent_post_identity import is_our_discord_webhook
from daimon.core.features.snapshot import place_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.message_feedback import (
    Vote,
    is_bot_authored,
    should_trigger_feedback_dm,
    vote_for_reaction,
)
from daimon.core.notice_facts import fact_lines, thing_in
from daimon.core.stores.agent_posts import get_post
from daimon.core.stores.direct_messages import get_conversation
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.message_feedback import record_vote
from daimon.core.stores.support_escalation import asked_options, resolve_limit
from daimon.core.stores.support_rows import LimitView
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import get_latest_thread_session
from daimon.core.support import (
    EXEMPT_OFFER,
    balance_text,
    ended_text,
    offer_refusal,
)
from daimon.core.support_escalation import is_escalation_reaction
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord.ext import commands

log = structlog.get_logger()
_WEBHOOK_LOOKUP_TTL_SECONDS = 600


def _this_answer(link: str | None, server: str | None) -> str:
    """The answer, linked and with its server when it is elsewhere; plain when it is right above."""
    return "this answer" if link is None else thing_in(f"[this answer]({link})", server)


def feedback_prompt_card(
    link: str | None,
    *,
    shared: bool = False,
    controls: Sequence[discord.ui.Item[Any]] = (),
    server: str | None = None,
) -> discord.ui.LayoutView:
    """The DM after a down-vote: which answer and server, who sees the feedback, and its button.

    With no `link` the answer is the message this card replies to, in the same DM."""
    return card_view(
        f"What went wrong with {_this_answer(link, server)}?",
        title="Feedback",
        fields=[
            (
                "Shared with support team",
                "Support gets your feedback and a link to the answer, not the answer itself.",
            )
        ]
        if shared
        else (),
        controls=controls,
    )


def _prompt_card(
    link: str,
    footer: str | None,
    controls: Sequence[discord.ui.Item[Any]] = (),
    server: str | None = None,
) -> discord.ui.LayoutView:
    return card_view(
        f"Need help with {thing_in(f'[this answer]({link})', server)}?",
        title="Ask a person",
        footer=footer,
        controls=controls,
    )


def support_prompt_card(
    link: str,
    *,
    remaining: int,
    controls: Sequence[discord.ui.Item[Any]] = (),
    server: str | None = None,
) -> discord.ui.LayoutView:
    return _prompt_card(
        link, f"{remaining} {'request' if remaining == 1 else 'requests'} left", controls, server
    )


def support_offer(
    origin: AnswerOrigin,
    view: LimitView,
    *,
    asked: AbstractSet[str] = frozenset(),
    server: str | None = None,
) -> discord.ui.LayoutView | str:
    """The direct message an escalate reaction sends: a menu, the note button, or why not.

    `server` names the answer's server; a refusal, which names no answer, says it as a fact."""
    if not view.active:
        return _with_server(ended_text(view, now=datetime.now(UTC)), server)
    if (refused := offer_refusal(view, asked=asked)) is not None:
        return _with_server(refused, server)
    if view.menu is not None:
        return menu_message(origin, view, server)
    # Persistent: the button dispatches by its custom_id (`SupportEscalateButton`).
    controls = card_rows(
        [
            SupportEscalateButton(
                guild_id=origin.guild_id, channel_id=origin.channel_id, message_id=origin.message_id
            )
        ]
    )
    available = view.available
    if view.charged_to == "default" and available is not None:
        return support_prompt_card(
            origin.link, remaining=int(available), controls=controls, server=server
        )
    footer = EXEMPT_OFFER if view.exempt else balance_text(view.balance, view.period)
    return _prompt_card(origin.link, footer, controls, server)


def _with_server(text: str, server: str | None) -> str:
    where = fact_lines(("Server", server))
    return f"{text}\n\n{where}" if where else text


# Cap on the per-process memo of resolved author verdicts. The fallback is
# rare today, but if `message_author_id` ever stops arriving then EVERY
# thumbs reaction bot-wide -- overwhelmingly on human-authored messages --
# costs a REST fetch competing with turn posting under discord.py's shared
# rate limiter, and one person cycling add/remove on a single message
# repeats it. Eviction is by insertion order, not recency: the access
# pattern is a burst of reactions on a message that was just posted, so an
# LRU's bookkeeping would buy nothing over a plain bounded dict.
_AUTHOR_CACHE_MAX_ENTRIES = 1024


class FeedbackReactionCog(commands.Cog):
    """Listens for a thumbs-up/down reaction on a bot message and records it.

    Registered ONCE via `bot.add_cog` in `setup_hook`. See the module
    docstring for why `on_raw_reaction_add` is the one place in this module
    that catches broadly.
    """

    def __init__(self, bot: DaimonBot) -> None:
        self._bot = bot
        # message id -> "the bot wrote it", populated only by a fetch that
        # actually resolved an author. Per-process and deliberately not
        # persisted: it is a REST-amplification bound, not a source of truth.
        self._author_is_bot: dict[int, bool] = {}
        self._channel_webhook_ids: dict[int, tuple[float, frozenset[int] | None]] = {}
        self._channel_webhook_locks: dict[int, asyncio.Lock] = {}

    @commands.Cog.listener()
    async def on_raw_reaction_add(self, payload: discord.RawReactionActionEvent) -> None:
        try:
            await self._record_vote_from_reaction(payload)
        except Exception as err:
            # listener dispatch is an adapter boundary (see module docstring); discord.py's own
            # event dispatcher swallows anything raised here
            log.exception("feedback_reactions.handler_failed", err_type=type(err).__name__)

    async def _record_vote_from_reaction(self, payload: discord.RawReactionActionEvent) -> None:
        if self._bot.user is None:
            return  # not connected yet
        bot_user_id = self._bot.user.id

        if is_escalation_reaction(
            emoji_name=payload.emoji.name,
            emoji_is_custom=payload.emoji.id is not None,
            reactor_id=payload.user_id,
            bot_user_id=bot_user_id,
            guild_id=payload.guild_id,
        ):
            # Escalation shares this listener because it shares the seeded
            # reactions, and nothing else. It never touches message_feedback.
            verdict = is_bot_authored(
                message_author_id=payload.message_author_id, bot_user_id=bot_user_id
            )
            if verdict is not True and not await self._possible_own_author(payload):
                return
            if verdict is not True and not await self._is_bot_message_via_fetch(
                payload, bot_user_id=bot_user_id
            ):
                return
            await self._offer_support(payload)
            return

        candidate_vote = vote_for_reaction(
            emoji_name=payload.emoji.name,
            emoji_is_custom=payload.emoji.id is not None,
            reactor_id=payload.user_id,
            bot_user_id=bot_user_id,
        )
        if candidate_vote is None:
            return
        verdict = is_bot_authored(
            message_author_id=payload.message_author_id, bot_user_id=bot_user_id
        )
        if verdict is not True and not await self._possible_own_author(payload):
            return
        if verdict is not True and not await self._is_bot_message_via_fetch(
            payload, bot_user_id=bot_user_id
        ):
            return

        async with self._bot.runtime.sessionmaker() as session, session.begin():
            thread_id = str(payload.channel_id)
            if payload.guild_id is not None:
                tenant_id = derive_tenant_uuid(
                    platform="discord", workspace_id=str(payload.guild_id)
                )
            else:
                # A DM answer belongs to the reactor's current conversation there.
                conversation = await get_conversation(
                    session,
                    platform="discord",
                    route_key=thread_id,
                    external_user_id=str(payload.user_id),
                )
                if conversation is None:
                    return
                tenant_id, thread_id = conversation.tenant_id, conversation.scope_id
            tenant = await get_tenant(session, tenant_id)
            if tenant is None:
                log.info("feedback.tenant_missing", tenant_id=str(tenant_id))
                return

            # Best-effort attribution hint only (get_latest_thread_session's
            # docstring) -- never used to bind or resume a session.
            thread_row = await get_latest_thread_session(
                session,
                tenant_id=tenant_id,
                platform="discord",
                thread_id=thread_id,
            )
            ma_session_id = thread_row.ma_session_id if thread_row is not None else None

            # Read-only, deliberately NOT get_or_create: a bystander's
            # reaction must not mint an identity record for a stranger.
            principal = await find_platform_principal(
                session,
                tenant_id=tenant_id,
                platform="discord",
                external_id=str(payload.user_id),
            )
            account_id = principal.account_id if principal is not None else None

            result = await record_vote(
                session,
                tenant_id=tenant_id,
                platform="discord",
                message_id=str(payload.message_id),
                channel_id=str(payload.channel_id),
                platform_user_id=str(payload.user_id),
                account_id=account_id,
                ma_session_id=ma_session_id,
                vote=candidate_vote,
            )

        # `RecordVoteResult.previous_vote` is a bare `str | None` at the store
        # boundary -- every row is written through this same record_vote call
        # with a validated `Vote`, so this narrowing reflects a real invariant.
        previous_vote = cast("Vote | None", result.previous_vote)

        log.info(
            "feedback.vote_recorded",
            message_id=str(payload.message_id),
            vote=candidate_vote,
            is_new_vote=previous_vote != candidate_vote,
        )

        if should_trigger_feedback_dm(previous_vote=previous_vote, new_vote=candidate_vote):
            await self._send_feedback_prompt(
                payload, feedback_id=result.row.id, tenant_id=tenant_id
            )

    async def _possible_own_author(self, payload: discord.RawReactionActionEvent) -> bool:
        author_id = payload.message_author_id
        if author_id is None or author_id in known_webhook_ids():
            return True
        channel = self._bot.get_channel(payload.channel_id)
        if channel is None:
            try:
                channel = await self._bot.fetch_channel(payload.channel_id)
            except discord.HTTPException:
                return False
        parent = channel.parent if isinstance(channel, discord.Thread) else channel
        if not isinstance(parent, (discord.TextChannel, discord.ForumChannel)):
            return False
        lock = self._channel_webhook_locks.setdefault(parent.id, asyncio.Lock())
        async with lock:
            cached = self._channel_webhook_ids.get(parent.id)
            if cached is not None and cached[0] > time.monotonic():
                return cached[1] is not None and author_id in cached[1]
            application_id = self._bot.application_id
            if application_id is None:
                return True
            http = getattr(self._bot, "http", None)
            if http is None:
                return False
            try:
                hooks = await http.channel_webhooks(parent.id)
            except discord.HTTPException as exc:
                if exc.status == 403:
                    self._channel_webhook_ids[parent.id] = (
                        time.monotonic() + _WEBHOOK_LOOKUP_TTL_SECONDS,
                        None,
                    )
                    return False
                return True
            ids = frozenset(
                int(raw["id"])
                for raw in hooks
                if is_our_discord_webhook(
                    application_id=int(raw["application_id"])
                    if raw.get("application_id") is not None
                    else None,
                    channel_id=int(raw["channel_id"])
                    if raw.get("channel_id") is not None
                    else None,
                    our_application_id=application_id,
                    target_channel_id=parent.id,
                )
            )
            self._channel_webhook_ids[parent.id] = (
                time.monotonic() + _WEBHOOK_LOOKUP_TTL_SECONDS,
                ids,
            )
            return author_id in ids

    async def _is_bot_message_via_fetch(
        self, payload: discord.RawReactionActionEvent, *, bot_user_id: int
    ) -> bool:
        """Resolve the undecidable case by fetching the message once per message.

        The gateway field this falls back from (`message_author_id`) is
        undocumented by Discord and may stop arriving without notice, so
        every use of this fallback is logged with its own distinct event so
        a production rollout can tell whether this path is rare or common --
        the event fires on a memo hit too, so it keeps measuring how often
        the field is missing rather than how often we fetch.

        Returns False (record nothing) whenever the author cannot be
        verified: a channel that cannot be resolved, or a fetch that raises.
        An unverifiable author must never resolve to "assume ours". Those
        outcomes are deliberately NOT memoized -- an unresolvable channel or
        a transient fetch failure would otherwise permanently suppress every
        later vote on that message.
        """
        memoized = self._author_is_bot.get(payload.message_id)
        log.info(
            "feedback.author_fallback_used",
            message_id=str(payload.message_id),
            memoized=memoized is not None,
        )
        if memoized is not None:
            return memoized
        try:
            channel = self._bot.get_channel(payload.channel_id)
            if channel is None:
                channel = await self._bot.fetch_channel(payload.channel_id)
            if not isinstance(channel, discord.abc.Messageable):
                return False
            message = await channel.fetch_message(payload.message_id)
        except discord.HTTPException:
            log.info("feedback.author_unverifiable", message_id=str(payload.message_id))
            return False
        if message.author.id == bot_user_id:
            is_bot_message = True
        elif isinstance(message.webhook_id, int):
            transport = DiscordPostTransport(
                self._bot, channel, name=message.author.name, avatar_url=None, builtin=False
            )
            destination = transport._destination()  # pyright: ignore[reportPrivateUsage]
            cached = (
                self._channel_webhook_ids.get(destination[0].id)
                if destination is not None
                else None
            )
            loaded_ids = cached[1] if cached is not None and cached[0] > time.monotonic() else None
            is_bot_message = (
                loaded_ids is not None and message.webhook_id in loaded_ids
            ) or await transport.owns_message(message)
            if not is_bot_message and message.application_id is None:
                is_bot_message = await self._is_recorded_agent_post(payload)
                if not is_bot_message:
                    return False
        else:
            is_bot_message = False
        self._memoize_author(payload.message_id, is_bot_message)
        return is_bot_message

    async def _is_recorded_agent_post(self, payload: discord.RawReactionActionEvent) -> bool:
        if payload.guild_id is None:
            return False
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=str(payload.guild_id))
        try:
            async with self._bot.runtime.sessionmaker() as session:
                post = await get_post(
                    session,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=str(payload.channel_id),
                    message_id=str(payload.message_id),
                )
        except SQLAlchemyError:
            log.warning("feedback.author_ledger_unavailable", message_id=str(payload.message_id))
            return False
        return post is not None and post.source != "auto_thread"

    def _memoize_author(self, message_id: int, is_bot_message: bool) -> None:
        """Record one resolved verdict, dropping the oldest entry past the cap."""
        if len(self._author_is_bot) >= _AUTHOR_CACHE_MAX_ENTRIES:
            del self._author_is_bot[next(iter(self._author_is_bot))]
        self._author_is_bot[message_id] = is_bot_message

    async def _offer_support(self, payload: discord.RawReactionActionEvent) -> None:
        """Bridge an escalate reaction into the private note form, or a configured menu.

        Reacting spends NOTHING. This only reads the limit and balance where the
        answer sits to decide which direct message to send, and the
        authoritative gate runs again inside the write transaction when the
        request is submitted -- someone can react, wait, and submit after
        spending their last credit elsewhere, and only the write decides.

        A workspace with no request channel gets no offer (`support_escalation`
        requires one) rather than recording requests nobody will read: an
        escalate path that reaches no one is worse than none, because the
        person believes they have asked for help.
        """
        runtime = self._bot.runtime
        settings = runtime.settings
        allowance = settings.support.credits_per_user
        # guild_id is guaranteed non-None: is_escalation_reaction already
        # returned False for any reaction lacking a guild.
        origin = await answer_origin(
            runtime,
            self._bot,
            guild_id=str(payload.guild_id),
            channel_id=str(payload.channel_id),
            message_id=str(payload.message_id),
        )
        offered = await place_feature(
            runtime.sessionmaker, settings, origin.feature_place, "support_escalation"
        )
        if not offered.on:
            log.info("support.disabled", message_id=str(payload.message_id))
            return
        user_id = str(payload.user_id)
        exempt = await requester_is_admin(self._bot, guild_id=origin.guild_id, user_id=user_id)
        async with runtime.sessionmaker() as session:
            view = await resolve_limit(
                session,
                tenant_id=origin.tenant_id,
                place=origin.support_place,
                platform_user_id=user_id,
                default_allowance=allowance,
                exempt=exempt,
            )
            asked = await asked_options(
                session,
                tenant_id=origin.tenant_id,
                platform="discord",
                platform_user_id=user_id,
                channel_id=origin.channel_id,
                message_id=origin.message_id,
            )
        offer = support_offer(
            origin, view, asked=asked, server=server_name(self._bot, origin.guild_id)
        )
        try:
            user = self._bot.get_user(payload.user_id)
            if user is None:
                user = await self._bot.fetch_user(payload.user_id)
            await user.send(view=notice_card(offer) if isinstance(offer, str) else offer)
        except discord.HTTPException as exc:
            # Closed DMs are the common case and there is no other channel to
            # reach this person on. Nothing has been spent, so this costs them
            # only the prompt.
            log.info(
                "support.prompt_undeliverable",
                message_id=str(payload.message_id),
                error=str(exc),
            )

    async def _send_feedback_prompt(
        self,
        payload: discord.RawReactionActionEvent,
        *,
        feedback_id: uuid.UUID,
        tenant_id: uuid.UUID,
    ) -> None:
        """Open the private free-text path for a genuinely new down-vote.

        One message per new down-vote -- no batching, no re-pointing an
        earlier message: each one names a different answer, so collapsing
        them would lose which answer the text belongs to. The vote itself
        is already committed by the time this runs, so a delivery failure
        here (most commonly `discord.Forbidden` -- direct messages closed)
        costs the reactor nothing but the follow-up prompt.
        """
        # An answer in this very DM is replied to, not linked, and needs no server.
        link = (
            None
            if payload.guild_id is None
            else f"https://discord.com/channels/{payload.guild_id}"
            f"/{payload.channel_id}/{payload.message_id}"
        )
        # The card exists only to carry the item onto the wire -- dispatch
        # happens via class registration (FeedbackButton), never this instance.
        controls = card_rows([FeedbackButton(feedback_id=str(feedback_id))])
        try:
            user = self._bot.get_user(payload.user_id)
            if user is None:
                user = await self._bot.fetch_user(payload.user_id)
            shared = (
                payload.guild_id is not None
                and await support_channel_for(
                    self._bot.runtime,
                    self._bot,
                    tenant_id=tenant_id,
                    channel_id=str(payload.channel_id),
                )
                is not None
            )
            server = server_name(self._bot, str(payload.guild_id)) if payload.guild_id else None
            card = feedback_prompt_card(link, shared=shared, controls=controls, server=server)
            if link is None:
                answer = self._bot.get_partial_messageable(payload.channel_id)
                await answer.get_partial_message(payload.message_id).reply(view=card)
            else:
                await user.send(view=card)
        except discord.HTTPException as exc:
            # discord.Forbidden (closed DMs) is the common case -- there is no
            # other channel to reach this person on, so this must never raise.
            log.info(
                "feedback.prompt_undeliverable", message_id=str(payload.message_id), error=str(exc)
            )
