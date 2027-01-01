"""Slack adapter implementation of TurnLifecycle — full rendering.

SlackTurnLifecycle receives SSE events from the turn driver, accumulates
Block Kit state via the blockkit module, debounces chat.update at 5s,
replaces the status message in-place on terminal success with overflow
chunk support (final_ts widened to the last posted message), applies
the cost/usage Details, and registers/deregisters its cancel Event
in the SlackApp registry.

Design decisions:
- register/deregister injected as callables (not a dict ref) — keeps the
  lifecycle decoupled from SlackApp's internal registry representation.
- _DEBOUNCE_S=5.0 — half of Discord's 10s; Slack threads are more real-time.
- Final answer rendered as a native markdown block (DEFAULT path,
  locked by live-workspace probe).
- text= always passed alongside blocks= to satisfy Slack's notification
  fallback requirement.
- The Block Kit flush rides the render tick (`on_render`), not `on_sse_event`:
  the driver awaits `on_sse_event` inline in its consume loop, so a debounced
  `chat.update` living there would stall read-timeout detection and deaden
  Cancel for as long as a rate-limited edit's Retry-After wait. `on_render`
  runs on a separate render task, so the same stall now only delays a render
  tick. First-update latency is at most one render tick (~2s); the 5.0s
  debounce already dominated flush timing and is unchanged; terminal flushes
  (`_flush_terminal`/`_flush_cancelled`) and `post_initial` are unaffected —
  they bypass both the debounce and the render path.
- `adopt_status_ts` (dead-session recovery only) seeds `_status_ts` before
  anything is posted, with three mechanical consequences: the first
  `_maybe_flush` takes the update branch, never the post branch; `_last_flush`
  starts at `0.0` against a `time.monotonic` clock, so the debounce is already
  satisfied and the first render tick updates with no wait; and `_register` is
  therefore never called, so the caller handing over the ts owns rebinding the
  cancel registry entry to the new cancel Event.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast
from uuid import UUID, uuid4

import aiohttp
import structlog
from anthropic.types import RawMessageStreamEvent
from daimon.adapters.slack.agent_post import post_as_agent
from daimon.adapters.slack.blockkit import (
    NOTICE_MAX_CHARS,
    EmbedEvent,
    TurnPhase,
    error_blocks,
    error_blocks_from_text,
    format_termination_notice,
    notice_attachments,
    to_blocks,
    to_fallback_text,
    update,
    update_activity,
)
from daimon.adapters.slack.errors import bound_request_id
from daimon.adapters.slack.feedback import build_feedback_actions_block
from daimon.adapters.slack.names import look_up_user_names
from daimon.adapters.slack.repeats import only_while, still_wanted
from daimon.adapters.slack.split import split_for_slack_safe
from daimon.adapters.slack.support_escalation import build_ask_human_button
from daimon.adapters.slack.tables import render_slack_tables
from daimon.core.agent_identity import AgentIdentity
from daimon.core.anthropic_spend import spend_limit_error
from daimon.core.channel_budget import balance_footer
from daimon.core.channel_tidy import record_turn_post, relabel_turn_post
from daimon.core.cost_footer import cost_footer_shown
from daimon.core.observability import capture_exception_with_scope
from daimon.core.ops_alerts import alert_ops
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.outbound.mentions import mentioned_user_ids, untag
from daimon.core.outbound.opt_out import opt_out_names, tag_opt_outs
from daimon.core.outbound.reach import DEFAULT_MAX_PEOPLE, turn_tally_key
from daimon.core.pricing import MODEL_PRICING, cost_of_totals, format_cost
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.slack_mrkdwn import notification_text, prose_mentions, seal_markdown_block
from daimon.core.stores.agent_posts import PostRole
from daimon.core.stores.reach_tallies import approved_people
from daimon.core.tenant_balance import debit_amount
from daimon.core.thread_models import model_label
from daimon.core.turn.card_state import CardState as State
from daimon.core.turn.lifecycle import Acknowledgment, InterruptSource, ReconnectReason
from daimon.core.turn.notices import RefusalNouns, fit_notice, render_termination_notice
from daimon.core.turn.output import OutputGate
from daimon.core.turn.provider_events import ProviderDraft
from daimon.core.turn.slots import QUEUE_TIMED_OUT_TEXT
from daimon.core.turn.state import (
    ToolUseBlock,
    TurnState,
    extract_final_response,
    extract_sealed_responses,
)
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.core.turn_origin import current_origin_id
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.events import Event
from mux.profiles import emits_legacy_events_for
from pydantic import SecretStr
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["SlackTurnLifecycle"]

log = structlog.get_logger()

_DEBOUNCE_S = 5.0
_STOPPED_TITLE = "Stopped."
_STOPPED_NEXT_STEP = "Send a message to start again."
_SEALED_RESPONSE_MIN_CHARS = 500  # Same substantive-answer threshold as Discord.

# Everything a chat.postMessage/chat.update can raise. slack_sdk wraps ok:false
# responses in SlackApiError but re-raises transport failures unwrapped
# (async_internal_utils re-raises the original aiohttp/timeout error), so any
# catch or suppress around a send must cover all three or the transport case
# escapes.
_SLACK_SEND_ERRORS = (SlackApiError, aiohttp.ClientError, asyncio.TimeoutError)


class _NotOurs(Exception):
    """This process may not turn the card into a failure any more."""


def _map_sse_event(event: RawMessageStreamEvent) -> EmbedEvent | None:
    """Map a Managed Agents session SSE event to an EmbedEvent, or None if irrelevant.

    Only the draft rides SSE: tool calls and the Thinking/Working phase are
    read from the turn state on each render, which sees every tool kind.
    """
    if getattr(event, "type", "") != "agent.message":
        return None
    parts: list[object] = getattr(event, "content", [])
    text = "".join(getattr(p, "text", "") for p in parts).strip()
    return EmbedEvent(kind="message", label=text)


class SlackTurnLifecycle(OutputGate):
    """TurnLifecycle implementation for Slack. Created fresh per turn.

    Accumulates Block Kit state from SSE events, debounces chat.update at
    _DEBOUNCE_S seconds, replaces the status message in-place on terminal
    success, applies the cost/usage Details, and registers/deregisters the
    cancel Event in the caller-supplied registry.

    Constructor args are all keyword-only (mirrors DiscordTurnLifecycle's
    DI shape). register/deregister are injected as plain callables so the
    lifecycle never holds a reference to SlackApp's internal registry dict.
    When ``intent_id`` is supplied, its hex value remains in the Cancel button
    across every nonterminal render; Slack message timestamp remains the live
    registry fallback after the initial post response.
    """

    def __init__(
        self,
        *,
        client: AsyncWebClient,
        channel: str,
        thread_ts: str | None,
        cancel: asyncio.Event,
        author_id: str,
        requester_is_admin: bool = False,
        requester_foreign: bool = False,
        agent_name: str,
        model_id: str,
        card_timer: bool = False,
        markup: Decimal = Decimal(1),
        register: Callable[[str, asyncio.Event, str], None],
        deregister: Callable[[str], None],
        register_pending: Callable[[str, asyncio.Event, str], None] | None = None,
        deregister_pending: Callable[[str], None] | None = None,
        trigger_ts: str | None = None,
        notify_on_completion: bool = False,
        render_tables: bool = False,
        clock: Callable[[], float] = time.monotonic,
        adopt_status_ts: str | None = None,
        header_customized: bool = False,
        intent_id: UUID | None = None,
        request_id: Callable[[], str] = bound_request_id,
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
        tenant_id: UUID | None = None,
        budget_channel_id: str | None = None,
        alert_webhook_url: SecretStr | None = None,
        ask_human: bool = False,
        vote_buttons: bool = True,
        identity: AgentIdentity | None = None,
        ma_agent_id: str | None = None,
        reply_people_cap: int | None = DEFAULT_MAX_PEOPLE,
        still_ours: Callable[[], bool] = lambda: True,
    ) -> None:
        # Asked before the card is turned into a failure, and before that is repeated: a
        # process that lost its messages leaves the card to the next start.
        self._still_ours = still_ours
        # Other people the answer may ping, besides the author (`DAIMON_FEATURES__OUTBOUND_PEOPLE`);
        # None for unattended turns or with the budget off.
        self._reply_people_cap = reply_people_cap
        self._trigger_ts = trigger_ts
        # Whether the final answer offers Ask a human beside the vote buttons
        # (the `support_escalation` feature at this place).
        self._ask_human = ask_human
        # `message_feedback` at this place: the 👍/👎 buttons under a final answer.
        self._vote_buttons = vote_buttons
        self._notify_on_completion = notify_on_completion
        self._answer_ts: str | None = None
        # Each post carrying the summary line: ts, text, blocks, the line's index, its clock.
        self._summary_posts: list[tuple[str, str, list[dict[str, Any]], int, float]] = []
        self._render_tables = render_tables
        self._client = client
        self._post_as_agent = self.guarded_output(post_as_agent)
        self._request_id = request_id
        self._sessionmaker = sessionmaker
        self._tenant_id = tenant_id
        self._identity = identity
        self._ma_agent_id = ma_agent_id
        self._intent_id = intent_id
        self._budget_channel_id = budget_channel_id
        self._alert_webhook_url = alert_webhook_url
        self._channel = channel
        self._agent_name = agent_name
        self._thread_ts = thread_ts
        self._cancel = cancel
        self._author_id = author_id
        # Only an admin sees the request ref on a stop or failure notice.
        self._requester_is_admin = requester_is_admin
        # A member of another workspace: their notices never name `/billing`, `/agent-setup`
        # or an admin, and they are not offered Ask a human.
        self._requester_foreign = requester_foreign
        self._model_id = model_id
        self._provider_draft: ProviderDraft | None = None
        self._markup = markup
        self._register = register
        self._deregister = deregister
        self._register_pending = register_pending
        self._deregister_pending = deregister_pending
        self._cancel_key = intent_id.hex if intent_id is not None else uuid4().hex
        self._intent_cancel_key = intent_id.hex if intent_id is not None else None
        self._pending_registered = False
        self._clock = clock
        self._state: State = State(
            phase=TurnPhase.THINKING,
            agent_name=agent_name,
            header_customized=header_customized,
            started_at=self._clock(),
            model_label=model_label(model_id) if model_id else "",
            timed=card_timer,
        )
        # Seeded only by dead-session recovery, which hands over the card the
        # failed attempt already posted. Without this the recovery lifecycle
        # posts a SECOND card, and the first one is never finalised — the turn
        # driver withholds the failed attempt's terminal hook while a recovery
        # is in flight, so on a successful recovery nothing ever collapses card
        # one and it sits on "thinking" beside the answer. The turn marker
        # written against the pre-recovery mapping row addresses the adopted
        # card, so a restarted process repairs the card the user is actually
        # watching rather than an abandoned one.
        self._status_ts: str | None = adopt_status_ts
        self._last_flush: float = 0.0
        self._terminal: bool = False
        self._notice_shown = False
        self._provider_finished = False
        # This process may not show anything more about the turn (`leave`).
        self._left = False
        # A repair that could not update the card: it still shows the live card.
        self._unrepaired = False
        # Opt-out answers per mentioned person, so a streamed card asks once per
        # new mention rather than on every flush.
        self._opted_out: dict[str, bool] = {}
        self._opt_out_names: dict[str, str] = {}
        self.final_ts: str | None = None

    async def on_acknowledgment(self, phase: Acknowledgment) -> None:
        # Admission adds eyes; terminal hooks clear them for every tenant.
        if not self._notify_on_completion or phase == "accepted":
            return
        if self._trigger_ts is None or self.final_ts is None:
            return
        await self._client.reactions_add(  # pyright: ignore[reportUnknownMemberType]
            channel=self._channel,
            timestamp=self._trigger_ts,
            name="white_check_mark",
        )

    async def _clear_acknowledgment(self) -> None:
        if self._trigger_ts is None or self._left:
            return
        with contextlib.suppress(*_SLACK_SEND_ERRORS):
            await self._client.reactions_remove(  # pyright: ignore[reportUnknownMemberType]
                channel=self._channel,
                timestamp=self._trigger_ts,
                name="eyes",
            )

    @property
    def status_ts(self) -> str | None:
        """The ts of the status message this lifecycle is rendering into, or
        None if nothing has been posted yet.

        Public so the caller can record the turn marker (message ts, channel,
        started_at) as soon as the card exists; nothing else should need it.
        """
        return self._status_ts

    @property
    def header_customized(self) -> bool:
        """Whether the adopted status card carries an agent header."""
        return self._state.header_customized

    async def record_post(self, ts: str, role: PostRole | None = None) -> None:
        """Record one message of the turn; `role` says what it is. Unlabelled, the tidy
        tools treat it as one message, never as its whole reply."""
        if (
            self._sessionmaker is not None
            and self._tenant_id is not None
            and self._ma_agent_id is not None
            and self._intent_id is not None
        ):
            await record_turn_post(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="slack",
                ma_agent_id=self._ma_agent_id,
                channel_id=self._channel,
                message_id=ts,
                requester_platform_user_id=self._author_id,
                source="turn",
                turn_card_intent_id=self._intent_id,
                thread_ts=self._thread_ts,
                role=role,
            )

    async def _label_answer(self, ts: str) -> None:
        """The status card now holds the answer, so its record says so: deleting it with
        the tidy tools then takes the whole reply, as any other answer message does."""
        if self._sessionmaker is not None and self._tenant_id is not None:
            await relabel_turn_post(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="slack",
                channel_id=self._channel,
                message_id=ts,
                role="answer",
            )

    def _set_header_customized(self, customized: bool) -> None:
        self._state = dataclasses.replace(self._state, header_customized=customized)

    async def post_notice(
        self,
        text: str,
        *,
        blocks: list[dict[str, Any]] | None = None,
        error: bool = False,
        neutral: bool = False,
        before_again: Callable[[], None] | None = None,
    ) -> str:
        """Post a turn notice with the same header and ownership as its answer.

        ``error`` posts it as a red-barred system notice instead of plain text;
        ``neutral`` as a blurple-barred one, for information that is not a failure.
        `before_again` is asked before the post is repeated as the bot (`post_as_agent`).
        """
        kwargs: dict[str, Any] = {"channel": self._channel, "thread_ts": self._thread_ts}
        if error or neutral:
            kwargs["attachments"] = notice_attachments(text, neutral=neutral, blocks=blocks)
        else:
            kwargs["text"] = text
            if blocks is not None:
                kwargs["blocks"] = blocks
        resp = await self._post_as_agent(
            self._client, self._identity, before_again=before_again, **kwargs
        )
        ts = cast(str, resp["ts"])
        await self.record_post(ts, "notice")
        return ts

    def leave(self) -> None:
        """Show nothing more: the turn did not begin, and this process may not say so. The
        card stays as it is, and the next start finds it and marks it interrupted."""
        self._left = self._terminal = True

    async def post_initial(self, *, before_again: Callable[[], None] | None = None) -> None:
        """Post the initial status card immediately, before session setup.

        Called before session binding so the user gets instant feedback and
        the Cancel button exists before the first SSE event -- MA
        sessions.create plus the history replay and image download that
        follow can hold for minutes. Runs before the turn starts (and
        therefore before any render tick exists), so this is the one place
        that deliberately flushes directly instead of waiting on an SSE
        event. _maybe_flush registers a per-turn action key before awaiting
        chat.postMessage, so a click is routable as soon as Slack exposes the
        card, before its response supplies the message ts. Once the response
        returns, the ts is registered as a recovery and legacy lookup key.

        `before_again` is asked before the post is repeated as the bot (`post_as_agent`).
        """
        await self._maybe_flush(before_again=before_again)

    async def on_sse_event(self, event: RawMessageStreamEvent) -> None:
        # Cheap local tap per the hardened TurnLifecycle contract:
        # the pump awaits this hook inline, so it stays a local reducer
        # call only. The Block Kit flush (chat-API I/O) rides the render
        # tick instead, where a slow or rate-limited chat.update only
        # delays the render task, never the consume loop.
        if self._provider_draft is not None:
            return
        embed_event = _map_sse_event(event)
        if embed_event is None:
            return
        self._state = update(self._state, embed_event)

    async def on_provider_event(self, event: Event) -> None:
        """Cheap local tap; only on_render may send the provider's draft."""
        if emits_legacy_events_for(event.native.provider) or self._terminal:
            return
        if self._provider_draft is None:
            self._provider_draft = ProviderDraft()
        text = self._provider_draft.text(event)
        if text is not None:
            self._state = (
                update(
                    self._state,
                    EmbedEvent(
                        kind="message" if self._provider_draft.takes_new_item() else "draft",
                        label=text,
                    ),
                )
                if text
                else dataclasses.replace(self._state, text_preview=None)
            )

    async def _maybe_flush(self, *, before_again: Callable[[], None] | None = None) -> None:
        """Post or update the status message, subject to debounce. No-op after terminal."""
        if self._terminal:
            return
        now = self._clock()
        if self._status_ts is not None and now - self._last_flush < _DEBOUNCE_S:
            # Within the debounce window: skip before rendering, which runs the
            # mrkdwn conversion on every render tick otherwise.
            return
        if self._intent_cancel_key is not None:
            cancel_key = self._intent_cancel_key
        elif self._status_ts is None:
            cancel_key = self._cancel_key
        else:
            cancel_key = self._status_ts
        blocks = await self._untag_blocks(to_blocks(self._state, now=now, cancel_key=cancel_key))
        text = await self._untag(to_fallback_text(self._state))

        if self._status_ts is None:
            # First flush — immediate, no debounce.
            # Slack may expose the card before returning its ts. Register the
            # per-turn button value first so a click in that window is routable.
            if self._register_pending is not None:
                self._register_pending(self._cancel_key, self._cancel, self._author_id)
                self._pending_registered = True
            try:
                resp = await self._post_as_agent(
                    self._client,
                    self._identity,
                    on_customized=self._set_header_customized,
                    before_again=before_again,
                    channel=self._channel,
                    thread_ts=self._thread_ts,
                    blocks=blocks,
                    text=text,
                )
            except BaseException:
                if self._pending_registered and self._deregister_pending is not None:
                    self._deregister_pending(self._cancel_key)
                    self._pending_registered = False
                raise
            self._status_ts = cast(str, resp["ts"])  # pyright: ignore[reportUnknownVariableType]
            self._register(self._status_ts, self._cancel, self._author_id)
            # The card is now routable by its message ts. Remove the temporary
            # key promptly so later clicks follow any recovery rebind of that ts.
            if self._pending_registered and self._deregister_pending is not None:
                self._deregister_pending(self._cancel_key)
                self._pending_registered = False
            await self.record_post(self._status_ts, "status")
            self._last_flush = now
        else:
            # Debounce elapsed — update the status message in place.
            await self.check_output()
            await self._client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                channel=self._channel,
                ts=self._status_ts,
                blocks=blocks,
                text=text,
            )
            self._last_flush = now

    def _apply_usage(self, state: TurnState) -> None:
        """Price accumulated token totals onto the Block Kit state.

        Price the short and long prompt request totals at their respective rates.
        An unpriced model omits the cost from the summary line.
        """
        t = state.usage_totals
        if self._provider_draft is not None or isinstance(t, ProviderUsageTotals):
            # Compatibility counters never become an MA meter: priced from the observations.
            cost = LATE_TURN_COSTS.turn_debit(t, markup=self._markup, show=self._show_late_debit)
            estimated = LATE_TURN_COSTS.estimated(t)
            self._state = dataclasses.replace(
                self._state, cost_str=format_cost(cost, estimated=estimated)
            )
            return
        cost = cost_of_totals(
            state.usage_totals,
            state.long_prompt_usage_totals,
            MODEL_PRICING.get(self._model_id),
        )
        if cost is not None:
            # What the tenant is debited, markup included, so `used` matches `left`.
            cost = float(debit_amount(cost, markup=self._markup))
        self._state = dataclasses.replace(self._state, cost_str=format_cost(cost))

    async def _post_or_update(self, blocks: list[dict[str, Any]], text: str) -> None:
        """Post the status message the first time, or update it in place after.

        On first post, records status_ts and registers the cancel Event so a
        cancel click is routable even for turns that reach terminal without any
        prior SSE flush.
        """
        if self._status_ts is None:
            resp = await self._post_as_agent(
                self._client,
                self._identity,
                on_customized=self._set_header_customized,
                channel=self._channel,
                thread_ts=self._thread_ts,
                blocks=blocks,
                text=text,
            )
            self._status_ts = cast(str, resp["ts"])  # pyright: ignore[reportUnknownVariableType]
            self._register(self._status_ts, self._cancel, self._author_id)
            await self.record_post(self._status_ts, "status")
        else:
            # A rewritten status card no longer carries the summary a late debit edits.
            self._summary_posts = [
                post for post in self._summary_posts if post[0] != self._status_ts
            ]
            await self.check_output()
            if not still_wanted():
                raise _NotOurs
            await self._client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                channel=self._channel,
                ts=self._status_ts,
                blocks=blocks,
                text=text,
            )

    async def _apply_balance(self) -> None:
        """Put the money left on the footer, or hide the footer where an admin did."""
        if self._sessionmaker is not None and self._tenant_id is not None:
            if not await cost_footer_shown(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="slack",
                channel_id=self._channel,
                thread_id=self._thread_ts,
            ):
                self._state = dataclasses.replace(self._state, footer_hidden=True)
                return
            try:
                async with self._sessionmaker() as session:
                    footer = await balance_footer(
                        session,
                        tenant_id=self._tenant_id,
                        platform="slack",
                        budget_channel_id=self._budget_channel_id,
                        now=datetime.now(UTC),
                    )
                if footer is not None:
                    self._state = dataclasses.replace(self._state, balance_str=footer)
            except Exception:
                log.warning("turn.balance_footer_failed", exc_info=True)

    async def _author_opted_out(self) -> bool:
        """A person who asked never to be tagged gets the answer without the ping."""
        if self._tenant_id is None:
            return False
        try:
            skip = await tag_opt_outs(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="slack",
                user_ids=[self._author_id],
            )
        except Exception:  # named boundary: the answer still lands, just without a ping
            log.warning("turn.opt_out_lookup_failed", exc_info=True)
            return True
        return bool(skip)

    async def _untag(self, text: str) -> str:
        """``text`` with every opted-out person's mention as a plain name."""
        if self._tenant_id is None:
            return text
        new = [uid for uid in mentioned_user_ids(text, "slack") if uid not in self._opted_out]
        unknown: frozenset[str] = frozenset()
        if new:
            try:
                skip = await tag_opt_outs(
                    self._sessionmaker, tenant_id=self._tenant_id, platform="slack", user_ids=new
                )
                self._opted_out.update({uid: uid in skip for uid in new})
                self._opt_out_names.update(
                    await opt_out_names(
                        self._sessionmaker,
                        tenant_id=self._tenant_id,
                        platform="slack",
                        user_ids=skip,
                    )
                )
            except Exception:  # named boundary: unchecked people are named, not pinged
                log.warning("turn.opt_out_lookup_failed", exc_info=True)
                unknown = frozenset(new)
        skip = unknown | {uid for uid, out in self._opted_out.items() if out}
        return untag(text, "slack", skip, self._opt_out_names)

    async def _cap_pings(self, text: str) -> str:
        """``text`` with mentions past the people limit as plain names.

        The author does not count. The limit is the configured one, or the people the
        author approved on the turn's card if that is higher.
        """
        others = [u for u in mentioned_user_ids(text, "slack") if u != self._author_id]
        cap = self._reply_people_cap
        if cap is None or len(others) <= cap:
            return text
        origin_id = current_origin_id.get()
        names: dict[str, str] = {}
        if self._tenant_id is not None and self._sessionmaker is not None:
            try:
                if origin_id is not None:
                    async with self._sessionmaker() as session:
                        approved = await approved_people(
                            session, tenant_id=self._tenant_id, turn_key=turn_tally_key(origin_id)
                        )
                    cap = max(cap, approved)
                names = await opt_out_names(
                    self._sessionmaker,
                    tenant_id=self._tenant_id,
                    platform="slack",
                    user_ids=others[cap:],
                )
            except Exception:  # named boundary: the answer lands, extras named without a lookup
                log.warning("turn.reply_people_lookup_failed", exc_info=True)
        return untag(text, "slack", frozenset(others[cap:]), names)

    async def _name_people(self, text: str) -> str:
        """``text`` with every person's mention as a plain name, for an answer that pings.

        That answer is a new message and tags only the person who asked. Slack
        cannot show a mention without notifying, so the others are named.
        """
        people = mentioned_user_ids(text, "slack")
        if not people:
            return text
        names = dict(self._opt_out_names)
        if self._tenant_id is not None and self._sessionmaker is not None:
            try:
                names.update(
                    await opt_out_names(
                        self._sessionmaker,
                        tenant_id=self._tenant_id,
                        platform="slack",
                        user_ids=[uid for uid in people if uid not in names],
                    )
                )
            except Exception:  # named boundary: the answer lands, Slack is asked instead
                log.warning("turn.mention_names_lookup_failed", exc_info=True)
        if unnamed := [uid for uid in people if uid not in names]:
            names.update(
                await look_up_user_names(
                    self._client,
                    unnamed,
                    sessionmaker=self._sessionmaker,
                    tenant_id=self._tenant_id,
                )
            )
        return untag(text, "slack", frozenset(people), names)

    async def _untag_blocks(self, blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """The card with opted-out mentions as plain names in every text it carries."""
        # One lookup over the whole card fills the cache; the walk then reuses it.
        if self._tenant_id is None:
            return blocks
        raw = json.dumps(blocks)
        await self._untag(raw)
        # A person the lookup could not check is treated as opted out, as in _untag.
        skip = frozenset(
            uid for uid in mentioned_user_ids(raw, "slack") if self._opted_out.get(uid, True)
        )
        if not skip:
            return blocks

        def walk(value: object) -> object:
            if isinstance(value, str):
                return untag(value, "slack", skip, self._opt_out_names)
            if isinstance(value, list):
                return [walk(item) for item in cast("list[object]", value)]
            if isinstance(value, dict):
                return {k: walk(v) for k, v in cast("dict[str, object]", value).items()}
            return value

        return cast("list[dict[str, Any]]", walk(blocks))

    async def _flush_terminal(
        self,
        fallback_text: str | None = None,
        *,
        feedback: bool = False,
        answer_visible: bool = False,
    ) -> None:
        """Unconditionally flush the terminal Block Kit surface, bypassing debounce.

        Sets _terminal=True so subsequent _maybe_flush calls become no-ops. The
        caller MUST have already transitioned the state to a terminal phase
        (done/error) so to_blocks emits the collapsed footer with no cancel button.
        ``fallback_text`` replaces the generic top-level ``text`` that
        notifications and screen readers show instead of the blocks.
        ``feedback`` appends the vote (and Ask a human) controls, for a turn
        whose product is this card: a tool-only turn has no answer to carry them.
        """
        self._terminal = True
        now = self._clock()
        blocks = await self._untag_blocks(
            to_blocks(
                self._state,
                now=now,
                cancel_key=self._cancel_key,
                answer_visible=answer_visible,
            )
        )
        summary = len(blocks) - 1
        if feedback and (controls := self._feedback_block()) is not None:
            blocks.append(controls)
        fallback = f"Something went wrong. {self._ask_again}"
        if self._state.phase is TurnPhase.DONE:
            fallback = "Done."
        text = fallback_text or fallback
        await self._post_or_update(blocks, text)
        if not self._state.footer_hidden and self._status_ts is not None:
            self._summary_posts.append((self._status_ts, text, blocks, summary, now))

    async def _show_late_debit(self, debit: float, *, estimated: bool = False) -> bool:
        """Edit a debit priced after the turn ended into each summary line the turn posted."""
        self._state = dataclasses.replace(
            self._state, cost_str=format_cost(debit, estimated=estimated)
        )
        await self._apply_balance()
        if self._state.footer_hidden or not self._summary_posts:
            return False
        for ts, text, posted, index, now in self._summary_posts:
            blocks = list(posted)
            blocks[index] = to_blocks(self._state, now=now)[-1]
            await self.check_output()
            await self._client.chat_update(  # pyright: ignore[reportUnknownMemberType]
                channel=self._channel, ts=ts, blocks=blocks, text=text
            )
        return True

    def _feedback_block(self) -> dict[str, Any] | None:
        """👍/👎 while `message_feedback` is on, plus Ask a human when offered; None for neither."""
        block = build_feedback_actions_block(requested_by=self._author_id)
        elements: list[dict[str, Any]] = block["elements"] if self._vote_buttons else []
        if self._ask_human and not self._requester_foreign:
            elements.append(build_ask_human_button())
        block["elements"] = elements
        return block if elements else None

    async def _flush_cancelled(self) -> None:
        """Replace the status message with a plain 'Turn cancelled.' notice.

        Used when a turn ends with no final text and no tool activity (a bare
        cancellation) — mirrors the Discord adapter's cancelled-turn message and
        drops the cancel button.
        """
        self._terminal = True
        await self._post_or_update(
            error_blocks(_STOPPED_TITLE, _STOPPED_NEXT_STEP),
            f"{_STOPPED_TITLE} {_STOPPED_NEXT_STEP}",
        )

    @property
    def ended(self) -> bool:
        """Whether this turn's card was given its last words, so nothing may replace them."""
        return (self._terminal and not self._unrepaired) or self.final_ts is not None

    @property
    def told(self) -> bool:
        """Whether the person can read how the turn ended: Slack took the whole answer, or the
        notice in its place. A card that only shrank to its summary, or holds the first part
        of an answer, says neither."""
        return self._notice_shown or self.final_ts is not None

    @property
    def turn_finished(self) -> bool:
        """Whether the provider finished the turn (an answer, tools only, a confirmed stop)
        and the person has it. A failure notice, as at the time limit, does not say so; an
        answer that did not arrive yet is the next start's to deliver."""
        return self._provider_finished and self.told

    @property
    def _ask_again(self) -> str:
        """The step after a failure: nobody has to mention Daimon in a direct message."""
        if self._channel.startswith("D"):
            return "Send your message again."
        return "@mention Daimon to try again."

    async def end_unstarted(self, *, stopped: bool, text: str = QUEUE_TIMED_OUT_TEXT) -> None:
        """End a card whose turn never started: Stop while it waited for a slot
        (the stopped turn's words), or `text` (the ordinary error after the
        queue's max wait, or a refusal)."""
        try:
            with only_while(self._still_ours):
                if stopped:
                    await self._flush_cancelled()
                else:
                    self._terminal = True
                    blocks = error_blocks_from_text(text)
                    await self._post_or_update(blocks, text.replace("\n", " "))
        except _NotOurs:
            self.leave()
            return
        self._unrepaired = False
        self._notice_shown = True

    async def _repair_terminal_flush(self, text: str) -> None:
        """Best-effort collapse of the status message after a failed terminal flush.

        Replaces whatever the last debounced flush wrote — headline, tool
        lines, cancel actions — with the error card. The cancel Event
        is deregistered on every terminal path, so a status message left on the
        live surface shows a running turn with a dead cancel button forever.
        The repair can fail for the same reason as the flush (revoked token,
        archived channel, network outage); there is nothing further to do then,
        so it is suppressed rather than retried.
        """
        if self._status_ts is None:
            return
        # No render may bring the live card back, whether or not this repair lands.
        self._terminal = True
        try:
            # The status_ts guard above pins _post_or_update to its update branch.
            with only_while(self._still_ours):
                await self._post_or_update(error_blocks_from_text(text), text.replace("\n", " "))
        except _NotOurs:
            self.leave()
        except _SLACK_SEND_ERRORS:
            # Not final: the card still shows the live card, so the turn's starter may
            # still end it in place (`end_unstarted`).
            self._unrepaired = True
        else:
            self._notice_shown = True

    async def on_terminal_success(self, state: TurnState) -> None:
        """Replace status message with final answer; post overflow chunks; widen final_ts.

        Interrupted turns show cancellation even when tools ran, retain any
        partial answer, and do not send completion pings. A completed tool-only
        turn collapses to the done footer. Always deregisters Cancel in finally.

        Does not re-raise on Slack send errors — the lifecycle boundary absorbs
        render failures (same contract as on_terminal_failure), logging at
        error level and capturing to Sentry since the swallowed exception is an
        answer-delivery outage the listener boundary can no longer see. If the
        flush fails before the status message is replaced, a best-effort repair
        collapses it to a failure notice; if it fails during overflow, the
        already-replaced answer is left standing. final_ts stays None on any
        flush failure so the caller's watermark cannot advance past content
        the user never saw.
        """
        # Transition to the DONE phase BEFORE rendering so to_blocks emits the
        # terminal collapse (cost/usage Details, no cancel button) — matches the
        # Discord parity reference. Without this the status would render as still
        # running and the Details metrics would never appear.
        self._provider_finished = True
        cancelled = state.termination == TerminationReason.INTERRUPTED
        if cancelled:
            # The agent's partial text stays as it was; the card says it stopped.
            self._state = update(self._state, EmbedEvent(kind="error", label=_STOPPED_TITLE))
            self._state = dataclasses.replace(
                self._state, notice=_STOPPED_NEXT_STEP, notice_title=_STOPPED_TITLE
            )
        else:
            self._state = update(self._state, EmbedEvent(kind="done", label=""))
        self._apply_usage(state)
        await self._apply_balance()
        # Flipped after the status message is successfully replaced with final
        # content — past that point a repair would overwrite answer text the
        # user can already read, so the except branch skips it.
        surface_replaced = False
        # A no-answer collapse (tool-only done footer, "Turn cancelled.") must
        # not be repaired with copy that claims an answer existed.
        repair_notice = f"Something went wrong.\n{self._ask_again}"
        try:
            answer_parts = [
                text
                for _, text in extract_sealed_responses(
                    state.content, min_chars=_SEALED_RESPONSE_MIN_CHARS
                )
            ]
            final_response = extract_final_response(state.content, display=True)
            if final_response:
                answer_parts.append(final_response)
            final_text = await self._cap_pings(await self._untag("\n\n".join(answer_parts)))
            notify_on_completion = (
                self._notify_on_completion and not cancelled and not await self._author_opted_out()
            )
            if cancelled and not final_text:
                await self._flush_cancelled()
                self.final_ts = self._status_ts
                return
            if not final_text:
                # No final answer. A tool-only turn keeps the collapsed done
                # footer; a truly empty turn (cancellation) shows "Turn
                # cancelled." — matches the Discord parity reference.
                if any(isinstance(block, ToolUseBlock) for block in state.content):
                    await self._flush_terminal(feedback=True)
                else:
                    await self._flush_cancelled()
                self.final_ts = self._status_ts
                return

            repair_notice = f"I couldn't send the full answer.\n{self._ask_again}"
            if notify_on_completion:
                final_text = await self._name_people(final_text)
            deliveries = await render_slack_tables(
                final_text,
                enabled=self._render_tables,
                ping_people=not notify_on_completion,
            )
            # Rejected tables become Markdown in the same delivery slot, leaving
            # earlier answer chunks intact. The first successful delivery owns
            # continuity notices, and only the last carries feedback controls.
            self._terminal = True
            if notify_on_completion:
                await self._flush_terminal(answer_visible=True)
            index = 0
            first_markdown_prefixed = False
            current_ts: str | None = self._status_ts
            while index < len(deliveries):
                chunk, block = deliveries[index]
                mention = (
                    f"<@{self._author_id}>" if notify_on_completion and self._author_id else None
                )
                if (
                    index == 0
                    and mention
                    and block.get("type") == "markdown"
                    and not first_markdown_prefixed
                ):
                    # Re-splitting can move code into prose; only the ping and the
                    # channel links already in prose stay live.
                    live = frozenset({mention}) | {
                        token for token in prose_mentions(chunk) if token.startswith("<#")
                    }
                    deliveries[0:1] = [
                        (plain, {"type": "markdown", "text": plain})
                        for plain in (
                            seal_markdown_block(part, mentions=live)
                            for part in split_for_slack_safe(f"{mention}\n{chunk}")
                        )
                    ]
                    first_markdown_prefixed = True
                    continue
                blocks: list[dict[str, Any]] = [block]
                notification_chunk = chunk
                if index == 0 and mention and block.get("type") == "table":
                    blocks.insert(0, {"type": "markdown", "text": mention})
                    notification_chunk = f"{mention}\n{chunk}"
                summary_at, summary = None, 0
                if index == len(deliveries) - 1:
                    # The summary line closes the answer, under its last chunk.
                    summary_at = self._clock()
                    blocks.extend(to_blocks(self._state, now=summary_at, answer_visible=True))
                    summary = len(blocks) - 1
                    if not cancelled and (controls := self._feedback_block()) is not None:
                        blocks.append(controls)
                try:
                    if index == 0 and not notify_on_completion:
                        await self._post_or_update(blocks, notification_text(notification_chunk))
                        current_ts = self._status_ts
                        if current_ts is not None:
                            await self._label_answer(current_ts)
                    else:
                        resp = await self._post_as_agent(
                            self._client,
                            self._identity,
                            channel=self._channel,
                            thread_ts=self._thread_ts,
                            blocks=blocks,
                            text=notification_text(notification_chunk),
                            link_names=False if notify_on_completion else None,
                        )
                        current_ts = cast(str, resp["ts"])  # pyright: ignore[reportUnknownVariableType]
                        await self.record_post(current_ts, "answer")
                    if index == 0:
                        self._answer_ts = current_ts
                        surface_replaced = True
                    if summary_at is not None and current_ts and not self._state.footer_hidden:
                        self._summary_posts.append(
                            (
                                current_ts,
                                notification_text(notification_chunk),
                                blocks,
                                summary,
                                summary_at,
                            )
                        )
                except SlackApiError as exc:
                    if block.get("type") != "table":
                        raise
                    log.warning(
                        "turn.table_delivery_failed",
                        tenant_id=str(self._tenant_id) if self._tenant_id is not None else None,
                        platform="slack",
                        error_type=type(exc).__name__,
                    )
                    if self._sessionmaker is not None:
                        report_ops_event(
                            self._sessionmaker,
                            OpsEvent(
                                "delivery.output_failed",
                                self._tenant_id,
                                reason=type(exc).__name__,
                                platform="slack",
                            ),
                            logged=False,
                        )
                    # The renderer retains escaped original Markdown alongside
                    # the native table. Avoid double-escaping it on retry, but
                    # seal each part: a split can move code into prose.
                    deliveries[index : index + 1] = [
                        (plain, {"type": "markdown", "text": plain})
                        for plain in (
                            seal_markdown_block(part, mentions=frozenset())
                            for part in split_for_slack_safe(chunk)
                        )
                    ]
                    continue
                index += 1

            self.final_ts = current_ts
        except _SLACK_SEND_ERRORS as exc:
            # error + Sentry, not warning: pre-repair this exception reached the
            # listener boundary's log.error/capture path, and it means a billed
            # turn whose answer the user never received.
            log.error("turn.terminal_success.flush_failed", exc_info=True)
            capture_exception_with_scope(exc)
            if not surface_replaced:
                await self._repair_terminal_flush(repair_notice)
        finally:
            await self._clear_acknowledgment()
            if self._status_ts is not None:
                self._deregister(self._status_ts)
            if self._pending_registered and self._deregister_pending is not None:
                self._deregister_pending(self._cancel_key)
                self._pending_registered = False

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        """Log failure, attempt to flush error state, then deregister.

        Does not re-raise — the lifecycle boundary absorbs all failures.
        """
        if self._left:
            if self._status_ts is not None:
                self._deregister(self._status_ts)
            return
        if (limit := spend_limit_error(err)) is not None:
            log.error(
                "anthropic.spend_limit_reached",
                tenant_id=str(self._tenant_id) if self._tenant_id is not None else None,
                limit=limit,
            )
            alert_ops(
                self._alert_webhook_url,
                key=f"spend_limit:{limit}",
                message=f"Anthropic spend limit reached: {limit} (tenant {self._tenant_id})",
            )
        try:
            label = "Something went wrong."
            body = self._ask_again
            fallback_text: str | None = None
            reason = request_id = None
            # The notice is words on top of the ❌ card, never a reason not to
            # draw it: if building it fails, the card falls back to the raw label.
            try:
                reason = state.termination or termination_reason(err)
                request_id = self._request_id()
                in_dm = self._channel.startswith("D")
                foreign = self._requester_foreign
                nouns = RefusalNouns.for_platform(
                    "slack", place="dm" if in_dm else "channel", foreign=foreign
                )
                notice = render_termination_notice(
                    reason,
                    state=state,
                    request_id=request_id if self._requester_is_admin else None,
                    error=err,
                    in_dm=in_dm,
                    setup_command="the setup panel" if foreign else nouns.setup,
                    billing_command="the billing command" if foreign else nouns.billing,
                    admin=nouns.who if foreign else "an admin",
                    agent_name=self._agent_name,
                )
                if notice is not None:
                    label, body = notice.headline, format_termination_notice(notice)
                    fallback_text = fit_notice(
                        [notice.plain_text()], tail=None, limit=NOTICE_MAX_CHARS
                    )
            except Exception:
                log.warning("turn.terminal_notice_failed", exc_info=True)
            log.warning(
                "turn.terminal_failure",
                error=str(err),
                reason=str(reason) if reason is not None else None,
                request_id=request_id,
            )
            # Transition to the ERROR phase so to_blocks renders the ❌ error
            # footer (reason + usage) under the notice and removes the cancel
            # button — Discord parity.
            self._state = update(self._state, EmbedEvent(kind="error", label=label))
            self._state = dataclasses.replace(self._state, notice=body, notice_title=label)
            self._apply_usage(state)
            await self._apply_balance()
            with only_while(self._still_ours):
                await self._flush_terminal(fallback_text)
            self.final_ts = self._status_ts
        except _NotOurs:
            self.leave()
        except Exception:
            log.warning("turn.terminal_failure.flush_failed", exc_info=True)
            await self._repair_terminal_flush(f"Something went wrong.\n\n{self._ask_again}")
        finally:
            await self._clear_acknowledgment()
            if self._status_ts is not None:
                self._deregister(self._status_ts)
            if self._pending_registered and self._deregister_pending is not None:
                self._deregister_pending(self._cancel_key)
                self._pending_registered = False

    async def on_render(self, state: TurnState) -> None:
        """Sole delivery path. Folds the turn's tool calls into the card, then
        delivers it; the draft was already folded in `on_sse_event`."""
        if self._terminal:
            return
        self._state = update_activity(self._state, state)
        await self._maybe_flush()

    async def on_reconnect(self, reason: ReconnectReason) -> None:
        pass

    async def on_rate_limited(self, until: datetime | None) -> None:
        pass

    async def on_interrupt_sent(self, source: InterruptSource) -> None:
        pass
