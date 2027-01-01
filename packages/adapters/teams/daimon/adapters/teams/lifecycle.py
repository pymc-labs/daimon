"""`TurnLifecycle` for Teams: one status card, edited in place, then the answer.

Like Slack's: the card is posted before session setup, edited at most every
five seconds, and replaced by the first answer chunk; overflow chunks follow,
then a card with Slack's summary line, 👍/👎 and Ask a human
(`card.controls_card`). With a completion ping
the card closes instead and the answer is posted fresh, so Teams notifies,
leading with an @mention of `requester` when given. Teams streaming is unused:
it works only in personal chats and stops after two minutes. Cancel clicks
route by `cancel_key` (the card intent id), carried from the first render.
An `unprompted` turn (organic thread participation) posts no card: it stays
invisible until it has an answer, and posts nothing if it has none or fails.
With a completion ping the asker's message also gets 👀 once the turn is
accepted and ✅ in its place once answered, as on Discord (`acknowledge`).
Each message a turn posts gets an `agent_posted_messages` row (`source='turn'`)
naming its agent and asker, so the agent can tidy it once the turn is over.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Protocol, cast

import httpx
import structlog
from anthropic.types import RawMessageStreamEvent
from daimon.adapters.teams import card
from daimon.adapters.teams.image_preview import MAX_PREVIEWS
from daimon.core.anthropic_spend import spend_limit_error
from daimon.core.channel_budget import balance_footer
from daimon.core.channel_tidy import record_turn_post, relabel_turn_post
from daimon.core.cost_footer import cost_footer_shown
from daimon.core.message_split import split_fenced
from daimon.core.observability import capture_exception_with_scope
from daimon.core.ops_alerts import alert_ops
from daimon.core.outbound.opt_out import tag_opt_outs
from daimon.core.pricing import MODEL_PRICING, cost_of_totals, format_cost
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.stores.agent_posts import PostRole
from daimon.core.teams_markdown import has_math
from daimon.core.teams_threads import conversation_of
from daimon.core.tenant_balance import debit_amount
from daimon.core.thread_models import model_label
from daimon.core.turn.lifecycle import Acknowledgment, InterruptSource, ReconnectReason
from daimon.core.turn.notices import RefusalNouns, render_termination_notice
from daimon.core.turn.output import OutputGate
from daimon.core.turn.provider_events import ProviderDraft
from daimon.core.turn.state import (
    ToolUseBlock,
    TurnState,
    extract_final_response,
    extract_sealed_responses,
)
from daimon.core.turn.status_lines import format_summary
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.core.usage_totals import ProviderUsageTotals
from microsoft_teams.api import Account, Attachment, MessageActivityInput, SentActivity
from microsoft_teams.cards import Action, AdaptiveCard, ExecuteAction
from mux.contracts.events import Event
from mux.profiles import emits_legacy_events_for
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

_DEBOUNCE_S = 5.0
_SEALED_RESPONSE_MIN_CHARS = 500  # Same substantive-answer threshold as Slack.
_DELIVERY_FAILED = "Something went wrong. Mention me to try again."
# Slack's copy for a no-answer turn, which must not claim an answer existed.
_FINISH_FAILED = "Something went wrong. Mention me to try again."
_DELIVERY_UNCERTAIN = "⚠️ Posting the answer timed out. If it isn't above, ask again."
_ANSWER_CUT_SHORT = "⚠️ Part of this answer may be missing. Ask again if it stops short."
# Everything an SDK send can raise: httpx.HTTPError for the Bot Framework
# call, OSError for timeouts and MSAL's transport, ValueError when the SDK
# cannot get a bot token.
TEAMS_SEND_ERRORS = (httpx.HTTPError, OSError, ValueError)
_ERROR_CODE = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,63}")


def send_error_details(exc: BaseException) -> tuple[int | None, str | None]:
    """`exc`'s HTTP status and Bot Framework `error.code`, for logs; never raises.

    The code is kept only if it is a short identifier: the body's message and
    any other freeform text may echo user content and are never returned.
    """
    if not isinstance(exc, httpx.HTTPStatusError):
        return None, None
    status = exc.response.status_code
    try:
        body: object = exc.response.json()
    except Exception:  # unread streaming body, bad JSON or bad encoding
        return status, None
    error = cast("dict[str, object]", body).get("error") if isinstance(body, dict) else None
    code = cast("dict[str, object]", error).get("code") if isinstance(error, dict) else None
    if isinstance(code, str) and _ERROR_CODE.fullmatch(code):
        return status, code
    return status, None


# A send that timed out may still have landed.
_TIMEOUTS = (TimeoutError, httpx.TimeoutException)
SEND_TIMEOUT_S = 30.0


def bound_request_id() -> str:
    """The `rid` bound in this turn's log context, or a fresh one."""
    rid = structlog.contextvars.get_contextvars().get("rid")
    return rid if isinstance(rid, str) and rid else uuid.uuid4().hex


# (timed out, failed) events per kind of edit to a shown answer.
_SUFFIX_EVENTS = ("teams.turn.answer_suffix_timed_out", "teams.turn.answer_suffix_failed")


class TeamsSender(Protocol):
    """The slice of `microsoft_teams.apps.App` a turn needs. A set `id` edits."""

    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity: ...


class HandlerRevoked(Exception):
    """This process gave the handler up: it may write and send nothing any more."""


@dataclass(frozen=True)
class SendTerms:
    """What the HTTP client asks right before each try of a send, after any wait of its own."""

    live: Callable[[], bool] = lambda: True
    #: Told the seconds Teams asks to wait when it throttles a send, which then fails. Without
    #: it the client waits and tries once more.
    throttled: Callable[[float], None] | None = None


_UNGUARDED = SendTerms()
#: The terms of the sends under way.
send_terms: ContextVar[SendTerms] = ContextVar("teams_send_terms", default=_UNGUARDED)


@contextlib.contextmanager
def sending_while(
    live: Callable[[], bool], *, throttled: Callable[[float], None] | None = None
) -> Iterator[None]:
    """Have the client make the sends of this block only while `live`, and only while whatever
    surrounds the block wants them too. With `throttled` each is tried once."""
    outer = send_terms.get()
    terms = SendTerms(lambda: outer.live() and live(), throttled or outer.throttled)
    token = send_terms.set(terms)
    try:
        yield
    finally:
        send_terms.reset(token)


class TimedSender:
    """Bounds every send: neither the SDK's HTTP client nor MSAL sets a timeout."""

    def __init__(self, inner: TeamsSender, *, timeout: float = SEND_TIMEOUT_S) -> None:
        self._inner = inner
        self._timeout = timeout

    async def send(
        self, conversation_id: str, activity: MessageActivityInput, *, service_url: str | None
    ) -> SentActivity:
        return await asyncio.wait_for(
            self._inner.send(conversation_id, activity, service_url=service_url), self._timeout
        )


def retry_hint(text: str, *, direct_chat: bool) -> str:
    """`text` as a 1:1 chat reads it: nobody needs mentioning there."""
    if not direct_chat:
        return text
    return text.replace("Mention me to try again.", "Send a message to try again.")


def _may_have_outputs(state: TurnState) -> bool:
    """A tool call of the turn names the outputs folder: the sweep may post files."""
    return any(
        isinstance(block, ToolUseBlock) and "outputs" in str(block.input) for block in state.content
    )


@dataclass
class _CardEdits:
    """What every attempt of one turn shares about its card: recovery swaps attempts, not cards."""

    # Edits of the live status card, one at a time: a render's, then Stop's.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # The background edit that shows "Stopping…"; terminal edits wait for it.
    stopping: asyncio.Task[None] | None = None


class TeamsTurnLifecycle(OutputGate):
    """Implements `daimon.core.turn.lifecycle.TurnLifecycle`. One per turn attempt."""

    def __init__(
        self,
        *,
        sender: TeamsSender,
        conversation_id: str,
        service_url: str | None,
        cancel_key: str,
        clock: Callable[[], float] = time.monotonic,
        adopt_message_id: str | None = None,
        request_id: Callable[[], str] = bound_request_id,
        tenant_id: uuid.UUID | None = None,
        alert_webhook_url: SecretStr | None = None,
        unprompted: bool = False,
        completion_ping: bool = False,
        requester: Account | None = None,
        requester_user_id: str | None = None,
        agent_name_prefix: str | None = None,
        ask_human: bool = False,
        vote_buttons: bool = True,
        direct_chat: bool = False,
        foreign: bool = False,
        agent_name: str | None = None,
        model_id: str | None = None,
        card_timer: bool = False,
        markup: Decimal = Decimal(1),
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
        budget_channel_id: str | None = None,
        acknowledge: Callable[[Acknowledgment], None] | None = None,
        hold_controls: bool = False,
        ma_agent_id: str | None = None,
        turn_card_intent_id: uuid.UUID | None = None,
        close_posted: bool = False,
    ) -> None:
        self._sender = sender
        # The turn's agent and card intent, for recording its posts; None records none.
        self._ma_agent_id = ma_agent_id
        self._turn_card_intent_id = turn_card_intent_id
        self._roles: dict[str, PostRole | None] = {}  # each post's recorded role
        # The caller posts the controls after the output sweep (`release_controls`),
        # so they land below every file it posts; only for a turn that may have outputs.
        self._hold_controls = hold_controls
        self._held_controls: MessageActivityInput | None = None
        # The summary line's name rule and clock, and how the controls card is drawn and where.
        self._summary_at: tuple[bool, float] | None = None
        self._controls: tuple[Callable[[str | None], MessageActivityInput | None], str | None] = (
            lambda _: None,
            None,
        )
        # When the turn's last tool call ended: every output was written before it.
        self._finished_tools = 0
        self._tool_done_at: float | None = None
        self._tool_open = False
        # Reacts on the asker's message, in the background; None when there is none.
        self._acknowledge = acknowledge
        # An answer, or a tool-only turn's result, reached the chat: ✅ is due.
        self._answered = False
        # Support is on: the controls below the answer offer Ask a human.
        self._ask_human = ask_human
        # `message_feedback` at this place: the 👍/👎 buttons under a final answer.
        self._vote_buttons = vote_buttons
        # The summary line's agent, price and money left.
        self._agent_name = agent_name
        self._model_id = model_id
        self._provider_draft: ProviderDraft | None = None
        self._markup = markup
        self._sessionmaker = sessionmaker
        self._budget_channel_id = budget_channel_id
        self._ping = completion_ping and not unprompted
        self._requester = requester if self._ping else None
        self._requester_user_id = requester_user_id
        # The asker said never to tag them: the answer posts without a ping.
        self._muted = False
        self._agent_name_prefix = agent_name_prefix
        self._direct_chat = direct_chat
        # The asker is from another organisation: no 1:1 chat to send them to.
        self._foreign = foreign
        # Nobody asked, so nothing is owed: no card, no notice, no failure post.
        self._unprompted = unprompted
        self._request_id = request_id
        self._tenant_id = tenant_id
        self._alert_webhook_url = alert_webhook_url
        self._conversation_id = conversation_id
        self._service_url = service_url
        self._cancel_key = cancel_key
        self._clock = clock
        self._state = card.CardState(
            started_at=clock(),
            timed=card_timer,
            model_label=model_label(model_id) if model_id else "",
        )
        # Seeded by dead-session recovery so the retry edits the card the
        # person is already watching instead of posting a second one.
        self._message_id = adopt_message_id
        # The first card Teams accepted, and that a closing notice was accepted: both known
        # before the database has recorded the post, which can fail or hang.
        self.posted_id: str | None = None
        self.notice_landed = asyncio.Event()
        # A failure notice goes into a card that is up although its id was never recorded.
        self._closes_posted = close_posted
        self._last_flush = 0.0
        # Edits of the live status card, one at a time: a render's, then Stop's.
        self._card_edits = _CardEdits()
        # The attempt dead-session recovery replaced; its close closes this card too.
        self._previous: TeamsTurnLifecycle | None = None
        self._terminal = False
        self.final_message_id: str | None = None
        # The card no longer shows a live turn, so the boot sweep must not
        # touch it: its card intent can retire.
        self.card_closed = False
        self._provider_finished = False
        # The first answer message: the card itself unless a ping posted it fresh.
        self._answer_id: str | None = None
        # Each answer message's text as on screen, for later edits.
        self._shown: dict[str, str] = {}
        # Shown messages that are notice cards, not answers: edited as cards,
        # with their buttons, whether they carry 👍/👎, and their summary line.
        self._notices: dict[str, tuple[tuple[Action, ...], str | None, bool]] = {}
        # Previews edited into an answer message as markdown images, kept apart
        # from `_shown` (TEAMS_LIMIT counts the text alone): every later edit
        # sends them again.
        self._attached: dict[str, tuple[Attachment, ...]] = {}
        # Edits of a shown answer, from the turn and the output sweep, one at a time.
        self._answer_edits = asyncio.Lock()

    @property
    def message_id(self) -> str | None:
        """The status card's Teams id, once posted."""
        return self._message_id

    async def _send(
        self,
        activity: MessageActivityInput,
        *,
        message_id: str | None,
        role: PostRole | None = None,
    ) -> str:
        """Post or edit; `role` labels the message's record, None keeps its label."""
        activity.id = message_id
        await self.check_output()
        sent = await self._sender.send(
            self._conversation_id, activity, service_url=self._service_url
        )
        posted = message_id or sent.id
        if sent.id and self.posted_id is None:
            self.posted_id = sent.id
        if role == "notice":
            self.notice_landed.set()
        # A fresh post is recorded even unlabelled, so delete_reply finds it.
        if message_id is None or (role is not None and self._roles.get(posted) != role):
            await self._record(posted, role, fresh=message_id is None)
        return posted

    async def _record(self, message_id: str, role: PostRole | None, *, fresh: bool) -> None:
        """Record a fresh post as the turn's, keyed as the tidy tools look it up,
        or relabel an edited one."""
        self._roles[message_id] = role
        if (
            self._sessionmaker is None
            or self._tenant_id is None
            or self._ma_agent_id is None
            or self._turn_card_intent_id is None
            or self._requester_user_id is None
        ):
            return
        conversation = conversation_of(self._conversation_id)
        if not fresh:
            if role is None:
                return
            await relabel_turn_post(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="teams",
                channel_id=conversation,
                message_id=message_id,
                role=role,
            )
            return
        channel = conversation.split(";", 1)[0]
        await record_turn_post(
            self._sessionmaker,
            tenant_id=self._tenant_id,
            platform="teams",
            ma_agent_id=self._ma_agent_id,
            channel_id=conversation,
            message_id=message_id,
            requester_platform_user_id=self._requester_user_id,
            source="turn",
            turn_card_intent_id=self._turn_card_intent_id,
            parent_channel_id=channel if channel != conversation else None,
            role=role,
        )

    async def _edit(
        self, activity: MessageActivityInput, message_id: str | None, role: PostRole | None = None
    ) -> str:
        """An edit is idempotent, so one that timed out is sent once more.

        Once an attempt has timed out it may have landed, so any failure of
        the retry is raised as a timeout too.
        """
        try:
            return await self._send(activity, message_id=message_id, role=role)
        except _TIMEOUTS:
            if message_id is None:
                raise
        try:
            return await self._send(activity, message_id=message_id, role=role)
        except TEAMS_SEND_ERRORS as exc:
            raise TimeoutError from exc

    async def post_initial(self) -> None:
        """Post the card now, before session setup, so Cancel exists from the start."""
        if self._unprompted:
            return
        activity = self._status()
        self._message_id = await self._send(activity, message_id=self._message_id, role="status")
        self._last_flush = self._clock()

    @property
    def stopping(self) -> bool:
        """Stop was clicked on this attempt (or the attempt it replaced)."""
        return self._state.stopping

    def request_stop(self) -> AdaptiveCard | None:
        """Stop was clicked: the live card, as "Stopping…", or None once the turn has ended.

        The driver stops rendering the moment it sees Stop, so the chat's card
        is edited here, in the background, once. Order is kept by the lock the
        renders share and by the terminal hooks, which wait for this edit
        (`_settle_stopping`): "Working…" cannot land after "Stopping…", nor
        "Stopping…" after the closing notice.
        """
        if self._closed:
            return None
        self._state = card.on_stop(self._state)
        if self._card_edits.stopping is None:
            self._card_edits.stopping = asyncio.create_task(
                self._show_stopping(), name="teams.turn.stopping-card"
            )
        return card.live_card(self._state, now=self._clock(), cancel_key=self._cancel_key)

    def inherit_stop(self, previous: TeamsTurnLifecycle) -> None:
        """Take over from the attempt dead-session recovery replaces.

        A Stop clicked on `previous` still reads "Stopping…" here; a card edit of
        either finishes before the other's next, and either's close waits for the
        "Stopping…" edit and stops it once sent: the run may close `previous`.
        """
        self._card_edits = previous._card_edits  # pyright: ignore[reportPrivateUsage]
        self._previous = previous
        if previous.stopping:
            self.request_stop()

    async def _show_stopping(self) -> None:
        """Edit the card to "Stopping…" unless the turn has closed it. Never raises."""
        async with self._card_edits.lock:
            if self._closed or self._message_id is None:
                return
            try:
                await self._send(self._status(), message_id=self._message_id, role="status")
            except TEAMS_SEND_ERRORS:
                log.warning("teams.turn.stopping_edit_failed", exc_info=True)

    async def _settle_stopping(self) -> None:
        """Wait out the "Stopping…" edit, so a terminal edit follows it. `_terminal` is set."""
        if (task := self._card_edits.stopping) is not None:
            with contextlib.suppress(Exception):
                await asyncio.shield(task)

    @property
    def _closed(self) -> bool:
        """This attempt, or one it replaced, has ended the turn on the card."""
        attempt: TeamsTurnLifecycle | None = self
        while attempt is not None:
            if attempt._terminal or attempt.card_closed:
                return True
            attempt = attempt._previous
        return False

    def _status(self) -> MessageActivityInput:
        return card.status_card(self._state, now=self._clock(), cancel_key=self._cancel_key)

    async def on_sse_event(self, event: RawMessageStreamEvent) -> None:
        # Only the draft rides SSE: tool calls and the phase are read from the
        # turn state on each render, which sees every tool kind.
        if self._provider_draft is not None:
            return
        if getattr(event, "type", "") != "agent.message":
            return
        parts: list[object] = getattr(event, "content", [])
        text = "".join(str(getattr(p, "text", "")) for p in parts).strip()
        self._state = card.on_message(self._state, text)

    async def on_provider_event(self, event: Event) -> None:
        """Cheap local tap; only on_render may send the provider's draft."""
        if emits_legacy_events_for(event.native.provider) or self._terminal:
            return
        if self._provider_draft is None:
            self._provider_draft = ProviderDraft()
        text = self._provider_draft.text(event)
        if text is not None:
            self._state = (
                (
                    card.on_message(self._state, text)
                    if self._provider_draft.takes_new_item()
                    else card.on_draft(self._state, text)
                )
                if text
                else replace(self._state, draft=None)
            )

    async def on_render(self, state: TurnState) -> None:
        self._note_tools(state)
        if self._terminal or self._message_id is None:
            return
        self._state = card.on_activity(self._state, state)
        now = self._clock()
        if now - self._last_flush < _DEBOUNCE_S:
            return
        self._last_flush = now
        async with self._card_edits.lock:
            await self._send(self._status(), message_id=self._message_id, role="status")

    def _note_tools(self, state: TurnState) -> None:
        finished = state.finished_tool_ids
        if len(finished) > self._finished_tools:
            self._finished_tools = len(finished)
            self._tool_done_at = self._clock()
        self._tool_open = any(
            isinstance(block, ToolUseBlock) and block.id not in finished for block in state.content
        )

    def outputs_quiet_s(self) -> float | None:
        """Seconds since the turn's last tool call ended; None when none did or one is open."""
        if self._tool_done_at is None or self._tool_open:
            return None
        return self._clock() - self._tool_done_at

    async def close_with_notice(
        self,
        text: str,
        *,
        actions: Sequence[ExecuteAction] = (),
        summary: str | None = None,
        error: bool = True,
    ) -> None:
        """Terminal render for adapter-side bailouts. Never raises on a send error.

        `error=False` is for information, such as a change that waits for the next message.
        """
        if self._terminal:
            return
        self._terminal = True
        await self._settle_stopping()
        if self._unprompted and self._message_id is None:
            log.info("teams.turn.unprompted_notice_dropped")
            return
        try:
            await self._close(text, actions=tuple(actions), summary=summary, error=error)
        except TEAMS_SEND_ERRORS:
            log.warning("teams.turn.notice_failed", exc_info=True)

    async def _close(
        self,
        text: str,
        *,
        actions: tuple[Action, ...] = (),
        summary: str | None = None,
        error: bool = True,
    ) -> None:
        """Replace the card with a final notice; an edit that timed out is sent once more."""
        notice = card.notice_card(text, actions=actions, summary=summary, error=error)
        shown = self._message_id or (self.posted_id if self._closes_posted else None)
        self._message_id = message_id = await self._edit(notice, shown, "notice")
        self.final_message_id = self._answer_id = message_id
        self.card_closed = True
        # A tool-only or failed turn's notice still carries what is edited into it.
        self._notices[message_id] = (actions, summary, error)
        self._shown[message_id] = text

    async def _summary(self, state: TurnState, *, named_above: bool = False) -> str | None:
        """Slack's summary line: the agent, the time, what was debited, the money left.

        `named_above`: agent identity's bold name leads the answer just above it.
        None when an admin hid the footer.
        """
        if not await self._footer_shown():
            return None
        t, estimated = state.usage_totals, False
        if self._provider_draft is not None or isinstance(t, ProviderUsageTotals):
            cost = LATE_TURN_COSTS.turn_debit(t, markup=self._markup, show=self._show_late_debit)
            estimated = LATE_TURN_COSTS.estimated(t)
        else:
            cost = (
                cost_of_totals(
                    state.usage_totals,
                    state.long_prompt_usage_totals,
                    MODEL_PRICING.get(self._model_id),
                )
                if self._model_id
                else None
            )
            if cost is not None:
                # What the tenant is debited, markup included, so `used` matches `left`.
                cost = float(debit_amount(cost, markup=self._markup))
        self._summary_at = (named_above, self._clock() - self._state.started_at)
        return format_summary(
            agent_name=None if named_above else self._agent_name,
            elapsed_seconds=self._summary_at[1],
            cost=format_cost(cost, estimated=estimated),
            left=await self._balance(),
        )

    async def _footer_shown(self) -> bool:
        return (
            self._sessionmaker is None
            or self._tenant_id is None
            or await cost_footer_shown(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="teams",
                channel_id=self._budget_channel_id,
            )
        )

    async def _show_late_debit(self, debit: float, *, estimated: bool = False) -> bool:
        """Edit a debit priced after the turn ended into each summary line the turn posted."""
        if self._summary_at is None or not await self._footer_shown():
            return False
        named_above, elapsed = self._summary_at
        summary = format_summary(
            agent_name=None if named_above else self._agent_name,
            elapsed_seconds=elapsed,
            cost=format_cost(debit, estimated=estimated),
            left=await self._balance(),
        )
        applied = False
        for message_id, (actions, shown, error) in list(self._notices.items()):
            if shown is not None:
                self._notices[message_id] = (actions, summary, error)
                # A refused edit (a 429) leaves it False, so the debit is shown again later.
                applied = (
                    await self._amend(message_id, lambda text: text, _SUFFIX_EVENTS) or applied
                )
        draw, controls_id = self._controls
        if (controls := draw(summary)) is None:
            return applied
        if self._held_controls is not None:
            self._held_controls = controls
        elif controls_id is not None:
            await self._edit(controls, controls_id)
        else:
            return applied
        return True

    async def _balance(self) -> str | None:
        if self._sessionmaker is None or self._tenant_id is None:
            return None
        try:
            async with self._sessionmaker() as session:
                return await balance_footer(
                    session,
                    tenant_id=self._tenant_id,
                    platform="teams",
                    budget_channel_id=self._budget_channel_id,
                    now=datetime.now(UTC),
                )
        except Exception:
            # As on Slack: a balance read never costs the turn its answer or its close.
            log.warning("turn.balance_footer_failed", exc_info=True)
            return None

    def _answer_text(self, state: TurnState) -> str:
        sealed = extract_sealed_responses(state.content, min_chars=_SEALED_RESPONSE_MIN_CHARS)
        parts = [text for _, text in sealed]
        if final := extract_final_response(state.content, display=True):
            parts.append(final)
        return "\n\n".join(parts)

    async def _requester_opted_out(self) -> bool:
        """Whether the asker asked never to be tagged or pinged."""
        if self._tenant_id is None or self._requester_user_id is None:
            return False
        try:
            skip = await tag_opt_outs(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="teams",
                user_ids=[self._requester_user_id],
            )
        except Exception:  # named boundary: the answer still lands, just without a tag
            log.warning("turn.opt_out_lookup_failed", exc_info=True)
            return True
        return bool(skip)

    @property
    def turn_finished(self) -> bool:
        """Whether the provider finished the turn (an answer, tools only, a confirmed stop)
        and the person has it. A failure notice, as at the time limit, does not say so; an
        answer that did not arrive yet is the next start's to deliver."""
        return self._provider_finished and self.card_closed

    async def on_terminal_success(self, state: TurnState) -> None:
        """Replace the card with the answer; overflow follows as new messages.

        A send failure is logged and captured, never raised: the turn already
        ran and billed. `final_message_id` stays None so the watermark cannot
        pass an answer nobody saw.
        """
        self._provider_finished = True
        self._note_tools(state)
        self._terminal = True
        await self._settle_stopping()
        answer = self._answer_text(state)
        # A stopped turn ends on the red Stopped card, with no vote buttons.
        cancelled = state.termination == TerminationReason.INTERRUPTED
        replaced = False
        try:
            if not answer and self._unprompted:
                return  # an unprompted turn with nothing to say leaves the thread as it was
            if not answer:
                tool_only = not cancelled and any(
                    isinstance(b, ToolUseBlock) for b in state.content
                )
                text = card.TOOLS_DONE_NOTICE if tool_only else card.CANCELLED_NOTICE
                # As on Slack: a cancelled turn carries no controls, a tool-only one does.
                # A tool-only turn's result is an answer too: it can be voted on.
                actions = (*card.vote_actions(),) if tool_only and self._vote_buttons else ()
                if tool_only and self._ask_human:
                    actions = (*actions, card.ask_human_action())
                summary = await self._summary(state)
                await self._close(text, actions=actions, summary=summary, error=not tool_only)
                self._answered = tool_only
                return
            answer = card.agent_named(self._agent_name_prefix, answer)
            chunks = split_fenced(answer, card.TEAMS_LIMIT)
            # A ping posts the answer fresh, so Teams notifies; the card is retired after.
            if self._ping and await self._requester_opted_out():
                self._muted = True
                self._requester = None
            fresh = self._ping and not self._muted and self._message_id is not None
            current = self._message_id
            for index, chunk in enumerate(chunks):
                mention = self._requester if index == 0 else None
                message = card.answer_message(chunk, mention=mention)
                if index == 0 and not fresh:
                    current = self._message_id = await self._edit(message, current, "answer")
                    self.card_closed = True
                else:
                    current = await self._send(message, message_id=None, role="answer")
                if index == 0:
                    self._answer_id, replaced = current, True
                    self._answered = True
                self._shown[current] = chunk
            self.final_message_id = current
            if fresh:  # retire before the best-effort controls so a lost post can't strand it
                await self._retire_card()
            await self._post_controls(
                state,
                hold=self._hold_controls
                and self.output_authorization is None
                and _may_have_outputs(state),
                cancelled=cancelled,
            )
        except TEAMS_SEND_ERRORS as exc:
            log.error("teams.turn.answer_delivery_failed", exc_info=True)
            capture_exception_with_scope(exc)
            if replaced:
                # A later part failed: the answer on screen may stop short.
                with contextlib.suppress(*TEAMS_SEND_ERRORS):
                    await self._send(
                        card.notice_card(_ANSWER_CUT_SHORT), message_id=None, role="notice"
                    )
                return
            if self._message_id is None:
                return
            if answer and isinstance(exc, _TIMEOUTS):
                # The edit may have landed: neither this nor the boot sweep may overwrite
                # it, so a new message covers the case where it did not.
                self.card_closed = True
                with contextlib.suppress(*TEAMS_SEND_ERRORS):
                    await self._send(
                        card.notice_card(_DELIVERY_UNCERTAIN), message_id=None, role="notice"
                    )
                return
            # Collapse the card so it does not show a live turn forever.
            with contextlib.suppress(*TEAMS_SEND_ERRORS):
                failed_text = _DELIVERY_FAILED if answer else _FINISH_FAILED
                failed = card.notice_card(retry_hint(failed_text, direct_chat=self._direct_chat))
                await self._send(failed, message_id=self._message_id, role="notice")
                self.card_closed = True

    async def _post_controls(
        self, state: TurnState, *, hold: bool = False, cancelled: bool = False
    ) -> None:
        """The summary line, Ask a human and 👍/👎 below the answer; best effort, it landed.

        `hold` keeps them for `release_controls`, timed as the turn ended.
        A stopped turn gets the red Stopped card with the summary, and no votes.
        """
        named = self._agent_name_prefix is not None
        summary = await self._summary(state, named_above=named)

        def draw(summary: str | None) -> MessageActivityInput | None:
            if cancelled:
                return card.notice_card(card.CANCELLED_NOTICE, summary=summary)
            return card.controls_card(summary, ask_human=self._ask_human, votes=self._vote_buttons)

        controls = draw(summary)
        if summary is not None:
            self._controls = (draw, None)
        if controls is None:
            return
        if hold:
            self._held_controls = controls
        else:
            await self._send_controls(controls)

    async def release_controls(self) -> None:
        """Post the controls held for the output sweep, once; a no-op when none are."""
        if (controls := self._held_controls) is not None:
            self._held_controls = None
            await self._send_controls(controls)

    async def _send_controls(self, controls: MessageActivityInput) -> None:
        try:
            posted = await self._send(controls, message_id=None, role="controls")
            self._controls = (self._controls[0], posted)
        except TEAMS_SEND_ERRORS:
            log.warning("teams.turn.controls_failed", exc_info=True)

    async def _retire_card(self) -> None:
        """Point the card at the answer posted below it; best effort, the answer landed."""
        try:
            retired = card.notice_card(card.ANSWERED_BELOW, error=False)
            await self._edit(retired, self._message_id, "notice")
        except TEAMS_SEND_ERRORS:
            log.warning("teams.turn.card_retire_failed", exc_info=True)
        # Closed either way: the boot sweep must not mark an answered turn interrupted.
        self.card_closed = True

    async def append_to_answer(
        self, text: str | None = None, attachments: Sequence[Attachment] = ()
    ) -> bool:
        """Edit `text` and data-URI previews in below the answer's last message.

        The previews go in as markdown images after the text and any already
        there: Teams refuses an edit with text and an attachment. False if
        they cannot go there: no answer shown, a notice card given previews,
        math in the message, too long, more than MAX_PREVIEWS in all, or the
        edit refused (400, 413); the caller then sends them on their own.
        """
        return await self._amend(
            self.final_message_id,
            lambda shown: shown if text is None else f"{shown}\n\n{text}",
            _SUFFIX_EVENTS,
            attachments=attachments,
        )

    async def _amend(
        self,
        message_id: str | None,
        change: Callable[[str], str],
        events: tuple[str, str],
        *,
        attachments: Sequence[Attachment] = (),
    ) -> bool:
        async with self._answer_edits:
            if message_id is None or (shown := self._shown.get(message_id)) is None:
                return False
            if attachments and message_id in self._notices:
                return False  # A notice is a card, whose TextBlock shows no image.
            updated = change(shown)
            if len(updated) > card.TEAMS_LIMIT:
                return False
            mention = self._requester if message_id == self._answer_id else None
            if attachments and mention is None and has_math(updated):
                return False  # Previews make it plain markdown, which would show the math raw.
            attached = (*self._attached.get(message_id, ()), *attachments)
            if len(attached) > MAX_PREVIEWS:
                return False  # image_preview's size budget is MAX_PREVIEWS per message.
            if message_id in self._notices:
                actions, summary, error = self._notices[message_id]
                rendered = card.notice_card(updated, actions=actions, summary=summary, error=error)
            else:
                rendered = card.answer_message(updated, mention=mention, images=attached)
            try:
                await self._edit(rendered, message_id)
            except _TIMEOUTS:
                log.warning(events[0], exc_info=True)  # may have landed
            except TEAMS_SEND_ERRORS:
                log.warning(events[1], exc_info=True)
                return False
            self._shown[message_id] = updated
            if attached:
                self._attached[message_id] = attached
            return True

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        if (limit := spend_limit_error(err)) is not None:
            tenant = str(self._tenant_id) if self._tenant_id is not None else None
            log.error("anthropic.spend_limit_reached", tenant_id=tenant, limit=limit)
            alert_ops(
                self._alert_webhook_url,
                key=f"spend_limit:{limit}",
                message=f"Anthropic spend limit reached: {limit} (tenant {self._tenant_id})",
            )
        retry = "Send your message again." if self._direct_chat else "@mention Daimon to try again."
        text = f"Something went wrong.\n\n{retry}"
        reason = request_id = summary = None
        # If building the notice fails, still close the card with safe words.
        try:
            reason = state.termination or termination_reason(err)
            request_id = self._request_id()
            nouns = RefusalNouns.for_platform(
                "teams", place="dm" if self._direct_chat else "channel", foreign=self._foreign
            )
            notice = render_termination_notice(
                reason,
                state=state,
                request_id=request_id,
                error=err,
                in_dm=self._direct_chat,
                setup_command=nouns.setup,
                billing_command=nouns.billing,
                setup_verb=nouns.verb,
                admin=nouns.who,
                agent_name=self._agent_name,
            )
            if notice is not None:
                text = card.termination_text(notice)
            summary = await self._summary(state)
        except Exception:
            log.warning("turn.terminal_notice_failed", exc_info=True)
        log.warning(
            "turn.terminal_failure",
            error=str(err),
            reason=str(reason) if reason is not None else None,
            request_id=request_id,
        )
        await self.close_with_notice(text, summary=summary)

    async def on_acknowledgment(self, phase: Acknowledgment) -> None:
        """Discord's completion-ping reactions; queued in the background, so never a delay."""
        if not self._ping or self._acknowledge is None:
            return
        if phase == "done" and not self._answered:
            return
        self._acknowledge(phase)

    async def on_reconnect(self, reason: ReconnectReason) -> None:
        return None

    async def on_rate_limited(self, until: datetime | None) -> None:
        return None

    async def on_interrupt_sent(self, source: InterruptSource) -> None:
        return None
