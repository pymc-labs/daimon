"""Discord adapter implementation of the TurnLifecycle protocol.

Created fresh per turn. Accumulates card state via SSE events,
debounces Discord API calls, and performs a clean replace on terminal success.

Design decisions:
- send/edit callables injected at construction (no discord.py imports required
  for testing)
- The turn card is a card (`card.LiveCardView`, a Components V2 container with
  no stripe) holding `embed.card_content`'s text, with Stop and the status beside
  each other under it. A card can
  never become a plain message again, so every edit of it sends a card
- 10s debounce between intermediate card edits
- First SSE event causes immediate card post
- Terminal success posts the answer as new plain messages, so its links keep
  their previews, with the summary as its last line, then deletes the card
- A tool-only finish, a stop and a failure edit the card into its finished
  text, which stays visible
"""

from __future__ import annotations

import asyncio
import dataclasses
import io
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import TYPE_CHECKING, Any

import structlog
from anthropic.types import RawMessageStreamEvent
from daimon.adapters.discord.card import (
    DM_RESTARTED_TEXT,
    TURN_RESTARTED_TITLE,
    LiveCardView,
    card_edit,
    card_view,
    notice_card,
)
from daimon.adapters.discord.embed import (
    ANSWER_CHUNK_LIMIT,
    EmbedEvent,
    TurnPhase,
    card_content,
    format_termination_notice,
    status_text,
    summary_line,
    to_embed_data,
    update,
    update_activity,
    with_summary,
)
from daimon.adapters.discord.errors import bound_request_id
from daimon.adapters.discord.output_delivery import AnswerMessage
from daimon.adapters.discord.reactions import (
    DONE,
    WORKING,
    arrange_reactions,
    remember_model_message,
)
from daimon.adapters.discord.request_guard import wanted_now, while_wanted
from daimon.adapters.discord.split import split_for_discord_safe
from daimon.adapters.discord.tables import render_discord_tables
from daimon.adapters.discord.thread_gone import ThreadStopped
from daimon.core.agent_post_identity import fallback_name_prefix
from daimon.core.anthropic_spend import spend_limit_error
from daimon.core.audience_refusal import (
    AUDIENCE_CONTAINED,
    AUDIENCE_UNCONFIRMED,
    ROOM_ACCESS_CHANGED,
)
from daimon.core.channel_budget import balance_footer
from daimon.core.cost_footer import cost_footer_shown
from daimon.core.features.model_input import ANSWER_MESSAGES
from daimon.core.message_split import UnbreakableTextError
from daimon.core.ops_alerts import alert_ops
from daimon.core.ops_events import OpsEvent, report_ops_event
from daimon.core.outbound.opt_out import tag_opt_outs
from daimon.core.pricing import MODEL_PRICING, cost_of_totals, format_cost
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.stores.agent_posts import PostRole
from daimon.core.tenant_balance import debit_amount
from daimon.core.thread_models import model_label
from daimon.core.turn.card_state import CardState as EmbedState
from daimon.core.turn.errors import AdmissionDenied, AudienceUnconfirmed
from daimon.core.turn.lifecycle import Acknowledgment, InterruptSource, ReconnectReason
from daimon.core.turn.notices import RefusalNouns, ended_label, render_termination_notice
from daimon.core.turn.output import OutputGate, output_authorization, replaceable_output
from daimon.core.turn.provider_events import ProviderDraft
from daimon.core.turn.reply_links import display_reply_links
from daimon.core.turn.state import (
    ToolUseBlock,
    TurnState,
    extract_sealed_responses,
    final_answer_texts,
    join_messages,
)
from daimon.core.turn.termination import TerminationReason, termination_reason
from daimon.core.usage_totals import ProviderUsageTotals
from mux.contracts.events import Event
from mux.profiles import emits_legacy_events_for
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

if TYPE_CHECKING:
    pass

log = structlog.get_logger()

# Terminal writes and their repairs may outlive the turn that started them.
_RETAINED_CARD_TASKS: set[asyncio.Task[object]] = set()


async def drain_retained_card_tasks(timeout_s: float) -> int:
    """Wait for retained Discord card writes without cancelling them."""
    deadline = asyncio.get_running_loop().time() + timeout_s
    while pending := {task for task in _RETAINED_CARD_TASKS if not task.done()}:
        _, pending = await asyncio.wait(
            pending, timeout=max(0.0, deadline - asyncio.get_running_loop().time())
        )
        if pending:
            return len(pending)
    return 0


def _retain_card_task(task: asyncio.Task[object]) -> None:
    _RETAINED_CARD_TASKS.add(task)
    task.add_done_callback(_RETAINED_CARD_TASKS.discard)


SendFn = Callable[..., Awaitable[discord.Message]]
#: What the message being sent is (its status card, an answer chunk, a notice), for a send
#: that records the turn's posts (`turn_posts.TurnPostRecorder.sender`); other sends
#: ignore it. Set around each send, so the `SendFn` signature stays discord.py's own.
SENDING_ROLE: ContextVar[PostRole | None] = ContextVar("discord_sending_role", default=None)
EditFn = Callable[..., Awaitable[discord.Message | None]]
DeleteFn = Callable[[discord.Message], Awaitable[None]]

_DEBOUNCE_S = 10.0
#: Room-gate refusals that end a turn's output quietly: the turn's end renders them once.
_GATE_STOPS = frozenset({AUDIENCE_CONTAINED, AUDIENCE_UNCONFIRMED, ROOM_ACCESS_CHANGED})
_PROGRESS_SETTLE_S = 5.0
_TERMINAL_EDIT_S = 10.0
_REPAIR_EDIT_S = 120.0

# A text block sealed by a later tool use posts permanently once it reaches
# this size; shorter sealed blocks are pre-tool narration and stay in the
# ephemeral draft on the status card. Calibrated on real sessions: the
# largest narration block was 429 chars, the smallest swallowed answer 542.
_SEALED_RESPONSE_MIN_CHARS = 500
_OUTPUT_COLLAPSED_NOTICE = "Additional output was combined into the attached answer.txt."
_STOPPED_TITLE = "Stopped."
_STOPPED_NEXT_STEP = "Send a message to start again."
_SWITCHED_TITLE = "Stopped to switch agents."
_TOOL_MARKUP_NOTICE = "The model returned tool-call markup without an answer."
_TOOL_CALL_MARKUP = re.compile(
    r"<(?P<tag>invoke_[\w:.-]+|tool_call|tool_use|function_call)\b[^>]*>"
    r".*?(?:</(?P=tag)\s*>|</?$)",
    re.DOTALL,
)


def _pure_tool_markup(text: str) -> bool:
    """Recognise whole pseudo calls, including a truncated final closing tag.

    Match only known call-shaped tags; HTML, code examples with surrounding
    prose and ordinary angle brackets are still valid answer text.
    """
    text = text.strip()
    position = 0
    while position < len(text):
        match = _TOOL_CALL_MARKUP.match(text, position)
        if match is None:
            return False
        position = match.end()
        while position < len(text) and text[position].isspace():
            position += 1
    return bool(text)


@dataclasses.dataclass(frozen=True)
class _TerminalWrite:
    """Keep the original edit's authorization when reasserting the card."""

    edit: EditFn
    kwargs: dict[str, Any]
    #: A failure asks before each request whether this process may still show it, also when
    #: the render is sent again later. An answer and a person's Stop are always wanted.
    wanted: Callable[[], bool]


class _CardWriteSequencer:
    """Serialize progress and track terminal races across a recovery handover."""

    def __init__(self, owner: DiscordTurnLifecycle) -> None:
        self.owner = owner
        self.epoch = 0
        self.card_ids: set[int] = set()
        self.locks: dict[int, asyncio.Lock] = {}
        self.inflight: dict[int, set[object]] = {}
        self.terminal: dict[int, _TerminalWrite] = {}
        self.terminal_version: dict[int, int] = {}
        self.terminal_tokens: dict[object, tuple[int, int, int]] = {}
        self.terminal_ready: set[int] = set()
        self.dirty: set[int] = set()
        self.repair_task: asyncio.Task[None] | None = None
        self.repair_id: int | None = None
        self.terminal_tasks: set[asyncio.Task[bool]] = set()

    @staticmethod
    def key(message: discord.Message) -> int:
        # Tests and injected transports may use an opaque message reference.
        return getattr(message, "id", id(message))

    def handover(self, owner: DiscordTurnLifecycle) -> None:
        self.epoch += 1
        self.owner = owner
        # The successor may show progress while recovering from the old error.
        self.terminal.clear()
        self.terminal_version.clear()
        self.terminal_ready.clear()
        self.dirty.clear()

    def track(self, message: discord.Message) -> None:
        self.card_ids.add(self.key(message))

    def lock_for(self, message: discord.Message) -> asyncio.Lock:
        return self.locks.setdefault(self.key(message), asyncio.Lock())

    def begin(
        self,
        message: discord.Message,
        *,
        epoch: int,
        terminal: bool,
        edit: EditFn,
        kwargs: dict[str, Any],
    ) -> object | None:
        message_id = self.key(message)
        if epoch != self.epoch:
            return None
        if terminal:
            render = dict(kwargs)
            render.pop("_allow_replacement", None)
            if "embed" in render:
                embed = render.pop("embed")
                render["embeds"] = [embed] if embed is not None else []
            self.terminal[message_id] = _TerminalWrite(edit, render, wanted_now())
            self.terminal_version[message_id] = self.terminal_version.get(message_id, 0) + 1
            self.terminal_ready.discard(message_id)
            token = object()
            self.terminal_tokens[token] = (message_id, epoch, self.terminal_version[message_id])
            return token
        if message_id in self.terminal:
            return None
        token = object()
        self.inflight.setdefault(message_id, set()).add(token)
        return token

    def complete(
        self, message: discord.Message, token: object, *, terminal: bool, applied: bool
    ) -> None:
        message_id = self.key(message)
        if terminal:
            _, epoch, version = self.terminal_tokens.pop(token)
            if applied and epoch == self.epoch and version == self.terminal_version.get(message_id):
                self.terminal_ready.add(message_id)
            elif applied and message_id in self.terminal:
                # A previous terminal request can also finish after a successor
                # or a newer answer has issued its own render.
                self.dirty.add(message_id)
        else:
            pending = self.inflight.get(message_id)
            if pending is not None:
                pending.discard(token)
                if not pending:
                    del self.inflight[message_id]
            if applied and (
                message_id in self.terminal_ready
                or any(target == message_id for target, _, _ in self.terminal_tokens.values())
            ):
                self.dirty.add(message_id)
        self.queue_repair()

    def owns_terminal_replacement(self, token: object, message: discord.Message) -> bool:
        issued = self.terminal_tokens.get(token)
        message_id = self.key(message)
        return (
            issued is not None
            and issued == (message_id, self.epoch, self.terminal_version.get(message_id))
            and self.owner._message_ref is message  # pyright: ignore[reportPrivateUsage]
        )

    def queue_repair(self) -> None:
        owner = self.owner
        message = owner._card_message_ref  # pyright: ignore[reportPrivateUsage]
        if message is None or self.inflight or self.repair_task is not None:
            return
        message_id = self.key(message)
        if message_id not in self.dirty or message_id not in self.terminal_ready:
            return
        self.dirty.discard(message_id)
        log.info(
            "turn.card_repair_scheduled",
            turn_id=str(owner._turn_id),  # pyright: ignore[reportPrivateUsage]
            message_id=str(message_id),
            epoch=self.epoch,
        )
        self.repair_id = message_id
        self.repair_task = asyncio.create_task(
            self._repair(
                message,
                self.terminal[message_id],
                self.epoch,
                self.terminal_version[message_id],
            ),
            name="discord.terminal_reassert",
        )
        _retain_card_task(self.repair_task)
        owner._terminal_reassert_task = self.repair_task  # pyright: ignore[reportPrivateUsage]

    async def _repair(
        self,
        message: discord.Message,
        write: _TerminalWrite,
        epoch: int,
        version: int,
    ) -> None:
        try:
            if epoch == self.epoch and version == self.terminal_version.get(self.key(message)):
                with while_wanted(write.wanted):
                    await write.edit(message, _allow_replacement=False, **write.kwargs)
        except Exception:
            log.warning("turn.terminal_card_reassert_failed", exc_info=True)
        finally:
            self.repair_task = None
            self.repair_id = None
            current = self.owner._card_message_ref  # pyright: ignore[reportPrivateUsage]
            message_id = self.key(message)
            if (
                current is not None
                and self.key(current) == message_id
                and (epoch != self.epoch or version != self.terminal_version.get(message_id))
            ):
                self.dirty.add(message_id)
            self.queue_repair()


def _map_sse_event(event: RawMessageStreamEvent) -> EmbedEvent | None:
    """Map a Managed Agents session SSE event to an EmbedEvent, or None if irrelevant.

    Only the draft rides SSE: tool calls and the Thinking/Working phase are
    read from the turn state on each render, which sees every tool kind.
    """
    if getattr(event, "type", "") != "agent.message":
        return None
    parts: list[object] = getattr(event, "content", [])
    # Full text — the embed state machine clips it for the draft.
    text = "".join(getattr(p, "text", "") for p in parts).strip()
    return EmbedEvent(kind="message", label=text)


def _has_visible_output(state: TurnState) -> bool:
    """Whether the turn has produced anything a reader would see: text or a tool call."""
    return any(
        isinstance(block, ToolUseBlock) or bool(block.text.strip()) for block in state.content
    )


def _mentions(mention: int | None) -> discord.AllowedMentions:
    """Nobody is pinged by the card, which quotes the model's drafts, unless ``mention``
    names the asker."""
    if mention is None:
        return discord.AllowedMentions.none()
    return discord.AllowedMentions(users=[discord.Object(id=mention)], roles=False, everyone=False)


def _card_write(
    content: str,
    *,
    status: str | None = None,
    mention: int | None = None,
    card: LiveCardView | None = None,
    controls: list[discord.ui.Item[Any]] | None = None,
) -> dict[str, Any]:
    """Keyword arguments that edit the turn card into a card showing ``content``.

    ``card`` is the working card's own view (`views.CancelView`), which keeps
    its Stop and shows ``status`` beside it; otherwise the card is a new one with
    ``controls`` (none for a finished card), and ``status`` under its text. The
    edit clears the content and embeds of a card posted as text or an embed
    before cards became boxes.
    """
    view = (
        card.show(content, status)
        if card is not None
        else card_view(with_summary(content, status), controls=controls or ())
    )
    return {**card_edit(view), "allowed_mentions": _mentions(mention)}


def _card_send(content: str, *, mention: int | None = None) -> dict[str, Any]:
    """Keyword arguments that post a new finished card showing ``content``."""
    write = _card_write(content, mention=mention)
    del write["content"], write["embeds"]  # a new card has neither
    return write


def _classic_write(content: str) -> dict[str, Any]:
    """Keyword arguments that edit a plain message (an answer) to ``content``."""
    return {"content": content, "embeds": [], "allowed_mentions": discord.AllowedMentions.none()}


def _as_delivered(sent: object, shown: str, body: str) -> str:
    """``body`` as the posted message shows it, so a later edit keeps what the post added.

    The transport puts a `-# name` byline above an answer it had to post as the
    bot (`post_transport`); the sent message's content carries it above ``shown``.
    """
    content = getattr(sent, "content", None)
    if isinstance(content, str) and content != shown and content.endswith(shown):
        return content[: -len(shown)] + body
    return body


def _split_answer(
    text: str,
    agent_name: str,
    *,
    name_prefix: bool,
    limit: int = ANSWER_CHUNK_LIMIT,
    keep_table_links: bool = False,
) -> list[str]:
    """An answer in chunks of at most ``limit``, which leaves room for what ends it.

    `ANSWER_CHUNK_LIMIT` leaves room for the summary line; a stopped answer's
    chunks leave room for the stop's own lines as well.
    """
    prefix = fallback_name_prefix(agent_name, "") if name_prefix else ""
    chunks = split_for_discord_safe(
        text, limit=limit - len(prefix), keep_table_links=keep_table_links
    )
    chunks[0] = prefix + chunks[0]
    return chunks


_BLOCK_START = re.compile(r"\||```|#|>|[-*+] |\d+[.)] ")


def _with_ping(user_id: int, text: str) -> str:
    """`text` after a mention of `user_id`, dropping one the model already opened with. A
    space joins them, or a line break when `text` opens with a table, list or other block."""
    body = re.sub(rf"^\s*<@!?{user_id}>\s*", "", text, count=1)
    if not body:
        return f"<@{user_id}>"
    sep = "\n" if _BLOCK_START.match(body) else " "
    return f"<@{user_id}>{sep}{body}"


def _without_adjacent_repeats(messages: list[str], previous: str | None) -> list[str]:
    """``messages`` with each one dropped that repeats the one before it (or ``previous``)."""
    kept: list[str] = []
    for message in messages:
        text = message.strip()
        if not text or text != previous:
            kept.append(message)
        previous = text
    return kept


class DiscordTurnLifecycle(OutputGate):
    """TurnLifecycle implementation for Discord. Created fresh per turn.

    Receives SSE events, accumulates embed state, debounces Discord API calls.
    send and edit callables are injected so the class is testable without
    a real discord.py connection.

    The embed flush (``_maybe_flush``) rides ``on_render``, not
    ``on_sse_event`` -- the pump awaits ``on_sse_event`` inline, so a slow or
    rate-limited Discord edit there would stall the whole consume loop
    (deadening Cancel and blurring the read-timeout clock). Moving it to
    ``on_render`` costs at most one render tick (~2s) of first-update
    latency, which the existing 10s debounce already dominates; accepted
    as-is with no tuning. Terminal flushes (``_flush_terminal``) bypass both
    paths and are unaffected.
    """

    def __init__(
        self,
        *,
        send: SendFn,
        edit: EditFn,
        urgent_edit: EditFn | None = None,
        agent_name: str,
        fallback_active: Callable[[], bool] | None = None,
        model_id: str,
        turn_id: uuid.UUID | None = None,
        markup: Decimal = Decimal(1),
        cancel_view: LiveCardView | None = None,
        requester_id: int | None = None,
        requester_is_admin: bool = False,
        trigger_message: discord.Message | None = None,
        in_dm: bool | None = None,
        notify_on_completion: bool = False,
        acknowledgment_managed: bool = False,
        render_tables: bool = False,
        answer_message_cap: int = ANSWER_MESSAGES,
        model_marks: tuple[str, ...] = (),
        model_marks_for: Callable[[], Awaitable[tuple[str, ...]]] | None = None,
        conversation_id: str | None = None,
        status_reactions: bool = False,
        post_pre_tool_text: bool = True,
        card_timer: bool = False,
        clock: Callable[[], float] = time.monotonic,
        adopt_message_ref: discord.Message | None = None,
        adopt_pending_progress: DiscordTurnLifecycle | None = None,
        delete: DeleteFn | None = None,
        unprompted: bool = False,
        on_first_post: Callable[[discord.Message], Awaitable[None]] | None = None,
        on_replacement: Callable[[discord.Message], Awaitable[None]] | None = None,
        request_id: Callable[[], str] = bound_request_id,
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
        tenant_id: uuid.UUID | None = None,
        budget_channel_id: str | None = None,
        alert_webhook_url: SecretStr | None = None,
        thread_stopped: Callable[[], bool] | None = None,
        stopped_for_switch: Callable[[], bool] | None = None,
        may_show_failure: Callable[[], bool] = lambda: True,
    ) -> None:
        # Once the turn's thread is gone or closed, nothing more is written:
        # no progress edit, no terminal card, no replacement for a missing card.
        self._thread_stopped = thread_stopped or (lambda: False)
        # Asked before each request that turns the card into a failure.
        self._may_show_failure = may_show_failure
        # A stop that makes way for another agent: the message is asked again by itself.
        self._stopped_for_switch = stopped_for_switch or (lambda: False)
        self._requester_id = requester_id
        # Only an admin sees the request ref on a stop or failure notice.
        self._requester_is_admin = requester_is_admin
        self._turn_id = turn_id
        self._trigger_message = trigger_message
        if in_dm is None:
            in_dm = isinstance(getattr(trigger_message, "channel", None), discord.DMChannel)
        self._in_dm = in_dm
        self._notify_on_completion = notify_on_completion
        self._acknowledgment_managed = acknowledgment_managed
        self._render_tables = render_tables
        # The terminal answer/card takes one of these messages.
        self._answer_message_cap = answer_message_cap
        self._model_marks = model_marks
        # Read when the card starts, for a caller that builds the card synchronously.
        self._model_marks_for = model_marks_for
        self._conversation_id = conversation_id
        self._model_marked = False
        self._status_reactions = status_reactions and not unprompted
        self._post_pre_tool_text = post_pre_tool_text
        self._send = self.guarded_output(send)
        self._request_id = request_id
        self._sessionmaker = sessionmaker
        self._tenant_id = tenant_id
        self._budget_channel_id = budget_channel_id
        self._alert_webhook_url = alert_webhook_url
        self._edit = self.guarded_output(edit)
        self._urgent_edit = self.guarded_output(urgent_edit) if urgent_edit is not None else None
        # Unguarded, for the one write the room gate exempts: the card ended with fixed
        # error text in the turn's own room (`audience_gate.POST_EXEMPTIONS["turn_notice"]`).
        raw_edit = urgent_edit or edit

        async def notice_edit(message: discord.Message, **kwargs: Any) -> discord.Message | None:  # noqa: ANN401
            with output_authorization(None):  # the transport asks the guard in context too
                return await raw_edit(message, **kwargs)

        self._notice_edit = notice_edit
        self._delete = delete
        # Nobody asked for an unprompted turn, so it stays invisible until it
        # has something to show: no up-front thinking card, no "Turn
        # cancelled." left behind, and every message it does post suppresses
        # the push notification.
        self._unprompted = unprompted
        self._agent_name = agent_name
        self._fallback_active = fallback_active
        self._name_prefix_sent = False
        self._model_id = model_id
        self._provider_draft: ProviderDraft | None = None
        self._markup = markup
        self._clock = clock
        self._state = EmbedState(
            phase=TurnPhase.THINKING,
            agent_name=agent_name,
            started_at=self._clock(),
            model_label=model_label(model_id) if model_id else "",
            timed=card_timer,
        )
        # Seeded only by dead-session recovery, which hands over the message the
        # failed attempt already posted. Without this the recovery lifecycle
        # sends a SECOND message and the first attempt's error card stays in the
        # thread forever — the user sees a scary upstream error immediately
        # followed by a working answer, and cannot tell that the error was
        # retracted. Adopting the ref means the recovered turn edits that card
        # into the real answer, so a recovered turn looks like a normal one.
        self._message_ref: discord.Message | None = adopt_message_ref
        self._card_message_ref: discord.Message | None = adopt_message_ref
        self._initial_card_message_ref: discord.Message | None = (
            adopt_pending_progress._initial_card_message_ref
            if adopt_pending_progress is not None
            else adopt_message_ref
        )
        # The finished card's text, its body without the summary line, and that line.
        self._terminal_card: str | None = None
        self._terminal_body: str = ""
        self._summary: str | None = None
        # Who the finished card pinged, so a later edit of it keeps the mention.
        self._card_mention: int | None = None
        # What the message carrying the summary shows above it, for a late debit,
        # and whether that message is a card (the turn card) or a plain answer.
        self._summary_body: str = ""
        self._summary_on_card = False
        # The attachments a card carrying the summary shows through file items
        # (a failed turn's answer.txt), kept by a later edit of its summary.
        self._summary_files: tuple[str, ...] = ()
        # When the terminal card rendered, and the card when it carries the summary.
        self._terminal_at: float | None = None
        self._summary_card: discord.Message | None = None
        # The answer message that carries the summary, once there is one. The
        # vote emoji and the turn's files go on it too.
        self._summary_ref: discord.Message | None = None
        self._delivered_answer_chunk_ids: list[str] = []
        # A snowflake just past the turn's end: posts before it belong to the turn.
        self._ended_before: int | None = None
        # The newest Discord-side moment this turn's own sends and edits carried.
        self._discord_mark: int | None = None
        self._card_discard_failed = False
        self._last_flush: float = 0.0
        # The working card's latest text, for a stale replacement that must lose its Stop.
        self._progress_text: str | None = None
        self._terminal: bool = False
        # The room became contained mid-turn and its output gate refused a write: no more
        # progress writes, and no retry of the refused one.
        self._output_refused: bool = False
        # The gate could not confirm the room's audience for a progress write
        # (`AudienceUnconfirmed`): the next progress write waits until this clock time.
        self._progress_resumes_at: float = 0.0
        self._progress_edits: set[asyncio.Task[None]] = set()
        self._progress_settled = asyncio.Event()
        self._progress_settled.set()
        self._replacement_lock = asyncio.Lock()
        self._card_writes = _CardWriteSequencer(self)
        if adopt_pending_progress is not None:
            # Shielded edits may outlive the failed turn. Share their settle
            # state and route their completion to this lifecycle's final card.
            self._progress_edits = adopt_pending_progress._progress_edits
            self._progress_settled = adopt_pending_progress._progress_settled
            self._replacement_lock = adopt_pending_progress._replacement_lock
            self._card_writes = adopt_pending_progress._card_writes
            self._card_writes.handover(self)
            old_repair = adopt_pending_progress._terminal_reassert_task
            if old_repair is not None and not old_repair.done():
                self._progress_edits.add(old_repair)
                self._progress_settled.clear()
                old_repair.add_done_callback(self._handover_write_done)
        self._card_epoch = self._card_writes.epoch
        if adopt_message_ref is not None:
            self._card_writes.track(adopt_message_ref)
        if adopt_pending_progress is not None:
            log.info(
                "turn.card_recovery_handover",
                turn_id=str(self._turn_id),
                message_id=str(self._card_writes.key(adopt_message_ref))
                if adopt_message_ref is not None
                else None,
                epoch=self._card_epoch,
            )
        # The card's last terminal render (text, embeds, view), for a stale replacement.
        self._terminal_card_render: dict[str, Any] = {}
        self._terminal_card_wanted = wanted_now()
        self._terminal_reassert_task: asyncio.Task[None] | None = None
        # A terminal render reached Discord (or there was by design nothing to
        # show), so the card is no longer a pending card with a Stop button.
        self._terminal_shown: bool = False
        # The card finished for an answer that then did not go up, or only in part.
        self._answer_lost: bool = False
        self._turn_finished = False
        self._cancel_view = cancel_view
        self._on_first_post = on_first_post
        self._on_replacement = on_replacement
        self._first_post_attempted = (
            adopt_pending_progress.first_post_attempted
            if adopt_pending_progress is not None
            else False
        )
        self._persisted_sealed_indices: set[int] = set()
        self._sealed_lock = asyncio.Lock()
        self._sealed_message_count = 0
        self._last_sealed_text: str | None = None
        self._deferred_sealed_text: list[str] = []
        # The final reply was only tool markup: the card shows the error, not the markup.
        self._tool_markup_only = False
        self._output_limit_logged = False
        self._was_answered: bool = False
        # The first chunk actually rendered into the message: once set, the
        # answer is delivered.
        self._revealed_first_chunk: str | None = None

    async def _requester_opted_out(self) -> bool:
        """A person who asked never to be tagged gets the reply without the ping, and so
        does a bot: a ping only sets it off, and two agents pinging each other never stop."""
        author = getattr(self._trigger_message, "author", None)
        if getattr(author, "bot", False) is True:
            return True
        if self._tenant_id is None or self._requester_id is None:
            return False
        try:
            skip = await tag_opt_outs(
                self._sessionmaker,
                tenant_id=self._tenant_id,
                platform="discord",
                user_ids=[str(self._requester_id)],
            )
        except Exception:  # named boundary: the answer still lands, just without a ping
            log.warning("turn.opt_out_lookup_failed", exc_info=True)
            return True
        return bool(skip)

    async def on_acknowledgment(self, phase: Acknowledgment) -> None:
        if self._status_reactions:
            return  # the status reactions show both phases, set when the card starts and ends
        if not self._notify_on_completion or self._trigger_message is None or self._unprompted:
            return
        if phase == "done" and not self._was_answered:
            return
        if phase == "accepted" and self._acknowledgment_managed:
            return
        await self._trigger_message.add_reaction("👀" if phase == "accepted" else "✅")
        if (
            phase == "done"
            and not self._acknowledgment_managed
            and self._trigger_message.guild is not None
        ):
            me = self._trigger_message.guild.me
            await self._trigger_message.remove_reaction("👀", me)

    @property
    def message_ref(self) -> discord.Message | None:
        """The message this lifecycle is rendering into, if it has posted one.

        Public so dead-session recovery can hand it to the replacement
        lifecycle via ``adopt_message_ref``; nothing else should need it.
        """
        return self._message_ref

    def release_message_ref(self) -> discord.Message | None:
        """Give recovery the card; its constructor must adopt pending progress."""
        self.on_render_stopped()
        self._card_message_ref = None
        return self._message_ref

    async def post_initial(self) -> None:
        """Post the initial thinking card immediately, before the turn starts.

        Called before session setup so the user gets instant feedback --
        MA sessions.create can hold its response for minutes while it
        provisions the session. Runs before the turn starts (and therefore
        before any render tick exists), so this is the one place that
        deliberately flushes directly instead of waiting on `on_render`.

        An unprompted turn posts nothing here: the render path posts the
        card once the turn has content or tool activity.
        """
        if self._unprompted:
            return
        await self._mark_model()
        await self._maybe_flush()

    async def _mark_model(self) -> None:
        """React on the trigger message with the model and effort emoji the bot asked for."""
        if self._trigger_message is None:
            return
        if self._model_marks_for is not None:
            try:
                self._model_marks = await self._model_marks_for()
            except Exception:  # cosmetic boundary: the turn starts without the model emoji
                log.warning("turn.model_marks_failed", exc_info=True)
        if self._status_reactions:
            arranged = await arrange_reactions(
                self._trigger_message, status=WORKING, model=self._model_marks
            )
            self._model_marked = arranged and bool(self._model_marks)
        elif self._model_marks:
            for mark in self._model_marks:
                try:
                    await self._trigger_message.add_reaction(mark)
                except discord.HTTPException:
                    log.warning("turn.model_reaction_failed", exc_info=True)
                    return
            self._model_marked = True
        if self._model_marked and self._conversation_id is not None:
            remember_model_message(self._conversation_id, self._trigger_message)

    @property
    def model_marked(self) -> bool:
        """Every model and effort emoji landed on the trigger message."""
        return self._model_marked

    @property
    def model_marks(self) -> tuple[str, ...]:
        """The model and effort emoji this card put on the trigger message."""
        return self._model_marks

    async def on_sse_event(self, event: RawMessageStreamEvent) -> None:
        # Cheap local tap per the hardened TurnLifecycle contract:
        # the pump awaits this hook inline, so it stays a local reducer
        # call only. The card flush (chat-API I/O) rides the render tick
        # instead, where a slow or rate-limited edit only delays the
        # render task, never the consume loop.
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

    async def _send_message(
        self,
        *,
        role: PostRole | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> discord.Message:
        """Send through the injected callable, silencing unprompted turns.

        ``kwargs`` are forwarded verbatim to discord.py's overloaded ``send()``; ``role``
        is what the message is, for the record the tidy tools read (`SENDING_ROLE`).

        `silent=True` is Discord's suppress-notification flag: a reply nobody
        asked for shows up in the thread without pinging anyone.
        """
        if self._unprompted:
            kwargs["silent"] = True
        if self._thread_stopped():
            raise ThreadStopped("thread is gone or closed")
        token = SENDING_ROLE.set(role)
        try:
            sent = await self._send(**kwargs)
        finally:
            SENDING_ROLE.reset(token)
        self._note_discord_time(getattr(sent, "id", None))
        return sent

    async def edit_card(self, **kwargs: Any) -> None:  # noqa: ANN401
        """Update the turn's card, recovering a deleted card before delivery.

        Also used by admission and session-setup notices before the driver starts.
        """
        if self._thread_stopped():
            return
        await self._edit_message(self._message_ref, **kwargs)

    def close_after_restart(self, after: Callable[[], Awaitable[None]] | None = None) -> None:
        """Retire a posted private progress card within the drain's retained edits budget.

        `after` runs once the card is closed, not if closing it failed.
        """
        if self._message_ref is None or self.ended:
            return
        self.on_render_stopped()
        if self._cancel_view is not None:
            self._cancel_view.stop()

        async def close() -> None:
            try:
                # Write immediately. Keep the close retained until any late
                # progress write has had a chance to queue its retained repair.
                await self.end_card(
                    DM_RESTARTED_TEXT, title=TURN_RESTARTED_TITLE, settle_progress=False
                )
                await self._progress_settled.wait()
                if after is not None:
                    await after()
            except Exception:
                log.warning(
                    "turn.restart_card_close_failed", turn_id=str(self._turn_id), exc_info=True
                )

        _retain_card_task(asyncio.create_task(close(), name="discord.restart_card_close"))

    async def end_card(
        self,
        said: str | discord.ui.LayoutView,
        *,
        title: str | None = None,
        settle_progress: bool = True,
    ) -> None:
        """Finish a card from the adapter's outer exception/ceiling boundary.

        `said` is Daimon's own fixed copy, never the agent's, so the edit skips the
        room gate (`POST_EXEMPTIONS["turn_notice"]`): a turn whose answer the gate refused
        still ends with its card saying why, not with a pending card that boot recovery
        later calls a restart. The edit only replaces what the card showed.
        """
        try:
            if settle_progress:
                await self._settle_progress()
            self._terminal = True
            if self._thread_stopped():
                return
            await self._edit_message(
                self._message_ref,
                **card_edit(notice_card(said, title=title) if isinstance(said, str) else said),
                _allow_replacement=False,
                recover_missing=False,
                missing_is_error=True,
                notice=True,
            )
            self._terminal_shown = True
            self._answer_lost = False
            self._summary_ref = None  # a cost priced later has no place on it
        finally:
            self._mark_ended()
            self._card_writes.queue_repair()
            await self._mark_done()

    async def _edit_message(
        self,
        message: discord.Message | None,
        *,
        progress: bool = False,
        terminal_override: bool = False,
        recover_missing: bool = True,
        missing_is_error: bool = False,
        notice: bool = False,
        **kwargs: Any,  # noqa: ANN401
    ) -> bool:
        assert message is not None
        original_message = message
        card_write = self._card_writes.key(message) in self._card_writes.card_ids
        terminal = terminal_override or (self._terminal and not progress)
        edit = self._edit
        if notice:
            edit = self._notice_edit
        elif terminal and self._urgent_edit is not None:
            edit = self._urgent_edit
        token: object | None = None
        applied = False
        write_id = str(uuid.uuid4()) if card_write else None
        fields = {
            "turn_id": str(self._turn_id),
            "message_id": str(self._card_writes.key(original_message)),
            "write_id": write_id,
            "kind": "terminal" if terminal else "progress",
            "epoch": self._card_epoch,
        }
        if card_write:
            token = self._card_writes.begin(
                message, epoch=self._card_epoch, terminal=terminal, edit=edit, kwargs=kwargs
            )
            if token is None:
                log.info("turn.card_write_dropped", reason="sealed_or_stale", **fields)
                return False
            log.info("turn.card_write_issued", **fields)
        try:
            if terminal and not notice and self.audience_latch is not None:
                # The room gate first, outside the terminal edit's `_TERMINAL_EDIT_S` bound:
                # it may wait out a republish of the room's facts for longer than that. The
                # edit checks again, at once, as every write does.
                await self.audience_latch.check()
            if card_write and not terminal:
                async with self._card_writes.lock_for(message):
                    if self._card_epoch != self._card_writes.epoch:
                        log.info("turn.card_write_dropped", reason="handover", **fields)
                        return False
                    if progress and (
                        self._card_writes.key(message) in self._card_writes.terminal
                        or self._message_ref is not message
                    ):
                        log.info("turn.card_write_dropped", reason="overtaken", **fields)
                        return False
                    log.info("turn.card_write_dispatched", **fields)
                    result = await self._perform_edit_message(
                        message,
                        edit=edit,
                        progress=progress,
                        recover_missing=recover_missing,
                        missing_is_error=missing_is_error,
                        **kwargs,
                    )
            else:
                if terminal and not terminal_override and self._message_ref is not None:
                    message = self._message_ref
                if card_write:
                    log.info("turn.card_write_dispatched", **fields)
                if terminal:

                    async def finish_terminal(terminal_token: object | None = token) -> bool:
                        succeeded = False
                        try:
                            succeeded = await self._perform_edit_message(
                                message,
                                edit=edit,
                                progress=progress,
                                recover_missing=recover_missing,
                                missing_is_error=missing_is_error,
                                terminal_token=terminal_token,
                                **kwargs,
                            )
                            if card_write:
                                log.info(
                                    "turn.card_write_completed"
                                    if succeeded
                                    else "turn.card_write_dropped",
                                    **fields,
                                )
                                if succeeded:
                                    log.info("turn.card_terminal_applied", **fields)
                            return succeeded
                        except Exception as err:
                            if card_write:
                                log.info(
                                    "turn.card_write_dropped", reason=type(err).__name__, **fields
                                )
                            raise
                        finally:
                            if terminal_token is not None:
                                self._card_writes.complete(
                                    original_message,
                                    terminal_token,
                                    terminal=True,
                                    applied=succeeded,
                                )

                    task = asyncio.create_task(finish_terminal(), name="discord.terminal_edit")
                    _retain_card_task(task)
                    self._card_writes.terminal_tasks.add(task)
                    task.add_done_callback(self._card_writes.terminal_tasks.discard)
                    task.add_done_callback(
                        lambda done_task: (
                            done_task.exception() if not done_task.cancelled() else None
                        )
                    )
                    # The task owns the token and records the real result even after
                    # this caller's deadline or cancellation.
                    token = None
                    done, _ = await asyncio.wait({task}, timeout=_TERMINAL_EDIT_S)
                    if not done:
                        raise TimeoutError("terminal card edit is still running")
                    return task.result()
                result = await self._perform_edit_message(
                    message,
                    edit=edit,
                    progress=progress,
                    recover_missing=recover_missing,
                    missing_is_error=missing_is_error,
                    **kwargs,
                )
            if card_write:
                log.info(
                    "turn.card_write_completed" if result else "turn.card_write_dropped",
                    resolved_message_id=str(self._card_writes.key(self._message_ref))
                    if self._message_ref is not None
                    else None,
                    **fields,
                )
                if terminal and result:
                    log.info("turn.card_terminal_applied", **fields)
            applied = result
            return result
        except Exception as err:
            if card_write:
                log.info("turn.card_write_dropped", reason=type(err).__name__, **fields)
            raise
        finally:
            if token is not None:
                self._card_writes.complete(
                    original_message, token, terminal=terminal, applied=applied
                )

    async def _perform_edit_message(
        self,
        message: discord.Message,
        *,
        edit: EditFn,
        progress: bool,
        recover_missing: bool,
        missing_is_error: bool,
        terminal_token: object | None = None,
        **kwargs: Any,  # noqa: ANN401
    ) -> bool:
        if self._thread_stopped():
            log.info("turn.card_write_dropped", reason="thread_stopped", turn_id=str(self._turn_id))
            return False
        may_outlive_terminal = progress or not self._terminal

        def stale_replacement() -> bool:
            if terminal_token is not None:
                return not self._card_writes.owns_terminal_replacement(terminal_token, message)
            return may_outlive_terminal and (self._terminal or self._message_ref is not message)

        if (
            self._terminal
            and not progress
            and message is self._card_message_ref
            and {"content", "view"} & kwargs.keys()
        ):
            self._terminal_card_render = {
                key: kwargs[key] for key in ("content", "embeds", "view") if key in kwargs
            }
            self._terminal_card_wanted = wanted_now()
        try:
            replacement = await edit(message, **kwargs)
        except discord.HTTPException as err:
            if err.code != 10008:
                raise
            if not recover_missing or (progress and self._terminal):
                if missing_is_error:
                    raise
                return False
            delivered = self._revealed_first_chunk is not None or self._summary_ref is not None
            log.info("turn.message_missing", message_id=str(message.id), delivered=delivered)
            if delivered or self._thread_stopped():
                return False  # a stale edit must not turn a delivered answer into an error
            send_kwargs = dict(kwargs)
            attachments = send_kwargs.pop("attachments", None)
            if attachments:
                send_kwargs["files"] = [a for a in attachments if isinstance(a, discord.File)]
            for key in ("content", "embed", "embeds", "view"):
                if not send_kwargs.get(key):
                    send_kwargs.pop(key, None)
            if self._terminal_card is not None and not {"content", "view"} & send_kwargs.keys():
                send_kwargs.update(_card_send(self._terminal_card))

            async def send_replacement() -> bool:
                # Another missing-card edit may already have replaced this ref.
                if stale_replacement():
                    return False
                replacement = await self._send_message(role="status", **send_kwargs)
                if stale_replacement() and await self._reconcile_late_replacement(
                    replacement, message
                ):
                    return False
                self._message_ref = replacement
                if message is self._card_message_ref:
                    self._card_message_ref = replacement
                    self._card_writes.track(replacement)
                if self._on_replacement is not None:
                    await self._on_replacement(replacement)
                return True

            if may_outlive_terminal:
                async with self._replacement_lock:
                    return await send_replacement()
            return await send_replacement()
        edited_at = getattr(replacement, "edited_at", None)
        if isinstance(edited_at, datetime):
            self._note_discord_time(discord.utils.time_snowflake(edited_at, high=True))
        if isinstance(replacement, discord.Message) and replacement.id != message.id:
            if stale_replacement() and await self._reconcile_late_replacement(replacement, message):
                return False
            self._message_ref = replacement
            if message is self._card_message_ref:
                self._card_message_ref = replacement
                self._card_writes.track(replacement)
            if self._on_replacement is not None:
                await self._on_replacement(replacement)
        return True

    async def _reconcile_late_replacement(
        self, replacement: discord.Message, previous: discord.Message
    ) -> bool:
        """Retire a progress card created after terminal delivery or handover.

        A replacement send can outlive the progress edit that requested it. It
        must not take ownership back from a terminal render or its successor.
        """
        owner = self._card_writes.owner
        if owner is self and not self._terminal and self._message_ref is previous:
            return False
        if owner._delete is not None:
            try:
                await owner._delete(replacement)
                return True
            except discord.NotFound as err:
                if err.code == 10008:
                    return True
                log.warning("turn.stale_replacement_delete_failed", exc_info=True)
            except Exception:
                log.warning("turn.stale_replacement_delete_failed", exc_info=True)
        # The adapter may lack delete permission. At least remove the pending
        # control; a terminal render is preferable when one is available. The
        # replacement is a card, so it stays one.
        render: dict[str, Any] = owner._terminal_card_render or _card_write(
            owner._progress_text or self._progress_text or _STOPPED_TITLE
        )
        try:
            self._card_writes.track(replacement)
            with while_wanted(owner._terminal_card_wanted):
                await owner._edit_message(
                    replacement,
                    terminal_override=True,
                    recover_missing=False,
                    _allow_replacement=False,
                    **render,
                )
        except Exception:
            log.warning("turn.stale_replacement_reconcile_failed", exc_info=True)
        return True

    def _progress_content(self, now: float) -> tuple[str, str | None]:
        """The working card's text, which is its headline, the last few draft lines, plan
        and tool lines, and its status, the time and the model."""
        data = to_embed_data(self._state, now=now)
        content, status = card_content(data), status_text(data)
        # A replacement for a stale card has no Stop to put the status beside.
        self._progress_text = with_summary(content, status)
        return content, status

    def _working_card(self, content: str, status: str | None) -> discord.ui.LayoutView:
        """The working card showing ``content``: the Stop view itself, so Stop keeps working."""
        if self._cancel_view is not None:
            return self._cancel_view.show(content, status)
        return card_view(with_summary(content, status))

    async def _maybe_flush(self) -> None:
        """Post or edit the card, subject to debounce. No-op after terminal."""
        if self._terminal or self._thread_stopped():
            return
        now = self._clock()
        if self._message_ref is None:
            # First post — immediate, no debounce
            self._first_post_attempted = True
            content, status = self._progress_content(now)
            message = await self._send_message(
                view=self._working_card(content, status),
                allowed_mentions=discord.AllowedMentions.none(),
                role="status",
            )
            self._message_ref = message
            self._card_message_ref = message
            self._card_writes.track(message)
            self._initial_card_message_ref = message
            self._last_flush = now
            if self._on_first_post is not None:
                # Persist the returned message ID before the turn proceeds. If
                # this fails, retain the prepared intent and stop the caller.
                await self._on_first_post(message)
                self._on_first_post = None
        elif self._on_first_post is not None:
            # A retry after database failure can confirm the same post without
            # issuing another Discord send or starting MA work.
            await self._on_first_post(self._message_ref)
            self._on_first_post = None
        elif now - self._last_flush >= _DEBOUNCE_S:
            content, status = self._progress_content(now)
            # Keep every on-wire edit alive when the render loop is cancelled.
            # Its completion reconciles the card if terminal delivery overtook it.
            task = asyncio.create_task(
                self._edit_progress(self._message_ref, content, status),
                name="discord.progress_edit",
            )
            self._progress_edits.add(task)
            self._progress_settled.clear()
            task.add_done_callback(self._progress_edit_done)
            await asyncio.shield(task)
            self._last_flush = now
        # else: within debounce window — skip

    def on_render_stopped(self) -> None:
        self._terminal = True

    @staticmethod
    def _progress_edit_done(task: asyncio.Task[None]) -> None:
        # A shielded edit may outlive its cancelled waiter. Retrieve failures
        # there too; an active waiter still receives the exception for retry.
        if not task.cancelled():
            task.exception()

    def _handover_write_done(self, task: asyncio.Task[None]) -> None:
        self._progress_edits.discard(task)
        self._card_writes.queue_repair()
        if not self._progress_edits:
            self._progress_settled.set()

    async def _edit_progress(
        self,
        message: discord.Message,
        content: str,
        status: str | None,
    ) -> None:
        try:
            if not self._terminal and not self._thread_stopped():
                # A progress update is replaced by the next one: the room gate waits only
                # briefly for the room's facts, and the render skips it (`on_render`).
                with replaceable_output():
                    await self._edit_message(
                        message,
                        progress=True,
                        **_card_write(content, status=status, card=self._cancel_view),
                    )
        except AdmissionDenied as refusal:
            if refusal.detail not in _GATE_STOPS:
                log.warning("turn.progress_edit_failed", exc_info=True)
            raise
        except AudienceUnconfirmed:
            raise
        except Exception:
            log.warning("turn.progress_edit_failed", exc_info=True)
            raise
        finally:
            task = asyncio.current_task()
            assert task is not None
            self._progress_edits.discard(task)
            last_edit = not self._progress_edits
            self._card_writes.queue_repair()
            if last_edit:
                self._progress_settled.set()
            repair = self._card_writes.repair_task
            if last_edit and repair is not None:
                await asyncio.wait({repair}, timeout=_REPAIR_EDIT_S)

    async def _settle_progress(self) -> None:
        self.on_render_stopped()
        if self._progress_edits:
            try:
                async with asyncio.timeout(_PROGRESS_SETTLE_S):
                    await self._progress_settled.wait()
            except TimeoutError:
                pass

    def _apply_usage(self, state: TurnState) -> None:
        """Price the turn's accumulated token totals onto the card state before a
        terminal flush.

        Price the short and long prompt request totals at their respective rates.
        An unpriced model omits the cost from the footer.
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

    async def _footer_shown(self) -> bool:
        assert self._sessionmaker is not None and self._tenant_id is not None, "billing is set"
        channel = getattr(self._trigger_message, "channel", None)
        return await cost_footer_shown(
            self._sessionmaker,
            tenant_id=self._tenant_id,
            platform="discord",
            channel_id=self._budget_channel_id,
            thread_id=str(channel.id) if channel is not None else None,
        )

    async def _apply_balance(self) -> None:
        """Put the money left on the footer, or hide the footer where an admin did."""
        if self._sessionmaker is None or self._tenant_id is None:
            return
        if not await self._footer_shown():
            self._state = dataclasses.replace(self._state, footer_hidden=True)
            return
        try:
            async with self._sessionmaker() as session:
                footer = await balance_footer(
                    session,
                    tenant_id=self._tenant_id,
                    platform="discord",
                    budget_channel_id=self._budget_channel_id,
                    now=datetime.now(UTC),
                )
            if footer is not None:
                self._state = dataclasses.replace(self._state, balance_str=footer)
        except Exception:
            log.warning("turn.balance_footer_failed", exc_info=True)

    async def _flush_terminal(
        self, *, summary_on_card: bool = True, mention: int | None = None
    ) -> None:
        """Unconditionally flush the terminal card, bypassing debounce.

        ``summary_on_card=False`` is for an answer posted as fresh messages:
        the answer carries the summary, so the card shows "Done." (or the stop)
        without it, and goes once the answer is up. Best effort, so a card with
        the summary would show it twice until then, or for good if the delete
        fails. With no card up yet, none is posted just to be deleted.
        """
        await self._apply_balance()
        self._terminal = True
        now = self._terminal_at = self._clock()
        data = to_embed_data(self._state, now=now)
        self._summary = summary_line(data)
        self._terminal_body = card_content(dataclasses.replace(data, footer=None))
        # A finished turn with its footer hidden has no summary to carry: the
        # answer goes up bare, and the card says "Done." rather than nothing.
        self._terminal_card = with_summary(self._terminal_body, self._summary) or None
        on_card = summary_on_card and self._terminal_card is not None
        body = (
            self._terminal_body
            if on_card or data.phase is TurnPhase.ERROR
            else card_content(dataclasses.replace(data, footer=None, description="Done."))
        )
        self._card_mention = mention
        # A card always shows something: a finished turn with no words and no summary says "Done."
        content = self._card_text(body, self._summary if on_card else None) or "Done."
        if mention is not None:
            await self._discard_card()  # an edit never notifies, so a pinged card goes up anew
        if self._message_ref is None:
            if not summary_on_card:
                self._terminal_shown = True  # the answer that follows is the turn's end
                return
            self._terminal_card_wanted = wanted_now()
            self._message_ref = await self._send_message(
                role="status", **_card_send(content, mention=mention)
            )
            self._card_message_ref = self._message_ref
            self._card_writes.track(self._message_ref)
            self._initial_card_message_ref = self._message_ref
        else:
            await self._edit_message(self._message_ref, **_card_write(content, mention=mention))
        self._terminal_shown = True
        if on_card and self._summary is not None:
            self._summary_card = self._message_ref
            self._summary_body = self._card_text(body, None)
            self._summary_on_card = True

    def _card_text(self, body: str, summary: str | None) -> str:
        """The finished card's text: the asker's mention, ``body``, then ``summary``."""
        mention = f"<@{self._card_mention}>" if self._card_mention is not None else ""
        return with_summary("\n".join(part for part in (mention, body) if part), summary)

    async def _asker_to_mention(self) -> int | None:
        """The asker, mentioned on a thread's stop or error card; never in a DM."""
        if self._in_dm or self._unprompted or self._requester_id is None:
            return None
        return None if await self._requester_opted_out() else self._requester_id

    def _with_ended_line(self, body: str, reason: TerminationReason) -> str:
        """`body` above a small line saying how the turn ended and how long it ran."""
        return f"{body}\n\n-# {ended_label(reason, self._clock() - self._state.started_at)}"

    def _stopped_text(self) -> tuple[str, str]:
        """The title and body of a stopped turn's card; a switch leaves nothing to do."""
        if self._stopped_for_switch():
            return _SWITCHED_TITLE, self._with_ended_line("", TerminationReason.INTERRUPTED).strip()
        return _STOPPED_TITLE, self._with_ended_line(
            _STOPPED_NEXT_STEP, TerminationReason.INTERRUPTED
        )

    async def _show_card_error(self, title: str, body: str | None = None) -> None:
        """End the turn's card as the error card; `body` defaults to the usual retry step."""
        if body is None:
            body = "Send your message again." if self._in_dm else "@mention Daimon to try again."
        self._state = update(self._state, EmbedEvent(kind="error", label=title))
        self._state = dataclasses.replace(self._state, notice=body, notice_title=title)
        with while_wanted(self._may_show_failure):
            await self._flush_terminal()

    async def _persist_sealed_responses(self, state: TurnState) -> None:
        """Post sealed answers (text blocks a later tool call made immutable)
        as permanent messages, once each. Without this, an answer composed
        before a trailing tool call (e.g. a memory-repo write) is discarded by
        the final-response extraction and only the post-tool recap survives.
        With `pre_tool_messages` off they stay on the card, then fold into the final answer."""
        if not self._post_pre_tool_text:
            return  # `_deliver_success` folds them into the answer
        async with self._sealed_lock:
            for index, original in extract_sealed_responses(
                state.content, min_chars=_SEALED_RESPONSE_MIN_CHARS, display=False
            ):
                if index in self._persisted_sealed_indices:
                    continue
                if self.audience_latch is not None:
                    # The room gate first, before the block counts as posted: its wait for
                    # a republish of the room's facts may be cut by the turn's end, and the
                    # block must then still be there for the end to post. The send checks
                    # again, at once, as every write does.
                    await self.audience_latch.check()
                self._persisted_sealed_indices.add(index)
                previous = self._last_sealed_text
                self._last_sealed_text = original.strip()
                if self._last_sealed_text == previous:
                    log.warning("turn.sealed_response_suppressed", block_index=index)
                    continue
                text = display_reply_links(original)
                if _pure_tool_markup(text):
                    log.warning("turn.sealed_response_suppressed", block_index=index)
                    continue
                use_name_prefix = (
                    self._fallback_active is not None
                    and self._fallback_active()
                    and not self._name_prefix_sent
                )
                chunks = _split_answer(text, self._agent_name, name_prefix=use_name_prefix)
                # Defer a whole block rather than split it across the live
                # thread and attachment. Count actual Discord messages.
                if (
                    self._deferred_sealed_text
                    or self._sealed_message_count + len(chunks) >= self._answer_message_cap
                ):
                    self._deferred_sealed_text.append(text)
                    self._log_output_limit()
                    continue
                if use_name_prefix:
                    self._name_prefix_sent = True
                for chunk in chunks:
                    self._sealed_message_count += 1
                    await self._send_message(
                        content=chunk,
                        allowed_mentions=discord.AllowedMentions.none(),
                        role="answer",
                    )
                log.info("turn.sealed_response_posted", block_index=index, chars=len(text))

    def _log_output_limit(self) -> None:
        if not self._output_limit_logged:
            self._output_limit_logged = True
            log.warning(
                "turn.answer_message_limit",
                turn_id=str(self._turn_id),
                limit=self._answer_message_cap,
            )

    @staticmethod
    def _overflow_file(text: str) -> discord.File:
        return discord.File(io.BytesIO(text.encode("utf-8")), filename="answer.txt")

    def _final_response(self, state: TurnState) -> str:
        messages = final_answer_texts(state.content)
        text = join_messages(_without_adjacent_repeats(messages, self._last_sealed_text))
        if _pure_tool_markup(text):
            log.warning("turn.final_tool_markup_suppressed", turn_id=str(self._turn_id))
            self._tool_markup_only = not self._unprompted
            text = ""
        return text

    def _note_discord_time(self, snowflake: object) -> None:
        if isinstance(snowflake, int) and (
            self._discord_mark is None or snowflake > self._discord_mark
        ):
            self._discord_mark = snowflake

    def _skip_terminal(self) -> None:
        """End the card without a write: the thread it sits in is gone or closed."""
        self._terminal = True
        log.info("turn.terminal_skipped", reason="thread_stopped", turn_id=str(self._turn_id))

    def _mark_ended(self) -> None:
        """Close the turn's window on Discord's clock; the host's only if Discord gave none.

        The host clock is the fallback for a terminal path that neither sends
        nor edits (an unprompted turn whose card is deleted).
        """
        if self._discord_mark is not None:
            self._ended_before = self._discord_mark + 1
        else:
            self._ended_before = discord.utils.time_snowflake(datetime.now(UTC), high=True)

    async def _mark_done(self) -> None:
        """With status reactions, the asker's message shows ✅ first once the turn ends."""
        trigger = self._trigger_message
        if self._status_reactions and trigger is not None and not self._thread_stopped():
            await arrange_reactions(trigger, status=DONE)

    async def on_output_refused(self) -> None:
        """End a refused watch locally without an unauthorized platform write."""
        self._terminal = True
        if self._cancel_view is not None:
            self._cancel_view.stop()
        self._mark_ended()

    async def discard_for_retry(self) -> str | None:
        """Close a wake's progress and return the ID of the pending card removed."""
        if self.ended:
            return None
        await self._settle_progress()
        if self.ended:
            return None
        await self.on_output_refused()
        message = await self._discard_card()
        return None if message is None else str(message.id)

    async def on_terminal_success(self, state: TurnState) -> None:
        self._discord_mark = None  # only the terminal sends and edits close the window
        try:
            await self._settle_progress()
            if self._thread_stopped():
                self._skip_terminal()
                return
            await self._deliver_success(state)
            self._turn_finished = self.outcome_shown and not self._card_discard_failed
        finally:
            self._mark_ended()
            self._card_writes.queue_repair()
            await self._mark_done()

    async def _deliver_success(self, state: TurnState) -> None:
        self._state = update_activity(self._state, state)
        await self._persist_sealed_responses(state)
        response_text = self._final_response(state)
        if not self._post_pre_tool_text:
            # Kept on the card while the turn ran, so the answer carries them now.
            sealed = [
                text.strip()
                for _, text in extract_sealed_responses(
                    state.content, min_chars=_SEALED_RESPONSE_MIN_CHARS
                )
                if not _pure_tool_markup(text)
            ]
            response_text = "\n\n".join(t for t in (*sealed, response_text) if t)
        if self._deferred_sealed_text:
            response_text = "\n\n".join([*self._deferred_sealed_text, response_text])
        if self._unprompted and not response_text:
            # No final answer on a turn nobody asked for: leave the thread as
            # it was. A tool trail with nothing to say is noise here, not a
            # "done" state worth keeping (unlike a mention, where the caller
            # watched the tools run); sealed text already posted stays.
            self._terminal = True
            self._terminal_shown = True
            await self._discard_card()
            log.info("turn.terminal_success", has_text=False, unprompted=True)
            return
        cancelled = state.termination == TerminationReason.INTERRUPTED
        notify = (
            self._notify_on_completion
            and self._requester_id is not None
            and not self._unprompted
            and not cancelled
            and not await self._requester_opted_out()
        )
        self._apply_usage(state)
        if self._tool_markup_only and not response_text and not cancelled:
            await self._show_card_error(_TOOL_MARKUP_NOTICE)
            log.info("turn.terminal_success", has_text=False, tool_markup_only=True)
            return
        if cancelled:
            # Any partial text stays as the agent wrote it; the card says it stopped.
            title, body = self._stopped_text()
            self._state = update(self._state, EmbedEvent(kind="error", label=title))
            self._state = dataclasses.replace(self._state, notice=body, notice_title=title)
        else:
            self._state = update(self._state, EmbedEvent(kind="done", label=""))
        # An answer is fresh plain messages with the summary; the card goes.
        await self._flush_terminal(
            summary_on_card=not response_text,
            mention=await self._asker_to_mention() if cancelled and not response_text else None,
        )

        if cancelled and not response_text:
            log.info("turn.terminal_success", has_text=False, cancelled=True)
            return
        if not response_text:
            # If tools ran but no final text, the card says "Done." over the summary.
            # If content is entirely empty, show "Turn cancelled."
            has_tool_activity = any(isinstance(block, ToolUseBlock) for block in state.content)
            if has_tool_activity:
                self._was_answered = True
                self._terminal_body = "Done."
                self._terminal_card = with_summary(self._terminal_body, self._summary)
                await self._edit_message(self._message_ref, **_card_write(self._terminal_card))
                # The "Done." card carries the summary and the votes; a card shows no
                # attachment, so the turn's files go up on their own (`answer_message`).
                self._summary_ref = self._message_ref
                self._summary_body = self._terminal_body
                self._summary_on_card = True
                log.info("turn.terminal_success", has_text=False, tool_only=True)
                return
            await self._show_card_error(*self._stopped_text())
            log.info("turn.terminal_success", has_text=False)
            return

        self._was_answered = not cancelled
        use_name_prefix = (
            self._fallback_active is not None
            and self._fallback_active()
            and not self._name_prefix_sent
        )
        if use_name_prefix:
            self._name_prefix_sent = True
        mentions = discord.AllowedMentions.none()
        collapsed_notice = _OUTPUT_COLLAPSED_NOTICE
        # A DM answer is a fresh message, which notifies by itself: no mention.
        if notify and not self._in_dm:
            assert self._requester_id is not None
            mentions = discord.AllowedMentions(
                users=[discord.Object(id=self._requester_id)],
                roles=False,
                everyone=False,
                replied_user=False,
            )
            response_text = _with_ping(self._requester_id, response_text)
            collapsed_notice = _with_ping(self._requester_id, collapsed_notice)
        if use_name_prefix:
            collapsed_notice = fallback_name_prefix(self._agent_name, collapsed_notice)
        overflow_files: list[discord.File] = []
        remaining = self._answer_message_cap - self._sealed_message_count
        # What ends the answer's last message: a stopped turn's own lines, then the summary.
        # The stop's lines are fixed words, and the summary line has a maximum, so the
        # chunks leave room for both, and for a later debit's summary too.
        stop = f"\n{self._terminal_body}" if cancelled else ""
        tail = with_summary(stop, self._summary) if stop or self._summary else None
        split = partial(
            _split_answer,
            agent_name=self._agent_name,
            limit=ANSWER_CHUNK_LIMIT - (len(stop) + 1 if stop else 0),
        )
        preview_chunks = split(response_text, name_prefix=use_name_prefix)
        if self._deferred_sealed_text or len(preview_chunks) > remaining:
            self._log_output_limit()
            overflow_files = [self._overflow_file(response_text)]
            response_text = collapsed_notice
            use_name_prefix = False
        original_response_text = response_text
        table_files: list[discord.File] = []
        if not overflow_files:
            response_text, table_files = await render_discord_tables(
                response_text, enabled=self._render_tables
            )
        try:
            chunks = split(
                response_text, name_prefix=use_name_prefix, keep_table_links=bool(table_files)
            )
        except UnbreakableTextError:
            chunks = []

        # Table links can expand a short source beyond the remaining budget.
        if not chunks or len(chunks) > remaining:
            self._log_output_limit()
            for file in table_files:
                file.close()
                file.fp.close()  # discord.File leaves caller-owned buffers open.
            table_files = []
            overflow_files = [self._overflow_file(original_response_text)]
            chunks = [collapsed_notice]

        # The card shows no summary until the answer carries it.
        summary_posted = False
        first_shown = ""

        async def deliver_first(content: str, files: list[discord.File]) -> None:
            nonlocal summary_posted, first_shown
            # A long answer ends on its last chunk, so the summary goes there.
            shown = first_shown = with_summary(content, tail) if len(chunks) == 1 else content
            # A plain message under the card, never the card itself: a card can't
            # become one again, and only a plain message keeps its links' previews.
            self._message_ref = await self._send_message(
                role="answer",
                content=shown,
                allowed_mentions=mentions,
                **({"files": files} if files else {}),
            )
            summary_posted = len(chunks) == 1
            if hasattr(self._message_ref, "id"):
                self._delivered_answer_chunk_ids.append(str(self._message_ref.id))

        self._delivered_answer_chunk_ids.clear()
        try:
            try:
                await deliver_first(chunks[0], [*overflow_files, *table_files])
            except discord.HTTPException as exc:
                if not table_files:
                    raise
                log.warning(
                    "turn.table_delivery_failed",
                    tenant_id=str(self._tenant_id) if self._tenant_id is not None else None,
                    platform="discord",
                    error_type=type(exc).__name__,
                )
                if self._sessionmaker is not None:
                    report_ops_event(
                        self._sessionmaker,
                        OpsEvent(
                            "delivery.output_failed",
                            self._tenant_id,
                            reason=type(exc).__name__,
                            platform="discord",
                        ),
                        logged=False,
                    )
                chunks = split(original_response_text, name_prefix=use_name_prefix)
                await deliver_first(chunks[0], overflow_files)
            self._revealed_first_chunk = chunks[0]
            self._summary_ref = self._message_ref
            self._summary_body = _as_delivered(
                self._message_ref,
                first_shown,
                with_summary(chunks[0], stop) if len(chunks) == 1 else chunks[0],
            )
            # Overflow: subsequent chunks posted as new messages, the summary under the last.
            for i, chunk in enumerate(chunks[1:], start=2):
                last = tail is not None and i == len(chunks)
                shown = with_summary(chunk, tail) if last else chunk
                sent = await self._send_message(
                    role="answer",
                    content=shown,
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                # Discord sends return messages with IDs. Lightweight lifecycle
                # recorders may return opaque refs when they do not test history.
                if hasattr(sent, "id"):
                    self._delivered_answer_chunk_ids.append(str(sent.id))
                if last:
                    self._summary_ref = sent
                    self._summary_body = _as_delivered(sent, shown, with_summary(chunk, stop))
                    summary_posted = True
        except Exception:
            self._answer_lost = True
            if not summary_posted:
                await self._restore_card_summary()
            raise
        # The answer is up below the card, so the card goes.
        await self._delete_card()

        log.info("turn.terminal_success")

    async def _show_late_debit(self, debit: float, *, estimated: bool = False) -> bool:
        """Edit a debit priced after the turn ended into the summary the turn posted."""
        message = self._summary_ref or self._summary_card
        if message is None or self._summary is None or self._thread_stopped():
            return False
        self._state = dataclasses.replace(
            self._state, cost_str=format_cost(debit, estimated=estimated)
        )
        await self._apply_balance()
        summary = summary_line(to_embed_data(self._state, now=self._terminal_at))
        if summary is None:
            return False
        self._summary = summary
        if self._terminal_card is not None:
            self._terminal_card = with_summary(self._terminal_body, summary)
        shown = with_summary(self._summary_body, summary)
        # A card stays a card, an answer plain text; a card keeps the rest of its
        # terminal render, which a repair re-sends. Its attachments are already up:
        # the edit leaves them, and its file items point at them again.
        render: dict[str, Any]
        write = self._card_writes.terminal.get(self._card_writes.key(message))
        if self._summary_on_card:
            kept = write.kwargs if write is not None else {}
            files: list[discord.ui.Item[Any]] = [
                discord.ui.File(f"attachment://{name}") for name in self._summary_files
            ]
            render = {
                **{key: value for key, value in kept.items() if key != "attachments"},
                **_card_write(shown, controls=files),
            }
        else:
            render = _classic_write(shown)
        if write is not None:
            wanted = write.wanted
        else:  # a card that went up with its last render, or an answer's own message
            wanted = self._terminal_card_wanted if self._summary_on_card else wanted_now()
        with while_wanted(wanted):
            return await self._edit_message(
                message, terminal_override=True, recover_missing=False, **render
            )

    async def _restore_card_summary(self) -> None:
        """Put the summary back on the card when the pinged answer could not carry it.

        The card stays: the answer failed before its summary went up, so the
        card is the one place left to show the turn's time and cost. Best
        effort; the delivery error is what the caller reports.
        """
        card = self._card_message_ref
        if card is None or self._terminal_card is None or self._thread_stopped():
            return
        try:
            restored = await self._edit_message(
                card,
                terminal_override=True,
                recover_missing=False,
                **_card_write(self._card_text(self._terminal_body, self._summary)),
            )
        except Exception:
            log.warning("turn.card_summary_restore_failed", exc_info=True)
            return
        if restored:
            self._summary_ref = self._card_message_ref
            self._summary_body = self._card_text(self._terminal_body, None)
            self._summary_on_card = True

    @property
    def feedback_message_id(self) -> str | None:
        """Where the vote emoji go: the message carrying the summary line."""
        if self._summary_ref is not None:
            return str(self._summary_ref.id)
        return self.final_message_id

    @property
    def answer_message(self) -> AnswerMessage | None:
        """Where the output sweep attaches the turn's files: the message with the summary.

        None when the turn left no answer to hang files on (stopped, failed),
        or the summary is on the card, which shows no attachment, so the sweep
        posts them on their own.
        """
        if self._summary_ref is None or self._summary_on_card:
            return None
        return AnswerMessage(message_id=self._summary_ref.id, edit=self._edit)

    @property
    def requester_id(self) -> int | None:
        """The Discord user whose turn this is, when the turn has one."""
        return self._requester_id

    def files_reply_to(self, channel_id: int) -> int | None:
        """The message in ``channel_id`` a file posted apart from the answer replies to.

        The person's own message when it is there, so the reply shows who asked
        and what; otherwise the answer. A mention that opened a thread sits in
        the parent channel, and a reply cannot cross channels.
        """
        trigger = self._trigger_message
        if trigger is not None and trigger.channel.id == channel_id:
            return trigger.id
        answer = self.answer_message
        return answer.message_id if answer is not None else None

    @property
    def turn_window(self) -> tuple[int, int] | None:
        """Message ids bounding the turn's own posts: after its card, before its end.

        A turn that posted no card (an unprompted one that answered at once)
        starts at its answer.
        """
        card = self._initial_card_message_ref
        if self._ended_before is None:
            return None
        if card is not None:
            return card.id, self._ended_before
        if self._delivered_answer_chunk_ids:
            return int(self._delivered_answer_chunk_ids[0]), self._ended_before
        return None

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        self._discord_mark = None  # only the terminal sends and edits close the window
        try:
            await self._settle_progress()
            if self._thread_stopped():
                self._skip_terminal()
                return
            with while_wanted(self._may_show_failure):
                await self._deliver_failure(state, err)
        finally:
            self._mark_ended()
            self._card_writes.queue_repair()
            await self._mark_done()

    async def _deliver_failure(self, state: TurnState, err: Exception) -> None:
        await self._persist_sealed_responses(state)
        self._state = update_activity(self._state, state)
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
        if self._unprompted and self._message_ref is None and not self._deferred_sealed_text:
            # Same rule as an empty answer: an unprompted turn that never
            # spoke does not announce its own failure into the thread.
            self._terminal = True
            self._terminal_shown = True
            log.warning("turn.terminal_failure", error=str(err), unprompted=True)
            return
        self._apply_usage(state)
        label = "Something went wrong."
        body = "Send your message again." if self._in_dm else "@mention Daimon to try again."
        reason = request_id = None
        # The notice is words on top of the error card, never a reason not to
        # draw it: if building it fails, the card keeps the plain fallback copy.
        try:
            reason = state.termination or termination_reason(err)
            request_id = self._request_id()
            nouns = RefusalNouns.for_platform("discord", place="dm" if self._in_dm else "channel")
            notice = render_termination_notice(
                reason,
                state=state,
                request_id=request_id if self._requester_is_admin else None,
                error=err,
                in_dm=self._in_dm,
                setup_command=nouns.setup,
                billing_command=nouns.billing,
                agent_name=self._agent_name,
            )
            if notice is not None:
                label, body = notice.headline, format_termination_notice(notice)
            body = self._with_ended_line(body, reason)
        except Exception:
            log.warning("turn.terminal_notice_failed", exc_info=True)
        self._state = update(self._state, EmbedEvent(kind="error", label=label))
        self._state = dataclasses.replace(self._state, notice=body, notice_title=label)
        await self._flush_terminal(mention=await self._asker_to_mention())
        if self._deferred_sealed_text:
            body = f"{self._terminal_body}\n\n{_OUTPUT_COLLAPSED_NOTICE}"
            overflow = self._overflow_file("\n\n".join(self._deferred_sealed_text))
            # A card shows an attachment only through a file item pointing at it.
            edited = await self._edit_message(
                self._message_ref,
                attachments=[overflow],
                **_card_write(
                    self._card_text(body, self._summary),
                    controls=[discord.ui.File(f"attachment://{overflow.filename}")],
                ),
            )
            if edited and self._summary_card is self._message_ref:
                # A later debit edits this card's summary: it keeps the notice and the file.
                self._summary_body = self._card_text(body, None)
                self._summary_files = (overflow.filename,)
        log.warning(
            "turn.terminal_failure",
            error=str(err),
            reason=str(reason) if reason is not None else None,
            request_id=request_id,
        )

    async def on_render(self, state: TurnState) -> None:
        # Sole delivery path. Sealed answers first, then the card
        # flush -- matches on_terminal_success's existing order, so a sealed
        # answer never trails behind a card that already moved past it.
        if self._terminal or self._thread_stopped() or self._output_refused:
            return
        self._state = update_activity(self._state, state)
        try:
            await self._persist_sealed_responses(state)
        except AdmissionDenied as refusal:
            if refusal.detail in _GATE_STOPS:
                # Refused for the turn: it ends through its own path; no render asks again.
                self._output_refused = True
            raise
        if self._unprompted and self._message_ref is None and not _has_visible_output(state):
            return  # nothing to show yet, and nobody asked: stay invisible
        if self._clock() < self._progress_resumes_at:
            return  # a progress update was skipped just now: the next waits a debounce
        try:
            await self._maybe_flush()
        except AdmissionDenied as refusal:
            if refusal.detail not in _GATE_STOPS:
                raise
            # The gate is right to refuse; the card has nothing more to say. The turn ends
            # through its own path, which renders the refusal once.
            self._output_refused = True
            log.info("turn.progress_stopped", reason=refusal.detail)
        except AudienceUnconfirmed:
            # Only a progress update is refused this way; the next one checks again.
            self._progress_resumes_at = self._clock() + _DEBOUNCE_S
            log.info("turn.progress_deferred", reason="audience_unconfirmed")

    async def _discard_card(self) -> discord.Message | None:
        """Delete the card this turn posted, if any, and forget it. Best effort.

        Return the message once it is confirmed gone."""
        message = self._message_ref
        if message is None or self._delete is None or self._thread_stopped():
            return None
        try:
            await self._delete(message)
        except discord.NotFound as err:
            # 10008 means the message is gone. 10015 means the webhook is gone,
            # while its message and pending button may still be visible.
            if err.code != 10008:
                self._card_discard_failed = True
                log.info("turn.embed_discard_failed", exc_info=True)
        except (discord.HTTPException, discord.ClientException):
            # Keep the durable intent so a later recovery pass can resolve a
            # card whose pending button may still be visible.
            self._card_discard_failed = True
            log.info("turn.embed_discard_failed", exc_info=True)
        self._message_ref = None
        return None if self._card_discard_failed else message

    async def _delete_card(self) -> None:
        """Delete the finished card once the answer is posted below it. Best effort."""
        card = self._card_message_ref
        if (
            card is None
            or self._delete is None
            or card is self._message_ref
            or self._thread_stopped()
        ):
            return
        try:
            await self._delete(card)
        except Exception:  # the answer is already posted; a stale card must not fail the turn
            log.info("turn.card_delete_failed", exc_info=True)

    async def on_reconnect(self, reason: ReconnectReason) -> None:
        pass

    async def on_rate_limited(self, until: datetime | None) -> None:
        pass

    async def on_interrupt_sent(self, source: InterruptSource) -> None:
        pass

    @property
    def turn_id(self) -> uuid.UUID | None:
        """The turn's durable ID, which its Stop button carries."""
        return self._turn_id

    @property
    def card_message_id(self) -> str | None:
        """Original status card ID, used to retire its durable intent."""
        card = self._initial_card_message_ref
        return str(card.id) if card is not None else None

    @property
    def card_discard_failed(self) -> bool:
        """Whether deleting an unprompted turn's pending card failed."""
        return self._card_discard_failed

    @property
    def final_message_id(self) -> str | None:
        """Discord message ID used for active-turn and recovery bookkeeping."""
        if self._message_ref is None:
            return None
        return str(self._message_ref.id)

    @property
    def watermark_message_id(self) -> str | None:
        """Consumed-input boundary: the terminal card, before any overflow sends."""
        return self.card_message_id or self.final_message_id

    @property
    def delivered_answer_chunk_ids(self) -> tuple[str, ...]:
        """Overflow messages delivered after the card, excluded from the next delta."""
        return tuple(self._delivered_answer_chunk_ids)

    @property
    def ended(self) -> bool:
        """Whether a terminal render (answer, stop or error card) reached Discord.

        False while the card is still the pending card with its Stop button,
        including when the terminal edit itself failed.
        """
        return self._terminal_shown

    @property
    def outcome_shown(self) -> bool:
        """Whether the person sees how the turn ended. A card can have `ended` for an answer
        that was then not sent."""
        return self._terminal_shown and not self._answer_lost

    @property
    def turn_finished(self) -> bool:
        """Whether the provider finished the turn (an answer, tools only, a confirmed stop)
        and the person has it. A failure notice, as at the time limit, does not say so; an
        answer that did not arrive yet is the next start's to deliver."""
        return self._turn_finished

    @property
    def first_post_attempted(self) -> bool:
        """Whether the lifecycle has invoked Discord for its first card post."""
        return self._first_post_attempted

    @property
    def was_answered(self) -> bool:
        """Whether the turn actually produced an answer.

        False until a terminal success produced either a text answer or
        visible tool activity. A cancelled turn and a failed turn both leave
        this False. Callers need this to tell "the turn ended without error"
        apart from "the turn actually answered" -- the two are NOT the same,
        because a cancellation reaches this class through the success hook.
        """
        return self._was_answered


class _RecoveryReplacement(Exception):
    """A transport returned another card despite replacement being disabled."""


async def edit_recovered_card(
    message: discord.Message,
    *,
    turn_id: uuid.UUID,
    edit: EditFn,
    **kwargs: Any,  # noqa: ANN401
) -> bool:
    """Apply a restart recovery edit through the terminal card write sequencer.

    The old process has exited, so there is no live lifecycle to adopt. A new
    lifecycle owns this existing card and never posts a replacement if it was
    deleted while recovery was fetching it.
    """

    async def no_replacement(**_kwargs: Any) -> discord.Message:  # noqa: ANN401
        raise RuntimeError("restart recovery must not post a replacement card")

    async def guarded_edit(
        card: discord.Message,
        **edit_kwargs: Any,  # noqa: ANN401
    ) -> discord.Message | None:
        edited = await edit(card, **edit_kwargs)
        if isinstance(edited, discord.Message) and edited.id != card.id:
            raise _RecoveryReplacement()
        return edited

    lifecycle = DiscordTurnLifecycle(
        send=no_replacement,
        edit=guarded_edit,
        urgent_edit=guarded_edit,
        agent_name="Daimon",
        model_id="recovery",
        turn_id=turn_id,
        adopt_message_ref=message,
    )
    lifecycle._terminal = True  # pyright: ignore[reportPrivateUsage]
    try:
        return await lifecycle._edit_message(  # pyright: ignore[reportPrivateUsage]
            message, terminal_override=True, recover_missing=False, missing_is_error=True, **kwargs
        )
    except _RecoveryReplacement:
        return False
