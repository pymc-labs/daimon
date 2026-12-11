"""Evidence shared by execution, evaluation, reporting and fake backends."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from qa.live.billing import BillingEvidence

from pydantic import JsonValue

from qa.live.schema import Assertion, Status, Step

Message = dict[str, JsonValue]


def utcnow() -> datetime:
    return datetime.now(UTC)


def obj(value: JsonValue) -> Message:
    return value if isinstance(value, dict) else {}


def objects(value: JsonValue) -> list[Message]:
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def component_text(message: Message) -> list[str]:
    """Discord V2 text displays only; button labels are controls, not copy."""
    parts: list[str] = []
    for component in objects(message.get("components")):
        content = component.get("content")
        if component.get("type") == 10 and isinstance(content, str):
            parts.append(content)
        parts.extend(component_text(component))
    return parts


# Discord's IS_COMPONENTS_V2 message flag: Daimon's notices and other cards are
# V2 containers, their words in text displays (`component_text`).
COMPONENTS_V2 = 1 << 15
# status_lines.SUMMARY_GAP and embed._SUMMARY_LINE: a finished answer or turn card
# ends with a small "-# Name  12s  $0.04 used  $9 left" line (time required).
SUMMARY_GAP = "\u2003\u2003"
_DURATION = r"\d+s|\d+m \d+s|\d+h \d+m"
_SUMMARY_LINE = re.compile(
    rf"(?:\A|\n)-# (?:[^\n]*{SUMMARY_GAP})?(?:{_DURATION})(?:{SUMMARY_GAP}[^\n]*)?\Z"
)


def is_v2_card(message: Message) -> bool:
    flags = message.get("flags")
    return isinstance(flags, int) and bool(flags & COMPONENTS_V2)


def split_summary(content: str) -> tuple[str, str | None]:
    """``content`` without its last ``-# `` summary line, and that line's words.

    Plain turn cards and answers carry the time and cost there; old cards
    carried them in an embed footer instead.
    """
    match = _SUMMARY_LINE.search(content)
    if match is None:
        return content, None
    return content[: match.start()], match.group(0).lstrip("\n").removeprefix("-# ")


def footer_texts(message: Message) -> list[str]:
    """The turn summary: an old card's embed footers, or the content's last ``-# `` line.

    Daimon's cards were rich embeds; a link preview's footer (a site name, or any
    words the page chose) is never the summary.
    """
    texts = [
        str(obj(embed.get("footer")).get("text") or "")
        for embed in objects(message.get("embeds"))
        if str(embed.get("type") or "rich") == "rich"
    ]
    summary = split_summary(str(message.get("content") or ""))[1]
    return [text for text in (*texts, summary) if text]


def text_components(message: Message, *, include_fields: bool = True) -> list[str]:
    """Each separately rendered piece of copy; the first is the content without its summary.

    The summary line stands apart as an embed footer did, so an anchored answer
    never has to match it. A V2 card's text displays (Daimon's notices) are read
    as an old card's embed text was; components on a classic message are not.
    """
    answer, summary = split_summary(str(message.get("content") or ""))
    parts = [answer]
    for embed in objects(message.get("embeds")):
        parts.extend(str(embed.get(k) or "") for k in ("title", "description"))
        parts.append(str(obj(embed.get("footer")).get("text") or ""))
        for field_ in objects(embed.get("fields")) if include_fields else []:
            parts.extend(str(field_.get(k) or "") for k in ("name", "value"))
    if summary is not None:
        parts.append(summary)
    if is_v2_card(message):
        parts.extend(component_text(message))
    return parts


def text_of(message: Message, *, include_fields: bool = True) -> str:
    return "\n".join(text_components(message, include_fields=include_fields))


def card_components(message: Message) -> list[str]:
    """Readable card copy, including any text displays, separate from answer matching."""
    extra = [] if is_v2_card(message) else component_text(message)
    return [*text_components(message), *extra]


def card_text_of(message: Message) -> str:
    """Readable card copy, including V2 displays, never button labels."""
    return "\n".join(card_components(message))


@dataclass
class Usage:
    input_tokens: int | None = None
    output_tokens: int | None = None
    cache_read_input_tokens: int | None = None
    cache_creation_input_tokens: int | None = None
    usd: float | None = None
    source: str = "unavailable"
    models: list[str] = field(default_factory=list[str])
    skipped_reason: str | None = None
    skip_evidence: Message = field(default_factory=dict[str, JsonValue])


@dataclass
class Turn:
    number: int
    trigger_id: str
    channel_id: str
    started_at: datetime
    ended_at: datetime | None = None
    first_visible_s: float | None = None
    first_visible_evidence: Message = field(default_factory=dict[str, JsonValue])
    done_s: float | None = None
    thread_id: str | None = None
    progress_seen_s: float | None = None
    progress_text_history: list[Message] = field(default_factory=list[Message])
    progress_first_poll_s: float | None = None
    progress_observed_until_s: float | None = None
    guild_id: str = "1435062989119295640"
    trigger_reactions: list[Message] = field(default_factory=list[Message])
    trigger_reaction_history: list[Message] = field(default_factory=list[Message])
    messages: list[Message] = field(default_factory=list[Message])
    card_history: list[Message] = field(default_factory=list[Message])
    baseline_message_ids: list[str] = field(default_factory=list[str])
    billing: Message = field(default_factory=dict[str, JsonValue])
    agent_subtext_headers: list[Message] = field(default_factory=list[Message])
    channel_history: list[Message] = field(default_factory=list[Message])
    parent_messages: list[Message] = field(default_factory=list[Message])
    verdicts: list[str] = field(default_factory=list[str])
    attribution_pending: str | None = None
    usage: Usage = field(default_factory=Usage)
    settled: bool = False

    @property
    def text(self) -> str:
        return "\n".join(text_of(m) for m in self.messages)


@dataclass
class Check:
    kind: str
    status: Status
    reason: str
    turn: int | None = None
    evidence: list[str] = field(default_factory=list[str])


@dataclass
class DeploymentEvidence:
    started_at: datetime = field(default_factory=utcnow)
    ended_at: datetime | None = None
    start_image: str | None = None
    end_image: str | None = None
    events: list[Message] = field(default_factory=list[Message])
    interrupted: bool = False
    end_probe_pending: bool = False
    settled_image: str | None = None
    events_error: str | None = None
    error: str | None = None
    quiet: Message = field(default_factory=dict[str, JsonValue])


class Pending(RuntimeError):
    """Unavailable capability; must never become a passing assertion."""


class WatchTimeout(Pending):
    """Observation completed without terminal proof; evaluate the collected evidence."""

    turn: int | None = None


class Backend(Protocol):
    fallback_watch_s: float

    def context(self) -> dict[str, str]: ...
    def preflight(self, roles: set[str]) -> None: ...
    def create_channel(self, name: str) -> str: ...
    def verify_model(self, channel: str) -> None: ...
    def delete_channel(self, channel: str) -> None: ...
    def send(
        self,
        channel: str,
        step: Step,
        *,
        mention: bool,
        reply_message_id: str | None = None,
    ) -> str: ...
    def collect(self, turn: Turn, timeout: float) -> None: ...
    def react(self, channel: str, message: str, emoji: str) -> None: ...
    def admin(self, step: Step, channel: str) -> None: ...
    def logs(self, assertion: Assertion, turn: Turn) -> list[Message]: ...
    def db_check(self, sql: str, turn: Turn | None = None) -> JsonValue: ...
    def usage(self, turn: Turn) -> Usage: ...
    def billing_evidence(self, turn: Turn) -> BillingEvidence: ...
    def thread_name(self, turn: Turn) -> str: ...
    def channel_messages(self, turn: Turn) -> list[Message]: ...
    def current_messages(self, turn: Turn) -> list[Message]: ...
    def created_threads(self, turns: list[Turn]) -> set[str]: ...
    def cli_read(self, command: str) -> str: ...
    def classify(self, message: Message) -> str: ...
    def deployment_image(self) -> str: ...
    def deployment_quiet(self) -> Message: ...
    def deployment_events(
        self, start: datetime, end: datetime, turns: list[Turn]
    ) -> list[Message]: ...


class Judge(Protocol):
    usage: list[Usage]
    errors: list[Message]

    def evaluate(self, rubric: str, answer: str) -> tuple[bool, str]: ...
