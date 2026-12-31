"""Ask the person who started a turn to approve one action, and wait.

The hook every chat adapter implements so core can pause for a human: a
`ConfirmationPrompt` goes in (what will happen, who may answer, until when),
a `ConfirmationAnswer` comes out. Core builds prompts for gated tool writes
(`prompt_for_tool_call`); a plugin that wants its own review step builds its
own prompt and calls the same hook, so it gets the same card on every
platform for free.

The safe default is `no_confirmation_surface`: an adapter that has no way to
show a card (the CLI today) answers `denied`, so a gated write is
refused with a plain message rather than run unseen.

`PendingConfirmations` is the in-process rendezvous an adapter uses between
posting a card and its button click: `open` hands out a token and a future,
the click handler `resolve`s the token. A process restart loses the pending
futures, which is fine — the turn waiting on them died with the process.
"""

from __future__ import annotations

import asyncio
import json
import re
import secrets
import unicodedata
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import unquote

from daimon.core.agent_configuration import (
    ConfigurationReference,
    configuration_refusal,
    selfhosted_models_digest,
    selfhosted_models_line,
)
from daimon.core.features.registry import DEFAULT, FEATURES
from daimon.core.finer_drops import MODEL_SETTING_DROPS
from daimon.core.microsoft_write_paths import write_kind
from daimon.core.model_hosts import hosts_words
from daimon.core.outbound.reach import ReachPlan, card_title
from daimon.core.own_tools import PUBLISHED_PARTS
from daimon.core.server_skills.gate import may_run
from daimon.core.stores.domain import HostRule
from daimon.core.tool_safety import (
    CARDED_TOOLS,
    COMPUTE_APPROVAL_TOOLS,
    CONNECTION_CARD_TOOLS,
    DAIMON_SERVER_NAME,
    DELETE_APPROVAL_TOOLS,
    PUBLISH_TOOLS,
    REACH_APPROVAL_TOOLS,
    ROUTINE_APPROVABLE_TOOLS,
    WATCH_APPROVAL_TOOLS,
    WATCH_CONFIRMED_TOOLS,
    PagePublishDecision,
    ToolCall,
    microsoft_send_tools,
)
from daimon.core.tool_safety import backend_switch_tools as backend_switch_tools
from mux.contracts.config import ThreadMode
from mux.contracts.ids import ChannelRef
from mux.contracts.profile import Capability, Effort
from pydantic import BaseModel, ConfigDict, Field, model_validator

if TYPE_CHECKING:
    from daimon.core.channel_backend import AgentBackendService, AgentSettings
    from daimon.core.turn.deps import TurnDeps
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "CONFIRMATION_TIMEOUT",
    "SEND_BODY_LIMIT",
    "ConfirmationAnswer",
    "ApprovedConfirmation",
    "ConfirmationHook",
    "ConfirmationPrompt",
    "ToolRuleCardReference",
    "ServerSkillUpdateCard",
    "ConnectionCard",
    "exact_json",
    "card_words",
    "PendingConfirmations",
    "no_confirmation_surface",
    "prompt_for_tool_call",
]

ConfirmationAnswer = Literal["approved", "denied", "expired"]

#: How long a card waits for its button before the action is refused. The
#: session sits idle meanwhile (no model spend), and the per-turn ceiling
#: still bounds the whole turn.
CONFIRMATION_TIMEOUT: Final[timedelta] = timedelta(minutes=10)

#: Longest `microsoft_send` body, so the whole of it fits behind Details. The
#: tool refuses a longer one.
SEND_BODY_LIMIT: Final[int] = 8000
#: How much of that body the card shows before Details.
_SEND_PREVIEW: Final[int] = 400
#: Longest `microsoft_write` path the tool accepts, so the card shows all of it.
WRITE_PATH_LIMIT: Final[int] = 500
#: Longest `microsoft_write` body in characters (a text body's, or a JSON body's compact form).
WRITE_BODY_LIMIT: Final[int] = 8000
#: Longest `microsoft_write` body in UTF-8 bytes. Emoji and most CJK text cost 3 to 4 bytes a
#: character on the card, and Teams refuses a message over about 28 KB, so a body of such text is
#: cut shorter than WRITE_BODY_LIMIT. Together the two let Details hold the whole body. The tool
#: refuses more than either.
WRITE_BODY_BYTES: Final[int] = 14000
#: Most UTF-8 bytes a `microsoft_send`'s addresses, subject, location, start, end and time zone
#: may total. The card shows each in three places and Teams refuses a message over about 28 KB,
#: so this keeps room for a full 8,000-character body. The tool refuses more.
SEND_HEADER_BYTES: Final[int] = 3000
#: Longest `microsoft_write` path the card shows before Details.
_WRITE_PATH_PREVIEW: Final[int] = 120


class ToolRuleCardReference(BaseModel):
    """The endpoint and rule-key revisions a posted approval card captured."""

    model_config = ConfigDict(frozen=True)

    tenant_id: uuid.UUID
    agent_id: str
    agent_name: str
    tool_key: str
    server_url: str
    channel_id: str | None = None
    agent_revision: int = Field(default=0, ge=0)
    channel_revision: int = Field(default=0, ge=0)


#: What a card shows outside Details, in every state.
MAX_VISIBLE_LINES = 8
MAX_VISIBLE_LINE_LENGTH = 120


class AskedBy(BaseModel):
    """The helper that raised a tool call, worded as its progress line is: the name is
    absent for a temporary helper with no model named."""

    model_config = ConfigDict(frozen=True)

    name: str | None = None
    title: str | None = None


def asked_by_line(helper: AskedBy | None) -> str | None:
    """The line on an approval card that a helper's tool call raised, on every platform."""
    if helper is None:
        return None
    line = "Asked by a helper" + (f", {helper.name}" if helper.name else "")
    return f"{line}: {helper.title}" if helper.title else line


class ConfirmationPrompt(BaseModel):
    """What a confirmation card shows, platform-neutral.

    `detail_lines` shows short, readable inputs behind Details. Only
    `requester_platform_user_id` may answer. `visible_lines` stay on the card
    in every state, so what was approved can be inspected after the answer;
    `lead_intake_id` makes Details a lead read, refused to whoever may not
    read that lead. Lead intake runs on Discord, which renders both.
    """

    model_config = ConfigDict(frozen=True)

    title: str
    consequence: str | None = None
    action: str | None = None
    denied_action: str | None = None
    detail_lines: tuple[str, ...] = ()
    requester_platform_user_id: str
    requester_display_name: str | None = None
    expires_at: datetime
    # The lines above Details already say what a decision needs, so the web app folds Details.
    fold_details: bool = Field(default=False, exclude_if=lambda value: not value)
    # Opt-in only: legacy prompts and their rendered cards stay unchanged.
    admin: bool = Field(default=False, exclude_if=lambda value: not value)
    configuration: ConfigurationReference | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    tool_rule: ToolRuleCardReference | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    tool_rules_enabled: bool = Field(default=False, exclude_if=lambda value: not value)
    visible_lines: tuple[str, ...] = Field(default=(), exclude_if=lambda value: not value)
    lead_intake_id: str | None = Field(default=None, exclude_if=lambda value: value is None)
    # A publish that may leave a lasting public link (a report, any notebook
    # upload, a file in a notebook) or opens a page beyond the team: never
    # answered for a test bot.
    lasting_public_link: bool = Field(default=False, exclude_if=lambda value: not value)
    # What the two buttons say, yes first, where not the usual words.
    buttons: tuple[str, str] | None = Field(default=None, exclude_if=lambda value: value is None)
    # The helper whose tool call raised this, as the progress card shows it.
    asked_by: AskedBy | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def answers(self) -> tuple[str, str]:
        """What the two buttons say on every platform, yes first."""
        return self.buttons or ("Confirm" if self.admin else "Approve", "Deny")

    @model_validator(mode="after")
    def _aware_expiry(self) -> ConfirmationPrompt:
        if self.expires_at.tzinfo is None:
            raise ValueError("expires_at must be timezone-aware")
        return self

    @model_validator(mode="after")
    def _bounded_visible_lines(self) -> ConfirmationPrompt:
        # A card that cannot show every selection is refused, never truncated.
        if len(self.visible_lines) > MAX_VISIBLE_LINES or any(
            len(line) > MAX_VISIBLE_LINE_LENGTH or "\n" in line for line in self.visible_lines
        ):
            raise ValueError("visible_lines exceed the card's bounds")
        return self


@dataclass(frozen=True)
class ApprovedConfirmation:
    """An approved card that can be retired if its allow is never sent."""

    answer: Literal["approved"]
    retire_unsent: Callable[[], Awaitable[None]]


ConfirmationHook = Callable[
    [ConfirmationPrompt], Awaitable[ConfirmationAnswer | ApprovedConfirmation]
]


async def no_confirmation_surface(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
    """Default hook for a surface that cannot show a card: refuse."""
    del prompt
    return "denied"


def _in_days(days: object) -> str:
    return f"in {days} day" if days == 1 else f"in {days} days"


@dataclass(frozen=True)
class ServerSkillUpdateCard:
    """A server skill's waiting update, read from the mirror so the card never shows what
    the call claims: the skill, its versions and the file paths the update changes."""

    name: str
    version: str | None
    new_version: str | None
    changes: Mapping[str, Sequence[str]]
    """`added`, `removed` and `changed` paths."""


#: How many paths of each kind the card names before it says how many more.
_UPDATE_PATHS: Final[int] = 5
_UPDATE_PATH_WIDTH: Final[int] = 60
_UPDATE_KINDS: Final[tuple[tuple[str, str], ...]] = (
    ("added", "Added"),
    ("changed", "Changed"),
    ("removed", "Removed"),
)


def _update_lines(update: ServerSkillUpdateCard) -> tuple[str, ...]:
    """The version move, then each kind of change, as one line each."""
    old = _one_line(update.version or "none", limit=40)
    new = _one_line(update.new_version or "none", limit=40)
    lines = [f"Version: {old} → {new}"]
    for key, label in _UPDATE_KINDS:
        # What the approval gate counts as runnable leads, so "and N more" hides only
        # files that could not run. Each path is cut in the middle to keep its extension.
        raw = sorted(update.changes.get(key, ()), key=lambda path: not may_run(path, b""))
        paths = [_clip_middle(_one_line(path), _UPDATE_PATH_WIDTH) for path in raw]
        if not paths:
            continue
        more = len(paths) - _UPDATE_PATHS
        shown = ", ".join(paths[:_UPDATE_PATHS])
        lines.append(f"{label}: {shown}" + (f" and {more} more" if more > 0 else ""))
    return tuple(lines)


@dataclass(frozen=True)
class ConnectionCard:
    """What a card about connections says of Daimon's own facts, read from the database and
    never from the call: `title` asks, `note` says all that the press sets off or whose access
    is used, `denied` is the answered card's line. `values` is for a call whose own values
    matter too: they are added when the card is made. `buttons` are its own words for yes and no."""

    title: str
    note: str
    denied: str
    values: bool = False
    buttons: tuple[str, str] | None = None


#: The most a change's values may take on its card, as `exact_json` writes them. They fit both
#: one Discord message and Details even where every character is escaped.
CHANGE_VALUES_LIMIT: Final[int] = 3300
_CHANGE_LINES: Final[int] = 4
_CHANGE_LINE_WIDTH: Final[int] = 200
_SENSITIVE_WORDS: Final[tuple[str, ...]] = ("token", "secret", "password")


def card_words(value: object, *, limit: int) -> str:
    """A value a person or a model wrote, as one short plain line where nothing in it works and
    a character nobody would see is written out."""
    line = _BREAKS.sub(" ", str(value)).strip(" ")
    shown = (_code(ch) if _hidden(line, at) else ch for at, ch in enumerate(line))
    text = _inert(_short("".join(shown), limit=limit))
    # A leading mark (`#`, `>`, `-`) would start a heading, a quote or a list.
    return text if not text or text[0].isalnum() else f"\u200b{text}"


def _inert(text: str) -> str:
    """`text` with no link, mention or Discord tag that works: an invisible space breaks each."""
    return re.sub(r"(?<=:)(?=//)|(?<=[<@])", "\u200b", text)


def exact_json(value: object, *, indent: int | None = 2) -> str:
    """`value` as JSON a person can check: a character they could not see is written out."""
    text = json.dumps(value, indent=indent, ensure_ascii=False, default=str)
    return "".join(ch if ch == "\n" or is_plain(ch) else _code(ch) for ch in text)


def _code(char: str) -> str:
    return json.dumps(char)[1:-1]


def _change_lines(arguments: Mapping[str, object]) -> tuple[str, ...]:
    """A change's first plain values, one line each. What is left out is said, and Details
    holds all of it."""
    lines: list[str] = []
    cut = False
    for key, value in arguments.items():
        hidden = any(word in key.lower() for word in _SENSITIVE_WORDS)
        if hidden or not isinstance(value, str | int | float) or len(lines) == _CHANGE_LINES:
            cut = True
            continue
        label = key.replace("_", " ")
        shown = card_words(value, limit=_CHANGE_LINE_WIDTH)
        cut = cut or shown != card_words(value, limit=CHANGE_VALUES_LIMIT)
        lines.append(f"{card_words(label[:1].upper() + label[1:], limit=40)}: {shown}")
    return (*lines, *(("See Details for the rest.",) if cut else ()))


def _short(value: object, *, limit: int = 80) -> str:
    text = str(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


_PLAN_ON_CARD = 700

#: Title, refusal and consequence of the cards whose detail is a plan the tool made.
_SKILL_PLAN_CARDS = {
    "sync_skills": ("Import skills from GitHub", "Skills not imported", ""),
    "resync_agent_skills": (
        "Refresh an agent's skills from GitHub",
        "Skills not refreshed",
        "The agent's skills are replaced by what its repos hold now.",
    ),
    "save_agent_skill_files": (
        "Save a change to an agent's skill",
        "Skill not changed",
        "The agent follows the new text from its next reply.",
    ),
    "save_library_skill_files": (
        "Save a change to a shared skill",
        "Skill not changed",
        "Every agent that has this skill follows the new text.",
    ),
}


def _plan_on_card(plan: object) -> str:
    """The plan as the card shows it. It opens with its own totals, so a cut loses only names."""
    text = _one_line(plan or "")
    if not text:
        return "No plan came with this call, so approving it changes nothing."
    if len(text) <= _PLAN_ON_CARD:
        return text
    shown = text[:_PLAN_ON_CARD].rsplit(" ", 1)[0]
    return f"{shown} ... The full list is in the agent's message above."


def _skill_plan_parts(
    tool_name: str, data: Mapping[str, object]
) -> tuple[str, str, str, tuple[str, ...]]:
    """What the card of a skill change says: its question, its refusal, what follows, and the
    lines of detail. The one place the Claude card and the OpenAI and Gemini card both read."""
    action, denied_action, consequence = _SKILL_PLAN_CARDS[tool_name]
    agent = _one_line(data.get("agent_name") or "", limit=64)
    source: tuple[str, ...] = ()
    if tool_name == "sync_skills":
        consequence = (
            f"These skills become text {agent} follows."
            if agent
            else "These skills join the shared skill library."
        )
        source = (
            f"Repo: {_one_line(data.get('url') or '', limit=200)}",
            f"Branch: {_one_line(data.get('branch') or 'main', limit=100)}",
            f"Folder: {_one_line(data.get('path') or '', limit=200) or 'top of the repo'}",
            f"Agent: {agent or 'none, library only'}",
        )
    return (
        action,
        denied_action,
        consequence,
        (
            *source,
            f"What it does: {_plan_on_card(data.get('preview'))}",
        ),
    )


def skill_plan_card(tool_name: str, data: Mapping[str, object]) -> ConnectionCard:
    """The same card for a host that posts it (OpenAI, Gemini): a title and plain words, never
    the call's values, which for a skill's files can be far longer than a card holds."""
    action, denied, consequence, lines = _skill_plan_parts(tool_name, data)
    return ConnectionCard(
        title=f"{action}?",
        note="\n".join((*lines, *((consequence,) if consequence else ()))),
        denied=denied,
    )


#: The tools whose card is a plan the tool wrote.
SKILL_PLAN_TOOLS: Final = frozenset(_SKILL_PLAN_CARDS)


def is_control_or_format(char: str) -> bool:
    return unicodedata.category(char) in {"Cc", "Cf"}


#: What draws nothing and is no control, format or space character: the rest of Unicode's
#: default-ignorable ones, and letters that are blank.
_BLANK: Final[re.Pattern[str]] = re.compile(
    "[\u034f\u115f\u1160\u17b4\u17b5\u180b-\u180f\u2065\u2800\u3164\ufe00-\ufe0f\uffa0"
    "\ufff0-\ufff8\U000e0000-\U000e0fff]"
)
#: A run of these is one space on a card's line.
_BREAKS: Final[re.Pattern[str]] = re.compile("[ \t\n\r\v\f\x85\u2028\u2029]+")
#: Asks for the emoji form of the symbol before it.
_EMOJI_FORM: Final = "\ufe0f"


def _hidden(text: str, at: int) -> bool:
    """Whether nobody would see the character at `at`, or would take it for a plain space."""
    char = text[at]
    if char == _EMOJI_FORM and at and unicodedata.category(text[at - 1])[0] == "S":
        return _hidden(text, at - 1)
    return (
        is_control_or_format(char)
        or (char != " " and unicodedata.category(char)[0] == "Z")
        or _BLANK.match(char) is not None
    )


def _plain(text: str) -> str:
    """`text` without the characters nobody would see (such as a direction override)."""
    return "".join(ch for at, ch in enumerate(text) if not _hidden(text, at))


def is_plain(text: str) -> bool:
    """Whether every character of `text` can be seen, or is a plain space."""
    return _plain(text) == text


def _one_line(value: object, *, limit: int | None = None) -> str:
    """A model-supplied field as one plain line, so it can't start a line of the card.

    Every kind of whitespace, including each line break, becomes one space.
    """
    text = _plain(" ".join(str(value).split()))
    return text if limit is None else _short(text, limit=limit)


def _clip_middle(text: str, limit: int) -> str:
    """`text` cut to `limit` characters in the middle, so its start and its end both show."""
    if len(text) <= limit:
        return text
    head = (limit - 1) // 3
    return f"{text[:head]}…{text[len(text) - (limit - 1 - head) :]}"


def _preview(text: str) -> str:
    """The first `_SEND_PREVIEW` characters of one line, saying how much is left."""
    if len(text) <= _SEND_PREVIEW:
        return text
    return f"{text[:_SEND_PREVIEW]}… (+{len(text) - _SEND_PREVIEW} more characters, see Details)"


#: Scalar locator fields safe to preview on a generic card face when a tool
#: call carries no `title` or `name`. Arbitrary inputs (such as `body`, `sql`,
#: `api_key` or `authorization`) stay behind Details.
_GENERIC_PREVIEW_KEYS: Final[tuple[str, ...]] = (
    "ref",
    "path",
    "file",
    "filename",
    "channel",
    "target",
    "repo",
    "repository",
    "project",
    "slug",
)


def _generic_preview_line(tool_input: Mapping[str, object]) -> str | None:
    """One safe locator line for a generic card without `title`/`name`, or None."""
    by_lower = {key.lower(): (key, value) for key, value in tool_input.items()}
    for wanted in _GENERIC_PREVIEW_KEYS:
        found = by_lower.get(wanted)
        if found is None:
            continue
        key, value = found
        if (
            value is None
            or not isinstance(value, str | int | float | bool)
            or (isinstance(value, str) and not value.strip())
            or (isinstance(value, str) and value.lstrip().startswith(("{", "[")))
            or (isinstance(value, str) and "://" in value)
        ):
            continue
        return f"{key.replace('_', ' ').capitalize()}: {_one_line(value, limit=80)}"
    return None


def _generic_details(tool_input: dict[str, object]) -> tuple[str, ...]:
    lines: list[str] = []
    for key, value in tool_input.items():
        lower = key.lower()
        if (
            lower in {"origin_context_id", "server", "tool", "content_hash"}
            or lower == "id"
            or lower.endswith("_id")
            or any(word in lower for word in ("token", "secret", "password"))
            or value is None
            or not isinstance(value, str | int | float | bool)
            or (isinstance(value, str) and value.lstrip().startswith(("{", "[")))
            or (isinstance(value, str) and "://" in value and len(value) > 60)
        ):
            continue
        value_text = _short(str(value).replace("\n", " "))
        lines.append(f"{key.replace('_', ' ').capitalize()}: {value_text}")
        if len(lines) == 4:
            break
    return tuple(lines)


def _recipients(value: object) -> str:
    if not isinstance(value, list):
        return _one_line(value or "recipients")
    names: list[str] = []
    for item in cast(list[object], value):
        if isinstance(item, dict):
            entry = cast(dict[str, object], item)
            names.append(str(entry.get("label") or entry.get("name") or "recipient"))
        else:
            names.append(str(item))
    return ", ".join(_one_line(name) for name in names)


_WRITE_VERBS: Final[dict[str | None, str]] = {
    "upload": "Upload or replace a file",
    "workbook": "Change an Excel workbook",
    "onenote_create": "Add a OneNote page",
    "onenote_update": "Change a OneNote page",
    None: "Change something",
}


def _microsoft_write_action(method: str, path: str) -> str:
    """What a `microsoft_write` does, in words, as the tool itself classifies the call."""
    return f"{_WRITE_VERBS[write_kind(method.upper(), path)]} in your Microsoft 365"


def _write_body_text(body: object) -> str:
    """A `microsoft_write` body as text: a text body as is, JSON in its compact form."""
    if body is None:
        return ""
    if isinstance(body, str):
        return body
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False, default=str)


def write_body_size(body: object) -> tuple[int, int]:
    """How many characters, and UTF-8 bytes, of `microsoft_write` body the card has to show."""
    text = _write_body_text(body)
    return len(text), len(text.encode())


def _shown_write_body(text: str) -> str:
    """The part of a `microsoft_write` body the card shows: all of it, up to the tool's limits."""
    shown = text[:WRITE_BODY_LIMIT].encode()[:WRITE_BODY_BYTES]
    return shown.decode(errors="ignore")


def _microsoft_write_card(data: dict[str, object]) -> tuple[str, str, tuple[str, ...]]:
    """The action, always-visible text and Details of one `microsoft_write` approval."""
    method = _one_line(data.get("method")).upper()
    decoded = unquote(str(data.get("path") or ""))
    decoded = decoded.removeprefix("/v1.0") if decoded.lower().startswith("/v1.0/") else decoded
    path = _one_line(decoded)
    handle = _one_line(data.get("file_handle")) if data.get("file_handle") else None
    text = _write_body_text(data.get("body"))
    shown_text = _shown_write_body(text)
    lines = [line for line in map(_plain, shown_text.splitlines()) if line.strip()]
    facts = (
        f"Method: {method}",
        # The end of a path says what is changed, so a long one loses its middle.
        f"Path: {_clip_middle(path, _WRITE_PATH_PREVIEW)}",
        *((f"File handle: {_short(handle)}",) if handle else ()),
    )
    if lines:
        shown = (f"Content: {_preview(_one_line(' '.join(lines)))}",)
    else:
        # An upload's bytes are staged, not in the call; its file handle stands for them.
        shown = () if handle else ("Content: (none)",)
    cut = len(text) - len(shown_text)
    details = (
        f"Method: {method}",
        f"Path: {_clip_middle(path, WRITE_PATH_LIMIT)}",
        *((f"File handle: {_short(handle, limit=WRITE_PATH_LIMIT)}",) if handle else ()),
        *(("Content:", *lines) if lines else ()),
        *((f"… (+{cut} more characters not shown)",) if cut > 0 else ()),
    )
    consequence = "\n".join(("It acts as you in Microsoft 365.", *facts, *shown))
    return _microsoft_write_action(method, decoded), consequence, details


_LEAD_SELECTIONS = (
    ("company_id", "Company"),
    ("contact_id", "Contact"),
    ("deal_id", "Deal"),
    ("discord_message_id", "Starter message"),
)
_LEAD_CONFIRMATIONS = (
    ("separate_opportunity_confirmed", "Separate opportunity"),
    ("discord_post_absence_confirmed", "Starter post absent"),
)


#: Where a watch's reports go, as its approval card says it.
_WATCH_DELIVERY: Final[dict[str, str]] = {
    "thread": "this thread",
    "dm": "your DM",
    "new_thread": "a new public thread each time",
}

#: The same places on an edit card, which may be shown outside the watch's thread.
_WATCH_EDIT_DELIVERY: Final[dict[str, str]] = {
    **_WATCH_DELIVERY,
    "thread": "its own thread",
}

#: What an edit card names each changed field, in the order it shows them.
_WATCH_EDIT_FIELDS: Final[tuple[tuple[str, str], ...]] = (
    ("instructions", "Instructions"),
    ("arguments", "Checks"),
    ("projection", "Looks at"),
    ("rule", "Reports when"),
    ("key", "Compares by"),
    ("evidence", "Shows"),
    ("interval", "Checks every (seconds)"),
    ("lasts", "Lasts"),
    ("max_turns_per_day", "Reports a day at most"),
)


def _watch_lasts(data: dict[str, object]) -> str | None:
    """How long a watch on this card runs; None when the call leaves it as it is."""
    if data.get("permanent") is True:
        return "permanent"
    days = data.get("lifetime_days")
    if days is None:
        return None
    return f"{_one_line(days, limit=12)} days"


def _watch_value(value: object) -> str:
    if value is None or value in ("", [], {}):
        return "none"
    if isinstance(value, dict | list):
        value = json.dumps(value, separators=(",", ":"), sort_keys=True)
    return _one_line(value, limit=60)


def _watch_edit_lines(data: dict[str, object]) -> tuple[str, ...]:
    """Where the watch reports, then each change as old → new.

    The old values come from the call, and `update_watch` refuses unless they
    are exactly what is stored, so the card never shows a made-up "before".
    """
    raw = data.get("before")
    before = cast("dict[str, object]", raw) if isinstance(raw, dict) else {}
    old = str(before.get("delivery") or "thread")
    new = str(data.get("delivery") or old)

    def place(value: str) -> str:
        return _WATCH_EDIT_DELIVERY.get(value, _one_line(value, limit=40))

    reports_to = place(new) if new == old else f"{place(old)} → {place(new)}"
    after = {**data, "lasts": _watch_lasts(data)}
    return (
        f"Reports to: {reports_to}",
        *(
            f"{label}: {_watch_value(before.get(field))} → {_watch_value(after[field])}"
            for field, label in _WATCH_EDIT_FIELDS
            if after.get(field) is not None
        ),
    )


_SETTING_PLACES: Final[Mapping[str, str]] = MappingProxyType(
    {
        "workspace": "all channels",
        "agent": "this agent",
        "channel": "this channel",
        "thread": "this thread",
    }
)


def _setting_line(data: Mapping[str, object]) -> str | None:
    """`change_setting` in the words of the panel: "Approvals: Allow writes for this thread".

    None for a key, tier or value the tool would refuse, which gets the generic card."""
    spec = FEATURES.get(cast("Any", data.get("key")))
    tier, value = data.get("tier"), data.get("value")
    if spec is None or tier not in _SETTING_PLACES or tier not in spec.tiers:
        return None
    if value != DEFAULT and value not in spec.values:
        return None
    text = "the default" if value == DEFAULT else spec.label(str(value))
    lock = ", locked" if data.get("locked") is True else ""
    return f"{spec.name}: {text}{lock} for {_SETTING_PLACES[str(tier)]}"


def prompt_for_tool_call(
    call: ToolCall,
    *,
    requester_platform_user_id: str,
    now: datetime,
    timeout: timedelta = CONFIRMATION_TIMEOUT,
    trusted_servers: frozenset[str] = frozenset({DAIMON_SERVER_NAME}),
    server_skill_update: ServerSkillUpdateCard | None = None,
    connection_card: ConnectionCard | None = None,
    page_publish: PagePublishDecision | None = None,
) -> ConfirmationPrompt:
    """The card for one gated write, with short product-facing details.

    `server_skill_update` is what `approve_server_skill_update` shows, read from the
    mirror; without it that call gets the generic card. `connection_card` is the same for
    `CONNECTION_CARD_TOOLS`, which get no card at all without it."""
    own_server = call.server_name in trusted_servers
    publishing = call.tool_name in PUBLISH_TOOLS and own_server
    data = call.input
    # `publish` shows the card of the older tool its `what` stands for.
    kind = PUBLISHED_PARTS.get(str(data.get("what"))) if call.tool_name == "publish" else None
    tool_name = kind or call.tool_name
    name = str(data.get("name") or "")
    slug = str(data.get("slug") or "")
    title_value = str(data.get("title") or "")
    notebook = f'notebook "{slug}"' if slug else "notebook"
    title: str
    action: str
    denied_action: str
    consequence: str | None = None
    detail_lines: tuple[str, ...]
    if call.tool_name == "artifact_publish" and own_server and page_publish is not None:
        from daimon.core.tool_titles import DAIMON_TOOL_TITLES

        page_name = _one_line(page_publish.title, limit=80)
        audience = _one_line(page_publish.audience)
        return ConfirmationPrompt(
            title=f"{DAIMON_TOOL_TITLES['artifact_publish']}?",
            action="Publish page",
            denied_action="Page not published",
            consequence=f"Page: {page_name}\nWho can open it: {audience}",
            detail_lines=(f"Page: {page_name}", f"Who can open it: {audience}"),
            requester_platform_user_id=requester_platform_user_id,
            expires_at=now + timeout,
            lasting_public_link=page_publish.beyond_team,
        )
    if call.tool_name == "request_selfhosted_models" and own_server:
        reference = ConfigurationReference.model_validate(
            {
                "operation": "selfhosted_models",
                "selfhosted_models": data.get("models"),
                "expected_revision": data.get("expected_revision"),
                "preview_digest": data.get("preview_digest"),
            }
        )
        return ConfirmationPrompt(
            title="Change the self-hosted models?",
            requester_platform_user_id=requester_platform_user_id,
            expires_at=now + timeout,
            admin=True,
            configuration=reference,
        )
    if call.tool_name == "request_channel_pin" and own_server:
        reference = ConfigurationReference.model_validate(
            {
                "operation": "channel_pin",
                "model": data.get("model"),
                "expected_revision": data.get("expected_revision"),
                "preview_digest": data.get("preview_digest"),
            }
        )
        return ConfirmationPrompt(
            title="Pin this channel to a model?",
            requester_platform_user_id=requester_platform_user_id,
            expires_at=now + timeout,
            admin=True,
            configuration=reference,
        )
    if call.tool_name == "request_channel_pin_clear" and own_server:
        reference = ConfigurationReference.model_validate(
            {
                "operation": "channel_pin_clear",
                "expected_revision": data.get("expected_revision"),
                "preview_digest": data.get("preview_digest"),
            }
        )
        return ConfirmationPrompt(
            title="Clear this channel's provider pin?",
            requester_platform_user_id=requester_platform_user_id,
            expires_at=now + timeout,
            admin=True,
            configuration=reference,
        )
    if call.tool_name == "request_agent_backend_switch" and own_server:
        return _backend_switch_prompt(data, requester_platform_user_id, now + timeout)
    if call.tool_name == "set_thread_model" and own_server:
        return _thread_move_prompt(data, requester_platform_user_id, now + timeout)
    if call.tool_name == "approve_reach" and own_server:
        return _reach_prompt(data, requester_platform_user_id, now + timeout)
    if tool_name == "create_notebook_upload_url" and publishing:
        action = f"Publish {notebook}"
        title = f"{action}?"
        denied_action = f"{notebook[0].upper()}{notebook[1:]} not published"
        consequence = (
            "Anyone with the link can open and edit it."
            if data.get("editable")
            else "Anyone with the link can open it."
        )
        days = data.get("ttl_days") or data.get("keep_days") or 1
        detail_lines = (
            f"Notebook: {slug or 'New notebook'}",
            f"Link expires: {'Never' if data.get('permanent') else _in_days(days)}",
            f"Editable: {'Yes' if data.get('editable') else 'No'}",
        )
    elif tool_name == "create_attachment_upload_url" and publishing:
        action = f'Upload "{name}" to {notebook}'
        title = f"{action}?"
        denied_action = f'"{name}" not uploaded'
        consequence = "Anyone with the notebook's link can open this file."
        detail_lines = (f"File: {_short(name)}", f"Notebook: {_short(slug)}")
    elif tool_name == "publish_report" and publishing:
        action = f'Publish report "{title_value}"'
        title = f"{action}?"
        denied_action = f'Report "{title_value}" not published'
        recipients = _recipients(data.get("recipients"))
        consequence = f"Shared with {recipients}. Anyone with the link can open it."
        cap = data.get("cap_usd")
        detail_lines = (
            f"Report: {_short(title_value)}",
            f"Shared with: {_short(recipients)}",
            f"Spending cap: ${cap}" if cap is not None else "Spending cap: Not set",
        )
    elif call.tool_name == "delete_post" and own_server:
        action = "Delete a post"
        title = "Delete this post?"
        denied_action = "Post not deleted"
        # The card is drawn before the post is looked up, so it says the most that goes.
        consequence = "\n".join(
            (
                "It can't be brought back.",
                "If it is part of an answer or a thread, the agent's other messages there "
                "can go too.",
            )
        )
        detail_lines = (f"Post: {_short(_one_line(data.get('message') or ''))}",)
    elif call.tool_name == "microsoft_send" and own_server:
        invite = data.get("action") == "create_event"
        # Each field is one line: a newline in one must not fake a line of the card.
        subject = _one_line(data.get("subject") or "")
        noun = "invite" if invite else "email"
        action = f'Send {noun} "{_short(subject, limit=100)}"'
        title = f"{action}?"
        denied_action = f"{noun.capitalize()} not sent"
        # Who and what is shown outside Details: the person approves exactly
        # that. The body is previewed there and given in full behind Details.
        body = str(data.get("body") or "")
        preview = _preview(_one_line(body))
        location = _one_line(data.get("location") or "")
        zone = _one_line(data.get("time_zone") or "UTC")
        heading = (
            f"To: {_recipients(data.get('to'))}",
            *(
                (f"{'Optional' if invite else 'Cc'}: {_recipients(data.get('cc'))}",)
                if data.get("cc")
                else ()
            ),
            f"Subject: {subject}",
            *(
                (f"When: {_one_line(data.get('start'))} to {_one_line(data.get('end'))} ({zone})",)
                if invite
                else ()
            ),
            *((f"Where: {location}",) if invite and location else ()),
        )
        lines = [line for line in map(_plain, body[:SEND_BODY_LIMIT].splitlines()) if line.strip()]
        detail_lines = (*heading, "Message:" if lines else "Message: (empty)", *lines)
        consequence = "\n".join(
            (
                "It goes out from your Microsoft account.",
                *heading,
                f"Message: {preview or '(empty)'}",
            )
        )
    elif call.tool_name == "lead_intake_resolve" and own_server:
        resolution = data.get("resolution")
        fields = cast("dict[str, object]", resolution) if isinstance(resolution, dict) else {}
        action = "Resolve lead"
        title = "Confirm lead resolution?"
        denied_action = "Lead resolution not applied"
        consequence = "Use these selections and resume intake. No email is sent."
        # The exact selections stay on the card; evidence stays behind Details.
        visible = (
            f"Intake: {data.get('intake_id')}",
            *(
                f"{label}: {fields[key]}"
                for key, label in _LEAD_SELECTIONS
                if fields.get(key) is not None
            ),
            *(
                f"{label}: {'yes' if fields.get(key) else 'no'}"
                for key, label in _LEAD_CONFIRMATIONS
            ),
        )
        return ConfirmationPrompt(
            title=title,
            consequence=consequence,
            action=action,
            denied_action=denied_action,
            detail_lines=(),
            visible_lines=tuple(str(line) for line in visible),
            lead_intake_id=str(data.get("intake_id") or ""),
            requester_platform_user_id=requester_platform_user_id,
            expires_at=now + timeout,
        )
    elif call.tool_name == "microsoft_write" and own_server:
        action, consequence, detail_lines = _microsoft_write_card(data)
        title = f"{action}?"
        denied_action = "Microsoft 365 not changed"

    elif call.tool_name == "start_long_job" and own_server:
        action = "Start long job"
        title = "Run this command in an isolated worker?"
        denied_action = "Long job not started"
        consequence = (
            "The worker runs unattended and bills your account "
            "until it finishes or reaches its limits."
        )
        detail_lines = (
            f"Title: {data.get('title', '')}",
            f"Deadline (minutes): {data.get('deadline_minutes') or 'configured default'}",
            f"Dollar cap: {data.get('max_usd') or 'configured default'}",
            f"Exact command:\n{data.get('command', '')}",
        )
    elif call.tool_name == "add_skill" and own_server:
        agent = str(data.get("agent_name") or data.get("agent") or "agent")
        if not name:
            source = str(data.get("path") or data.get("attachment_url") or "")
            name = source.rstrip("/").rsplit("/", 1)[-1].removesuffix(".md") or "skill"
            skill_md = data.get("skill_md")
            if name == "skill" and isinstance(skill_md, str):
                match = re.search(r"(?m)^name:\s*['\"]?([^'\"\n]+)", skill_md)
                if match:
                    name = match.group(1).strip()
        action = f'Add skill "{name}" to {agent}'
        title = f"{action}?"
        denied_action = f'Skill "{name}" not added'
        consequence = f"This changes {agent} for everyone who uses it."
        source_label = (
            "attached file"
            if data.get("attachment_url")
            else "GitHub repo"
            if data.get("repo_url")
            else "pasted text"
        )
        detail_lines = (
            f"Skill: {_short(name)}",
            f"Agent: {_short(agent)}",
            f"Source: {source_label}",
        )
    elif call.tool_name in _SKILL_PLAN_CARDS and own_server:
        skill_card = skill_plan_card(call.tool_name, data)
        title, denied_action = skill_card.title, skill_card.denied
        action = title.removesuffix("?")
        consequence, detail_lines = skill_card.note, (skill_card.note,)
    elif (
        call.tool_name == "approve_server_skill_update"
        and own_server
        and server_skill_update is not None
    ):
        skill = _one_line(server_skill_update.name, limit=64)
        action = f'Approve update to skill "{skill}"'
        title = f"{action}?"
        denied_action = f'Skill "{skill}" not updated'
        lines = _update_lines(server_skill_update)
        consequence = "\n".join(
            ("Its files and allowed tools change for every agent that uses it.", *lines)
        )
        detail_lines = (f"Skill: {skill}", *lines)
    elif call.tool_name in CONNECTION_CARD_TOOLS and own_server:
        if connection_card is None:
            raise ValueError("a card about connections needs what Daimon knows of them")
        title, denied_action = connection_card.title, connection_card.denied
        action = title.removesuffix("?")
        consequence, detail_lines = connection_card.note, (connection_card.note,)
        if connection_card.values:
            sent = cast("Mapping[str, object]", data.get("arguments") or {})
            consequence = "\n".join((connection_card.note, *_change_lines(sent)))
            detail_lines = (
                connection_card.note,
                f"Tool: {_inert(exact_json(data.get('tool')))}",
                f"Values: {_inert(exact_json(sent))}",
            )
    elif call.tool_name == "create_watch" and own_server:
        action = "Create watch"
        title = "Create this watch?"
        denied_action = "Watch not created"
        delivery = data.get("delivery") or "thread"
        # Always the first line, whatever order the fields came in.
        reports_to = _WATCH_DELIVERY.get(str(delivery), _one_line(delivery, limit=40))
        shown = {"delivery", "permanent", "lifetime_days", "max_turns_per_day"}
        rest = {key: value for key, value in data.items() if key not in shown}
        daily = data.get("max_turns_per_day")
        detail_lines = (
            f"Reports to: {reports_to}",
            f"Lasts: {_watch_lasts(data) or '7 days'}",
            *(() if daily is None else (f"Reports a day at most: {_one_line(daily, limit=12)}",)),
            *_generic_details(rest),
        )
    elif call.tool_name == "change_setting" and own_server and (line := _setting_line(data)):
        action = "Change setting"
        title = "Change this setting?"
        denied_action = "Setting not changed"
        consequence = line
        detail_lines = (line,)
    elif call.tool_name == "update_watch" and own_server:
        action = "Change watch"
        title = "Change this watch?"
        denied_action = "Watch not changed"
        consequence = "Reports queued before the change are dropped."
        detail_lines = _watch_edit_lines(data)
    else:
        verb = _one_line(call.tool_name.replace("_", " ").capitalize(), limit=60)
        subject = _one_line(title_value or name, limit=50)
        subject_label = f' "{subject}"' if subject else ""
        server = (
            _one_line(call.server_name, limit=30) if call.server_name and not own_server else ""
        )
        where = f" on {server}" if server else ""
        action = f"{verb}{subject_label}{where}"
        title = f"{action}?"
        denied_action = f"{verb}{where} not completed"
        detail_lines = _generic_details(data)
        if not subject:
            consequence = _generic_preview_line(data)
    return ConfirmationPrompt(
        title=title,
        consequence=consequence,
        action=action,
        denied_action=denied_action,
        detail_lines=detail_lines,
        requester_platform_user_id=requester_platform_user_id,
        expires_at=now + timeout,
        fold_details=call.tool_name in CONNECTION_CARD_TOOLS and own_server,
        # Every publish: a slug-only notebook re-upload can land on an existing
        # permanent or editable notebook, which the call's own flags don't show.
        lasting_public_link=publishing,
        buttons=None if connection_card is None else connection_card.buttons,
    )


def reach_title(data: Mapping[str, object]) -> str:
    """An approve_reach card's question; raises on a plan approve_reach would refuse."""
    # The same validation approve_reach stores, so the card never understates it.
    plan = ReachPlan.from_args(data)
    return _one_line(card_title(plan, _one_line(str(data.get("where") or ""), limit=60)), limit=200)


def _backend_switch_prompt(
    data: Mapping[str, object], requester_platform_user_id: str, expires_at: datetime
) -> ConfirmationPrompt:
    """The card for moving an agent to another provider; everyone in the thread sees it."""
    from daimon.core.turn.notices import provider_name

    agent = _one_line(data.get("agent_name") or "the agent", limit=64)
    provider = provider_name(str(data.get("target_backend") or ""))
    scope = (
        f"{agent} answers everyone here, so this moves everyone to {provider}."
        if data.get("for_everyone") is True
        else f"New conversations with {agent} use {provider}, and each person's own "
        "conversation with it follows on their next message."
    )
    return ConfirmationPrompt(
        title=f"Move {agent} to {provider}?",
        consequence=f"{scope} {provider} receives those conversations and the connector data "
        "they use.",
        action=f"Move {agent} to {provider}",
        denied_action=f"{agent} not moved",
        detail_lines=(f"Agent: {agent}", f"Provider: {provider}"),
        requester_platform_user_id=requester_platform_user_id,
        expires_at=expires_at,
    )


def _thread_move_prompt(
    data: Mapping[str, object], requester_platform_user_id: str, expires_at: datetime
) -> ConfirmationPrompt:
    """The card for moving one conversation to another provider's model."""
    from daimon.core.thread_model_switch import pick_value
    from daimon.core.turn.notices import provider_name

    value = pick_value(str(data.get("model") or ""))
    provider = provider_name(value.partition(":")[0] if ":" in value else None)
    return ConfirmationPrompt(
        title=f"Move this conversation to {provider}?",
        consequence=f"Its next replies use {provider}. {provider} receives this conversation "
        "and the connector data it uses.",
        action=f"Move to {provider}",
        denied_action="Conversation not moved",
        detail_lines=(f"Model: {_one_line(value, limit=64)}", f"Provider: {provider}"),
        requester_platform_user_id=requester_platform_user_id,
        expires_at=expires_at,
    )


def _reach_prompt(
    data: Mapping[str, object], requester_platform_user_id: str, expires_at: datetime
) -> ConfirmationPrompt:
    return ConfirmationPrompt(
        title=reach_title(data),
        denied_action="Nothing posted",
        requester_platform_user_id=requester_platform_user_id,
        expires_at=expires_at,
    )


def confirmed_tools_for_turn(deps: TurnDeps) -> frozenset[str]:
    """Daimon's tools this turn's session asks before, from already-injected selectors."""
    return (
        WATCH_CONFIRMED_TOOLS
        | frozenset(CARDED_TOOLS)
        | REACH_APPROVAL_TOOLS
        | DELETE_APPROVAL_TOOLS
        | frozenset(ROUTINE_APPROVABLE_TOOLS)
        | backend_switch_tools(enabled=deps.backend_selection_enabled)
        | microsoft_send_tools(enabled=deps.microsoft_send, tool_safety_on=deps.tool_safety.enabled)
    )


async def _card_skipped(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: str | None,
    platform: str,
    key: str,
) -> bool:
    """Whether the approval setting `key` is skip for this agent. A failed read keeps the card."""
    if agent_id is None:
        return False
    from daimon.core.features.snapshot import FeaturePlace, place_guardrail

    place = FeaturePlace.of(tenant_id, platform, None, agent_id=agent_id)
    found = await place_guardrail(sessions, None, place, key)
    return found.value == "skip"


async def watch_card_skipped(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: str | None,
    platform: str = "*",
) -> bool:
    """Whether `watch_approval` is skip for this agent. A failed read keeps the card."""
    return await _card_skipped(sessions, tenant_id, agent_id, platform, "watch_approval")


async def compute_card_skipped(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: str | None,
    platform: str = "*",
) -> bool:
    """Whether `compute_approval` is skip for this agent. A failed read keeps the card."""
    return await _card_skipped(sessions, tenant_id, agent_id, platform, "compute_approval")


async def confirmed_tools_for_tenant(
    deps: TurnDeps, tenant_id: uuid.UUID, agent_id: str | None = None
) -> frozenset[str]:
    """`confirmed_tools_for_turn` plus the tenant's own gates, less the watch tools the
    agent's `watch_approval` setting skips and the cloud computer tools its
    `compute_approval` setting skips. Long jobs and key rotation still ask."""
    from daimon.core.stores.lead_intake import confirmation_tools

    base = confirmed_tools_for_turn(deps)
    if await watch_card_skipped(deps.sessionmaker, tenant_id, agent_id):
        base -= WATCH_APPROVAL_TOOLS
    if await compute_card_skipped(deps.sessionmaker, tenant_id, agent_id):
        base -= COMPUTE_APPROVAL_TOOLS
    if not deps.public_url:
        return base
    return base | await confirmation_tools(deps.sessionmaker, tenant_id)


def stated_settings(
    thread_mode: ThreadMode | None,
    required_capabilities: tuple[Capability, ...] | None,
    effort: Effort | None = None,
    profile: str | None = None,
    hosts: HostRule | None = None,
) -> AgentSettings | None:
    """The settings a request states, or None to keep the agent's own."""
    from daimon.core.channel_backend import AgentSettings
    from mux.contracts.config import CapabilityRequirement

    if thread_mode is None and required_capabilities is None and effort is None and hosts is None:
        return None
    required = CapabilityRequirement(level="required")
    return AgentSettings(
        profile=profile,
        requires={cap: required for cap in required_capabilities or ()} or None,
        thread_mode=thread_mode,
        effort=effort,
        hosts=hosts,
    )


#: Plain words for a declared loss on a provider-switch card.
_DROP_WORDS: Mapping[str, str] = {
    "credentials": "its saved keys",
    "memory": "its memory",
    "sandbox": "its sandbox",
    "skills": "its skills",
    "mcp": "its connected tools",
    "tools": "its tools",
    "files": "its files",
    "repository": "its repository",
    "model_controls": "its fast mode and inference region",
    "fast_mode": "its fast mode",
    "inference_region": "its inference region",
    "effort_setting": "its effort setting",
    "installed_packages": "its installed packages",
    "network_rules": "its network rules",
    "workspace_files": "its sandbox files",
    "builtin_tool:web_fetch": "web fetch",
    "builtin_tool:web_search": "web search",
}


def drop_word(drop: str, names: Mapping[str, str] | None = None) -> str:
    """Plain words for one declared loss: 'web search', 'its linear connector'.

    `names` gives a skill's own name by id; a skill without one shows its id.
    """
    if drop.startswith("mcp_tool:"):
        _, server, tool = drop.split(":", 2)
        return f"the {tool} tool of {server}"
    if drop.startswith("mcp_server:"):
        return f"its {drop.removeprefix('mcp_server:')} connector"
    if drop.startswith("skill:"):
        skill = drop.removeprefix("skill:")
        return f"its {(names or {}).get(skill, skill)} skill"
    return _DROP_WORDS.get(drop, drop.replace("_", " "))


def loss_word(drop: str, names: Mapping[str, str] | None = None) -> str:
    """A declared loss in a list of what stops working: 'memory', 'pricing skill'."""
    return drop_word(drop, names).removeprefix("its ")


def agent_loss_word(drop: str) -> str:
    """A loss as the agent reads it: a model setting in plain words, anything else by its id."""
    return loss_word(drop) if drop in MODEL_SETTING_DROPS else drop


def drop_words(drops: Sequence[str], names: Mapping[str, str] | None = None) -> str:
    """'its saved keys, its memory and its sandbox': saved keys first, as the costliest."""
    ordered = sorted(drops, key=lambda item: (item != "credentials", item))
    words = [drop_word(d, names) for d in ordered]
    return words[0] if len(words) == 1 else ", ".join(words[:-1]) + " and " + words[-1]


def settings_line(settings: Mapping[str, object]) -> str:
    """Plain words for the agent's stated settings on a card."""
    parts: list[str] = []
    if settings.get("thread_mode") == "shared":
        parts.append("shares threads where the channel allows it")
    elif settings.get("thread_mode") == "per_caller":
        parts.append("one thread per person")
    requires = settings.get("requires")
    if isinstance(requires, Mapping) and requires:
        names = cast(Mapping[str, object], requires)
        parts.append("requires " + ", ".join(sorted(names)))
    if settings.get("effort"):
        parts.append(f"{settings['effort']} effort")
    if settings.get("hosts"):
        parts.append(hosts_words(HostRule.model_validate(settings["hosts"])))
    if settings.get("profile"):
        parts.append(f"profile {settings['profile']}")
    return "; ".join(parts) or "the model provider's defaults"


class CardRefusal(ValueError):
    """A card refused for a reason worded for the person; its text is shown as is."""


#: A settings card whose confirm doesn't match its preview: something changed since,
#: or the confirm carries other settings than the preview did (a digest from reading
#: the current limits, say). Retryable, worded for the person and the model alike.
STALE_SETTING_TEXT: Final[str] = (
    "This doesn't match its preview. Preview these exact settings again, then confirm. "
    "Nothing changed."
)


class StalePreview(CardRefusal):
    """A card whose preview went stale: retryable by previewing again (J5)."""


def backend_switch_callbacks(
    service: AgentBackendService,
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    current_platform_admin: Callable[[str], Awaitable[bool]],
    pin_channel: ChannelRef | None = None,
) -> tuple[
    Callable[[ConfirmationPrompt], Awaitable[ConfirmationPrompt]],
    Callable[[ConfirmationPrompt, str], Awaitable[str | None]],
]:
    """Bind the admin settings cards (allowed providers, channel pins) to trusted current
    identity and preview facts. A model switch needs no card: it applies like any change.
    """
    from daimon.core.authz import build_subject
    from daimon.core.stores.accounts import get_account_with_tenant

    async def verified_configuration(
        prompt: ConfirmationPrompt, clicker: str
    ) -> tuple[str, tuple[str, ...]]:
        from daimon.core.channel_backend import AgentBackendRefused, BackendActor

        reference = prompt.configuration
        if not prompt.admin or reference is None or clicker != prompt.requester_platform_user_id:
            raise ValueError("This confirmation is unavailable. Preview again.")
        async with sessionmaker() as session:
            identity = await get_account_with_tenant(session, account_id=account_id)
        if (
            identity is None
            or identity.tenant_id != tenant_id
            or identity.platform_user_id != clicker
        ):
            raise ValueError("This confirmation is unavailable. Preview again.")
        subject = build_subject(
            is_admin=await current_platform_admin(clicker),
            platform_user_id=clicker,
        )
        if not subject.is_admin:
            raise ValueError("This change needs a current workspace admin.")
        actor = BackendActor(tenant_id=tenant_id, account_id=account_id, subject=subject)
        try:
            if reference.operation == "channel_pin":
                # Only the chat this card is posted in: the reference names no channel.
                if pin_channel is None or pin_channel.tenant_id != str(tenant_id):
                    raise ValueError("This confirmation is unavailable. Preview again.")
                from daimon.core.channel_changes import ChannelChangeRefused
                from daimon.core.channel_settings import preview_provider_pin

                assert reference.model is not None
                if not service.enabled:
                    raise ValueError(configuration_refusal("feature_disabled"))
                offer = await service.model_offer(tenant_id)
                try:
                    async with sessionmaker() as session:
                        shown = await preview_provider_pin(
                            session,
                            tenant_id=tenant_id,
                            platform=pin_channel.platform,
                            channel_id=pin_channel.channel_id,
                            value=reference.model,
                            offer=offer,
                        )
                except ChannelChangeRefused as exc:
                    raise ValueError(str(exc)) from exc
                if (
                    shown.expected_local or 0
                ) != reference.expected_revision or shown.digest != reference.preview_digest:
                    raise StalePreview(STALE_SETTING_TEXT)
                action = "Pin this channel to a model"
                details = (f"Every agent answers here on {shown.named} until the pin is cleared.",)
            elif reference.operation == "channel_pin_clear":
                # Only the chat this card is posted in: the reference names no channel.
                if pin_channel is None or pin_channel.tenant_id != str(tenant_id):
                    raise ValueError("This confirmation is unavailable. Preview again.")
                from daimon.core.agent_configuration import channel_pin_digest
                from daimon.core.channel_backend import current_backend
                from daimon.core.stores import mux_state
                from daimon.core.turn.notices import provider_name

                async with sessionmaker() as session:
                    pin = await current_backend(session, pin_channel)
                    origin = (
                        await mux_state.config_origin(session, pin_channel, pin.local)
                        if pin is not None
                        else None
                    )
                if (
                    pin is None
                    or origin != "channel"
                    or pin.local != reference.expected_revision
                    or channel_pin_digest(pin) != reference.preview_digest
                ):
                    raise StalePreview(STALE_SETTING_TEXT)
                model = f" ({pin.model})" if pin.model else ""
                action = "Clear this channel's provider pin"
                details = (
                    f"This channel pins {provider_name(pin.backend)}{model}.",
                    "After clearing, each agent answers here on its own provider. "
                    "Existing threads keep their model.",
                )
            else:
                models = reference.selfhosted_models
                assert models is not None
                policy = await service.tenant_policy(tenant_id)
                if (
                    policy.revision != reference.expected_revision
                    or selfhosted_models_digest(policy, models) != reference.preview_digest
                ):
                    raise StalePreview(STALE_SETTING_TEXT)
                await service.set_selfhosted_models(
                    tenant_id,
                    None if models == "all" else models,
                    policy.revision,
                    actor,
                    dry_run=True,
                )
                action = "Change the self-hosted models"
                details = (selfhosted_models_line(models), "Applies to your whole team.")
        except AgentBackendRefused as exc:
            if exc.reason in ("stale_preview", "stale_revision"):
                raise StalePreview(STALE_SETTING_TEXT) from exc
            # Any other refusal keeps its own reason: previewing again won't help.
            raise ValueError(configuration_refusal(exc.reason)) from exc
        async with sessionmaker() as session:
            current = await get_account_with_tenant(session, account_id=account_id)
        if current != identity:
            raise ValueError("This permission changed. Preview and confirm again.")
        return action, details

    async def prepare(prompt: ConfirmationPrompt) -> ConfirmationPrompt:
        if prompt.configuration is not None:
            action, details = await verified_configuration(
                prompt, prompt.requester_platform_user_id
            )
            return prompt.model_copy(
                update={
                    "title": action + "?",
                    "action": action,
                    "denied_action": "Settings unchanged",
                    "detail_lines": details,
                    "consequence": "\n".join(details),
                }
            )
        raise ValueError("This confirmation is unavailable. Preview again.")

    async def check(prompt: ConfirmationPrompt, clicker: str) -> str | None:
        try:
            if prompt.configuration is not None:
                await verified_configuration(prompt, clicker)
            else:
                raise ValueError("This confirmation is unavailable.")
        except CardRefusal as exc:
            return str(exc)
        except ValueError:
            return "This preview or your permission changed. Preview and confirm again."
        return None

    return prepare, check


class PendingConfirmations:
    """Token → future map between a posted card and its click. No I/O."""

    def __init__(self) -> None:
        self._pending: dict[str, asyncio.Future[ConfirmationAnswer]] = {}

    def open(self) -> tuple[str, asyncio.Future[ConfirmationAnswer]]:
        token = secrets.token_urlsafe(12)
        future: asyncio.Future[ConfirmationAnswer] = asyncio.get_running_loop().create_future()
        self._pending[token] = future
        return token, future

    def resolve(self, token: str, answer: ConfirmationAnswer) -> bool:
        """Settle `token`. False when it is unknown or already answered."""
        future = self._pending.pop(token, None)
        if future is None or future.done():
            return False
        future.set_result(answer)
        return True

    def discard(self, token: str) -> None:
        self._pending.pop(token, None)

    async def wait(
        self, token: str, future: asyncio.Future[ConfirmationAnswer], *, timeout_s: float
    ) -> ConfirmationAnswer:
        """Wait for the click; `expired` on timeout. Always forgets `token`."""
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout=timeout_s)
        except TimeoutError:
            return "expired"
        finally:
            self.discard(token)
