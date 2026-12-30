"""Sentry observability helpers for daimon-core.

Functional-core / imperative-shell split:
  - Pure:  _scrub_event (before_send callback)
  - Shell: init_sentry (the single I/O escape — calls sentry_sdk.init)

Do NOT call sentry_sdk.init at module import time (architecture rule 3).
Adapters call init_sentry once at their entrypoint (Plan 02).

What the scrubber does to every error and transaction event: no frame
locals, breadcrumbs, user, cookies, request bodies or environ; request URLs
reduced to scheme/host/path, capability tokens in paths replaced, and every
query value redacted; credential headers redacted and other header values
text-scrubbed; and secrets in free text (exception values, messages, tags,
contexts, spans) redacted by name or by shape, in time linear in the text.

Known limitations, so error text at credential boundaries should still
prefer fixed messages over provider bodies:

- Path tokens are found by route (`_CAPABILITY_PATHS`) and by shape (long
  mixed-case segments, dot-joined signed tokens); a new token route that is
  neither listed nor credential-shaped (e.g. all-lowercase hex) is not.
- Free-text redaction is heuristic. It finds values after a secret-looking
  name (`*TOKEN*`, `*SECRET*`, `*PASSW*`, `*KEY`/`*KEYS`, `auth*` …) and a few
  known shapes (Slack, GitHub, `sk-`, JWT, Fernet, Discord webhook paths). A
  secret under an innocuous name ("value", "id") or in an unknown format is
  not recognised.
- OAuth `code`/`state` are redacted in query strings everywhere, but in free
  text only when the text looks like an OAuth exchange.
- It errs towards over-redaction: an unquoted value runs to the next
  whitespace, so trailing punctuation goes too, and a name like `--token-ttl`
  hides its value.
- Text over 64 KB is truncated; values over 4 KB are cut at 4 KB; at most 32
  embedded JSON/repr structures per string are parsed (the rest are still
  covered by the name/shape rules).
- Form-encoded text is URL-decoded one level, so a reported message can show
  decoded characters.
- If the scrubber itself fails, the event is replaced by exception types and
  "[redaction failed]".
"""

from __future__ import annotations

import ast
import bisect
import contextvars
import copy
import datetime as dt
import json
import logging
import math
import re
import sys
import traceback
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal, cast
from urllib.parse import unquote, urlsplit, urlunsplit

import regex
import sentry_sdk
import structlog
from daimon.core.content_free_logs import WITHHELD, diagnostic_value, is_marked
from daimon.core.release import current_release
from sentry_sdk.scrubber import DEFAULT_DENYLIST, EventScrubber

if TYPE_CHECKING:
    from sentry_sdk._types import Event, Hint
    from sentry_sdk.integrations import Integration
    from structlog.typing import EventDict, WrappedLogger

# Keys whose values must never leave the process in a Sentry event.
_APP_DENYLIST: list[str] = [
    "bot_token",
    "jwt",
    "api_key",
    "google_sa_json",
    "google_user_json",
]

# Keys whose values are message/body content — drop the entire field.
_BODY_FIELDS: frozenset[str] = frozenset({"data", "body", "content", "message_body"})

# Case-insensitive set of all secret-keyed patterns.
_SECRET_KEYS: frozenset[str] = frozenset(
    k.lower()
    for k in [
        *DEFAULT_DENYLIST,
        *_APP_DENYLIST,
    ]
)


# A name marks its value as secret wherever it appears as a key: a header, a
# JSON/dict field, a context entry or a `NAME=value` pair in free text. The
# rule is one function, so the structured and free-text paths agree.
_SECRET_NAME_EXACT: frozenset[str] = frozenset(
    {
        *_SECRET_KEYS,
        "k",
        "key",
        "sig",
        "signature",
        "token",
        "pwd",
        "proxy-authorization",
        "set-cookie",
        "x-api-key",
        "accountkey",
    }
)
_SECRET_NAME_STEMS = (
    r"token|secret|passw|pass[_-]?phrase|pwd|api[_-]?key|apikey|auth|cookie|session|signature|"
    r"credential|"
    r"private[_-]?key|verifier|bearer"
)
_SECRET_NAME_SUFFIXES = r"keys?|sig|dsn"
_SECRET_NAME_PATTERN = re.compile(rf"{_SECRET_NAME_STEMS}|(?:^|[_.-])(?:{_SECRET_NAME_SUFFIXES})$")
_TOKEN_COUNT_PREFIXES = r"input|output|prompt|completion|total|num|max|min|reasoning"
_TOKEN_COUNT_NAME = rf"(?:{_TOKEN_COUNT_PREFIXES}|cache(?:_[a-z]+)*)_tokens?"
# Names that contain a secret-looking word but carry counts, ids or labels.
_SECRET_NAME_ALLOW = re.compile(
    r"^(?:author|authors|authored|authority|author_id|key_name|key_names|idempotency_key)$"
    rf"|^{_TOKEN_COUNT_NAME}$"
    # Ids, counts and flags: `ma_session_id`, `sessions_deleted`,
    # `exempt_sessions`, `token_present`, `key_count`.
    r"|session_id$|^sessions_[a-z_]+$|^[a-z_]+_sessions$|_present$|_count$"
)
_APPROVAL_WEAK = frozenset({"auth", "session", "key", "sig", "dsn"})
_APPROVAL_STRONG = frozenset(
    stem
    for stem in _SECRET_NAME_STEMS.replace("[_-]?", "").split("|")
    if stem not in _APPROVAL_WEAK
) | {"signingkey", "accesskey", "oauthcode", "oauthstate"}
_APPROVAL_EXACT = frozenset(
    re.sub(r"[\W_]+", "", name) for name in _SECRET_NAME_EXACT if len(name) > 1
)
_APPROVAL_WORDS = frozenset(
    word
    for name in _APPROVAL_WEAK | _APPROVAL_EXACT
    for word in (name, name.removesuffix("s") + "s")
)
_APPROVAL_WORD_BOUNDARY = regex.compile(
    r"[^\p{L}\p{N}]+|(?<=[\p{Lowercase}\p{Nd}\p{Numeric_Type=Digit}])(?=\p{Uppercase})"
    r"|(?<=\p{Uppercase})(?=\p{Uppercase}\p{Lowercase})"
)
_APPROVAL_TOKEN_COUNTS = re.compile(
    rf"(?:{_TOKEN_COUNT_PREFIXES}|cache(?:[\W_]*(?:creation[\W_]*input|"
    r"(?:read|write)(?:[\W_]*input)?))?)[\W_]*tokens"
)
# OAuth's `code` and `state` are bearer material, but common words in prose, so
# they are secret only in a query string (handled there) or an OAuth context.
_OAUTH_NAMES: frozenset[str] = frozenset({"code", "state"})

_REDACTED = "[redacted]"
_TEXT_LIMIT = 64 * 1024
_LITERAL_EVAL_LIMIT = 8 * 1024
_MAX_STRUCTURE_ATTEMPTS = 32

_TOKEN_START = r"(?<![A-Za-z0-9_-])"

_FREE_TEXT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # pydantic echoes the rejected input: never keep it.
    (
        re.compile(r"""(input_value=)(?:'(?:[^'\\]|\\.){0,4096}'|"(?:[^"\\]|\\.){0,4096}"|\S+)"""),
        r"\1",
    ),
    # Authorization header in text: keep the scheme, drop the credential.
    (
        re.compile(r"(?i)(\bauthorization\s*[:=]\s*['\"]?[A-Za-z][A-Za-z0-9-]{0,20}\s+)\S+"),
        r"\1",
    ),
    (re.compile(r"(?i)(\b(?:bearer|basic)\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1"),
    # userinfo in a URL: scheme://user:SECRET@host
    (re.compile(r"(\b[a-zA-Z][a-zA-Z0-9+.-]{0,15}://[^\s:/@]{0,64}:)[^\s@/]{1,256}(?=@)"), r"\1"),
    # Provider token shapes: Slack, GitHub, Anthropic/OpenAI-style keys.
    # Each shape starts only where a run of token characters starts
    # (`_TOKEN_START`), so a long run is scanned once, not once per offset.
    (re.compile(_TOKEN_START + r"()xox[abposr]-[A-Za-z0-9-]{8,}"), r"\1"),
    (
        re.compile(_TOKEN_START + r"()(?:gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{16,})"),
        r"\1",
    ),
    (re.compile(_TOKEN_START + r"()sk-(?:ant-)?[A-Za-z0-9_-]{16,}"), r"\1"),
    (re.compile(_TOKEN_START + r"()xapp-\d-[A-Za-z0-9-]{8,}"), r"\1"),
    # JWTs (three base64url segments, the first a JSON header).
    (
        re.compile(_TOKEN_START + r"()eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}"),
        r"\1",
    ),
    # Discord webhook URLs carry their token in the path.
    (re.compile(r"(/api/webhooks/\d{5,25}/)[A-Za-z0-9_.-]+"), r"\1"),
    # Fernet tokens and keys.
    (re.compile(_TOKEN_START + r"()gAAAAA[A-Za-z0-9_-]{20,}={0,2}"), r"\1"),
    (re.compile(r"()\b[A-Za-z0-9_-]{43}=(?![A-Za-z0-9_-])"), r"\1"),
    # AWS access key ids (long-lived and temporary).
    (re.compile(_TOKEN_START + r"()(?:AKIA|ASIA)[0-9A-Z]{16}(?![0-9A-Za-z])"), r"\1"),
    # A long opaque run mixing upper case, lower case and digits (an unlabelled
    # base64 secret). Hex digests and git SHAs are single-case, so they stay.
    (
        re.compile(
            _TOKEN_START
            + r"()(?=[A-Za-z0-9+_-]*[a-z])(?=[A-Za-z0-9+_-]*[A-Z])(?=[A-Za-z0-9+_-]*\d)"
            r"[A-Za-z0-9+_-]{48,}={0,2}"
        ),
        r"\1",
    ),
)
# Any `name = value` / `name: value` / `name%3Dvalue`. The value sits in a
# lookahead so a non-secret pair never swallows the pair after it
# (`failed: SLACK_BOT_TOKEN=x`); the scan decides by name.
_NAME_VALUE = re.compile(
    r"(?<![A-Za-z0-9_.-])-{0,2}([A-Za-z_][A-Za-z0-9_.-]{0,63})(\s{0,4}(?:=|%3[Dd]|:)\s{0,4})"
)
# A command-line flag followed by its value as the next word: `--password x`.
_FLAG_VALUE = re.compile(r"(?<!\S)-{1,2}([A-Za-z][A-Za-z0-9_-]{0,63})(\s+)(?=[^\s-])")
_FLAG_NAME = re.compile(r"^-{1,2}([A-Za-z][A-Za-z0-9_.-]{0,63})$")
# Characters that start a request target inside free text (`GET /x?y`).
_TARGET_DELIMITER = re.compile(r"[\s\"'<(\[=,]")
# Characters that end a URL query inside free text.
_QUERY_END = re.compile(r"[\s#'\"<>]")
# Form-encoded separators: `%26` (&) and `%3D` (=), also double-encoded
# (`%2526`, `%253D`).
_FORM_ENCODED = re.compile(r"%(?:25)?(?:26|3[Dd])")
# Words that mark text as an OAuth exchange, where `code`/`state` are secrets.
_OAUTH_CONTEXT = re.compile(r"(?i)oauth|callback|authori[sz]e|redirect_uri|token exchange")
# A quoted key and the opening quote of its quoted value (JSON, dict repr).
# Optionally backslash-escaped (JSON inside a JSON string).
_QUOTED_KEY = re.compile(r"""(\\?["'])([^"'\\\n]{1,64})\1(\s{0,4}:\s{0,4})""")
_VALUE_LIMIT = 4096
_WHITESPACE = re.compile(r"\s")
# A quote preceded by an even number of backslashes (unescaped), and one
# preceded by an odd number (escaped, as in JSON inside a JSON string).
_UNESCAPED_QUOTE = re.compile(r"""(?<!\\)((?:\\\\)*)(["'])""")
_ESCAPED_QUOTE = re.compile(r"""(?<!\\)(?:\\\\)*\\(["'])""")


def is_secret_name(name: str, *, oauth: bool = False) -> bool:
    lowered = name.strip().lower()
    if oauth and lowered in _OAUTH_NAMES:
        return True
    if _SECRET_NAME_ALLOW.search(lowered):
        return False
    return lowered in _SECRET_NAME_EXACT or _SECRET_NAME_PATTERN.search(lowered) is not None


def is_approval_secret_name(name: str) -> bool:
    """Refuse secret material before preparing any part of an approval."""
    lowered = name.strip().lower()
    if lowered in _SECRET_NAME_EXACT:
        return True
    if _APPROVAL_TOKEN_COUNTS.fullmatch(lowered):
        return False
    words = [word.lower() for word in _APPROVAL_WORD_BOUNDARY.split(name) if word]
    compact = "".join(words)
    return (
        compact in _APPROVAL_EXACT
        or not _APPROVAL_WORDS.isdisjoint(words)
        or any(stem in compact for stem in _APPROVAL_STRONG)
    )


def _redact_value(value: object, *, oauth: bool = False, depth: int = 0) -> object:
    """Redact secrets inside any JSON-like value, by key at every depth."""
    if depth > 32:
        return _REDACTED
    if isinstance(value, dict):
        out: dict[object, object] = {}
        for key, item in cast("dict[object, object]", value).items():
            if isinstance(key, str) and is_secret_name(key, oauth=oauth):
                out[key] = _REDACTED
            else:
                out[key] = _redact_value(item, oauth=oauth, depth=depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        items: list[object] = []
        redact_next = False
        for item in cast("list[object]", value):
            if redact_next:
                items.append(_REDACTED)
                redact_next = False
                continue
            # argv lists (CalledProcessError): `--password`, then its value.
            flag = _FLAG_NAME.match(item) if isinstance(item, str) else None
            redact_next = flag is not None and is_secret_name(flag.group(1), oauth=oauth)
            items.append(_redact_value(item, oauth=oauth, depth=depth + 1))
        return tuple(items) if isinstance(value, tuple) else items
    if isinstance(value, str):
        return _redact_secret_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    # Anything else (bytes, objects) renders as its repr downstream; redact
    # that text now, at any depth.
    return _redact_secret_text(_safe_repr(value))


def _safe_repr(value: object) -> str:
    try:
        return repr(value)
    except Exception:
        return f"<{type(value).__name__}>"


def _matching_closers(text: str) -> dict[int, int]:
    """One linear pass: opener index -> index of its matching closer.

    Quotes delimit strings only inside a bracket, so an apostrophe in prose
    doesn't swallow the rest of the message.
    """
    pairs = {"}": "{", "]": "["}
    stack: list[int] = []
    matches: dict[int, int] = {}
    quote = ""
    i = 0
    while i < len(text):
        char = text[i]
        if quote:
            if char == "\\":
                i += 2
                continue
            if char == quote:
                quote = ""
        elif char in "{[":
            stack.append(i)
        elif char in "}]":
            if stack and text[stack[-1]] == pairs[char]:
                matches[stack.pop()] = i
            else:
                stack.clear()
        elif char in "\"'" and stack:
            quote = char
        i += 1
    return matches


def _parse_structure(fragment: str) -> object | None:
    try:
        return json.loads(fragment)
    except (ValueError, RecursionError):
        pass
    if len(fragment) > _LITERAL_EVAL_LIMIT:
        return None
    try:
        return ast.literal_eval(fragment)
    except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError):
        return None


def _redact_embedded_structures(text: str) -> str:
    """Parse JSON or a dict/list repr embedded in `text` and redact it by key."""
    matches = _matching_closers(text)
    if not matches:
        return text
    out: list[str] = []
    cursor = 0
    attempts = 0
    for start in sorted(matches):
        if start < cursor or attempts >= _MAX_STRUCTURE_ATTEMPTS:
            continue
        end = matches[start] + 1
        attempts += 1
        parsed = _parse_structure(text[start:end])
        if not isinstance(parsed, (dict, list, tuple)):
            continue
        redacted = _redact_value(cast("object", parsed))
        try:
            rendered = (
                json.dumps(redacted)
                if text[start + 1 : start + 2] != "'" and "'" not in text[start:end]
                else repr(redacted)
            )
        except (TypeError, ValueError):
            rendered = repr(redacted)
        out.append(text[cursor:start])
        out.append(rendered)
        cursor = end
    out.append(text[cursor:])
    return "".join(out)


class _ValueIndex:
    """Per-string lookups that make each value end O(log n).

    Built once per text, from regex scans and `_matching_closers`, so the
    cost of redacting stays linear however many secret names repeat.
    """

    def __init__(self, text: str) -> None:
        self._text = text
        self._whitespace = [m.start() for m in _WHITESPACE.finditer(text)]
        self._quotes: dict[str, list[int]] = {'"': [], "'": []}
        for match in _UNESCAPED_QUOTE.finditer(text):
            self._quotes[match.group(2)].append(match.start(2))
        self._escaped_quotes: dict[str, list[int]] = {'"': [], "'": []}
        for match in _ESCAPED_QUOTE.finditer(text):
            self._escaped_quotes[match.group(1)].append(match.start(1) - 1)
        self._closers: dict[int, int] | None = None

    @staticmethod
    def _next(positions: list[int], after: int) -> int | None:
        index = bisect.bisect_right(positions, after)
        return positions[index] if index < len(positions) else None

    def value_end(self, start: int) -> int:
        """End of the value that starts at `start`, erring towards redacting more.

        A quoted value runs to its matching unescaped quote (an escaped `\\"`
        opener to the matching `\\"`); a bracketed value to its matching closer;
        anything else to the next whitespace. Bounded by `_VALUE_LIMIT`.
        """
        text = self._text
        limit = min(len(text), start + _VALUE_LIMIT)
        if start >= limit:
            return start
        if text.startswith(_REDACTED, start):
            # Already redacted (a later pass over redacted text): the marker
            # is the whole value.
            return start + len(_REDACTED)
        first = text[start]
        if first == "\\" and start + 1 < limit and text[start + 1] in "\"'":
            end = self._next(self._escaped_quotes[text[start + 1]], start + 1)
            return limit if end is None or end + 2 > limit else end + 2
        if first in "\"'":
            end = self._next(self._quotes[first], start)
            return limit if end is None or end + 1 > limit else end + 1
        if first in "{[":
            if self._closers is None:
                self._closers = _matching_closers(text)
            end = self._closers.get(start)
            return limit if end is None or end + 1 > limit else end + 1
        end = self._next(self._whitespace, start - 1)
        return limit if end is None or end > limit else end


def _redact_spans(text: str, spans: list[tuple[int, int]]) -> str:
    """Replace each span with the marker; overlapping spans merge by max end.

    A lone quoted span keeps its quotes, so the redacted text stays readable.
    """
    merged: list[list[int]] = []
    for start, end in sorted(spans):
        if end <= start:
            continue
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
            merged[-1][2] = 0
        else:
            merged.append([start, end, 1])
    out: list[str] = []
    cursor = 0
    for start, end, single in merged:
        head, tail = start, end
        if (
            single
            and text.startswith("\\", start)
            and end - start >= 4
            and text[start + 1] in "\"'"
        ):
            head, tail = start + 2, end - 2
        elif single and text[start] in "\"'" and end - start >= 2 and text[end - 1] == text[start]:
            head, tail = start + 1, end - 1
        out.append(text[cursor:head])
        out.append(_REDACTED)
        cursor = tail
    out.append(text[cursor:])
    return "".join(out)


def _secret_value_spans(text: str, *, oauth: bool) -> list[tuple[int, int]]:
    """Value spans after secret names: quoted keys, `name=value`, `--flag value`."""
    starts: list[int] = []
    if "'" in text or '"' in text:
        starts.extend(
            m.end() for m in _QUOTED_KEY.finditer(text) if is_secret_name(m.group(2), oauth=oauth)
        )
    starts.extend(
        m.end() for m in _NAME_VALUE.finditer(text) if is_secret_name(m.group(1), oauth=oauth)
    )
    if "-" in text:
        starts.extend(
            m.end() for m in _FLAG_VALUE.finditer(text) if is_secret_name(m.group(1), oauth=oauth)
        )
    if not starts:
        return []
    index = _ValueIndex(text)
    return [(start, index.value_end(start)) for start in starts]


def _redact_url_queries(text: str) -> str:
    """Redact the query of each URL or request target found in free text.

    Covers `scheme://…?query` and relative targets (`/path?query`, as in an
    access-log line), however long the path. Each `?` is placed in its
    whitespace/quote-delimited token (one pass over the delimiters), and each
    token is classified once, so the cost stays linear.
    """
    boundaries = [m.end() for m in _TARGET_DELIMITER.finditer(text)]
    classified: dict[int, bool] = {}
    out: list[str] = []
    cursor = 0
    position = text.find("?")
    while position != -1:
        index = bisect.bisect_right(boundaries, position) - 1
        token_start = boundaries[index] if index >= 0 else 0
        token_start = max(token_start, cursor)
        is_url = classified.get(token_start)
        if is_url is None:
            head = text[token_start:position]
            is_url = "://" in head or (head.startswith("/") and len(head) > 1)
            classified[token_start] = is_url
        if is_url:
            end_match = _QUERY_END.search(text, position + 1)
            end = end_match.start() if end_match else len(text)
            out.append(text[cursor : position + 1])
            out.append(_redact_query(text[position + 1 : end]))
            cursor = end
            position = text.find("?", end)
        else:
            position = text.find("?", position + 1)
    out.append(text[cursor:])
    return "".join(out)


# Total free text one event may have scrubbed; beyond it values are replaced
# outright, so a huge event costs bounded time on the capturing thread.
_EVENT_TEXT_BUDGET = 256 * 1024
_EVENT_BUDGET_MARKER = "[redacted: event budget]"
_event_text_budget: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "daimon_sentry_event_text_budget", default=None
)


def _redact_secret_text(text: str) -> str:
    """Redact secrets in free text, in time linear in its length.

    Text over 64 KB is truncated first. Embedded JSON/reprs are redacted by
    key, then quoted pairs, `name=value` pairs and credential shapes.
    """
    if len(text) > _TEXT_LIMIT:
        text = text[:_TEXT_LIMIT] + " [truncated]"
    remaining = _event_text_budget.get()
    if remaining is not None:
        if len(text) > remaining:
            _event_text_budget.set(0)
            return _EVENT_BUDGET_MARKER
        _event_text_budget.set(remaining - len(text))
    text = _redact_plain_text(text)
    if "%" in text:
        text = _redact_encoded_tokens(text)
    return text


# A whitespace-free run; only runs holding a percent escape are decoded. A
# plain run match (no backtracking) keeps this linear in the text length.
_TEXT_RUN = re.compile(r"[^\s\"'<>]+")
_PERCENT_ESCAPE = re.compile(r"%[0-9A-Fa-f]{2}")


def _redact_encoded_tokens(text: str) -> str:
    """Percent-encoding is not protection: look at each encoded run decoded.

    Each run is decoded up to two levels and redacted as plain text; if that
    finds anything, the whole run is replaced (its decoded form could end a
    value early, so it isn't reused), otherwise the run is left as it was.
    """

    def _sub(match: re.Match[str]) -> str:
        run = match.group(0)
        if not _PERCENT_ESCAPE.search(run):
            return run
        decoded = unquote(run)
        if "%" in decoded:
            decoded = unquote(decoded)
        if decoded == run:
            return run
        return run if _redact_plain_text(decoded) == decoded else _REDACTED

    return _TEXT_RUN.sub(_sub, text)


def _redact_plain_text(text: str) -> str:
    """The free-text rules on literal (not percent-decoded) text."""
    if "{" in text or "[" in text:
        text = _redact_embedded_structures(text)
    if "?" in text and "/" in text:
        text = _redact_url_queries(text)
    if _FORM_ENCODED.search(text):
        # Form-encoded bodies: decode only the pair separators, so
        # `%26name%3Dvalue` reads as `&name=value` while `%20`, `%23` and
        # friends stay encoded and can't end a value early.
        text = _FORM_ENCODED.sub(lambda m: "&" if m.group(0)[-2:] == "26" else "=", text)
    for pattern, keep in _FREE_TEXT_PATTERNS:
        text = pattern.sub(keep + _REDACTED, text)
    text = _redact_path_tokens(text)
    oauth = _OAUTH_CONTEXT.search(text) is not None
    return _redact_spans(text, _secret_value_spans(text, oauth=oauth))


def _redact_secret_keys(mapping: dict[str, object], *, oauth: bool = False) -> None:
    """Redact secret-named values in place, at any depth, including list items."""
    for key in list(mapping.keys()):
        if is_secret_name(key, oauth=oauth):
            mapping[key] = _REDACTED
        else:
            mapping[key] = _redact_value(mapping[key], oauth=oauth)


# Routes whose path carries a bearer capability, as (prefix, segment) pairs:
# the segment after the prefix is the token. Keep in step with the servers
# that report to Sentry (MCP uploads and Slack file proxy, Discord webhooks)
# and the hosts' token routes.
_CAPABILITY_PATHS = re.compile(
    r"(/(?:uploads|upload|helper-files|helper-folder|skill-files|publish|slack/file|recipients)/|/api/webhooks/\d{1,25}/)"
    r"([^/?#\s'\"<>]{1,4096})"
)
# Defence in depth for routes not listed: a long path segment that looks like
# a random credential (mixed letter cases and digits, or dot-joined base64url
# runs as in a signed token).
_PATH_SEGMENT = re.compile(r"(?<=/)[A-Za-z0-9_.~=-]{20,4096}(?=[/?#\s'\"<>]|$)")
_UUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_SIGNED_TOKEN = re.compile(r"^[A-Za-z0-9_-]{8,}(?:\.[A-Za-z0-9_=-]{8,})+$")


def _looks_like_credential(segment: str) -> bool:
    if _UUID.match(segment):
        return False
    # Random base64url carries capitals; a lower-case dotted slug is a model id.
    if _SIGNED_TOKEN.match(segment):
        return any(c.isupper() for c in segment)
    return (
        any(c.islower() for c in segment)
        and any(c.isupper() for c in segment)
        and any(c.isdigit() for c in segment)
    )


def _redact_path_tokens(text: str) -> str:
    """Replace capability path segments with a marker (route-aware, then by shape)."""
    if "/" not in text:
        return text
    text = _CAPABILITY_PATHS.sub(lambda m: m.group(1) + _REDACTED, text)
    return _PATH_SEGMENT.sub(
        lambda m: _REDACTED if _looks_like_credential(m.group(0)) else m.group(0), text
    )


def _redact_url(url: str) -> str:
    """Keep scheme, host and path; drop userinfo, query and fragment; redact
    capability tokens in the path."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return _REDACTED
    host = parts.hostname or ""
    if parts.port is not None:
        host = f"{host}:{parts.port}"
    # Match capability routes on the decoded path (two levels), as the server
    # routes it: an encoded `/%75ploads/<token>` is the same capability.
    return urlunsplit((parts.scheme, host, _redact_target_path(parts.path), "", ""))


def _scrub_url_fields(data: dict[str, object]) -> None:
    """SDK span/trace URL fields by meaning: fragments dropped, every query
    value redacted (whatever the parameter is called), URLs reduced."""
    for key in list(data.keys()):
        lowered = key.lower()
        value = data[key]
        if lowered.endswith("fragment"):
            del data[key]
        elif lowered.endswith("query") and isinstance(value, str):
            data[key] = _redact_query(value.lstrip("?"))
        elif lowered in ("url", "http.url", "url.full", "http.target", "url.path") and isinstance(
            value, str
        ):
            data[key] = (
                redact_request_target(value) if value.startswith("/") else _redact_url(value)
            )


def redact_request_target(target: str) -> str:
    """A request target (`/path?query#frag`) safe to log: capability path
    segments replaced, every query value redacted, fragment dropped."""
    without_fragment = target.split("#", 1)[0]
    path, separator, query = without_fragment.partition("?")
    path = _redact_target_path(path)
    return f"{path}?{_redact_query(query)}" if separator else path


def _redact_target_path(path: str) -> str:
    """Capability segments replaced; a percent-encoded path is judged decoded.

    Literal capability routes are redacted first (a token whose `=` padding
    is encoded stays inside its replaced segment). Encoding is not
    protection, but decoded text is never reused (a decoded space or quote
    could end a value early): if the decoded view of what remains holds a
    capability segment or other secret text, the whole path is replaced.
    """
    path = _redact_path_tokens(path)
    decoded = unquote(path)
    if "%" in decoded:
        decoded = unquote(decoded)
    if decoded == path:
        return path
    if _redact_path_tokens(decoded) != decoded or _redact_secret_text(decoded) != decoded:
        return "/" + _REDACTED
    return path


def redact_text(text: str) -> str:
    """The one redaction entry point for free text, shared by every sink:
    Sentry hooks, structlog chains, stdlib/uvicorn/fastmcp log filters and CLI
    error output."""
    return _redact_secret_text(text)


# Kept for callers of the earlier name.
redact_log_text = redact_text


def _redact_query(query: str) -> str:
    """Keep parameter names, redact every value; a bare key (no `=`) can be a
    credential itself, so it is redacted whole."""
    parts: list[str] = []
    for part in query.split("&"):
        if not part:
            continue
        name, separator, _ = part.partition("=")
        parts.append(f"{name}={_REDACTED}" if separator else _REDACTED)
    return "&".join(parts)


def _scrub_request(request: dict[str, object]) -> None:
    for field in ("data", "cookies", "env"):
        request.pop(field, None)
    url = request.get("url")
    if isinstance(url, str):
        request["url"] = _redact_url(url)
    query = request.get("query_string")
    if isinstance(query, str):
        request["query_string"] = _redact_query(query)
    elif isinstance(query, (bytes, bytearray)):
        request["query_string"] = _redact_query(bytes(query).decode("latin-1"))
    headers = request.get("headers")
    if isinstance(headers, dict):
        typed = cast("dict[str, object]", headers)
        for name in list(typed.keys()):
            lowered = name.lower()
            if is_secret_name(lowered) or (
                lowered.startswith("x-") and ("token" in lowered or "key" in lowered)
            ):
                typed[name] = _REDACTED
            elif isinstance(typed[name], str) and lowered in ("referer", "origin", "location"):
                typed[name] = _redact_url(cast("str", typed[name]))
            elif isinstance(typed[name], str):
                typed[name] = _redact_secret_text(cast("str", typed[name]))


def _drop_frame_vars(section: object) -> None:
    """Remove ``vars`` from every stack frame under an exception/threads section."""
    if not isinstance(section, dict):
        return
    values = cast("dict[str, object]", section).get("values")
    if not isinstance(values, list):
        return
    for value in cast("list[object]", values):
        if not isinstance(value, dict):
            continue
        stacktrace = cast("dict[str, object]", value).get("stacktrace")
        if not isinstance(stacktrace, dict):
            continue
        frames = cast("dict[str, object]", stacktrace).get("frames")
        if not isinstance(frames, list):
            continue
        for frame in cast("list[object]", frames):
            if isinstance(frame, dict):
                cast("dict[str, object]", frame).pop("vars", None)


def _scrub_event(event: Event, hint: Hint) -> Event | None:
    """before_send / before_send_transaction: scrub, or send a stripped event.

    A scrubber bug must neither drop the error report nor let the original
    through, so any failure falls back to type names and a fixed message.
    """
    if is_marked():
        return _stripped_event(event, message=WITHHELD, hint=hint)
    reset = _event_text_budget.set(_EVENT_TEXT_BUDGET)
    try:
        return _scrub_event_fields(event, hint)
    except Exception:
        return _stripped_event(event)
    finally:
        _event_text_budget.reset(reset)


def _stripped_event(
    event: Event, *, message: str = "[redaction failed]", hint: Hint | None = None
) -> Event:
    stripped: dict[str, object] = (
        _report_metadata(event)
        if message == WITHHELD
        else {
            key: event[key]  # pyright: ignore[reportTypedDictNotRequiredAccess]
            for key in (
                "event_id",
                "timestamp",
                "level",
                "platform",
                "environment",
                "release",
                "type",
            )
            if key in event
        }
    )
    exceptions = event.get("exception")
    actual = hint.get("exc_info") if hint is not None else None
    actual_class = (
        actual[0].__name__
        if isinstance(actual, tuple) and actual and isinstance(actual[0], type)
        else WITHHELD
    )
    if isinstance(exceptions, dict):
        values = [
            {
                "type": (
                    actual_class
                    if message == WITHHELD
                    else str(cast("dict[str, object]", v).get("type", "Exception"))
                ),
                "value": message,
            }
            for v in cast("list[object]", exceptions.get("values") or [])
            if isinstance(v, dict)
        ]
        stripped["exception"] = {"values": values}
    else:
        stripped["message"] = message
    return cast("Event", stripped)


_REPORT_LEVELS = frozenset({"fatal", "critical", "error", "warning", "info", "debug"})
_REPORT_TYPES = frozenset({"check_in", "transaction"})
_EVENT_ID = re.compile(r"[0-9a-f]{32}\Z")


def _report_metadata(event: Event) -> dict[str, object]:
    """Keep only SDK envelope fields with their protocol shapes or configured values.

    The level and type sets mirror the SDK's Event literals. Request fields go
    through the marked value cut elsewhere; none are copied here.
    """
    identifier = event.get("event_id")
    kept: dict[str, object] = {
        "event_id": identifier
        if isinstance(identifier, str) and _EVENT_ID.fullmatch(identifier)
        else uuid.uuid4().hex,
        "platform": "python",
        "level": event.get("level") if event.get("level") in _REPORT_LEVELS else "error",
    }
    raw_time: object = event.get("timestamp")
    if isinstance(raw_time, dt.datetime):
        moment = raw_time
    elif isinstance(raw_time, str):  # pyright: ignore[reportUnnecessaryIsInstance]
        try:
            moment = dt.datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
        except ValueError:
            moment = dt.datetime.now(dt.UTC)
    else:
        moment = dt.datetime.now(dt.UTC)
    if moment.tzinfo is None:
        moment = dt.datetime.now(dt.UTC)
    kept["timestamp"] = moment.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
    kind = event.get("type")
    if kind in _REPORT_TYPES:
        kept["type"] = kind
    options = sentry_sdk.get_client().options
    for key in ("environment", "release"):
        configured = options.get(key)
        if configured is not None and event.get(key) == configured:
            kept[key] = configured
    return kept


def _scrub_event_fields(event: Event, hint: Hint) -> Event | None:
    """Redact secrets and drop message-body fields.

    1. Removes request.data and extra fields that could carry user message content.
    2. Redacts any value whose key matches the secret denylist (case-insensitive).
    Returns the scrubbed event dict, or None to drop the event entirely.
    """
    # Requests carry OAuth codes/state in the query, credentials in headers
    # and cookies, and arbitrary bodies.
    request = event.get("request")
    if isinstance(request, dict):
        _scrub_request(request)

    # Log-message events (capture_message, logging integration).
    message = event.get("message")
    if isinstance(message, str):
        event["message"] = _redact_secret_text(message)
    logentry = event.get("logentry")
    if isinstance(logentry, dict):
        entry = logentry
        for field in ("message", "formatted"):
            text = entry.get(field)
            if isinstance(text, str):
                entry[field] = _redact_secret_text(text)
        entry.pop("params", None)

    # Drop extra fields entirely — arbitrary payload, too risky.
    if "extra" in event:
        del event["extra"]

    # Drop captured frame locals: a frame can hold decrypted agent keys or
    # submitted form values under any variable name. init_sentry also turns
    # include_local_variables off; this covers any other client config.
    for section in ("exception", "threads"):
        _drop_frame_vars(event.get(section))

    # Breadcrumbs replay earlier log lines and HTTP calls (URLs with tokens);
    # init_sentry records none, and any another config sends are dropped.
    event.pop("breadcrumbs", None)

    # Contexts are free-form mappings: redact secret-keyed values at any depth.
    contexts = event.get("contexts")
    if isinstance(contexts, dict):
        trace = cast("dict[str, object]", contexts).get("trace")
        trace_data = (
            cast("dict[str, object]", trace).get("data") if isinstance(trace, dict) else None
        )
        if isinstance(trace_data, dict):
            _scrub_url_fields(cast("dict[str, object]", trace_data))
        _redact_secret_keys(cast("dict[str, object]", contexts))

    # Exception messages can quote a secret (a URL query, a header, a key).
    exceptions = event.get("exception")
    if isinstance(exceptions, dict):
        for exc_value in cast("list[object]", exceptions.get("values") or []):
            if isinstance(exc_value, dict):
                entry = cast("dict[str, object]", exc_value)
                text = entry.get("value")
                if isinstance(text, str):
                    entry["value"] = _redact_secret_text(text)

    # Transaction spans: descriptions and data can hold URLs and SQL.
    spans = event.get("spans")
    if isinstance(spans, list):
        for span in cast("list[object]", spans):
            if isinstance(span, dict):
                typed_span = cast("dict[str, object]", span)
                description = typed_span.get("description")
                if isinstance(description, str):
                    typed_span["description"] = _redact_secret_text(description)
                for field in ("data", "tags"):
                    mapping = typed_span.get(field)
                    if isinstance(mapping, dict):
                        typed_mapping = cast("dict[str, object]", mapping)
                        _scrub_url_fields(typed_mapping)
                        _redact_secret_keys(typed_mapping)
    transaction = event.get("transaction")
    if isinstance(transaction, str):
        event["transaction"] = _redact_secret_text(transaction)

    # Tags: secret-named keys, and secret text in any value.
    tags = event.get("tags")
    if isinstance(tags, dict):
        for key in list(tags.keys()):
            value = cast("object", tags[key])
            if is_secret_name(key):
                tags[key] = _REDACTED
            elif isinstance(value, str):
                tags[key] = _redact_secret_text(value)

    # User data (ids, emails, IPs) never leaves the process.
    event.pop("user", None)

    return event


_ACCESS_LOGGER = "uvicorn.access"
# Outbound-request loggers that print full URLs at INFO.
# google.genai logs full request options (the request body, which can carry a
# storage-mount or MCP Authorization header) at DEBUG; keep it at WARNING.
_QUIETED_LOGGERS = ("httpx", "httpcore", "google.genai")


def _redact_record_text(record: logging.LogRecord) -> None:
    """Redact a record's message in place (access records keep their args).

    An access record also loses its client address: it is personal data the
    operator has no use for, and uvicorn's own formatter reads the args by
    position, so the slot holds `-` rather than going away.
    """
    if record.name == _ACCESS_LOGGER and isinstance(record.args, tuple) and len(record.args) >= 3:
        args = list(record.args)
        args[0] = "-"
        if isinstance(args[2], str):
            args[2] = _redact_secret_text(redact_request_target(args[2]))
        record.args = tuple(args)
        return
    try:
        message = record.getMessage()
    except (TypeError, ValueError):
        # A malformed call (`"%d" % "x"`): keep only the redacted template, so
        # logging's handleError fallback can't print the raw args.
        template = record.msg if isinstance(record.msg, str) else _safe_repr(record.msg)
        record.msg = _redact_secret_text(template)
        record.args = None
        return
    redacted = _redact_secret_text(message)
    if redacted != message:
        record.msg = redacted
        record.args = None


def _failure_marker(exc: BaseException, record: logging.LogRecord | None = None) -> str:
    """Fixed text for a record that couldn't be redacted: no message, no args."""
    where = f" in {record.name} {record.pathname}:{record.lineno}" if record is not None else ""
    return f"[redaction failed: {type(exc).__name__}{where}]"


def _safe_record(record: logging.LogRecord, exc: BaseException) -> logging.LogRecord:
    out = copy.copy(record)
    out.msg = _failure_marker(exc, record)
    out.args = None
    out.exc_info = None
    out.exc_text = None
    out.stack_info = None
    return out


def _redacted_for_output(record: logging.LogRecord) -> logging.LogRecord:
    """A copy safe for any output handler: message redacted, traceback folded
    in as redacted text, exc_info dropped (rich and other handlers render
    exc_info themselves, with frame locals). The original keeps exc_info."""
    out = copy.copy(record)
    _redact_record_text(out)
    if out.exc_info or out.exc_text:
        trace = (
            "".join(traceback.format_exception(*out.exc_info)).rstrip("\n")
            if out.exc_info
            else (out.exc_text or "")
        )
        out.msg = f"{out.getMessage()}\n{_redact_secret_text(trace)}"
        out.args = None
        out.exc_info = None
        out.exc_text = None
    if out.stack_info:
        out.stack_info = _redact_secret_text(out.stack_info)
    return out


class JsonLineFormatter(structlog.stdlib.ProcessorFormatter):
    """Renders each stdlib record as one JSON line (see `logging_setup`).

    Its processor chain ends in `redact_rendered`, so a handler using it needs
    no second text pass over the line, and it keeps `exc_info` to render the
    exception as structured data instead of the traceback text that
    `_redacted_for_output` folds into the message.
    """

    def format(self, record: logging.LogRecord) -> str:
        token = _formatting_json.set(record)
        try:
            return super().format(record)
        finally:
            _formatting_json.reset(token)


def _redacted_for_json(record: logging.LogRecord) -> logging.LogRecord:
    """A copy for a `JsonLineFormatter` handler: message and stack text
    redacted, `exc_info` kept for the formatter's exception renderer."""
    out = copy.copy(record)
    _redact_record_text(out)
    if out.stack_info:
        out.stack_info = _redact_secret_text(out.stack_info)
    if isinstance(out, _MarkedLogRecord):
        # ProcessorFormatter assigns its final JSON to `msg` on this private
        # copy. The factory has already cut the source record.
        object.__setattr__(out, "__class__", logging.LogRecord)
        object.__setattr__(out, "__dict__", dict(out.__dict__))
    return out


class LogRedactionFilter(logging.Filter):
    """For callers that attach it explicitly: the record continues as a
    redacted copy (message, cached traceback text and stack text)."""

    def filter(self, record: logging.LogRecord) -> logging.LogRecord:
        try:
            if record.name == _ACCESS_LOGGER:
                _redact_record_text(record)
                return record
            return _redacted_for_output(record)
        except Exception as exc:
            return _safe_record(record, exc)


_handler_handle = logging.Handler.handle
_handler_format = logging.Handler.format
_installed = False
_record_factory = logging.getLogRecordFactory()
_formatting_json: contextvars.ContextVar[logging.LogRecord | None] = contextvars.ContextVar(
    "content_free_formatting_json", default=None
)
_RECORD_CODE_FIELDS = frozenset(
    {
        "name",
        "levelname",
        "pathname",
        "filename",
        "module",
        "funcName",
        "lineno",
        "levelno",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "process",
        "processName",
        "exc_info",
        "exc_text",
        "stack_info",
        "msg",
        "args",
        "message",
        "asctime",
        "_content_free_record",
        "error_class",
    }
)
_RECORD_EXTRA_FIELDS = frozenset({"cause", "kind", "count", "backend", "model", "run_id"})


def _safe_asctime(created: object) -> str:
    """Use only a finite LogRecord creation time for a marked plain formatter."""
    if (
        not isinstance(created, (int, float))
        or type(created) not in (int, float)
        or not math.isfinite(created)
        or not 0 <= created <= 253402300799
    ):
        return WITHHELD
    return datetime.fromtimestamp(created, UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


class _MarkedFields(dict[str, object]):
    """`Logger.makeRecord` writes `extra` directly to `record.__dict__`."""

    def __init__(self, values: dict[str, object]) -> None:
        super().__init__()
        for key, value in values.items():
            super().__setitem__(key, value)

    def __setitem__(self, key: str, value: object) -> None:
        if key == "asctime":
            super().__setitem__(key, _safe_asctime(self.get("created")))
        elif key in {"msg", "message"}:
            super().__setitem__(key, WITHHELD)
        elif key == "args":
            super().__setitem__(key, ())
        elif key == "exc_info":
            # ProcessorFormatter rebuilds a record with makeLogRecord. Reuse
            # only the source record's already-cut exception, never input data.
            source = _formatting_json.get()
            super().__setitem__(key, source.exc_info if source is not None else None)
        elif key in {"exc_text", "stack_info"}:
            super().__setitem__(key, None)
        elif key in {
            "levelno",
            "lineno",
            "created",
            "msecs",
            "relativeCreated",
            "thread",
            "process",
        }:
            if type(value) in (int, float) and (key != "created" or key not in self):
                super().__setitem__(key, value)
        elif key in _RECORD_CODE_FIELDS:
            # The factory already wrote the logger, source and level. A record
            # reconstructed from a mapping must not replace them with mail text.
            if key not in self:
                super().__setitem__(key, diagnostic_value(value))
        elif key in _RECORD_EXTRA_FIELDS:
            super().__setitem__(key, diagnostic_value(value))
        else:
            super().__setitem__("withheld", WITHHELD)

    def update(  # type: ignore[override]
        self, values: Mapping[str, object] | Iterable[tuple[str, object]] = (), **kwargs: object
    ) -> None:
        for key, value in dict(values, **kwargs).items():
            self[key] = value

    def setdefault(self, key: str, default: object = None) -> object:
        if key not in self:
            self[key] = default
        return self.get(key)


class _MarkedLogRecord(logging.LogRecord):
    """Keep later `extra` fields from restoring free text after the factory."""

    def __setattr__(self, name: str, value: object) -> None:
        if self.__dict__.get("_content_free_record"):
            if name in {"msg", "message", "asctime"}:
                if name == "asctime":
                    value = _safe_asctime(self.__dict__.get("created"))
                elif _formatting_json.get() is None or not isinstance(value, str):
                    value = WITHHELD
            elif name == "args":
                value = ()
            elif name in {"exc_info", "exc_text", "stack_info"}:
                value = None
            elif name not in _RECORD_CODE_FIELDS:
                value = diagnostic_value(value)
                if name not in _RECORD_EXTRA_FIELDS:
                    name, value = "withheld", WITHHELD
        super().__setattr__(name, value)


def _content_free_record_factory(*args: object, **kwargs: object) -> logging.LogRecord:
    source = _formatting_json.get()
    if args and args[0] is None and is_marked():
        # makeLogRecord starts with no logger and later copies caller fields.
        # Keep a fixed logger unless the JSON formatter supplies the real call.
        args = (
            source.name if source is not None else "content_free",
            source.levelno if source is not None else args[1],
            source.pathname if source is not None else args[2],
            source.lineno if source is not None else args[3],
            *args[4:],
        )
    record = _record_factory(*args, **kwargs)  # pyright: ignore[reportArgumentType]
    if not is_marked():
        return record
    error_class = (
        record.exc_info[0].__name__ if record.exc_info and record.exc_info[0] is not None else None
    )
    record.__class__ = _MarkedLogRecord
    record.msg = WITHHELD
    record.args = ()
    if error_class is not None:
        safe_class = type(
            error_class, (Exception,), {"__module__": "daimon.core.content_free_logs"}
        )
        record.exc_info = (safe_class, safe_class(WITHHELD), None)
    else:
        record.exc_info = None
    record.exc_text = None
    record.stack_info = None
    record.error_class = error_class if error_class is not None else WITHHELD
    record.__dict__ = _MarkedFields(record.__dict__)
    record._content_free_record = True
    return record


def _redacting_format(self: logging.Handler, record: logging.LogRecord) -> str:
    """The last step of every stdlib handler: redact the rendered line.

    Never raises: a formatting or redaction failure yields a fixed marker
    (the failing scrubber isn't retried)."""
    json_line = isinstance(self.formatter, JsonLineFormatter)
    try:
        rendered = _handler_format(self, record)
        # A JSON line was redacted field by field; scanning its text would
        # also eat the quotes around a redacted value.
        return rendered if json_line else _redact_secret_text(rendered)
    except Exception as exc:
        marker = _failure_marker(exc, record)
        if json_line:
            return json.dumps({"event": marker, "level": "error", "severity": "ERROR"})
        return marker


def redact_rendered(logger: WrappedLogger, method_name: str, event_dict: EventDict) -> EventDict:
    """structlog's last processor, after the renderer: redact the final line
    (whatever a renderer made of nested values and reprs). After a renderer
    structlog passes the rendered string here, not a dict."""
    del logger, method_name
    try:
        return _redact_rendered(cast("object", event_dict))
    except Exception as exc:
        return cast("EventDict", json.dumps({"event": _failure_marker(exc)}))


def _redact_rendered(rendered: object) -> EventDict:
    if not isinstance(rendered, str):
        return cast("EventDict", rendered)
    if rendered.startswith("{"):
        try:
            parsed = json.loads(rendered)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            # A JSON line: fields were redacted by name already; only rescan
            # free-text string values. Numbers, flags and nulls are untouched.
            return cast(
                "EventDict",
                json.dumps(_rescan_strings(cast("object", parsed))),
            )
    return cast("EventDict", _redact_secret_text(rendered))


def _rescan_strings(value: object) -> object:
    if isinstance(value, str):
        return _redact_secret_text(value)
    if isinstance(value, dict):
        return {k: _rescan_strings(v) for k, v in cast("dict[str, object]", value).items()}
    if isinstance(value, list):
        return [_rescan_strings(v) for v in cast("list[object]", value)]
    return value


def _redacting_handle(self: logging.Handler, record: logging.LogRecord) -> bool | logging.LogRecord:
    """Every stdlib handler, wherever and whenever attached (including
    `logging.lastResort`), emits a redacted copy. Sentry's own logging
    handlers get the original (their events go through `before_send`), so
    its logging integration keeps exc_info."""
    if type(self).__module__.startswith("sentry_sdk"):
        return _handler_handle(self, record)
    try:
        redacted = (
            _redacted_for_json(record)
            if isinstance(self.formatter, JsonLineFormatter)
            else _redacted_for_output(record)
        )
    except Exception as exc:
        redacted = _safe_record(record, exc)
    return _handler_handle(self, redacted)


_unraisable_logger: Callable[[sys.UnraisableHookArgs], None] | None = None


def set_unraisable_logger(logger: Callable[[sys.UnraisableHookArgs], None] | None) -> None:
    """Have the unraisable-exception hook hand the exception to `logger` (the JSON
    chain's) instead of printing redacted text; `None` restores the text."""
    global _unraisable_logger
    _unraisable_logger = logger


def _redacting_unraisablehook(unraisable: sys.UnraisableHookArgs) -> None:
    if _unraisable_logger is not None:
        try:
            _unraisable_logger(unraisable)
            return
        except Exception:
            pass
    exc = unraisable.exc_value
    trace = (
        "".join(traceback.format_exception(type(exc), exc, unraisable.exc_traceback))
        if exc is not None
        else ""
    )
    where = unraisable.err_msg or "Exception ignored in"
    sys.stderr.write(_redact_secret_text(f"{where}: {unraisable.object!r}\n{trace}"))


def install_log_redaction(*, formatter: logging.Formatter | None = None) -> None:
    """Redact all stdlib log output in this process; idempotent.

    Every `logging.Handler` emits a redacted copy of each record (including
    handlers added later, child loggers and `logging.lastResort`), root gets
    a stderr handler when it has none (so library warnings go through a
    redacting handler instead of the bare last-resort path), warnings are
    routed through logging, and unraisable exceptions print redacted.
    `formatter` renders the root handler this adds (default: plain text).
    """
    global _installed
    if not _installed:
        logging.setLogRecordFactory(_content_free_record_factory)
        logging.Handler.handle = _redacting_handle  # type: ignore[method-assign]
        logging.Handler.format = _redacting_format  # type: ignore[method-assign]
        sys.unraisablehook = _redacting_unraisablehook
        logging.captureWarnings(True)
        _installed = True
    root = logging.getLogger()
    if not root.handlers:
        fallback = logging.StreamHandler(sys.stderr)
        fallback.setLevel(logging.WARNING)
        if formatter is not None:
            fallback.setFormatter(formatter)
        root.addHandler(fallback)
    access = logging.getLogger(_ACCESS_LOGGER)
    if not any(isinstance(f, LogRedactionFilter) for f in access.filters):
        access.addFilter(LogRedactionFilter())
    for name in _QUIETED_LOGGERS:
        logger = logging.getLogger(name)
        logger.setLevel(max(logger.getEffectiveLevel(), logging.WARNING))


def redact_log_event(logger: WrappedLogger, method_name: str, event_dict: EventDict) -> EventDict:
    """structlog processor: redact string fields and rendered exceptions.

    Place it after the exception renderer/formatter so traceback text is
    already a field.
    """
    del logger, method_name
    for key, value in list(event_dict.items()):
        try:
            event_dict[key] = _redact_log_field(key, value)
        except Exception as exc:
            event_dict[key] = _failure_marker(exc)
    return event_dict


_LOG_EXEMPT_FIELDS = frozenset({"event", "level", "timestamp", "logger", "exception"})
# Log fields that carry key NAMES (`key="GH_TOKEN"`), not values. Free text
# `key=<value>` is still treated as a secret.
_LOG_NAME_FIELDS = frozenset({"key", "keys"})


def _redact_log_field(key: str, value: object) -> object:
    """A secret-named field loses its value; anything else is redacted inside.

    Values that JSON can't render are redacted as their repr, since that is
    what the renderer would print.
    """
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if key not in _LOG_EXEMPT_FIELDS and key not in _LOG_NAME_FIELDS and is_secret_name(key):
        return _REDACTED
    if isinstance(value, str):
        return _redact_secret_text(value)
    if isinstance(value, (dict, list, tuple)):
        return _redact_value(cast("object", value))
    hook = getattr(value, "__structlog__", None)
    if callable(hook):
        # The renderer's own serialization protocol: redact what it returns,
        # keeping non-secret ids, counts and flags as they are.
        return _redact_log_field(key, hook())
    return _redact_secret_text(_safe_repr(value))


def _event_scrubber() -> EventScrubber:
    """Sentry's denylist scrubber, recursive: a token nested in a frame local
    (a request dict, an SDK activity) is as secret as a top-level one."""
    return EventScrubber(denylist=[*DEFAULT_DENYLIST, *_APP_DENYLIST], recursive=True)


# The id-only Sentry scope tag keys used by the omit-unbound capture helper.
_SCOPE_TAG_KEYS: tuple[str, str, str] = ("tenant_id", "rid", "guild_id")


def capture_exception_with_scope(exc: BaseException) -> None:
    """Capture an exception, tagging it with whatever id contextvars are bound.

    Reads rid/tenant_id/guild_id from structlog contextvars and sets a Sentry tag for
    each one that is bound, omitting any that is not. Adds only id tags — never the
    exception's content — so it inherits the existing _scrub_event / EventScrubber PII
    protection. Changes no control flow: call it inside an existing except block; it
    returns None and never raises.
    """
    bound = structlog.contextvars.get_contextvars()
    with sentry_sdk.new_scope() as scope:
        for key in _SCOPE_TAG_KEYS:
            value = bound.get(key)
            if value is not None:
                scope.set_tag(key, str(value))
        sentry_sdk.capture_exception(exc)


def init_sentry(
    *,
    dsn: str | None,
    environment: str,
    process: Literal["discord", "mcp", "scheduler", "slack", "teams", "web"],
    release: str | None,
    traces_sample_rate: float,
    integrations: list[Integration],
) -> None:
    """Shell helper: initialise Sentry for one process group.

    No-ops when dsn is None so dev / self-host deployments keep booting
    without any Sentry configuration (mirrors McpSettings optional pattern).

    Args:
        dsn: Sentry DSN string. None = Sentry disabled.
        environment: Sentry environment tag (e.g. "production", "staging").
        process: Process group name — set as a Sentry tag post-init.
        release: Release identifier; defaults to `current_release()` (the image's git SHA).
        traces_sample_rate: Fraction of transactions to sample for tracing.
            0.0 disables tracing while still capturing errors.
        integrations: SDK integrations to enable (e.g. AsyncioIntegration).
            Each process group passes its own list (Plan 02).
    """
    if dsn is None:
        return

    sentry_sdk.init(
        dsn=dsn,
        environment=environment,
        release=release if release is not None else current_release(),
        send_default_pii=False,
        include_local_variables=False,
        max_breadcrumbs=0,
        traces_sample_rate=traces_sample_rate,
        before_send=_scrub_event,
        before_send_transaction=_scrub_event,
        event_scrubber=_event_scrubber(),
        integrations=integrations,
    )
    sentry_sdk.set_tag("process", process)
