"""Wire contract for the chat-initiated credential-request button.

This module lives in `daimon.core`, not in either adapter, because the two
processes that need it cannot import each other: the MCP server (Cloud Run)
mints the button and posts it to a channel, while the Discord bot (worker VM)
later receives the click and must decode the same `custom_id`. Import-linter's
independence contract forbids `daimon.adapters.mcp` from importing
`daimon.adapters.discord` (or vice versa), so the shared encode/decode logic
has to sit one level up, in core.

Discord caps `custom_id` at 100 characters, which rules out encoding the
target fields (kind, agent, key/server name, requester, expiry) directly in
the id — an MCP server name alone can blow that budget. Instead the
`custom_id` carries only an opaque, single-use token; the actual target
fields live in the `credential_requests` DB row keyed by that token (see
`daimon.core.stores.credential_requests`). The button's *label* is what
names the human-readable target, via `build_button_label`.

`CUSTOM_ID_PATTERN` MUST fullmatch every minted custom_id: discord.py's
`DynamicItem` dispatch matches incoming custom_ids with `pattern.fullmatch`,
not a prefix search, so a template that merely starts with the right prefix
would never dispatch (or could over-match unrelated ids).

Each kind puts something different in `target`: for `env` it is the
environment variable's key name, for `env_file` it is the fixed
`ENV_FILE_TARGET` sentinel (a whole-file import names no single key, and the
column is NOT NULL), for `mcp` it is the MCP server name, and for `repo` and
`skill_repo` it is the repo URL, optionally packed with a branch and path by
`build_skill_repo_target`. The kinds in `RETIRED_KINDS` are only read: a card
of one still posted is answered as an expired one.
"""

from __future__ import annotations

import datetime as dt
import re
import secrets
from typing import Final, Literal

from daimon.core.continuity.messages import ChangeAvailability
from daimon.core.stores.direct_messages import is_dm_thread
from daimon.core.stores.domain import CredentialRequestRow

CUSTOM_ID_PREFIX: Final[str] = "ztc:"

# secrets.token_urlsafe(16) yields a 22-character URL-safe string (~128 bits
# of entropy) — the resulting custom_id ("ztc:" + 22 chars = 26 chars) sits
# comfortably under Discord's 100-character custom_id cap.
TOKEN_BYTES: Final[int] = 16

#: A connection's card asks a choice, which its buttons name after the token.
CUSTOM_ID_TEMPLATE: Final[str] = (
    r"ztc:(?P<token>[A-Za-z0-9_-]{16,64})(?::(?P<choice>everyone|me|cancel))?"
)
CUSTOM_ID_PATTERN: Final[re.Pattern[str]] = re.compile(CUSTOM_ID_TEMPLATE)

CredentialRequestKind = Literal[
    "env",
    "env_file",
    "mcp",
    "mcp_oauth",
    "repo",
    "skill_repo",
    "watch_credential",
    "connect",
    "connection_sign_in",
]

#: Forms that put a service's server on an agent, or kept a person's own key for a watch.
#: Such a server is a connection now, so nothing posts one of these any more.
RETIRED_KINDS: Final = frozenset({"mcp", "mcp_oauth", "watch_credential"})

# How a request actually ended, recorded on the row once it is spent.
# "applied" — the write landed. "stale_replacement" — the compare-and-set
# precondition the card promised no longer held (someone else wrote, or the
# key was removed). "write_failed" — the write itself raised.
# "replaced_by_newer" — nobody clicked it: the same person asked again in the
# same thread for the same agent, and the newer form retired this one so the
# thread never holds two live buttons for one intent. "token_rejected" (older rows) — the
# server refused the pasted token before anything was written. "declined" —
# the person cancelled an OAuth sign-in at the provider. "expired" — nobody
# clicked it before its deadline, and the expiry poller retired its card.
CredentialRequestOutcome = Literal[
    "applied",
    "stale_replacement",
    "write_failed",
    "policy_refused",
    "replaced_by_newer",
    "token_rejected",
    "declined",
    "expired",
    "expired_card_pending",
    "expired_card_updated",
]

# Expiry spends the same single-use gate without applying a credential. The
# pending/updated pair is an in-place card-edit outbox, not a save result.

# `target` for kind='env_file'. The column is NOT NULL and a whole-file import
# names no single key, so every env_file request carries this one sentinel.
ENV_FILE_TARGET: Final[str] = ".env"

# TTL bounds the replay window for a never-clicked button sitting in channel
# scrollback; combined with the store's single-use consume, this is the full
# replay defense.
DEFAULT_TTL: Final[dt.timedelta] = dt.timedelta(minutes=30)

# Discord's documented Button.label limit.
MAX_BUTTON_LABEL_CHARS: Final[int] = 80

# Slack's documented button-element text limit (plain_text, 75 characters).
MAX_SLACK_BUTTON_LABEL_CHARS: Final[int] = 75

# Slack routes block_actions by action_id, and a button element carries the
# opaque request token in its `value` field instead of the id itself — the
# Slack counterpart of Discord's `custom_id` encoding above. Both processes
# (the MCP server posts the button, the Slack bot dispatches the click) read
# this one constant, for the same divergent-copy reason the custom_id
# builders live here.
SLACK_ACTION_ID: Final[str] = "credential_request"

# Shared labels for newly posted buttons and rehydrated controls. Skill import
# also stores a working-repo binding so later syncs can find its token; the
# request description explains that side effect before the form is posted.
_KIND_LABEL_PREFIX: Final[dict[CredentialRequestKind, str]] = {
    "env": "Add key: ",
    "env_file": "Add keys from ",
    "mcp": "Add connection token: ",
    "mcp_oauth": "Connect your account: ",
    "repo": "Set working repo: ",
    "skill_repo": "Import skills from: ",
    "watch_credential": "Your watch key for: ",
    "connect": "Connect: ",
    "connection_sign_in": "Sign in to: ",
}


def build_skill_repo_target(url: str, branch: str, path: str) -> str:
    """Pack a skill-sync target into one `target` column value.

    `URL[@branch][#path]` — the same grammar the CLI's `--repo` argument
    already accepts, reused so the round trip needs no schema change and no
    second parser. `branch`/`path` have to survive the button click because
    the modal re-runs the sync on submit, and a click carries nothing but
    the request row.
    """
    packed = url
    if branch:
        packed = f"{packed}@{branch}"
    if path:
        packed = f"{packed}#{path}"
    return packed


def split_skill_repo_target(target: str) -> tuple[str, str, str]:
    """Inverse of `build_skill_repo_target`. Returns `(url, branch, path)`.

    Defaults match `sync_skills`' own defaults: branch "main", path "".
    Split on "#" first — a branch name cannot contain "#", but a path can
    contain "@", so splitting on "@" first would mangle it.
    """
    rest, _, path = target.partition("#")
    url, _, branch = rest.partition("@")
    return url, branch or "main", path


def mint_request_token() -> str:
    """Return a fresh, URL-safe, single-use token. Two calls never collide."""
    return secrets.token_urlsafe(TOKEN_BYTES)


def build_custom_id(token: str, choice: str | None = None) -> str:
    """Return the wire `custom_id` for a minted token, and the choice its button is."""
    return f"{CUSTOM_ID_PREFIX}{build_button_value(token, choice)}"


def build_button_value(token: str, choice: str | None) -> str:
    """`build_custom_id` without its prefix, for a chat app that routes a button by another id."""
    return f"{token}:{choice}" if choice else token


def read_button_value(value: str) -> tuple[str, str | None]:
    """The token, and the choice, that `build_custom_id` wrote, with or without its prefix."""
    token, _, choice = value.removeprefix(CUSTOM_ID_PREFIX).partition(":")
    return token, choice or None


def build_button_label(
    kind: CredentialRequestKind,
    target: str,
    *,
    max_chars: int = MAX_BUTTON_LABEL_CHARS,
) -> str:
    """Return the human-readable button label naming the exact target.

    Truncates `target` (with a trailing "…") when it would overflow the
    platform's button label limit — the label, not the custom_id, is what
    names the exact target, so it must fit on its own. Discord callers use
    the 80-character default; Slack callers pass
    `MAX_SLACK_BUTTON_LABEL_CHARS` (75).
    """
    prefix = _KIND_LABEL_PREFIX[kind]
    available = max_chars - len(prefix)
    if len(target) <= available:
        return f"{prefix}{target}"
    truncated = target[: available - 1] + "…"
    return f"{prefix}{truncated}"


def is_expired(row: CredentialRequestRow, *, now: dt.datetime) -> bool:
    """Whether the form can no longer be used: its time is up, or nothing answers its kind."""
    return row.kind in RETIRED_KINDS or row.expires_at <= now


def availability_for_request(row: CredentialRequestRow) -> ChangeAvailability:
    """A private-form save is 'saved' when nothing was waiting on it, else 'next_message'."""
    return "saved" if row.requested_work is None else "next_message"


def discord_card_channel(row: CredentialRequestRow) -> str | None:
    """The Discord channel a request's card is in: its thread, or the chat itself where that
    thread names a private conversation, which is no channel."""
    thread = row.origin_thread_id
    return row.channel_id if thread and is_dm_thread("discord", thread) else thread
