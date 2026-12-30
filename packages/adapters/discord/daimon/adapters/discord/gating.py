"""Discord-specific message gating -- pure pre-DB checks."""

from __future__ import annotations

import re
from collections.abc import Collection, Hashable, Iterable
from typing import TYPE_CHECKING

from daimon.core.name_mentions import mentions_by_name

import discord

if TYPE_CHECKING:
    from daimon.core.config import Settings

_MENTION_TOKENS = re.compile(r"\\+|`+|<@!?([0-9]+)>")


def has_explicit_mention(content: str, user_id: int) -> bool:
    """Find a mention token in prose. An unclosed delimiter makes the rest ineligible."""
    code_width = 0
    escaped_at = -1
    for token in _MENTION_TOKENS.finditer(content):
        text = token[0]
        escaped = token.start() == escaped_at
        if text.startswith("`"):
            width = len(text) - escaped
            if code_width == 0:
                code_width = width
            elif code_width == width:
                code_width = 0
        elif code_width == 0:
            if text.startswith("\\"):
                escaped_at = token.end() if len(text) % 2 else -1
            elif not escaped and token[1] == str(user_id):
                return True
    return False


def should_process_message(
    *,
    author_is_bot: bool,
    author_id: str,
    bot_mentioned: bool,
    reply_to_recorded_post: bool = False,
    author_is_webhook: bool = False,
    guild_id: str | None,
    self_user_id: str | None = None,
    qa_bot_user_ids: Collection[str] = (),
    answer_bots: bool = False,
) -> bool:
    """Pre-DB gate checks for on_message. Returns True if message passes all non-DB filters.

    ``answer_bots`` lets any other bot's mention through, for the `answer_bots` feature
    to decide once the agent is known. Only a mention: a bot's reply to an answer may be
    another agent answering, and two agents answering each other never stop.
    """
    if author_is_webhook:
        return False
    other_bot = self_user_id is not None and author_id != self_user_id
    if author_is_bot and not (
        is_allowed_bot_author(
            author_id=author_id, self_user_id=self_user_id, qa_bot_user_ids=qa_bot_user_ids
        )
        or (answer_bots and bot_mentioned and other_bot)
    ):
        return False
    if not (bot_mentioned or reply_to_recorded_post):
        return False
    return guild_id is not None


def bot_message_answerable(*, typed_mention: bool, is_reply: bool, reply_to_other: bool) -> bool:
    """Whether another bot's message may reach the `answer_bots` check.

    Only a mention the bot typed: Discord also lists the author of a replied-to post
    among `message.mentions`, and replies ping by default, so that list says nothing.
    Never a reply to our own post, nor one whose target cannot be read.
    """
    return typed_mention and (not is_reply or reply_to_other)


def is_allowed_bot_author(
    *,
    author_id: str,
    self_user_id: str | None,
    qa_bot_user_ids: Collection[str],
) -> bool:
    """Whether a bot-authored message counts as a person's: it may start a turn, and its
    mention of someone away gets the away reaction.

    Bots are rejected by default. A deployment may allow-list specific bots --
    automated QA drivers -- so a harness can exercise addressed turns
    end-to-end without a human. Discord forbids bots from invoking application
    commands or component interactions, so mentions and replies are the turn
    triggers reachable by automation.

    Several ids are allowed because the admin-gated tools need a caller who
    holds Manage Server and the refusal paths need one who does not; a single
    driver cannot be both, and toggling a live bot's permissions mid-run makes
    the two outcomes indistinguishable from a flaky gate.

    daimon's own id is never honored, even if listed: its answers mention the
    caller, so allow-listing itself would have every turn trigger the next one
    without bound.
    """
    if self_user_id is not None and author_id == self_user_id:
        return False
    return author_id in qa_bot_user_ids


def person_wrote(
    message: discord.Message, me: discord.ClientUser | None, settings: Settings
) -> bool:
    """Whether a new message is a person's own in a server, for what listens to every message:
    no webhook, no bot but an allow-listed QA driver, no line of Discord's own (a pin, a join)."""
    if message.guild is None or message.webhook_id is not None:
        return False
    if message.type not in (discord.MessageType.default, discord.MessageType.reply):
        return False
    return not message.author.bot or is_allowed_bot_author(
        author_id=str(message.author.id),
        self_user_id=None if me is None else str(me.id),
        qa_bot_user_ids=() if settings.discord is None else settings.discord.qa_bot_user_ids,
    )


def mentioned_people(message: discord.Message) -> list[str]:
    """Ids of the people a message mentions, once each: not its author, not a bot."""
    people = (u for u in message.mentions if not u.bot and u.id != message.author.id)
    return list(dict.fromkeys(str(u.id) for u in people))


def is_plain_text_mention_candidate(
    *,
    author_is_bot: bool,
    author_is_webhook: bool,
    bot_mentioned: bool,
    guild_id: str | None,
    content: str,
    bot_names: Iterable[str | None],
) -> bool:
    """Pre-DB gate: may a typed "@<bot name>" stand in for a real mention?

    Only a person's guild message that names the bot as text and does not
    already mention it qualifies; the caller then reads the tenant's switch.
    Bots never qualify, allow-listed QA bots included, so no bot (daimon's
    own answers among them) can start a turn by writing the name.
    """
    if bot_mentioned or author_is_bot or author_is_webhook or guild_id is None:
        return False
    return mentions_by_name(content, bot_names)


def is_participation_candidate(
    *,
    may_turn_on: bool,
    author_is_bot: bool,
    bot_mentioned: bool,
    in_thread: bool,
    guild_id: str | None,
) -> bool:
    """Pre-DB gate for organic thread participation: may this unmentioned message be screened?

    Only human-authored, unmentioned messages inside a guild thread qualify,
    and only while a narrower scope could still turn it on (`may_turn_on`: not
    unavailable, not locked Off by the deployment), so it is decidable before any read.
    Bots never qualify, allow-listed QA bots included: they can start only
    addressed turns.
    """
    if not may_turn_on or author_is_bot or bot_mentioned:
        return False
    return in_thread and guild_id is not None


class HintCooldown:
    """At most one hint per key per `cooldown_s`, kept in memory.

    `claim` checks and stamps in one synchronous step, so two messages racing
    in the same thread cannot both win.
    """

    _PRUNE_AT: int = 4096

    def __init__(self, cooldown_s: float) -> None:
        self._cooldown_s = cooldown_s
        self._last: dict[Hashable, float] = {}

    def claim(self, key: Hashable, *, now: float) -> bool:
        last = self._last.get(key)
        if last is not None and now - last < self._cooldown_s:
            return False
        if len(self._last) >= self._PRUNE_AT:
            self._last = {k: t for k, t in self._last.items() if now - t < self._cooldown_s}
        self._last[key] = now
        return True

    def release(self, key: Hashable) -> None:
        """Give a claim back when the hint was not shown after all."""
        self._last.pop(key, None)
