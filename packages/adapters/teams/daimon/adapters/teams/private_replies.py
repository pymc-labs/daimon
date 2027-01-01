"""Replies only their sender sees in a channel or group chat: commands and notices.

Teams' targeted messages show in the thread to one member. Teams refuses one
it cannot deliver (400, 403 `BotNotInConversationRoster`, 404), so every
caller keeps a fallback: a command moves to the sender's 1:1 chat, a notice
posts in the thread as before. A timed-out send gets no fallback: it may
have landed. Commands whose flows live in the 1:1 chat (`setup`'s setup
conversations, `support`'s request) are answered there, as are messages read
from Graph, which carry no Bot Framework id to address. In a group chat,
whose one conversation `new` restarts, `new` is answered privately too.
A command that changes something before it answers (`memory forget-mine
<code>`) is never run twice: a refused answer gets a short notice instead.

Where the process records what its messages came to, every one of these sends asks its
`SendGuard` first, and a message that only the bot could see is never answered openly.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import uuid
import warnings
from collections.abc import Awaitable, Callable, Mapping

import httpx
import structlog
from daimon.adapters.teams.card import notice_card
from daimon.adapters.teams.commands import (
    ANSWERED_IN_CHAT,
    CHANNEL_POINTER,
    NEW_IN_CHANNEL,
    NO_CHAT_ACROSS_ORGS,
    CommandContext,
    CommandHandler,
    parse_command,
)
from daimon.adapters.teams.direct_chats import DirectChats
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.lifecycle import (
    SEND_TIMEOUT_S,
    TEAMS_SEND_ERRORS,
    HandlerRevoked,
    TeamsSender,
    send_error_details,
    sending_while,
)
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.adapters.teams.setup_conversation import route_to_setup
from daimon.core.memory_view import parse_memory_args
from daimon.core.turn.errors import AdmissionDenialReason
from microsoft_teams.api import Account, MessageActivity, MessageActivityInput, SentActivity
from microsoft_teams.apps import ActivityContext
from microsoft_teams.common import ExperimentalWarning

log = structlog.get_logger()

# Generally available in Teams; the SDK still warns on every targeted call.
warnings.filterwarnings(
    "ignore", message=".*ExperimentalTeamsTargeted", category=ExperimentalWarning
)

# Commands answered privately in the thread; the rest keep the 1:1 chat.
IN_THREAD = frozenset(
    {"help", "here", "settings", "model", "memory", "routines", "billing", "privacy"}
)
NOT_YET_PRIVATE = (
    "Private questions aren't supported yet. Mention {bot} here to ask openly, "
    "or ask me in our 1:1 chat."
)
NOT_YET_PRIVATE_FOREIGN = (
    "Private questions aren't supported yet. Mention {bot} here to ask openly."
)
UNSHOWN = "I ran `{name}`, but couldn't show you its result privately here."
# Admission refusals about the sender, not the thread: only they see them.
SENDER_ONLY: frozenset[AdmissionDenialReason] = frozenset(
    {"invoker_not_allowed", "cap_exceeded", "allowance_exhausted"}
)
_TIMEOUTS = (TimeoutError, httpx.TimeoutException)


@dataclasses.dataclass(frozen=True)
class SendGuard:
    """What a process that records its messages asks before each of these sends.

    With one, a command acts once, and nothing about a message that only the bot could see is
    ever posted for everyone.
    """

    #: Whether the handler may still send, asked in the same step as the send.
    live: Callable[[], bool]
    #: Whether a channel and thread may be posted in now, by a fresh read.
    allowed: Callable[[str, str], Awaitable[bool]]

    def attempt(self) -> Callable[[], bool]:
        """`live` for one answer, its fallback included: both share the time of one send."""
        now = asyncio.get_running_loop().time
        by = now() + SEND_TIMEOUT_S
        return lambda: now() < by and self.live()


class TargetedRefused(Exception):
    """Teams refused a command's first private reply: answer it in the 1:1 chat."""


def targeted(
    activity: MessageActivityInput, recipient: Account, *, prompt_id: str | None = None
) -> MessageActivityInput:
    """`activity` for `recipient` only, previewing their targeted prompt `prompt_id`."""
    activity.with_recipient(recipient, is_targeted=True)
    if prompt_id is not None and activity.id is None:
        activity.add_targeted_message_info(prompt_id)
    return activity


def _recipient(inbound: TeamsInbound) -> Account | None:
    if inbound.kind == "dm" or inbound.sender_id is None:
        return None
    return Account(id=inbound.sender_id, aad_object_id=inbound.user_id, name=inbound.user_name)


def _refused(event: str, exc: Exception) -> None:
    status, error_code = send_error_details(exc)
    log.info(event, reason=type(exc).__name__, status=status, error_code=error_code)


@dataclasses.dataclass
class _PrivateSend:
    """`CommandContext.send` into the thread for the sender only."""

    sender: TeamsSender
    inbound: TeamsInbound
    recipient: Account
    landed: bool = False
    #: Keep an answer that Teams refuses, to be posted openly instead.
    keeps: bool = False
    #: The refused answer as its command made it, before it was addressed to one person.
    refused: MessageActivityInput | None = None

    async def __call__(self, activity: MessageActivityInput) -> SentActivity:
        inbound, clean = self.inbound, copy.deepcopy(activity) if self.keeps else None
        prompt = inbound.activity_id if inbound.is_targeted else None
        try:
            sent = await self.sender.send(
                inbound.conversation_id,
                targeted(activity, self.recipient, prompt_id=prompt),
                service_url=inbound.service_url,
            )
        except _TIMEOUTS:
            raise
        except TEAMS_SEND_ERRORS as exc:
            if self.landed:
                raise  # part of the answer is shown: no second copy elsewhere
            _refused("teams.command.targeted_refused", exc)
            self.refused = clean
            raise TargetedRefused from exc
        self.landed = True
        return sent


def unsupported(inbound: TeamsInbound) -> str:
    """What a targeted message that is no command is told."""
    notice = NOT_YET_PRIVATE_FOREIGN if inbound.is_foreign else NOT_YET_PRIVATE
    return notice.format(bot=inbound.bot_name or "daimon")


async def tell_sender_only(
    sender: TeamsSender,
    inbound: TeamsInbound,
    text: str,
    *,
    live: Callable[[], bool],
    error: bool = True,
) -> bool:
    """`text` for `inbound`'s sender alone; True once Teams accepted it.

    Never posted openly: refused, timed out or without an address, it stays unsaid.
    """
    recipient = _recipient(inbound)
    if recipient is None:
        log.info("teams.notice.no_recipient")
        return False
    prompt = inbound.activity_id if inbound.is_targeted else None
    activity = targeted(notice_card(text, error=error), recipient, prompt_id=prompt)
    if not live():
        return False
    try:
        await sender.send(inbound.conversation_id, activity, service_url=inbound.service_url)
    except TEAMS_SEND_ERRORS as exc:
        _refused("teams.notice.targeted_refused", exc)
        return False
    return True


def reply_privately(
    ctx: ActivityContext[MessageActivity], *, guard: SendGuard | None = None
) -> Callable[[str], Awaitable[object]]:
    """A refusal's reply: in a channel or group chat for the sender only, else `ctx.reply`."""
    activity = ctx.activity

    async def reply(text: str) -> object:
        live = (lambda: True) if guard is None else guard.attempt()
        if not live():
            return None
        with sending_while(live):
            return await show(text, live)

    async def show(text: str, live: Callable[[], bool]) -> object:
        if activity.conversation.conversation_type not in ("channel", "groupChat"):
            return await ctx.reply(notice_card(text))
        prompt = activity.id if activity.recipient.is_targeted else None
        try:
            return await ctx.send(targeted(notice_card(text), activity.from_, prompt_id=prompt))
        except _TIMEOUTS:
            raise
        except TEAMS_SEND_ERRORS as exc:
            _refused("teams.refusal.targeted_refused", exc)
            if guard is not None:
                conversation = activity.conversation.id
                if activity.recipient.is_targeted:
                    return None  # only the bot saw the message: its refusal stays unseen too
                if not await guard.allowed(conversation.split(";", 1)[0], conversation):
                    return None
                if not live():
                    return None
            # A plain reply to a targeted message is targeted by the SDK: name the sender openly.
            public = notice_card(text).with_recipient(activity.from_)
            return await ctx.reply(public)

    return reply


class PrivateReplies:
    """Commands and sender-only notices, answered where only the sender sees them."""

    def __init__(
        self,
        *,
        runtime: TeamsRuntime,
        sender: TeamsSender,
        commands: Mapping[str, CommandHandler],
        direct: DirectChats | None,
        is_admin: Callable[[TeamsInbound], Awaitable[bool]],
        guard: SendGuard | None = None,
    ) -> None:
        self._runtime = runtime
        self._sender = sender
        self._commands = commands
        # Opens 1:1 chats for commands sent in a channel; None points the sender there.
        self._direct = direct
        self._is_admin = is_admin
        # Set where the process records what its messages came to (`SendGuard`).
        self._guard = guard

    def command(self, inbound: TeamsInbound) -> tuple[str, str] | None:
        return parse_command(inbound.text, self._commands)

    async def tell_sender(
        self,
        inbound: TeamsInbound,
        text: str,
        *,
        error: bool = True,
        sender: TeamsSender | None = None,
        guard: SendGuard | None = None,
        live: Callable[[], bool] = lambda: True,
    ) -> bool:
        """`text` as a card for `inbound`'s sender only; where Teams refuses that, posted as before.

        `error=False` is for a pointer, not a failure. `live` is asked in the step of each
        send, and with a `guard` whether the place may be posted in is read again before the
        open one. False when nothing was sent.
        """
        post = sender or self._sender
        recipient = _recipient(inbound)
        if recipient is not None:
            prompt = inbound.activity_id if inbound.is_targeted else None
            activity = targeted(notice_card(text, error=error), recipient, prompt_id=prompt)
            if not live():
                return False
            try:
                await post.send(inbound.conversation_id, activity, service_url=inbound.service_url)
                return True
            except _TIMEOUTS:
                raise
            except TEAMS_SEND_ERRORS as exc:
                _refused("teams.notice.targeted_refused", exc)
            if guard is not None and not await guard.allowed(inbound.channel_id, inbound.thread_id):
                return False
        if not live():
            return False
        await post.send(
            inbound.conversation_id,
            notice_card(text, error=error),
            service_url=inbound.service_url,
        )
        return True

    async def _notice(self, inbound: TeamsInbound, text: str, *, error: bool = True) -> None:
        """A notice of `run`, strict about a message that only the bot could see."""
        if (guard := self._guard) is None:
            await self.tell_sender(inbound, text, error=error)
            return
        live = guard.attempt()
        with sending_while(live):
            if inbound.is_targeted:
                await tell_sender_only(self._sender, inbound, text, live=live, error=error)
            else:
                await self.tell_sender(inbound, text, error=error, guard=guard, live=live)

    async def run(
        self, inbound: TeamsInbound, tenant_id: uuid.UUID, command: tuple[str, str] | None
    ) -> None:
        """Run `command`: in a 1:1 chat there, in a channel privately or in the 1:1 chat.

        None answers a targeted question, which no turn takes yet: it would need a
        session of its own, apart from the thread's.
        """
        if command is None:
            await self._notice(inbound, unsupported(inbound))
            return
        name, args = command
        if inbound.kind == "dm":
            routed = await route_to_setup(self._runtime.sessionmaker, inbound, tenant_id)
            await self._invoke(name, args, routed, tenant_id, send=self._public(routed))
            return
        if name == "new" and inbound.kind == "channel":
            await self._notice(inbound, NEW_IN_CHANNEL, error=False)
            return
        recipient = _recipient(inbound)
        private = IN_THREAD | {"new"} if inbound.kind == "group" else IN_THREAD
        if name in private and recipient is not None:
            keeps = name == "new" and self._guard is not None
            send = _PrivateSend(self._sender, inbound, recipient, keeps=keeps)
            live = None if self._guard is None else self._guard.attempt()
            try:
                await self._invoke(name, args, inbound, tenant_id, send=send)
                return
            except TargetedRefused:
                if name == "new":  # it restarts this chat, so it is answered here
                    if self._guard is not None and live is not None:
                        await self._show_refused(inbound, send.refused, self._guard, live)
                        return
                    await self._invoke(name, args, inbound, tenant_id, send=self._public(inbound))
                    return
                if name == "memory" and parse_memory_args(args).kind == "forget_confirm":
                    # It already deleted: a second run would find nothing and say so.
                    # The words to forget stay out of a notice that may be posted openly.
                    shown = f"{name} {args}" if self._guard is None else name
                    await self._notice(inbound, UNSHOWN.format(name=shown))
                    return
                # Otherwise nothing shown yet: answered in full in the 1:1 chat.
        if inbound.is_foreign:
            await self._notice(inbound, NO_CHAT_ACROSS_ORGS.format(name=name))
            return
        chat = await self._direct_chat(inbound)
        pointer = ANSWERED_IN_CHAT if chat else CHANNEL_POINTER
        if chat is None:
            await self._notice(inbound, pointer.format(name=name), error=False)
            return
        # The answer goes to the 1:1 chat, so the pointer is a courtesy: a refused
        # or timed-out one (it may have landed) must not withhold the answer.
        try:
            await self._notice(inbound, pointer.format(name=name), error=False)
        except TEAMS_SEND_ERRORS as exc:
            status, error_code = send_error_details(exc)
            log.info(
                "teams.notice.pointer_failed",
                reason=type(exc).__name__,
                status=status,
                error_code=error_code,
            )
        except HandlerRevoked:
            if self._guard is None or not self._guard.live():
                raise
            log.info("teams.notice.pointer_failed", reason="out of time")
        routed = await route_to_setup(self._runtime.sessionmaker, chat, tenant_id)
        await self._invoke(name, args, routed, tenant_id, send=self._public(routed), asked=inbound)

    async def _show_refused(
        self,
        inbound: TeamsInbound,
        answer: MessageActivityInput | None,
        guard: SendGuard,
        live: Callable[[], bool],
    ) -> None:
        """Post openly the answer Teams would not show to one person, without running it again."""
        if inbound.is_targeted or answer is None:
            return
        if await guard.allowed(inbound.channel_id, inbound.thread_id) and live():
            with sending_while(live):
                await self._public(inbound)(answer)

    def _public(
        self, inbound: TeamsInbound
    ) -> Callable[[MessageActivityInput], Awaitable[SentActivity]]:
        async def send(activity: MessageActivityInput) -> SentActivity:
            return await self._sender.send(
                inbound.conversation_id, activity, service_url=inbound.service_url
            )

        return send

    async def _invoke(
        self,
        name: str,
        args: str,
        inbound: TeamsInbound,
        tenant_id: uuid.UUID,
        *,
        send: Callable[[MessageActivityInput], Awaitable[SentActivity]],
        asked: TeamsInbound | None = None,
    ) -> None:
        await self._commands[name](
            CommandContext(
                inbound=inbound,
                tenant_id=tenant_id,
                args=args,
                is_admin=await self._is_admin(inbound),
                runtime=self._runtime,
                send=send,
                asked_in=asked,
            )
        )

    async def _direct_chat(self, inbound: TeamsInbound) -> TeamsInbound | None:
        """`inbound` moved to its sender's 1:1 chat; None when Teams will not open one."""
        if self._direct is None:
            return None
        live = (lambda: True) if self._guard is None else self._guard.live
        if not live():
            raise HandlerRevoked  # None would have the command answered in another way
        try:
            with sending_while(live):
                member = await self._direct.member(inbound.channel_id, inbound.user_id)
                chat = await self._direct.open_chat(member) if member else None
        except TEAMS_SEND_ERRORS as exc:
            log.info("teams.command.no_direct_chat", reason=type(exc).__name__)
            return None
        if chat is None:
            return None
        return dataclasses.replace(
            inbound,
            kind="dm",
            conversation_id=chat,
            channel_id=chat,
            team_id=None,
            team_group_id=None,
            channel_name=None,
            channel_type=None,
            team_name=None,
            is_targeted=False,
        )
