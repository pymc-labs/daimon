"""Discord poster for the shared Managed Agents session-output sweep.

A turn's files go onto its answer: the message that carries the summary line
and the vote emoji. Each file is added by editing that message, so the answer
stays the turn's last word. A file that cannot go there (the message is full,
or the edit fails) is posted on its own, as a reply to the turn that made it.
A file over the guild's upload limit is kept in the session and announced once.
A DM takes the same delivery, under Discord's default upload limit.
Each delivered file is then recorded, and may replace an older copy of the
same document (`document_versions`), once the sweep has cleared the listing.
"""

from __future__ import annotations

import asyncio
import io
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, cast

import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.document_versions import DocumentVersions
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.media.filenames import display_filename_for, sanitize_title
from daimon.core.output_delivery import (
    MAX_BYTES_CEILING,
    DeliverableFile,
    NoticedFiles,
    OutputPostingUnavailable,
    SkippedFile,
    render_skip_notice,
    sweep_outputs,
)
from daimon.core.output_runtime import OutputRuntime
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

log = structlog.get_logger(__name__)
# Discord's limit on attachments per message, counting the ones already there.
MAX_ATTACHMENTS_PER_MESSAGE = 10
# Discord's upload limit where the destination's own is unknown (a DM, or no guild).
DEFAULT_MAX_BYTES_PER_FILE = 10 * 1024 * 1024

# Where a turn's files go: its thread, or the DM it ran in.
type Conversation = discord.Thread | discord.DMChannel
_ATTACH_NOTICE = (
    "I couldn't attach the generated file. This bot needs the Attach Files "
    "permission in this thread."
)


def upload_limit(destination: discord.abc.Messageable) -> int:
    """The most bytes one file may have where ``destination`` takes uploads.

    The guild's own limit, which rises with its boost level, and never above
    Daimon's ceiling. A destination with no guild (a DM) gets Discord's default.
    """
    guild = getattr(destination, "guild", None)
    if guild is None:
        return DEFAULT_MAX_BYTES_PER_FILE
    return min(MAX_BYTES_CEILING, guild.filesize_limit)


@dataclass(frozen=True)
class AnswerMessage:
    """The turn's answer message the sweep attaches files to, and how to edit it.

    ``edit`` is the turn's own post transport edit, so a webhook-posted answer
    is edited through its webhook.
    """

    message_id: int
    edit: Callable[..., Awaitable[discord.Message | None]]


def _attribution(
    thread: Conversation, *, requester_id: int | None, reply_to: int | None
) -> tuple[str | None, dict[str, Any]]:
    """The mention, and the send kwargs, that tie a post to the turn that made it.

    The sweep runs after the turn has let the thread go, so in a shared thread
    a post can land after someone else's question. It replies to ``reply_to``
    and names ``requester_id``, pinging nobody. A reply target deleted since
    is dropped rather than failing the post.
    """
    mention = f"<@{requester_id}>" if requester_id is not None else None
    kwargs: dict[str, Any] = {"allowed_mentions": discord.AllowedMentions.none()}
    if reply_to is not None:
        kwargs["reference"] = discord.MessageReference(
            message_id=reply_to,
            channel_id=thread.id,
            guild_id=thread.guild.id if thread.guild is not None else None,
            fail_if_not_exists=False,
        )
    return mention, kwargs


async def deliver_session_outputs(
    runtime: OutputRuntime,
    thread: Conversation,
    *,
    may_post: Callable[[], Awaitable[bool]],
    notice_thread_ids: set[int],
    noticed_files: NoticedFiles | None = None,
    turn_window: tuple[int, int] | None = None,
    answer: AnswerMessage | None = None,
    requester_id: int | None = None,
    requester_label: str | None = None,
    reply_to: int | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    versions: DocumentVersions | None = None,
) -> None:
    """Attach session outputs to the turn's answer; leave failed uploads listed for retry.

    ``turn_window`` bounds the turn by message id: after its card, before its
    end. A file the agent already attached itself inside it, same name and
    bytes, counts as delivered and is cleared without a second copy.
    Without ``answer``, or when a file cannot be added to it, the file is
    posted on its own. A file over the guild's upload limit stays listed
    and gets one notice per ``noticed_files`` lifetime. A file posted on its
    own, and an oversize notice, reply to the message ``reply_to`` and name
    the user ``requester_id``, whose turn made the file. ``versions`` hears of
    each file delivered here and settles them after the sweep, once each file's
    listing entry is gone, so nothing it does can deliver a file twice.
    """
    session_id = runtime.session_id
    max_bytes = upload_limit(thread)
    mention, attributed = _attribution(thread, requester_id=requester_id, reply_to=reply_to)
    if mention is not None and requester_label:
        mention = requester_label
    # With no turn to tie it to, a file posted on its own is the file alone.
    file_attributed: dict[str, Any] = {"allowed_mentions": discord.AllowedMentions.none()}
    if mention is not None:
        file_attributed = {"content": f"For {mention}", **attributed}
    elif reply_to is not None:
        file_attributed = attributed
    already_posted: dict[tuple[str, int], list[discord.Attachment]] | None = None
    target = _AnswerTarget(thread, answer, session_id=session_id)

    async def check_protection() -> None:
        if not await may_post():
            raise OutputPostingUnavailable("writers_none")

    async def post(file: DeliverableFile) -> None:
        await check_protection()
        name = display_filename_for(file.filename, file.mime_type)
        nonlocal already_posted
        if already_posted is None:
            already_posted = await _own_attachments(thread, window=turn_window)
        if await _same_bytes(
            already_posted.get((_attachment_key(name), file.size_bytes), []), file.content
        ):
            log.info(
                "discord.output_delivery.already_posted",
                session_id=session_id,
                file_id=file.file_id,
                filename=name,
                size_bytes=file.size_bytes,
            )
            return
        landed = await target.attach(file.content, name)
        if landed is None:
            if answer is not None:
                await check_protection()  # the edit may have been refused, not failed
            try:
                sent = await thread.send(
                    file=discord.File(io.BytesIO(file.content), filename=name),
                    **file_attributed,
                )
            except discord.Forbidden as exc:
                raise OutputPostingUnavailable("attach_files_forbidden") from exc
            landed = _Landed(sent, _only_attachment_id(sent))
        if versions is not None:
            versions.landed(
                landed.message,
                landed.attachment_id,
                filename=file.filename,
                shown=name,
                content_type=file.mime_type,
                size_bytes=file.size_bytes,
            )

    async def on_skip(skipped: SkippedFile) -> None:
        await check_protection()
        nonlocal already_posted
        if already_posted is None:
            already_posted = await _own_attachments(thread, window=turn_window)
        name = sanitize_title(skipped.filename)
        if skipped.reason == "oversize" and already_posted.get(
            (_attachment_key(name), skipped.size_bytes)
        ):
            # A tool may have delivered the file before the output sweep.
            # Do not claim that it couldn't be attached after it arrived.
            log.info("discord.output_delivery.skipped_already_posted", filename=name)
            return
        await thread.send(
            view=notice_card(render_skip_notice(skipped, max_bytes=max_bytes, for_whom=mention)),
            **attributed,
        )

    try:
        await sweep_outputs(
            runtime,
            post=post,
            on_skip=on_skip,
            sleep=sleep,
            max_bytes=max_bytes,
            noticed=noticed_files,
            # A DM has no guild, hence no tenant here.
            tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(thread.guild.id))
            if thread.guild is not None
            else None,
            platform="discord",
            sessions=sessions,
        )
    except OutputPostingUnavailable as exc:
        await _notify_unavailable(
            thread,
            str(exc),
            session_id=session_id,
            may_post=may_post,
            notice_thread_ids=notice_thread_ids,
        )
    # Last, so nothing it does delays a file or a notice; files delivered before an
    # abort are delivered all the same.
    if versions is not None:
        await versions.settle()


async def _notify_unavailable(
    thread: Conversation,
    reason: str,
    *,
    session_id: str,
    may_post: Callable[[], Awaitable[bool]],
    notice_thread_ids: set[int],
) -> None:
    """Log an aborted sweep, and ask once per thread for a missing Attach Files permission."""
    log.warning(
        "discord.output_delivery.unavailable",
        session_id=session_id,
        guild_id=thread.guild.id if thread.guild is not None else None,
        reason=reason,
    )
    # A DM has no Attach Files permission to ask for.
    if (
        reason != "attach_files_forbidden"
        or isinstance(thread, discord.DMChannel)
        or thread.id in notice_thread_ids
    ):
        return
    if not await may_post():
        return
    try:
        await thread.send(
            view=notice_card(_ATTACH_NOTICE),
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except discord.HTTPException:
        return
    notice_thread_ids.add(thread.id)


def discord_file(file: DeliverableFile) -> discord.File:
    """An output as a Discord upload, named as interactive turns name it."""
    return discord.File(
        io.BytesIO(file.content), filename=display_filename_for(file.filename, file.mime_type)
    )


async def upload_output_file(destination: discord.abc.Messageable, file: DeliverableFile) -> None:
    """Upload one output with the same filename normalization as interactive turns."""
    await destination.send(file=discord_file(file), allowed_mentions=discord.AllowedMentions.none())


async def deliver_provider_output(
    file: DeliverableFile,
    thread: discord.Thread,
    *,
    session_id: str,
    may_post: Callable[[], Awaitable[bool]],
    answer: AnswerMessage | None = None,
) -> bool:
    """Upload verified neutral output bytes using the existing answer/fallback transport.

    The caller owns provider/session/root validation. This edge never reads a
    provider or interprets a native payload, and never deletes an artifact.
    """
    if (
        not file.content
        or file.size_bytes != len(file.content)
        or file.size_bytes > upload_limit(thread)
        or not await may_post()
    ):
        return False
    name = display_filename_for(file.filename, file.mime_type)
    target = _AnswerTarget(thread, answer, session_id=session_id)
    if await target.attach(file.content, name) is None:
        await upload_output_file(thread, file)
    return True


@dataclass(frozen=True)
class _Landed:
    """The message a delivered file is on, and the file there when it is known."""

    message: discord.Message
    attachment_id: int | None


def _only_attachment_id(message: object) -> int | None:
    """The id of the one file a post carries, when it carries exactly one."""
    attachments = getattr(message, "attachments", None)
    if not isinstance(attachments, list) or len(cast(list[object], attachments)) != 1:
        return None
    found = getattr(cast(list[object], attachments)[0], "id", None)
    return found if isinstance(found, int) else None


def _added(before: discord.Message, after: discord.Message, filename: str) -> int | None:
    """The id of the one attachment `after` gained over `before` under `filename`."""
    known = {attachment.id for attachment in before.attachments}
    added = [
        attachment
        for attachment in after.attachments
        if attachment.id not in known
        and _attachment_key(attachment.filename) == _attachment_key(filename)
    ]
    return added[0].id if len(added) == 1 else None


class _AnswerTarget:
    """Adds files to the answer message, one edit per file.

    One file per edit keeps each upload inside the guild's per-request size
    limit, since the attachments already on the message are kept by reference,
    not uploaded again. Discord replaces the attachment list on edit, so every
    edit passes the current attachments back. The message is fetched fresh,
    because the turn's own copy may predate its table images; after that each
    edit's returned message is the current state. An edit whose outcome is
    unknown is checked against the refetched answer before anything else. Any
    failure turns the target off for the rest of the sweep, and the caller posts
    the file instead.
    """

    def __init__(
        self, thread: Conversation, answer: AnswerMessage | None, *, session_id: str
    ) -> None:
        self._thread = thread
        self._answer = answer
        self._session_id = session_id
        self._message: discord.Message | None = None

    def _give_up(self, reason: str, exc: BaseException | None = None) -> None:
        log.warning(
            "discord.output_delivery.answer_attach_failed",
            session_id=self._session_id,
            reason=reason,
            error_type=type(exc).__name__ if exc is not None else None,
        )
        self._answer = None

    async def attach(self, content: bytes, filename: str) -> _Landed | None:
        """Where the file now is on the answer; None means post it separately."""
        answer = self._answer
        if answer is None:
            return None
        if self._message is None:
            try:
                self._message = await self._thread.fetch_message(answer.message_id)
            except Exception as exc:  # any fetch failure: post the file instead
                self._give_up("fetch_failed", exc)
                return None
        message = self._message
        if len(message.attachments) >= MAX_ATTACHMENTS_PER_MESSAGE:
            log.info(
                "discord.output_delivery.answer_full",
                session_id=self._session_id,
                message_id=message.id,
            )
            return None
        attachments: list[discord.Attachment | discord.File] = [
            *message.attachments,
            discord.File(io.BytesIO(content), filename=filename),
        ]
        try:
            # No replacement post: a webhook answer that cannot be edited must
            # not be sent again as a second copy of the chunk.
            edited = await answer.edit(message, attachments=attachments, _allow_replacement=False)
        except Exception as exc:  # classified below; a post is the fallback either way
            if _refused_before_sending(exc):
                self._give_up("edit_refused", exc)
                return None
            return await self._reconcile(message, content, filename, exc)
        # A same-id result is the message as it now stands; anything else means
        # refetching before the next file rather than trusting a stale list.
        self._message = (
            edited if isinstance(edited, discord.Message) and edited.id == message.id else None
        )
        log.info(
            "discord.output_delivery.attached_to_answer",
            session_id=self._session_id,
            message_id=message.id,
            filename=filename,
        )
        now = self._message
        return _Landed(message, _added(message, now, filename) if now is not None else None)

    async def _reconcile(
        self, before: discord.Message, content: bytes, filename: str, exc: Exception
    ) -> _Landed | None:
        """After an edit whose outcome is unknown, whether the file landed on the answer.

        Any error that reached Discord can follow an applied edit: a timeout, a
        5xx, or a 4xx from discord.py's own retry of a 5xx. Posting then would
        deliver the file twice, and building the next edit from the old
        attachment list would drop it again. So the answer is refetched, the
        file counts as delivered only if an attachment that was not there
        before holds exactly its bytes, and the next edit starts from the
        refetched message. If the answer cannot be read back, the file is
        posted: a duplicate beats a lost file.
        """
        try:
            after = await self._thread.fetch_message(before.id)
        except Exception as fetch_exc:  # unreadable: post the file instead
            self._message = None
            self._give_up("edit_unknown_refetch_failed", fetch_exc)
            return None
        self._message = after
        known = {attachment.id for attachment in before.attachments}
        added = [attachment for attachment in after.attachments if attachment.id not in known]
        found = await _matching(added, content)
        log.warning(
            "discord.output_delivery.answer_edit_uncertain",
            session_id=self._session_id,
            message_id=before.id,
            filename=filename,
            error_type=type(exc).__name__,
            landed=found is not None,
        )
        if found is not None:
            return _Landed(after, found.id)
        self._give_up("edit_failed", exc)
        return None


def _refused_before_sending(exc: Exception) -> bool:
    """Whether the edit failed before any edit request reached Discord.

    Only the transport's own refusals qualify: a ``discord.ClientException``
    with no HTTP error behind it (no webhook token, no channel). Every other
    error, including a final 4xx, may follow an applied edit.
    """
    return isinstance(exc, discord.ClientException) and exc.__cause__ is None


def _attachment_key(filename: str) -> str:
    # Discord stores an attachment's name with spaces turned into underscores.
    return filename.replace(" ", "_").lower()


async def _matching(
    candidates: list[discord.Attachment], content: bytes
) -> discord.Attachment | None:
    """The attachment holding exactly these bytes; an unreadable one does not."""
    for attachment in candidates:
        try:
            if await attachment.read() == content:
                return attachment
        except Exception as exc:  # unreadable counts as different: a duplicate beats a lost file
            log.warning("discord.output_delivery.compare_failed", error_type=type(exc).__name__)
    return None


async def _same_bytes(candidates: list[discord.Attachment], content: bytes) -> bool:
    """Whether one of the attachments holds exactly these bytes; unreadable ones do not."""
    return await _matching(candidates, content) is not None


async def _own_attachments(
    thread: Conversation, *, window: tuple[int, int] | None
) -> dict[tuple[str, int], list[discord.Attachment]]:
    """Each file Daimon attached in the thread inside ``window``, by name and size."""
    if window is None:
        return {}
    me = thread.me.id if isinstance(thread, discord.DMChannel) else thread.guild.me.id
    found: dict[tuple[str, int], list[discord.Attachment]] = {}
    after, before = window
    try:
        async for message in thread.history(
            limit=None, after=discord.Object(id=after), before=discord.Object(id=before)
        ):
            own = message.author.id == me or (
                message.webhook_id is not None and message.application_id == me
            )
            if own:
                for attachment in message.attachments:
                    key = (_attachment_key(attachment.filename), attachment.size)
                    found.setdefault(key, []).append(attachment)
    except discord.HTTPException as exc:
        # Unreadable history: post anyway; a duplicate beats a lost file.
        log.warning("discord.output_delivery.history_failed", error_type=type(exc).__name__)
    return found
