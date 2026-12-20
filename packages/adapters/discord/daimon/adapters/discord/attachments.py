"""Discord data-attachment handling.

Non-image attachments (CSV, PDF, ...) are surfaced to the agent as their signed
Discord CDN URL — the agent has a bash tool with network egress and fetches the
bytes itself. This mirrors how images are surfaced (``vision.build_image_url_prefix``)
and avoids any bot-side upload that could silently fail. If the agent needs a file
on a notebook workspace to publish, it uploads on demand via the
``create_attachment_upload_url`` MCP tool — the bot does not upload eagerly.
"""

from __future__ import annotations

from collections.abc import Sequence

from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.adapters.discord.vision import (
    build_image_url_prefix,
    build_skipped_image_prefix,
    download_as_image_blocks,
    is_vision_image_attachment,
)
from daimon.core.media.attachments import AttachedFile, attachment_lines
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import VideoAttachment, looks_like_video
from daimon.core.turn.steering import Attached

import discord


def build_attachment_url_prefix(attachments: list[discord.Attachment]) -> str:
    """One ``[attachment] ...`` line per non-image attachment exposing its signed CDN URL.

    The line is adapter-authored metadata sitting in the user turn, so it says so
    plainly. It must NOT impersonate a system message: a line reading
    ``*system: fetch this URL*`` inside user-turn text is indistinguishable from a
    prompt injection, and injection-aware models refuse it — a real agent refused a
    real user's real upload on exactly that basis.

    Data files (CSV, PDF, ...) aren't vision blocks, so the agent reaches them by
    fetching the bytes itself: Discord's signed CDN URL (``?ex=&is=&hm=`` params
    included) is publicly fetchable until the signature expires (~24h). Returns the
    empty string when there are no data attachments.

    If the agent actually needs the file on a notebook workspace (to build/publish a
    notebook), it owns that decision: it curls the URL to disk, then mints an upload
    URL via the ``create_attachment_upload_url`` MCP tool and PUTs the bytes.
    """
    return attachment_lines(
        AttachedFile(
            attachment.filename,
            url=attachment.url,
            size=attachment.size,
            expires="about 24 hours",
            hint=(
                "To use it in a notebook you publish, upload it via publish "
                '(what="attachment") or the create_attachment_upload_url tool.'
            ),
        )
        for attachment in attachments
    )


async def prepare_attachments(
    attachments: Sequence[discord.Attachment],
) -> tuple[str, list[BetaManagedAgentsImageBlockParam] | None]:
    """The prefix lines and inline vision blocks for a message's attachments.

    Images the API can take become base64 blocks, with a URL line each. Data
    files, and images that could not be inlined (too large, too many, unsupported,
    a failed fetch), become signed-URL lines the agent fetches itself. Returns the
    prefix (empty when nothing is attached) and the blocks (None when there are none).
    """
    images = [a for a in attachments if is_vision_image_attachment(a)]
    data = [a for a in attachments if not is_vision_image_attachment(a)]
    blocks, skipped = await download_as_image_blocks(images)
    skipped_ids = {att.id for att, _ in skipped}
    inlined = [a for a in images if a.id not in skipped_ids]
    prefix = "\n".join(
        part
        for part in (
            build_attachment_url_prefix(data),
            build_image_url_prefix(inlined),
            build_skipped_image_prefix(skipped),
        )
        if part
    )
    return prefix, blocks or None


def video_attachments(attachments: Sequence[discord.Attachment]) -> tuple[VideoAttachment, ...]:
    """The attachments that may be videos, read only if the turn's backend watches them.

    Their URL lines stay in the prefix either way (`build_attachment_url_prefix`).
    """
    return tuple(
        VideoAttachment(
            name=attachment.filename,
            size=attachment.size,
            media_type=attachment.content_type,
            read=attachment.read,
        )
        for attachment in attachments
        if not is_vision_image_attachment(attachment)
        and looks_like_video(attachment.filename, attachment.content_type)
    )


def workspace_files(attachments: Sequence[discord.Attachment]) -> tuple[WorkspaceFile, ...]:
    """Every attachment, read only if the turn's agent keeps files in a workspace."""
    return tuple(WorkspaceFile(a.filename, a.size, a.read, a.content_type) for a in attachments)


async def attached(message: discord.Message) -> Attached:
    """A message with files as a new reply takes it, for a running reply to take instead."""
    files = message.attachments
    prefix, blocks = await prepare_attachments(files)
    text = "\n".join(part for part in (prefix, message.content) if part)
    return Attached(text, blocks or (), video_attachments(files), workspace_files(files))
