"""Native video input: which clips a turn may carry as video blocks, and the blocks.

Only a profile that declares `video_input` (Gemini, and a self-hosted model that lists video)
takes a video block; every other backend keeps the file's download link, which the turn text
carries anyway. Adapters and `ask_helper` hand candidates in as `VideoAttachment`s with a lazy
`read`, and `native_video_blocks` is the one rule that decides: profile, the admitted model's
inputs where the backend lists them, media type (from the bytes), and a per-turn byte cap,
since inline base64 rides one request.
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Literal, TypedDict

import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core.media.files import (
    FileBlockParam,
    WorkspaceFile,
    safe_filename,
    workspace_file_blocks,
)
from mux.contracts.profile import SUPPORTED
from mux.profiles import get_profile

log = structlog.get_logger(__name__)

VideoMediaType = Literal["video/mp4", "video/quicktime", "video/webm", "video/mpeg", "video/3gpp"]

#: Media types sent as video blocks. Anything else stays a link.
VIDEO_MEDIA_TYPES: frozenset[str] = frozenset(
    {"video/mp4", "video/quicktime", "video/webm", "video/mpeg", "video/3gpp"}
)

#: Raw bytes of video one turn may inline, across all its clips. Base64 makes the
#: request a third larger; a 14.5 MB clip inline was accepted live. The Gemini driver
#: refuses past the same number (`mux.drivers.gemini.core.MAX_INLINE_VIDEO_BYTES`).
MAX_INLINE_VIDEO_BYTES: int = 14_000_000

#: Clips one turn may inline.
MAX_INLINE_VIDEOS: int = 4

#: How long one clip's download may take before the turn goes on with its link only.
READ_TIMEOUT_S: float = 30.0


class VideoSourceParam(TypedDict):
    type: Literal["base64"]
    media_type: VideoMediaType
    data: str


class VideoBlockParam(TypedDict):
    """A video in a host `user.message`. Daimon's own shape, never sent to Managed Agents."""

    type: Literal["video"]
    source: VideoSourceParam
    filename: str  # the shared file's safe name (`safe_filename`)


#: A host `user.message` media block: an image any backend takes, a video, or a file for a
#: self-hosted workspace (`daimon.core.media.files`).
MediaBlockParam = BetaManagedAgentsImageBlockParam | VideoBlockParam | FileBlockParam


@dataclass(frozen=True)
class VideoAttachment:
    """A file that may be a video, and how to read its bytes if it is inlined."""

    name: str
    size: int | None
    read: Callable[[], Awaitable[bytes | None]]
    media_type: str | None = None


def looks_like_video(name: str, media_type: str | None) -> bool:
    """Whether a shared file is worth offering as a video (by its declared type or name)."""
    if media_type is not None and media_type.split(";")[0].strip().lower() in VIDEO_MEDIA_TYPES:
        return True
    return name.lower().rsplit(".", 1)[-1] in {"mp4", "m4v", "mov", "webm", "mpeg", "mpg", "3gp"}


def sniff_video_media_type(data: bytes) -> VideoMediaType | None:
    """Media type from the container's magic bytes, or None if unrecognized."""
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12]
        if brand == b"qt  ":
            return "video/quicktime"
        if brand.startswith(b"3g"):
            return "video/3gpp"
        return "video/mp4"
    if data.startswith(b"\x1a\x45\xdf\xa3"):
        return "video/webm"
    if data.startswith((b"\x00\x00\x01\xba", b"\x00\x00\x01\xb3")):
        return "video/mpeg"
    return None


def build_video_block(data: bytes, media_type: VideoMediaType, name: str) -> VideoBlockParam:
    """A base64 video content block for a `user.message` event, named as the shared file."""
    return VideoBlockParam(
        type="video",
        source=VideoSourceParam(
            type="base64", media_type=media_type, data=base64.standard_b64encode(data).decode()
        ),
        filename=safe_filename(name),
    )


def takes_video(profile: str, model_input: frozenset[str] | None = None) -> bool:
    """Whether a turn on `profile` can carry native video blocks; with `model_input`, the
    admitted model's input kinds where its backend lists them, only if they hold video."""
    return get_profile(profile).support_for("video_input") in SUPPORTED and (
        model_input is None or "video" in model_input
    )


@dataclass(frozen=True)
class NativeVideos:
    blocks: tuple[VideoBlockParam, ...] = ()
    names: tuple[str, ...] = ()

    def note(self) -> str:
        """The line that tells the agent which shared files it can watch."""
        if not self.names:
            return ""
        listed = ", ".join(f"`{name}`" for name in self.names)
        return f"[attachment] {listed} also attached as video you can watch directly."


async def native_video_blocks(
    profile: str,
    videos: Sequence[VideoAttachment],
    model_input: frozenset[str] | None = None,
) -> NativeVideos:
    """The clips a turn on `profile` carries natively, in order, within the caps.

    A clip that is too big, unreadable or not a recognised video is skipped: its link
    stays in the turn text, so nothing is lost. No turn that `takes_video` refuses reads
    any bytes.
    """
    if not videos or not takes_video(profile, model_input):
        return NativeVideos()
    blocks: list[VideoBlockParam] = []
    names: list[str] = []
    budget = MAX_INLINE_VIDEO_BYTES
    for video in videos:
        if len(blocks) >= MAX_INLINE_VIDEOS:
            break
        if video.size is not None and video.size > budget:
            continue
        try:
            async with asyncio.timeout(READ_TIMEOUT_S):
                data = await video.read()
        # A failed or stalled read means a link only; the turn must still run.
        except Exception as error:
            log.warning("video.read_failed", err_type=type(error).__name__)
            continue
        if not data or len(data) > budget:
            continue
        media_type = sniff_video_media_type(data)
        if media_type is None:
            continue
        blocks.append(build_video_block(data, media_type, video.name))
        names.append(video.name)
        budget -= len(data)
    return NativeVideos(tuple(blocks), tuple(names))


async def with_native_videos(
    profile: str,
    user_message: str,
    image_blocks: Sequence[BetaManagedAgentsImageBlockParam] | None,
    videos: Sequence[VideoAttachment],
    model_input: frozenset[str] | None = None,
) -> tuple[str, list[MediaBlockParam]]:
    """A turn's message and media blocks once its videos are resolved for `profile` (and the
    admitted model's `model_input`): the images as given, then each inlined clip, with a line
    naming what it can watch."""
    native = await native_video_blocks(profile, videos, model_input)
    media: list[MediaBlockParam] = [*(image_blocks or []), *native.blocks]
    return (f"{user_message}\n\n{native.note()}" if native.blocks else user_message), media


async def turn_media(
    profile: str,
    user_message: str,
    image_blocks: Sequence[BetaManagedAgentsImageBlockParam] | None,
    videos: Sequence[VideoAttachment],
    files: Sequence[WorkspaceFile],
    model_input: frozenset[str] | None = None,
) -> tuple[str, list[MediaBlockParam]]:
    """A message's text and media blocks, for a new reply or one it steers into a running
    reply: `with_native_videos`, then the files a self-hosted agent saves in its workspace."""
    user_message, media = await with_native_videos(
        profile, user_message, image_blocks, videos, model_input
    )
    media.extend(await workspace_file_blocks(profile, files))
    return user_message, media
