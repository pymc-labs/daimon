"""Native video blocks: only a backend that watches video reads a clip, within the caps."""

import asyncio
import base64
from typing import Any, cast

import pytest
from daimon.core.media import video
from daimon.core.media.video import (
    MAX_INLINE_VIDEO_BYTES,
    VideoAttachment,
    looks_like_video,
    native_video_blocks,
    sniff_video_media_type,
    takes_video,
    with_native_videos,
)
from daimon.core.turn.io import neutral_inputs
from mux.contracts.actions import UserMessage
from mux.contracts.events import VideoPart
from mux.drivers.gemini.core import MAX_INLINE_VIDEO_BYTES as DRIVER_CAP
from mux.profiles import PROFILES

MP4 = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 16
MOV = b"\x00\x00\x00\x14ftypqt  " + b"\x00" * 16
WEBM = b"\x1a\x45\xdf\xa3" + b"\x00" * 16


READS: list[str] = []


def clip(data: bytes | None, name: str = "clip.mp4", size: int | None = None) -> VideoAttachment:
    async def read() -> bytes | None:
        READS.append(name)
        return data

    return VideoAttachment(name=name, size=size, read=read)


WATCHING = {"gemini.inline_reuse", "selfhosted.loop"}


def test_only_gemini_and_self_hosted_declare_video_input() -> None:
    """Every other profile keeps refusing video blocks, so none is ever built for it."""
    watching = {
        profile.profile_id for profile in PROFILES.values() if takes_video(profile.profile_id)
    }
    assert watching == WATCHING


def test_the_core_cap_never_exceeds_what_the_gemini_driver_accepts() -> None:
    assert MAX_INLINE_VIDEO_BYTES <= DRIVER_CAP


@pytest.mark.parametrize(
    ("data", "expected"),
    [(MP4, "video/mp4"), (MOV, "video/quicktime"), (WEBM, "video/webm"), (b"%PDF-1.7", None)],
)
def test_the_bytes_name_the_video_type(data: bytes, expected: str | None) -> None:
    assert sniff_video_media_type(data) == expected


def test_a_shared_file_is_offered_as_video_by_its_type_or_name() -> None:
    assert looks_like_video("x.bin", "video/mp4; codecs=avc1")
    assert looks_like_video("Screen Recording.MOV", None)
    assert not looks_like_video("notes.pdf", "application/pdf")


async def test_gemini_gets_the_clip_as_a_video_block_and_a_note() -> None:
    result = await native_video_blocks("gemini.inline_reuse", [clip(MP4)])
    [block] = result.blocks
    assert block == {
        "type": "video",
        "source": {
            "type": "base64",
            "media_type": "video/mp4",
            "data": base64.standard_b64encode(MP4).decode(),
        },
        "filename": "clip.mp4",
    }
    assert result.note() == "[attachment] `clip.mp4` also attached as video you can watch directly."


@pytest.mark.parametrize("profile", sorted(set(PROFILES) - WATCHING))
async def test_a_backend_without_video_reads_no_bytes(profile: str) -> None:
    READS.clear()
    result = await native_video_blocks(profile, [clip(MP4)])
    assert result.blocks == () and result.note() == ""
    assert READS == [], "the clip stays a link: it is never downloaded"


async def test_a_self_hosted_model_watches_only_if_it_lists_video() -> None:
    """The admitted model's inputs decide on a self-hosted turn: a text model reads no bytes."""
    READS.clear()
    result = await native_video_blocks("selfhosted.loop", [clip(MP4)], frozenset({"text"}))
    assert result.blocks == () and READS == [], "a model without video gets the link only"
    result = await native_video_blocks("selfhosted.loop", [clip(MP4)], frozenset({"video"}))
    assert result.names == ("clip.mp4",)
    text, media = await with_native_videos(
        "selfhosted.loop", "look", None, [clip(MP4)], frozenset({"text", "image"})
    )
    assert (text, media) == ("look", []), "no note claims a video the model cannot watch"


async def test_too_big_unreadable_or_not_video_stays_a_link_only() -> None:
    async def broken() -> bytes | None:
        raise OSError("gone")

    result = await native_video_blocks(
        "gemini.inline_reuse",
        [
            clip(MP4, "declared-big.mp4", size=MAX_INLINE_VIDEO_BYTES + 1),
            clip(b"\x00" * 32, "not-video.mp4"),
            clip(None, "missing.mp4"),
            VideoAttachment(name="broken.mp4", size=10, read=broken),
            clip(WEBM, "kept.webm"),
        ],
    )
    assert result.names == ("kept.webm",)


async def test_the_byte_cap_holds_across_a_turns_clips(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(video, "MAX_INLINE_VIDEO_BYTES", len(MP4) * 2)
    result = await native_video_blocks(
        "gemini.inline_reuse", [clip(MP4, "a.mp4"), clip(MP4, "b.mp4"), clip(MP4, "c.mp4")]
    )
    assert result.names == ("a.mp4", "b.mp4"), "the third would pass the turn's cap"


def test_a_host_video_block_becomes_a_neutral_video_part() -> None:
    data = base64.standard_b64encode(MP4).decode()
    [message] = neutral_inputs(
        [
            {
                "type": "user.message",
                "content": [
                    {
                        "type": "video",
                        "source": {"type": "base64", "media_type": "video/mp4", "data": data},
                        "filename": "my_clip.mp4",
                    },  # type: ignore[list-item]
                    {"type": "text", "text": "watch"},
                ],
            }
        ]
    )
    assert isinstance(message, UserMessage)
    assert message.content[0] == VideoPart(
        media_type="video/mp4", data_base64=data, filename="my_clip.mp4"
    ), "the clip keeps the person's file name"


async def test_a_turn_keeps_its_images_and_adds_clips_only_where_they_are_watched() -> None:
    image = cast(Any, {"type": "image", "source": {"type": "base64"}})
    text, media = await with_native_videos("gemini.inline_reuse", "look", [image], [clip(MP4)])
    assert [block["type"] for block in media] == ["image", "video"]
    assert text.startswith("look\n\n[attachment] `clip.mp4` also attached as video")
    text, media = await with_native_videos("anthropic.managed_agents", "look", [image], [clip(MP4)])
    assert (text, media) == ("look", [image]), "Managed Agents gets exactly what it did before"


async def test_a_stalled_download_leaves_the_clip_a_link(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(video, "READ_TIMEOUT_S", 0.01)

    async def stalled() -> bytes | None:
        await asyncio.sleep(10)
        return MP4

    result = await native_video_blocks(
        "gemini.inline_reuse",
        [VideoAttachment(name="slow.mp4", size=10, read=stalled), clip(MP4, "fast.mp4")],
    )
    assert result.names == ("fast.mp4",)
