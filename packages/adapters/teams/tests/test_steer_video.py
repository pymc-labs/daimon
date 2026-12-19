"""A steered Teams message with a clip is read as a new reply's is: only SharePoint is fetched."""

from __future__ import annotations

import dataclasses

import httpx
import pytest
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.attachments import InboundFile
from daimon.core.media.video import native_video_blocks
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import FakeSender, bot_token, build_teams_runtime, make_inbound

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")

SHAREPOINT = "https://contoso-my.sharepoint.com/personal/u/_layouts/15/download.aspx?tempauth=t"
ELSEWHERE = "https://files.example/clip.mp4"
MP4 = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 16


@pytest.mark.parametrize(("url", "fetched"), [(SHAREPOINT, True), (ELSEWHERE, False)])
async def test_a_clip_in_a_steered_message_is_watched_only_from_sharepoint(
    db_session_factory: async_sessionmaker[AsyncSession], url: str, fetched: bool
) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=MP4)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        teams = TeamsApp(
            runtime=build_teams_runtime(db_session_factory, http_client=http),
            sender=FakeSender(),
            commands={},
            bot_token=bot_token,
        )
        inbound = dataclasses.replace(
            make_inbound("watch this"), files=(InboundFile("shared_file", "clip.mp4", url),)
        )
        load = teams._load(inbound)  # pyright: ignore[reportPrivateUsage]
        assert load is not None
        taken = await load()
        assert [v.name for v in taken.videos] == ["clip.mp4"]
        assert url in taken.text, "the clip keeps its download line"
        assert not seen, "nothing is read for a model that cannot watch"
        watched = await native_video_blocks("selfhosted.loop", taken.videos)
    assert watched.names == (("clip.mp4",) if fetched else ())
    assert len(seen) == fetched, "a host that is not SharePoint is never requested"
