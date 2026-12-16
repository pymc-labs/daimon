"""`read_window`: a whole half-open window of channels and threads, or nothing."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import discord
import pytest
from daimon.adapters.mcp.tools.discord import _window
from daimon.adapters.mcp.tools.discord._window import NO_INTENT, walk_window
from discord.utils import time_snowflake
from fastmcp.exceptions import ToolError

SINCE = datetime(2026, 1, 1, tzinfo=UTC)
UNTIL = SINCE + timedelta(days=1)


def _message(place: SimpleNamespace, at: datetime) -> SimpleNamespace:
    return SimpleNamespace(
        id=time_snowflake(at), channel=place, author=SimpleNamespace(id=7, bot=False),
        webhook_id=None, type=discord.MessageType.default, reference=None,
        message_snapshots=[], created_at=at, content=f"at {at.isoformat()}",
    )  # fmt: skip


class _Place(SimpleNamespace):
    """A channel or thread: its messages, and pages that fail when `fail` is set."""

    async def history(self, **_: object) -> AsyncIterator[SimpleNamespace]:
        for at in self.times:
            if self.fail:
                raise discord.HTTPException(cast(Any, SimpleNamespace(status=500, reason="x")), "x")
            yield _message(self, at)

    async def archived_threads(self, **_: object) -> AsyncIterator[_Place]:
        for t in self.archived:
            yield t


def _place(n: int, *times: datetime, parent: int | None = None, **kw: Any) -> _Place:
    born = kw.pop("born", SINCE - timedelta(days=9))
    return _Place(
        id=time_snowflake(born) + n, name=f"p{n}", parent_id=parent, times=list(times),
        archived=[], type=discord.ChannelType.public_thread, **{"fail": False, **kw},
    )  # fmt: skip


async def _walk(
    parents: list[_Place], active: tuple[_Place, ...] = (), exclude: frozenset[str] = frozenset()
) -> _window.Window:
    async def listed() -> tuple[_Place, ...]:
        return active

    async def may_read(_t: object) -> bool:
        return True

    return await walk_window(
        parents, listed, may_read, since=SINCE, until=UNTIL, exclude=exclude, threads=True
    )


async def test_the_window_holds_since_and_leaves_out_until() -> None:
    times = (SINCE - timedelta(seconds=1), SINCE, UNTIL - timedelta(seconds=1), UNTIL)
    window = await _walk([_place(1, *times)])
    assert [m.at for m in window.messages] == [t.isoformat() for t in times[1:3]]


async def test_every_archived_thread_page_is_read_back_to_since() -> None:
    parent = _place(1)
    ended = SINCE + timedelta(hours=1)
    parent.archived = [
        _place(10 + i, SINCE + timedelta(minutes=i), parent=parent.id, archive_timestamp=ended)
        for i in range(60)
    ] + [_place(99, SINCE, parent=parent.id, archive_timestamp=SINCE - timedelta(days=1))]
    window = await _walk([parent])
    assert len(window.threads) == 60 and len(window.messages) == 60, "past one page of 50"
    assert all(m.parent == str(parent.id) for m in window.messages)


async def test_one_failed_page_returns_nothing() -> None:
    parent = _place(1, SINCE)
    broken = _place(2, SINCE, parent=parent.id, fail=True)
    with pytest.raises(discord.HTTPException):
        await _walk([parent], active=(broken,))


async def test_a_window_over_the_cap_returns_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_window, "MAX_MESSAGES", 1)
    with pytest.raises(ToolError, match="Read a shorter one"):
        await _walk([_place(1, SINCE, SINCE + timedelta(seconds=1))])


async def test_an_excluded_thread_is_left_out() -> None:
    parent = _place(1, SINCE)
    kept, left = (_place(n, SINCE, parent=parent.id) for n in (2, 3))
    window = await _walk([parent], active=(kept, left), exclude=frozenset({str(left.id)}))
    assert [t.id for t in window.threads] == [str(kept.id)]
    assert {m.channel for m in window.messages} == {str(parent.id), str(kept.id)}


async def test_a_bot_without_message_content_reads_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flags = SimpleNamespace(gateway_message_content=False, gateway_message_content_limited=False)

    async def info() -> SimpleNamespace:
        return SimpleNamespace(flags=flags)

    @asynccontextmanager
    async def client(_token: str) -> AsyncIterator[SimpleNamespace]:
        yield SimpleNamespace(application_info=info)

    monkeypatch.setattr(_window, "rest_client", client)
    for helper in ("_require_bot_token", "_require_discord_identity", "_require_guild_id"):
        monkeypatch.setattr(_window, helper, lambda _x: "1")  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]
    with pytest.raises(ToolError, match=NO_INTENT):
        await _window._read_window_impl(  # pyright: ignore[reportPrivateUsage]
            cast(Any, None), cast(Any, None), channels=["1"], since=SINCE.isoformat(), until=UNTIL.isoformat(),
            exclude=[], threads=True, read_policy=cast(Any, None),
        )  # fmt: skip
