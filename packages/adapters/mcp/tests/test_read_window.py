"""`read_window`: a whole half-open window of channels and threads, or nothing."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from inspect import Parameter, signature
from types import SimpleNamespace
from typing import Any, cast

import discord
import pytest
from daimon.adapters.mcp.tools._channel_policy import OPEN_READ_POLICY, ChannelReadPolicy
from daimon.adapters.mcp.tools.discord import _visibility, _window
from daimon.adapters.mcp.tools.discord._window import NO_INTENT, walk_window
from daimon.core.permissions import TenantAccessPolicy
from discord.utils import time_snowflake
from fastmcp.exceptions import ToolError

SINCE = datetime(2026, 1, 1, tzinfo=UTC)
UNTIL = SINCE + timedelta(days=1)


def _message(place: SimpleNamespace, at: datetime) -> SimpleNamespace:
    return SimpleNamespace(
        id=time_snowflake(at), channel=place, author=SimpleNamespace(id=7, bot=False, display_name="Ana"),
        webhook_id=None, type=discord.MessageType.default, reference=None,
        message_snapshots=[], created_at=at, content=f"at {at.isoformat()}",
    )  # fmt: skip


class _Place(SimpleNamespace):
    """A channel or thread: its messages, and pages that fail when `fail` is set. Each walk
    stops at `limit`, as discord.py's does."""

    async def history(
        self, *, limit: int | None, after: discord.Object, before: datetime, **_: object
    ) -> AsyncIterator[SimpleNamespace]:
        # synthetic: Discord documents an empty history, not a refusal, without this permission.
        if getattr(self, "history_forbidden", False):
            raise discord.Forbidden(
                cast(Any, SimpleNamespace(status=403, reason="Forbidden")),
                {"message": "Missing Permissions", "code": 50013},
            )
        if hasattr(self, "messages"):
            for message in self.messages[:limit]:
                yield message
            return
        # As discord.py asks: ids after one id and before the start of a time's millisecond.
        ids = range(after.id + 1, time_snowflake(before))
        for at in [at for at in self.times if time_snowflake(at) in ids][:limit]:
            if self.fail:
                raise discord.HTTPException(cast(Any, SimpleNamespace(status=500, reason="x")), "x")
            yield _message(self, at)

    async def archived_threads(self, *, limit: int | None, **_: object) -> AsyncIterator[_Place]:
        # documented: listing public archived threads needs Read Message History.
        if getattr(self, "archive_forbidden", False):
            raise discord.Forbidden(
                cast(Any, SimpleNamespace(status=403, reason="Forbidden")),
                {"message": "Missing Permissions", "code": 50013},
            )
        for t in self.archived[:limit]:
            yield t


def _place(n: int, *times: datetime, parent: int | None = None, **kw: Any) -> _Place:
    born = kw.pop("born", SINCE - timedelta(days=9))
    return _Place(
        id=time_snowflake(born) + n, name=f"p{n}", parent_id=parent, times=list(times),
        archived=[], **{"fail": False, "type": discord.ChannelType.public_thread, **kw},
    )  # fmt: skip


async def _walk(
    parents: list[_Place],
    active: tuple[_Place, ...] = (),
    exclude: frozenset[str] = frozenset(),
    *,
    since: datetime = SINCE,
    until: datetime = UNTIL,
    read_policy: ChannelReadPolicy = OPEN_READ_POLICY,
    bot_read_status: Callable[[_Place, _Place | None], Awaitable[str | None]] | None = None,
) -> _window.Window:
    async def listed() -> tuple[_Place, ...]:
        return active

    async def readable(_place: _Place, _parent: _Place | None) -> str | None:
        return None

    return await walk_window(
        parents,
        listed,
        lambda t: read_policy.allows(str(t.id), str(t.parent_id), public_thread=True),
        since=since,
        until=until,
        exclude=exclude,
        threads=True,
        read_policy=read_policy,
        bot_read_status=bot_read_status or readable,
    )


@pytest.mark.parametrize("microseconds", [0, 456])
async def test_two_windows_that_meet_read_each_message_once(microseconds: int) -> None:
    """Discord times are whole milliseconds; a workflow's own times are not."""
    meet = SINCE + timedelta(days=1, microseconds=microseconds)
    around = [SINCE + timedelta(days=1, milliseconds=n) for n in (-1, 0, 1)]
    room = _place(1, *around)
    later = meet + timedelta(hours=1)
    windows = [await _walk([room], until=meet), await _walk([room], since=meet, until=later)]
    assert [m.at for w in windows for m in w.messages] == [at.isoformat() for at in around]


async def test_a_window_from_discords_first_moment_asks_for_a_real_id() -> None:
    asked: list[int] = []

    class Room(_Place):
        async def history(self, **query: Any) -> AsyncIterator[SimpleNamespace]:
            asked.append(query["after"].id)
            async for message in super().history(**query):
                yield message

    room = Room(**vars(_place(1)))
    await _walk([room], since=datetime(2015, 1, 1, tzinfo=UTC))
    assert asked == [0]


async def test_a_mixed_window_withholds_only_sealed_thread_notices() -> None:
    parent = _place(1)
    sealed, open_thread = (_place(n, parent=parent.id) for n in (2, 3))
    messages = [_message(parent, SINCE + timedelta(seconds=n)) for n in range(3)]
    for message, thread in zip(messages[:2], (sealed, open_thread), strict=True):
        message.type = discord.MessageType.thread_created
        message.reference = SimpleNamespace(
            channel_id=thread.id,
            type=discord.MessageReferenceType.default,
        )
        message.content = thread.name
    messages[2].type = discord.MessageType.thread_created
    messages[2].content = "unknown thread"
    parent.messages = messages
    open_thread.messages = [_message(open_thread, SINCE + timedelta(seconds=3))]
    open_thread.messages[0].type = discord.MessageType.thread_created
    open_thread.messages[0].content = "sealed thread from a public thread"
    open_thread.messages[0].reference = SimpleNamespace(
        channel_id=sealed.id,
        type=discord.MessageReferenceType.default,
    )
    policy = ChannelReadPolicy(TenantAccessPolicy(sealed_channel_ids=(str(sealed.id),)))

    window = await _walk([parent], active=(sealed, open_thread), read_policy=policy)

    assert [message.content for message in window.messages] == [open_thread.name]
    assert [thread.id for thread in window.threads] == [str(open_thread.id)]


async def test_a_forwarded_message_has_no_snapshot_text() -> None:
    parent = _place(1)
    message = _message(parent, SINCE)
    message.content = ""
    message.reference = SimpleNamespace(
        type=discord.MessageReferenceType.forward,
        channel_id=parent.id,
    )
    message.message_snapshots = [SimpleNamespace(content="private snapshot")]
    parent.messages = [message]

    window = await _walk([parent])

    assert len(window.messages) == 1
    assert window.messages[0].forwarded is True
    assert window.messages[0].content == ""


async def test_an_empty_unreadable_room_fails_but_an_empty_readable_room_succeeds() -> None:
    readable, unreadable = _place(1), _place(2)

    async def status(place: _Place, _parent: _Place | None) -> str | None:
        return "history" if place.id == unreadable.id else None

    assert (await _walk([readable], bot_read_status=status)).messages == []
    with pytest.raises(ToolError, match="can't read #p2"):
        await _walk([readable, unreadable], bot_read_status=status)


async def test_an_empty_unreadable_public_thread_fails_the_window() -> None:
    parent = _place(1, SINCE)
    thread = _place(2, parent=parent.id)

    async def status(place: _Place, _parent: _Place | None) -> str | None:
        return "view" if place.id == thread.id else None

    with pytest.raises(ToolError, match="can't view #p2"):
        await _walk([parent], active=(thread,), bot_read_status=status)


async def test_quiet_threads_reuse_each_parent_bot_permission_check() -> None:
    parents = [_place(1), _place(2)]
    threads = tuple(_place(n, parent=parents[n % 2].id) for n in range(100, 1500))
    checked: list[int] = []
    fetched: list[int] = []

    def permissions(place: _Place) -> SimpleNamespace:
        checked.append(place.id)
        return SimpleNamespace(view_channel=True, read_message_history=True)

    for parent in parents:
        parent.permissions_for = lambda _bot, place=parent: permissions(place)

    async def fetch_member(user_id: int) -> SimpleNamespace:
        fetched.append(user_id)
        return SimpleNamespace(id=user_id)

    guild = cast(
        Any,
        SimpleNamespace(
            _state=SimpleNamespace(user=SimpleNamespace(id=17)),
            fetch_member=fetch_member,
        ),
    )
    checker = _visibility._BotReadPermissionCheck(guild)  # pyright: ignore[reportPrivateUsage]
    window = await _walk(parents, active=threads, bot_read_status=checker.missing)

    assert len(window.threads) == 1400
    assert fetched == [17]
    assert sorted(checked) == sorted(parent.id for parent in parents)


async def test_quiet_unreadable_parent_still_fails_the_window() -> None:
    parent = _place(1)
    parent.permissions_for = lambda _bot: SimpleNamespace(
        view_channel=True,
        read_message_history=False,
    )

    async def fetch_member(user_id: int) -> SimpleNamespace:
        return SimpleNamespace(id=user_id)

    guild = cast(
        Any,
        SimpleNamespace(
            _state=SimpleNamespace(user=SimpleNamespace(id=17)),
            fetch_member=fetch_member,
        ),
    )
    checker = _visibility._BotReadPermissionCheck(guild)  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(ToolError, match="can't read #p1"):
        await _walk([parent], bot_read_status=checker.missing)


@pytest.mark.parametrize("refusal", ["archive_forbidden", "history_forbidden"])
async def test_a_refused_parent_page_names_that_room_and_read_permission(refusal: str) -> None:
    first = _place(1, SINCE)
    refused = _place(2, **{refusal: True})

    async def status(place: _Place, _parent: _Place | None) -> str | None:
        return "history" if place.id == refused.id else None

    with pytest.raises(ToolError, match="can't read #p2"):
        await _walk([first, refused], bot_read_status=status)


async def test_an_excluded_room_is_not_asked_for_its_archive() -> None:
    kept = _place(1, SINCE)
    left_out = _place(2, archive_forbidden=True, history_forbidden=True)

    window = await _walk([kept, left_out], exclude=frozenset({str(left_out.id)}))

    assert [row.channel for row in window.messages] == [str(kept.id)]


async def test_a_refused_thread_history_names_the_thread_and_view_permission() -> None:
    parent = _place(1, SINCE)
    refused = _place(2, parent=parent.id, history_forbidden=True)

    async def status(place: _Place, _parent: _Place | None) -> str | None:
        return "view" if place.id == refused.id else None

    with pytest.raises(ToolError, match="can't view #p2"):
        await _walk([parent], active=(refused,), bot_read_status=status)


def test_window_requires_the_bot_permission_check() -> None:
    assert signature(walk_window).parameters["bot_read_status"].default is Parameter.empty


async def test_a_withheld_notice_still_counts_toward_the_message_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent = _place(1)
    sealed = _place(2, parent=parent.id)
    notice = _message(parent, SINCE)
    notice.type = discord.MessageType.thread_created
    notice.reference = SimpleNamespace(
        channel_id=sealed.id,
        type=discord.MessageReferenceType.default,
    )
    parent.messages = [notice, _message(parent, SINCE + timedelta(seconds=1))]
    policy = ChannelReadPolicy(TenantAccessPolicy(sealed_channel_ids=(str(sealed.id),)))
    monkeypatch.setattr(_window, "MAX_MESSAGES", 1)

    with pytest.raises(ToolError, match="Read a shorter one"):
        await _walk([parent], read_policy=policy)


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


async def test_an_excluded_channel_takes_its_threads_with_it() -> None:
    kept, left = _place(1, SINCE), _place(2, SINCE)
    under = _place(3, SINCE, parent=left.id)
    left.archived = [_place(4, SINCE, parent=left.id, archive_timestamp=UNTIL)]
    window = await _walk([kept, left], active=(under,), exclude=frozenset({str(left.id)}))
    assert (window.threads, [m.channel for m in window.messages]) == ([], [str(kept.id)])


async def test_a_private_thread_is_never_read() -> None:
    parent = _place(1)
    private = discord.ChannelType.private_thread
    parent.archived = [_place(2, SINCE, parent=parent.id, archive_timestamp=UNTIL, type=private)]
    window = await _walk([parent], active=(_place(3, SINCE, parent=parent.id, type=private),))
    assert (window.threads, window.messages) == ([], [])


@pytest.mark.parametrize("allowed", [True, False])
def test_a_thread_is_read_only_as_the_read_policy_allows(
    monkeypatch: pytest.MonkeyPatch, allowed: bool
) -> None:
    asked: list[tuple[object, ...]] = []

    def allows(thread: str, parent: str, *, caller_checked: bool, public_thread: bool) -> bool:
        asked.append((thread, parent, caller_checked, public_thread))
        return allowed

    monkeypatch.setattr(_window, "_history_allowed", lambda _p, _m: True)  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]
    parent = _place(1)
    thread = _place(2, parent=parent.id)
    policy = cast(Any, SimpleNamespace(allows=allows))
    assert _window.thread_allowed(thread, [parent], cast(Any, None), policy) is allowed
    assert asked == [(str(thread.id), str(parent.id), True, True)]
    private = _place(3, parent=parent.id, type=discord.ChannelType.private_thread)
    assert not _window.thread_allowed(private, [parent], cast(Any, None), policy)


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
