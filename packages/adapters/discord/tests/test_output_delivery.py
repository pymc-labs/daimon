"""Discord adapter delivery through the shared session-output sweep."""

from __future__ import annotations

import asyncio
import re
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.document_versions import (
    CUSTOM_ID_TEMPLATE,
    EARLIER_TEXT,
    GONE,
    DocumentVersions,
    VersionButton,
    started_by_person,
)
from daimon.adapters.discord.output_delivery import (
    MAX_ATTACHMENTS_PER_MESSAGE,
    AnswerMessage,
    deliver_provider_output,
    deliver_session_outputs,
    upload_limit,
)
from daimon.adapters.discord.post_transport import DiscordPostTransport, _webhooks
from daimon.core.discord_card import component_text
from daimon.core.document_versions import FOLD_MAX_BYTES
from daimon.core.features.service import set_workspace_feature
from daimon.core.output_delivery import DeliverableFile, NoticedFiles
from daimon.core.output_runtime import AnthropicOutputRuntime
from daimon.core.stores import delivered_files as delivered_store
from daimon.core.stores.delivered_files import NewDelivery
from daimon.core.turn.output import OutputGate
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from daimon.testing.builders import file_meta
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_tenant
from discord.webhook.async_ import async_context
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 8, 25, 12, tzinfo=UTC)
# The turn's card is message 777; the turn ended a minute after the files were written.
_WINDOW = (777, discord.utils.time_snowflake(NOW + timedelta(minutes=1), high=True))
_MIB = 1024 * 1024


def _client_with_file(
    *, filename: str, size_bytes: int, content: bytes | None = None
) -> tuple[AsyncAnthropic, list[str]]:
    deleted: list[str] = []
    router = MARouter()
    router.add(
        "GET",
        r"/v1/files",
        lambda request, match: list_response(
            [
                file_meta(
                    id="file_chart",
                    created_at=NOW,
                    filename=filename,
                    mime_type="image/png",
                    size_bytes=size_bytes,
                ).model_dump(mode="json")
            ]
        ),
    )
    if content is not None:
        router.add(
            "GET",
            r"/v1/files/([^/]+)/content",
            lambda request, match: httpx.Response(200, content=content),
        )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    return build_fake_anthropic(router.dispatch), deleted


def _thread(limit: int = 10 * _MIB) -> discord.Thread:
    thread = MagicMock(spec=discord.Thread)
    thread.id = 123
    thread.guild.id = 456
    thread.guild.filesize_limit = limit
    thread.send = AsyncMock()
    return cast(discord.Thread, thread)


def _runtime(client: AsyncAnthropic, session_id: str) -> AnthropicOutputRuntime:
    scope = Scope.legacy_host_authorized(call_site="test_discord_output_delivery")
    return AnthropicOutputRuntime(client, session_id, scope=scope)


async def _no_sleep(delay: float) -> None:
    pass


async def _allowed() -> bool:
    return True


async def test_delivers_file_and_deletes_only_after_discord_post() -> None:
    client, deleted = _client_with_file(filename="chart", size_bytes=9, content=b"png-bytes")
    thread = _thread()

    async def send(*args: object, **kwargs: object) -> None:
        assert deleted == [], "MA listing must still exist while Discord posts"
        file = kwargs["file"]
        assert isinstance(file, discord.File)
        assert file.filename == "chart.png"
        assert file.fp.read() == b"png-bytes"

    thread.send = AsyncMock(side_effect=send)
    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    assert thread.send.await_count == 1
    assert deleted == ["file_chart"]


def _history(*messages: object) -> MagicMock:
    async def history(**kwargs: object):
        assert kwargs["after"].id == 777, "only posts after the turn's card count"
        assert kwargs["before"].id == _WINDOW[1], "a later turn's posts never count"
        assert kwargs["limit"] is None, "the whole turn is read"
        for message in messages:
            yield message

    return MagicMock(side_effect=history)


def _posted(
    *,
    author_id: int,
    filename: str,
    size: int,
    content: bytes = b"png-bytes",
    webhook: bool = False,
) -> MagicMock:
    message = MagicMock()
    message.author.id = author_id
    message.webhook_id = 1 if webhook else None
    message.application_id = author_id if webhook else None
    attachment = MagicMock()
    attachment.filename = filename
    attachment.size = size
    attachment.read = AsyncMock(return_value=content)
    message.attachments = [attachment]
    return message


async def test_a_file_the_agent_already_posted_is_cleared_without_a_second_post() -> None:
    client, deleted = _client_with_file(filename="chart", size_bytes=9, content=b"png-bytes")
    thread = _thread()
    thread.guild.me.id = 42
    thread.history = _history(_posted(author_id=42, filename="chart.png", size=9))

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        sleep=_no_sleep,
    )

    assert thread.send.await_count == 0, "the agent's own post already delivered it"
    assert deleted == ["file_chart"], "the listing entry is cleared as delivered"


async def test_a_revised_file_with_the_same_name_and_size_still_posts() -> None:
    client, deleted = _client_with_file(filename="chart", size_bytes=9, content=b"png-bytes")
    thread = _thread()
    thread.guild.me.id = 42
    thread.history = _history(
        _posted(author_id=42, filename="chart.png", size=9, content=b"old-bytes")
    )

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        sleep=_no_sleep,
    )

    assert thread.send.await_count == 1, "different bytes are a new file, never dropped"
    assert deleted == ["file_chart"]


async def test_a_same_named_file_from_someone_else_or_another_size_still_posts() -> None:
    client, deleted = _client_with_file(filename="chart", size_bytes=9, content=b"png-bytes")
    thread = _thread()
    thread.guild.me.id = 42
    thread.history = _history(
        _posted(author_id=7, filename="chart.png", size=9),
        _posted(author_id=42, filename="chart.png", size=10),
    )
    thread.send = AsyncMock(return_value=SimpleNamespace(id=555))

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        sleep=_no_sleep,
    )

    assert thread.send.await_count == 1
    assert deleted == ["file_chart"]


async def test_oversize_uses_guild_limit_posts_skip_notice_and_keeps_the_file() -> None:
    client, deleted = _client_with_file(filename="big chart", size_bytes=10 * _MIB + 1)
    thread = _thread()

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    thread.send.assert_awaited_once()
    assert not thread.send.await_args.args, "the notice is a card, not plain text"
    card = thread.send.await_args.kwargs["view"]
    assert card.to_components()[0]["accent_color"] is None, "a card has no stripe"
    notice = "\n".join(component_text(card.to_components()))
    assert "big_chart" in notice and "10 MB upload limit" in notice
    assert "still saved" in notice and "smaller version" in notice, (
        "the notice says the file was kept and how to get it"
    )
    assert deleted == [], "an oversize file is kept, not deleted after the notice"


@pytest.mark.parametrize(
    "guild_limit, expected",
    [
        (10 * _MIB, 10 * _MIB),
        (50 * _MIB, 50 * _MIB),
        (100 * _MIB, 100 * _MIB),
        (500 * _MIB, 200 * _MIB),
    ],
)
def test_upload_limit_is_the_guilds_and_never_above_the_ceiling(
    guild_limit: int, expected: int
) -> None:
    assert upload_limit(_thread(guild_limit)) == expected


def test_upload_limit_is_discords_default_where_there_is_no_guild() -> None:
    dm = MagicMock(spec=discord.DMChannel)
    dm.guild = None
    thread = _thread()
    thread.guild = None  # pyright: ignore[reportAttributeAccessIssue]
    assert upload_limit(cast(discord.DMChannel, dm)) == 10 * _MIB
    assert upload_limit(thread) == 10 * _MIB


async def test_a_boosted_guild_takes_a_file_the_default_limit_would_skip() -> None:
    client, deleted = _client_with_file(filename="render", size_bytes=40 * _MIB, content=b"video")
    thread = _thread(50 * _MIB)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    files = [c.kwargs["file"] for c in thread.send.await_args_list if "file" in c.kwargs]
    assert [f.filename for f in files] == ["render.png"], "uploaded under the 50 MiB limit"
    assert deleted == ["file_chart"]


async def test_an_unboosted_guild_skips_a_file_a_boosted_one_would_take_and_quotes_its_limit() -> (
    None
):
    client, deleted = _client_with_file(filename="render.mp4", size_bytes=40 * _MIB)
    thread = _thread(10 * _MIB)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    thread.send.assert_awaited_once()
    notice = "\n".join(component_text(thread.send.await_args.kwargs["view"].to_components()))
    assert "40 MB" in notice and "10 MB upload limit" in notice
    assert deleted == [], "the file is kept, not downloaded or deleted"


async def test_a_kept_oversize_file_is_announced_once_across_turns() -> None:
    """Regression for the 2026-10-11 1080p render: the file stays listed, so
    every later turn's sweep sees it again and must not repeat the notice."""
    client, deleted = _client_with_file(filename="render.mp4", size_bytes=182 * _MIB)
    thread = _thread()
    noticed = NoticedFiles()

    for _ in range(3):
        await deliver_session_outputs(
            _runtime(client, "sesn_1"),
            thread,
            may_post=_allowed,
            notice_thread_ids=set(),
            noticed_files=noticed,
            sleep=_no_sleep,
        )

    assert thread.send.await_count == 1, "one notice for the kept file, not one per turn"
    assert deleted == []


async def test_oversize_file_kept_and_normal_file_attached_and_cleared() -> None:
    deleted: list[str] = []
    router = MARouter()
    router.add(
        "GET",
        r"/v1/files",
        lambda request, match: list_response(
            [
                file_meta(
                    id=file_id, created_at=NOW, filename=name, mime_type=mime, size_bytes=size
                ).model_dump(mode="json")
                for file_id, name, mime, size in (
                    ("file_big", "render.mp4", "video/mp4", 12 * _MIB),
                    ("file_ok", "poster.png", "image/png", 9),
                )
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=b"png-bytes"),
    )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    thread = _thread()

    await deliver_session_outputs(
        _runtime(build_fake_anthropic(router.dispatch), "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        noticed_files=NoticedFiles(),
        sleep=_no_sleep,
    )

    sends = thread.send.await_args_list
    files = [call.kwargs["file"] for call in sends if "file" in call.kwargs]
    notices = [
        "\n".join(component_text(call.kwargs["view"].to_components()))
        for call in sends
        if "view" in call.kwargs
    ]
    assert [file.filename for file in files] == ["poster.png"], "the normal file is attached"
    assert len(notices) == 1 and "render.mp4" in notices[0]
    assert deleted == ["file_ok"], "only the delivered file leaves the listing"


@pytest.mark.parametrize(
    "author, size, expected_notices", [(42, 20 * _MIB, 0), (7, 20 * _MIB, 1), (42, 21 * _MIB, 1)]
)
async def test_oversize_notice_does_not_contradict_an_already_delivered_file(
    author: int,
    size: int,
    expected_notices: int,
) -> None:
    client, deleted = _client_with_file(filename="report.zip", size_bytes=20 * _MIB)
    thread = _thread()
    thread.guild.me.id = 42
    thread.history = _history(_posted(author_id=author, filename="report.zip", size=size))
    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        sleep=_no_sleep,
    )
    assert thread.send.await_count == expected_notices
    assert deleted == [], "an oversize file stays listed either way"


async def test_missing_attach_permission_keeps_file_and_posts_one_notice() -> None:
    client, deleted = _client_with_file(filename="chart.png", size_bytes=9, content=b"png-bytes")
    thread = _thread()
    response = MagicMock(status=403, reason="Forbidden")
    forbidden = discord.Forbidden(response, "Missing Permissions")
    notice_thread_ids: set[int] = set()
    thread.send = AsyncMock(side_effect=[forbidden, None, forbidden])

    for _ in range(2):
        await deliver_session_outputs(
            _runtime(client, "sesn_1"),
            thread,
            may_post=_allowed,
            notice_thread_ids=notice_thread_ids,
            sleep=_no_sleep,
        )

    assert deleted == [], "a failed upload remains listed for retry"
    assert 123 in notice_thread_ids
    assert thread.send.await_count == 3
    card = thread.send.await_args_list[1].kwargs["view"]
    assert "Attach Files" in "\n".join(component_text(card.to_components()))


async def test_protected_thread_posts_nothing_and_keeps_file() -> None:
    client, deleted = _client_with_file(filename="chart.png", size_bytes=9, content=b"png-bytes")
    thread = _thread()

    async def protected() -> bool:
        return False

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=protected,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    thread.send.assert_not_awaited()
    assert deleted == [], "protected-channel files remain for a later allowed sweep"


async def test_tool_turn_sweeps_detached_and_same_session_sweeps_chain() -> None:
    from daimon.core.ma_resolver import new_resolver_cache
    from daimon.core.scope import DeploymentDefault
    from daimon.testing.turn_fakes import deps_for

    runtime = discord_runtime(
        settings=MagicMock(),
        anthropic=MagicMock(),
        sessionmaker=MagicMock(),
        notebook_rate_limiter=MagicMock(),
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=deps_for(),
    )
    bot = DaimonBot(runtime=runtime, intents=discord.Intents.default())
    thread = _thread()
    tenant_id = uuid.uuid4()
    text_outcome = RunOutcome(
        TurnState(content=[TextBlock(kind="text", text="done")]),
        "sesn_1",
        None,
        False,
        outputs=_runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
    )
    tool_outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sesn_1",
        None,
        False,
        outputs=_runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
    )
    started = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    calls = 0

    async def sweep(*args: object, **kwargs: object) -> None:
        nonlocal calls
        index = calls
        calls += 1
        started[index].set()
        await release[index].wait()

    with patch("daimon.adapters.discord.bot.deliver_session_outputs", side_effect=sweep):
        bot._schedule_output_sweep(text_outcome, thread=thread, tenant_id=tenant_id)  # pyright: ignore[reportPrivateUsage]
        assert bot._output_sweeps == {}  # pyright: ignore[reportPrivateUsage]
        bot._schedule_output_sweep(tool_outcome, thread=thread, tenant_id=tenant_id)  # pyright: ignore[reportPrivateUsage]
        await started[0].wait()
        bot._schedule_output_sweep(tool_outcome, thread=thread, tenant_id=tenant_id)  # pyright: ignore[reportPrivateUsage]
        await asyncio.sleep(0)
        assert calls == 1, "the successor must wait for the first sweep"
        release[0].set()
        await started[1].wait()
        release[1].set()
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]
        await asyncio.sleep(0)
        assert bot._output_sweeps == {}  # pyright: ignore[reportPrivateUsage]


async def test_the_sweep_names_the_turns_person_and_replies_to_their_message() -> None:
    from .harness import make_bot

    bot = make_bot(MagicMock())
    thread = _thread()
    outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sesn_1",
        None,
        False,
        outputs=_runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
    )
    lifecycle = MagicMock(output_authorization=None)
    lifecycle.requester_id = 4242
    lifecycle.files_reply_to = MagicMock(return_value=5150)

    with patch("daimon.adapters.discord.bot.deliver_session_outputs") as deliver:
        bot._schedule_output_sweep(  # pyright: ignore[reportPrivateUsage]
            outcome, thread=thread, tenant_id=uuid.uuid4(), lifecycle=lifecycle
        )
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]

    lifecycle.files_reply_to.assert_called_once_with(thread.id)
    assert deliver.await_args.kwargs["requester_id"] == 4242
    assert deliver.await_args.kwargs["reply_to"] == 5150


async def test_a_sweep_that_fails_outright_is_an_ops_issue() -> None:
    from daimon.core.ma_identity import derive_tenant_uuid

    from .harness import make_bot

    bot = make_bot(MagicMock())
    thread = _thread()
    outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sesn_1",
        None,
        False,
        outputs=_runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
    )
    with (
        patch("daimon.adapters.discord.bot.deliver_session_outputs", side_effect=OSError),
        patch("daimon.adapters.discord.bot.report_ops_event") as report,
    ):
        bot._schedule_output_sweep(outcome, thread=thread, tenant_id=uuid.uuid4())  # pyright: ignore[reportPrivateUsage]
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]

    event = report.call_args.args[1]
    assert (event.code, event.tenant_id, event.reason, event.session_id) == (
        "delivery.output_failed",
        derive_tenant_uuid(platform="discord", workspace_id="456"),
        "OSError",
        "sesn_1",
    )


# --- Files go onto the turn's answer -----------------------------------------

_ANSWER_ID = 888


def _client_with_files(
    *files: tuple[str, str, bytes, datetime],
) -> tuple[AsyncAnthropic, list[str]]:
    """A session listing of ``(file id, filename, bytes, created_at)`` entries."""
    deleted: list[str] = []
    contents = {file_id: content for file_id, _name, content, _at in files}
    router = MARouter()
    router.add(
        "GET",
        r"/v1/files",
        lambda request, match: list_response(
            [
                file_meta(
                    id=file_id,
                    created_at=created_at,
                    filename=filename,
                    mime_type="application/pdf",
                    size_bytes=len(content),
                ).model_dump(mode="json")
                for file_id, filename, content, created_at in files
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=contents[match.group(1)]),
    )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    return build_fake_anthropic(router.dispatch), deleted


_attachment_ids = iter(range(5000, 10**6))


def _attachment(filename: str, content: bytes = b"") -> MagicMock:
    attachment = MagicMock(spec=discord.Attachment)
    attachment.id = next(_attachment_ids)
    attachment.filename = filename
    attachment.size = len(content)
    attachment.read = AsyncMock(return_value=content)
    return attachment


def _answer_message(attachments: list[object]) -> MagicMock:
    message = MagicMock(spec=discord.Message)
    message.id = _ANSWER_ID
    message.attachments = attachments
    return message


def _window_after(created_at: datetime) -> tuple[int, int]:
    """A turn window that closed a minute after ``created_at``."""
    end = discord.utils.time_snowflake(created_at + timedelta(minutes=1), high=True)
    return (777, end)


def _answer_thread(fetched: MagicMock) -> discord.Thread:
    thread = _thread()
    thread.guild.me.id = 42
    thread.fetch_message = AsyncMock(return_value=fetched)

    async def history(**kwargs: object):
        return
        yield

    thread.history = MagicMock(side_effect=history)
    return thread


def _recording_edit(
    deleted: list[str],
) -> tuple[AnswerMessage, list[tuple[object, dict[str, object]]]]:
    """An answer edit that records each call and returns the message as it now stands."""
    calls: list[tuple[object, dict[str, object]]] = []

    async def edit(message: object, **kwargs: object) -> discord.Message:
        calls.append((message, {**kwargs, "_deleted_at_edit": list(deleted)}))
        attachments = cast(list[object], kwargs["attachments"])
        kept = [a for a in attachments if not isinstance(a, discord.File)]
        added = [_attachment(f.filename) for f in attachments if isinstance(f, discord.File)]
        return cast(discord.Message, _answer_message([*kept, *added]))

    return AnswerMessage(message_id=_ANSWER_ID, edit=edit), calls


async def test_files_are_added_to_the_answer_keeping_what_is_already_there() -> None:
    client, deleted = _client_with_files(
        ("file_a", "brief_short.pdf", b"pdf-a", NOW),
        ("file_b", "chart.pdf", b"pdf-b", NOW),
    )
    table = _attachment("table.png")
    thread = _answer_thread(_answer_message([table]))
    answer, calls = _recording_edit(deleted)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_window_after(NOW),
        answer=answer,
        sleep=_no_sleep,
    )

    thread.send.assert_not_awaited()
    cast(AsyncMock, thread.fetch_message).assert_awaited_once_with(_ANSWER_ID)
    assert len(calls) == 2, "one edit per file"
    first, second = (kwargs for _message, kwargs in calls)
    assert first["_allow_replacement"] is False, "an uneditable answer is never reposted"
    first_kept = cast(list[object], first["attachments"])
    assert first_kept[0] is table, "the table image stays on the answer"
    assert first["_deleted_at_edit"] == [], "the listing entry outlives the edit"
    second_list = cast(list[object], second["attachments"])
    assert [getattr(a, "filename", None) for a in second_list] == [
        "table.png",
        "brief_short.pdf",
        "chart.pdf",
    ], "each edit starts from the message the previous edit returned"
    assert sorted(deleted) == ["file_a", "file_b"]


async def test_a_failed_answer_edit_posts_the_file_and_never_reposts_the_answer() -> None:
    """Identity on: the answer is a webhook message, and its webhook token is gone."""
    _webhooks.clear()
    client, deleted = _client_with_files(("file_a", "brief_short.pdf", b"pdf-a", NOW))
    fetched = _answer_message([])
    fetched.webhook_id = 30
    fetched.application_id = 10
    thread = _answer_thread(fetched)
    thread.parent = MagicMock(spec=discord.TextChannel)
    thread.parent.id = 20
    thread.locked = False
    bot = MagicMock()
    bot.application_id = 10
    bot.http.channel_webhooks = AsyncMock(return_value=[])
    transport = DiscordPostTransport(
        bot, thread, name="Research", avatar_url=None, builtin=False, identity_enabled=True
    )
    transport_send = AsyncMock()
    transport.send = transport_send

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_window_after(NOW),
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=transport.edit),
        sleep=_no_sleep,
    )

    transport_send.assert_not_awaited()
    thread.send.assert_awaited_once()
    sent = thread.send.await_args.kwargs
    assert set(sent) == {"file", "allowed_mentions"}
    assert sent["allowed_mentions"].everyone is False
    assert sent["file"].filename == "brief_short.pdf"
    assert deleted == ["file_a"]


async def test_after_one_failed_edit_the_rest_post_on_their_own() -> None:
    client, deleted = _client_with_files(
        ("file_a", "a.pdf", b"pdf-a", NOW), ("file_b", "b.pdf", b"pdf-b", NOW)
    )
    thread = _answer_thread(_answer_message([]))
    edit = AsyncMock(side_effect=discord.ClientException("own webhook token unavailable"))

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_window_after(NOW),
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=edit),
        sleep=_no_sleep,
    )

    assert edit.await_count == 1, "a broken answer is not retried for every file"
    assert thread.send.await_count == 2
    assert sorted(deleted) == ["file_a", "file_b"]


async def test_files_past_the_ten_attachment_limit_post_on_their_own() -> None:
    client, deleted = _client_with_files(
        ("file_a", "a.pdf", b"pdf-a", NOW), ("file_b", "b.pdf", b"pdf-b", NOW)
    )
    existing = [_attachment(f"table{i}.png") for i in range(MAX_ATTACHMENTS_PER_MESSAGE - 1)]
    thread = _answer_thread(_answer_message(list(existing)))
    answer, calls = _recording_edit(deleted)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_window_after(NOW),
        answer=answer,
        sleep=_no_sleep,
    )

    assert len(calls) == 1, "the first file fills the answer's last slot"
    assert len(cast(list[object], calls[0][1]["attachments"])) == MAX_ATTACHMENTS_PER_MESSAGE
    thread.send.assert_awaited_once()
    assert thread.send.await_args.kwargs["file"].filename == "b.pdf"
    assert sorted(deleted) == ["file_a", "file_b"]


async def test_a_file_the_agent_already_sent_is_not_added_to_the_answer() -> None:
    client, deleted = _client_with_files(("file_chart", "chart.pdf", b"png-bytes", NOW))
    thread = _answer_thread(_answer_message([]))
    window = _window_after(NOW)
    agent_post = _posted(author_id=42, filename="chart.pdf", size=9)

    async def history(**kwargs: object):
        assert kwargs["after"].id == window[0]
        yield agent_post

    thread.history = MagicMock(side_effect=history)
    edit = AsyncMock()

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=window,
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=edit),
        sleep=_no_sleep,
    )

    edit.assert_not_awaited()
    thread.send.assert_not_awaited()
    assert deleted == ["file_chart"], "the agent's own post delivered it"


async def test_an_answer_that_cannot_be_fetched_falls_back_to_a_post() -> None:
    client, deleted = _client_with_files(("file_a", "a.pdf", b"pdf-a", NOW))
    thread = _answer_thread(_answer_message([]))
    thread.fetch_message = AsyncMock(
        side_effect=discord.NotFound(MagicMock(status=404), "Unknown Message")
    )
    edit = AsyncMock()

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_window_after(NOW),
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=edit),
        sleep=_no_sleep,
    )

    edit.assert_not_awaited()
    thread.send.assert_awaited_once()
    assert deleted == ["file_a"]


class _ServerAnswer:
    """Discord's copy of the answer: an edit applies here even when its response fails.

    ``meanwhile`` is another writer's attachment that lands on the answer while
    the edit is in flight.
    """

    def __init__(
        self,
        fail_after_apply: list[BaseException],
        *,
        apply: bool = True,
        meanwhile: MagicMock | None = None,
    ) -> None:
        self.attachments: list[object] = []
        self._fail = fail_after_apply
        self._apply = apply
        self._meanwhile = meanwhile
        self.edits = 0

    def message(self) -> MagicMock:
        return _answer_message(list(self.attachments))

    async def fetch(self, message_id: int) -> MagicMock:
        assert message_id == _ANSWER_ID
        return self.message()

    async def edit(self, message: object, **kwargs: object) -> discord.Message:
        self.edits += 1
        assert kwargs["_allow_replacement"] is False
        if self._apply:
            new: list[object] = []
            for item in cast(list[object], kwargs["attachments"]):
                if isinstance(item, discord.File):
                    new.append(_attachment(item.filename, item.fp.read()))
                else:
                    new.append(item)
            self.attachments = new
        if self._meanwhile is not None:
            self.attachments.append(self._meanwhile)
            self._meanwhile = None
        if self._fail:
            raise self._fail.pop(0)
        return cast(discord.Message, self.message())


def _server_error(status: int) -> discord.HTTPException:
    return discord.DiscordServerError(MagicMock(status=status, reason="Gateway Timeout"), "")


def _forbidden() -> discord.HTTPException:
    # What surfaces when discord.py retried a 504 itself and the retry got a 403.
    return discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "Missing Access")


_UNCERTAIN = pytest.mark.parametrize(
    "failure",
    [TimeoutError(), _server_error(504), _forbidden()],
    ids=["timeout", "504", "504-retried-then-403"],
)


@_UNCERTAIN
async def test_an_edit_that_applied_before_failing_counts_and_keeps_the_file(
    failure: BaseException,
) -> None:
    """The response failed but Discord applied the edit: no second copy, and the
    next edit starts from the answer as it now stands, so the file stays on it.
    A final 4xx proves nothing: discord.py retries a 5xx itself, so [504, 403]
    surfaces as a 403 after the first attempt already applied."""
    client, deleted = _client_with_files(
        ("file_a", "a.pdf", b"pdf-a", NOW), ("file_b", "b.pdf", b"pdf-bb", NOW)
    )
    server = _ServerAnswer([failure])
    thread = _answer_thread(server.message())
    thread.fetch_message = AsyncMock(side_effect=server.fetch)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=server.edit),
        sleep=_no_sleep,
    )

    assert sorted(a.filename for a in cast(list[MagicMock], server.attachments)) == [
        "a.pdf",
        "b.pdf",
    ], "each file is on the answer exactly once"
    thread.send.assert_not_awaited()
    assert sorted(deleted) == ["file_a", "file_b"]


@_UNCERTAIN
async def test_an_edit_that_never_applied_falls_back_to_one_post(failure: BaseException) -> None:
    client, deleted = _client_with_files(("file_a", "a.pdf", b"pdf-a", NOW))
    server = _ServerAnswer([failure], apply=False)
    thread = _answer_thread(server.message())
    thread.fetch_message = AsyncMock(side_effect=server.fetch)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=server.edit),
        sleep=_no_sleep,
    )

    assert server.attachments == [], "the answer never got it"
    thread.send.assert_awaited_once()
    assert thread.send.await_args.kwargs["file"].filename == "a.pdf"
    assert deleted == ["file_a"]


async def test_a_same_named_file_with_other_bytes_on_the_answer_does_not_count() -> None:
    """Another writer adds an attachment with the same name and size while the
    edit fails unapplied: only the file's exact bytes confirm delivery, so it is
    posted, and its listing entry goes only after that post."""
    client, deleted = _client_with_files(("file_a", "a.pdf", b"pdf-a", NOW))
    impostor = _attachment("a.pdf", b"pdf-z")
    server = _ServerAnswer([TimeoutError()], apply=False, meanwhile=impostor)
    thread = _answer_thread(server.message())
    thread.fetch_message = AsyncMock(side_effect=server.fetch)
    deleted_at_post: list[list[str]] = []

    async def send(**kwargs: object) -> None:
        deleted_at_post.append(list(deleted))

    thread.send = AsyncMock(side_effect=send)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=server.edit),
        sleep=_no_sleep,
    )

    impostor.read.assert_awaited()
    thread.send.assert_awaited_once()
    assert thread.send.await_args.kwargs["file"].filename == "a.pdf"
    assert deleted_at_post == [[]], "the listing entry outlives the fallback post"
    assert deleted == ["file_a"]


async def test_neutral_bytes_edit_answer_preserving_existing_attachment() -> None:
    content = b"\x89PNG\r\n\x1a\n\x00real-provider-bytes"
    existing = _attachment("earlier.pdf", b"existing")
    server = _ServerAnswer([])
    server.attachments = [existing]
    thread = _answer_thread(server.message())
    assert await deliver_provider_output(
        DeliverableFile("neutral:openai:root:image", "chart", "image/png", len(content), content),
        thread,
        session_id="session-openai",
        may_post=_allowed,
        answer=AnswerMessage(message_id=_ANSWER_ID, edit=server.edit),
    )
    assert len(server.attachments) == 2
    assert server.attachments[0] is existing
    attachment = server.attachments[1]
    assert isinstance(attachment, discord.Attachment)
    assert attachment.filename == "chart.png"
    assert await attachment.read() == content
    thread.send.assert_not_awaited()  # type: ignore[attr-defined]


@pytest.mark.parametrize("size,limit,allowed", [(1, 100, True), (3, 2, True), (3, 100, False)])
async def test_neutral_invalid_oversize_or_protected_bytes_never_upload(
    size: int, limit: int, allowed: bool
) -> None:
    thread = _thread(limit)

    async def may_post() -> bool:
        return allowed

    assert not await deliver_provider_output(
        DeliverableFile("neutral:gemini:root:image", "chart.png", "image/png", size, b"png"),
        thread,
        session_id="session-gemini",
        may_post=may_post,
    )
    thread.send.assert_not_awaited()  # type: ignore[attr-defined]


async def test_neutral_answer_full_falls_back_to_real_discord_file() -> None:
    thread = _answer_thread(_answer_message([_attachment("old.txt") for _ in range(10)]))
    answer, edits = _recording_edit([])
    assert await deliver_provider_output(
        DeliverableFile("neutral:gemini:root:file", "report", "text/plain", 4, b"data"),
        thread,
        session_id="session-gemini",
        may_post=_allowed,
        answer=answer,
    )
    assert not edits
    file = thread.send.call_args.kwargs["file"]  # type: ignore[attr-defined]
    assert isinstance(file, discord.File)
    assert (file.filename, file.fp.read()) == ("report.txt", b"data")


def _per_session_client(files: dict[str, tuple[str, int]]) -> AsyncAnthropic:
    """Fake MA where each session lists only its own file, as the Files API scopes them.

    ``files`` maps a session id to its (filename, size); a file leaves its
    listing once deleted.
    """
    deleted: set[str] = set()
    router = MARouter()

    def list_files(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        session_id = request.url.params["scope_id"]
        filename, size = files[session_id]
        file_id = f"file_{session_id}"
        if file_id in deleted:
            return list_response([])
        return list_response(
            [
                file_meta(
                    id=file_id,
                    created_at=NOW,
                    filename=filename,
                    mime_type="application/pdf",
                    size_bytes=size,
                ).model_dump(mode="json")
            ]
        )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.add(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router.add("GET", r"/v1/files", list_files)
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=b"pdf"),
    )
    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    return build_fake_anthropic(router.dispatch)


_ALICE, _BOB = 1111, 2222
_ALICE_ASKED, _BOB_ASKED = 5001, 5002
_ALICE_ANSWER, _BOB_ANSWER = 6001, 6002


async def _overlapping_sweeps(
    thread: discord.Thread,
    client: AsyncAnthropic,
    *,
    alice_answer: AnswerMessage | None,
    bob_answer: AnswerMessage | None,
) -> list[str]:
    """Alice's sweep settles while Bob's turn runs and sweeps in the same thread.

    Returns the order files and notices reached the thread.
    """
    bob_done = asyncio.Event()
    alice_settling = asyncio.Event()

    async def alice_settles(delay: float) -> None:
        # The real settle floor is 6 s, by when the thread is free and Bob's
        # queued turn runs on his own session.
        alice_settling.set()
        await bob_done.wait()

    alice = asyncio.create_task(
        deliver_session_outputs(
            _runtime(client, "sesn_alice"),
            thread,
            may_post=_allowed,
            notice_thread_ids=set(),
            answer=alice_answer,
            requester_id=_ALICE,
            reply_to=_ALICE_ASKED,
            sleep=alice_settles,
        )
    )
    await alice_settling.wait()
    for session_id in ("sesn_bob", "sesn_bob_big"):
        await deliver_session_outputs(
            _runtime(client, session_id),
            thread,
            may_post=_allowed,
            notice_thread_ids=set(),
            answer=bob_answer,
            requester_id=_BOB,
            reply_to=_BOB_ASKED,
            sleep=_no_sleep,
        )
    bob_done.set()
    await alice
    order: list[str] = []
    for call in thread.send.await_args_list:
        file = call.kwargs.get("file")
        order.append(
            file.filename
            if file is not None
            else "\n".join(component_text(call.kwargs["view"].to_components()))
        )
    return order


def _assert_attributed(call: Any, *, user: int, asked: int) -> None:
    kwargs = call.kwargs
    text = (
        kwargs["content"]
        if "file" in kwargs
        else "\n".join(component_text(kwargs["view"].to_components()))
    )
    assert text.startswith(f"For <@{user}>"), "the post names whose turn made it"
    reference = kwargs["reference"]
    assert isinstance(reference, discord.MessageReference)
    assert (reference.message_id, reference.channel_id) == (asked, 123)
    assert reference.fail_if_not_exists is False, "a deleted message must not lose the file"
    mentions = kwargs["allowed_mentions"]
    assert mentions.users is False and mentions.replied_user is False, "nobody is pinged"


async def test_overlapping_turns_post_each_file_as_a_reply_to_its_own_turn() -> None:
    """#788, Discord fallback: no answer to attach to (Bob) and a full answer
    (Alice). Alice's file lands after Bob's, yet each post replies to the
    message that asked for it and names its person."""
    client = _per_session_client(
        {
            "sesn_alice": ("alice_report.pdf", 3),
            "sesn_bob": ("bob_chart.pdf", 3),
            "sesn_bob_big": ("bob_dump.pdf", 11 * _MIB),
        }
    )
    full = [_attachment(f"table{i}.png") for i in range(MAX_ATTACHMENTS_PER_MESSAGE)]
    alice_full = _answer_message(full)
    alice_full.id = _ALICE_ANSWER
    thread = _answer_thread(alice_full)
    alice_answer, alice_edits = _recording_edit([])

    order = await _overlapping_sweeps(thread, client, alice_answer=alice_answer, bob_answer=None)

    assert alice_edits == [], "a full answer takes no more files"
    assert order[0] == "bob_chart.pdf" and order[-1] == "alice_report.pdf", order
    bob_post, bob_notice, alice_post = thread.send.await_args_list
    _assert_attributed(bob_post, user=_BOB, asked=_BOB_ASKED)
    _assert_attributed(alice_post, user=_ALICE, asked=_ALICE_ASKED)
    _assert_attributed(bob_notice, user=_BOB, asked=_BOB_ASKED)
    assert "`bob_dump.pdf` is 11 MB" in "\n".join(
        component_text(bob_notice.kwargs["view"].to_components())
    )


async def test_overlapping_turns_attach_each_file_to_its_own_answer() -> None:
    """#788, Discord main path: each sweep edits its own turn's answer, so
    Alice's late file goes on Alice's answer, never under Bob's."""
    client = _per_session_client(
        {
            "sesn_alice": ("alice_report.pdf", 3),
            "sesn_bob": ("bob_chart.pdf", 3),
            "sesn_bob_big": ("bob_dump.pdf", 1),
        }
    )
    answers = {_ALICE_ANSWER: _answer_message([]), _BOB_ANSWER: _answer_message([])}
    for message_id, message in answers.items():
        message.id = message_id
    thread = _answer_thread(answers[_ALICE_ANSWER])
    thread.fetch_message = AsyncMock(side_effect=lambda message_id: answers[message_id])
    edited: list[tuple[int, str]] = []

    async def edit(message: discord.Message, **kwargs: object) -> discord.Message:
        files = [
            a for a in cast(list[object], kwargs["attachments"]) if isinstance(a, discord.File)
        ]
        edited.extend((message.id, file.filename) for file in files)
        return message

    await _overlapping_sweeps(
        thread,
        client,
        alice_answer=AnswerMessage(message_id=_ALICE_ANSWER, edit=edit),
        bob_answer=AnswerMessage(message_id=_BOB_ANSWER, edit=edit),
    )

    thread.send.assert_not_awaited()
    assert edited == [
        (_BOB_ANSWER, "bob_chart.pdf"),
        (_BOB_ANSWER, "bob_dump.pdf"),
        (_ALICE_ANSWER, "alice_report.pdf"),
    ]


def test_selfhosted_tool_turn_when_outputs_then_schedules_sweep() -> None:
    """A self-hosted tool turn with an outputs runtime sweeps its files like any provider."""
    bot = MagicMock(spec=DaimonBot)
    outputs = MagicMock(session_id="sh_session_test")
    outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tool", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sh_session_test",
        None,
        False,
        outputs=outputs,
    )
    DaimonBot._schedule_output_sweep(  # pyright: ignore[reportPrivateUsage]
        bot, outcome, thread=_thread(), tenant_id=uuid.uuid4()
    )
    queued = bot._queue_output_sweep  # pyright: ignore[reportPrivateUsage]
    queued.assert_called_once()
    assert queued.call_args.args[1] is outputs, "the sweep must read the turn's own outputs"
    owner = queued.call_args.kwargs["owner"]
    assert owner.person_started is False, "a turn not marked as a person's never folds"


# --- Direct messages ----------------------------------------------------------


def _dm() -> discord.DMChannel:
    channel = MagicMock(spec=discord.DMChannel)
    channel.id = 321
    channel.guild = None
    channel.me.id = 42
    channel.send = AsyncMock()
    return cast(discord.DMChannel, channel)


async def test_a_dm_gets_the_file_and_the_listing_entry_is_cleared() -> None:
    client, deleted = _client_with_file(filename="clip", size_bytes=9, content=b"mp4-bytes")
    channel = _dm()

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        channel,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    file = cast(AsyncMock, channel.send).await_args.kwargs["file"]
    assert isinstance(file, discord.File)
    assert file.fp.read() == b"mp4-bytes"
    assert deleted == ["file_chart"]


async def test_a_dm_skips_a_file_over_discords_default_limit_and_keeps_it() -> None:
    client, deleted = _client_with_file(filename="clip.mp4", size_bytes=11 * _MIB)
    channel = _dm()

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        channel,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    notice = "\n".join(
        component_text(cast(AsyncMock, channel.send).await_args.kwargs["view"].to_components())
    )
    assert "over the 10 MB upload limit" in notice, "a DM is held to Discord's default limit"
    assert deleted == [], "the oversize file stays in the session"


async def test_a_file_the_agent_already_sent_in_the_dm_is_not_sent_again() -> None:
    client, deleted = _client_with_file(filename="chart", size_bytes=9, content=b"png-bytes")
    channel = _dm()
    channel.history = _history(_posted(author_id=42, filename="chart.png", size=9))

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        channel,
        may_post=_allowed,
        notice_thread_ids=set(),
        turn_window=_WINDOW,
        sleep=_no_sleep,
    )

    cast(AsyncMock, channel.send).assert_not_awaited()
    assert deleted == ["file_chart"]


async def test_a_refused_dm_upload_keeps_the_file_and_asks_for_no_permission() -> None:
    client, deleted = _client_with_file(filename="chart.png", size_bytes=9, content=b"png-bytes")
    channel = _dm()
    forbidden = discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "Cannot send")
    channel.send = AsyncMock(side_effect=forbidden)

    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        channel,
        may_post=_allowed,
        notice_thread_ids=set(),
        sleep=_no_sleep,
    )

    assert channel.send.await_count == 1, "no Attach Files notice in a DM"
    assert deleted == []


async def test_a_dm_sweep_attaches_to_the_answer_names_nobody_and_chains_per_session() -> None:
    from .harness import make_bot

    bot = make_bot(MagicMock())
    channel = _dm()
    lifecycle = MagicMock(output_authorization=MagicMock())
    lifecycle.requester_id = 4242
    lifecycle.answer_message = AnswerMessage(message_id=_ANSWER_ID, edit=AsyncMock())
    started = [asyncio.Event(), asyncio.Event()]
    release = asyncio.Event()
    calls: list[dict[str, Any]] = []

    async def sweep(*args: object, **kwargs: Any) -> None:
        calls.append(kwargs)
        started[len(calls) - 1].set()
        await release.wait()

    with patch("daimon.adapters.discord.bot.deliver_session_outputs", side_effect=sweep):
        bot.schedule_dm_output_sweep(
            channel,
            _runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
            may_post=_allowed,
            lifecycle=lifecycle,
        )
        await started[0].wait()
        bot.schedule_dm_output_sweep(
            channel,
            _runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
            may_post=_allowed,
            lifecycle=lifecycle,
        )
        await asyncio.sleep(0)
        assert len(calls) == 1, "a DM sweep waits for the session's earlier sweep"
        release.set()
        await started[1].wait()
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]

    first = calls[0]
    assert first["may_post"] is _allowed, "the DM's own delivery check gates every file"
    assert first["answer"] is lifecycle.answer_message
    assert first["requester_id"] is None and first["reply_to"] is None
    lifecycle.files_reply_to.assert_not_called()


# --- The room audience (`audience_hold`) and the detached sweep ----------------------


class _AudienceLifecycle(OutputGate):
    """The parts of a turn lifecycle that the sweep reads, over the real output latches."""

    turn_window = None
    answer_message = None
    requester_id = 4242

    def files_reply_to(self, thread_id: int) -> int | None:
        return None


@pytest.mark.parametrize(
    ("mode", "held", "contained", "files_go_out", "fact_reads"),
    [
        ("off", False, True, True, 0),
        ("shadow", False, True, True, 1),
        ("on", False, False, True, 1),
        ("on", False, True, False, 1),
        ("on", True, True, True, 1),
    ],
)
async def test_a_turns_files_follow_the_audience_gate_from_turn_to_sweep(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    held: bool,
    contained: bool,
    files_go_out: bool,
    fact_reads: int,
) -> None:
    """The turn installs the audience latch; the sweep still runs for an ordinary turn, and
    asks the same latch before each file. Only `on` and a contained room refuses a file."""
    from daimon.core import channel_audience
    from daimon.core.channel_audience import ChannelAudience
    from daimon.core.turn.run import _install_audience_gate  # pyright: ignore[reportPrivateUsage]
    from daimon.core.turn_hold import TurnHold

    from .harness import make_bot

    reads: list[str] = []

    async def fact(
        session: object, *, tenant_id: object, platform: str, channel_id: str, **_: object
    ) -> Any:
        reads.append(channel_id)
        return ChannelAudience(contained=contained, known=True, narrow=False, source="live")

    monkeypatch.setattr(channel_audience, "channel_has_outsiders", fact)

    class _Sessions:
        def __call__(self) -> Any:
            return MagicMock(
                __aenter__=AsyncMock(return_value=MagicMock()),
                __aexit__=AsyncMock(return_value=False),
            )

    lifecycle = _AudienceLifecycle()
    guard = _install_audience_gate(
        SimpleNamespace(sessionmaker=_Sessions()),  # type: ignore[arg-type]
        tenant_id=uuid.uuid4(),
        platform="discord",
        admission=SimpleNamespace(  # type: ignore[arg-type]
            private_dm_id=None,
            origin_channel_id="123",
            origin_thread_id=None,
            hold=TurnHold("discord", "123", client=False) if held else None,
            agent=SimpleNamespace(name="helper"),
            audience_mode=mode,
        ),
        lifecycle=lifecycle,  # type: ignore[arg-type]
        prior=None,
    )
    assert guard is not None
    assert lifecycle.output_authorization is None, "no watch or direct message restricts it"

    bot = make_bot(MagicMock())
    bot._may_post_in = AsyncMock(return_value=True)  # type: ignore[method-assign]  # pyright: ignore[reportPrivateUsage]
    outcome = RunOutcome(
        TurnState(
            content=[
                ToolUseBlock(
                    kind="tool_use", id="tu_1", type="agent.tool_use", name="bash", input={}
                )
            ]
        ),
        "sesn_1",
        None,
        False,
        outputs=_runtime(AsyncAnthropic(api_key="test-key"), "sesn_1"),
    )
    with patch("daimon.adapters.discord.bot.deliver_session_outputs") as deliver:
        bot._schedule_output_sweep(  # pyright: ignore[reportPrivateUsage]
            outcome,
            thread=_thread(),
            tenant_id=uuid.uuid4(),
            lifecycle=lifecycle,  # type: ignore[arg-type]
        )
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]
    deliver.assert_awaited_once()
    may_post = deliver.await_args.kwargs["may_post"]
    assert await may_post() is files_go_out
    assert len(reads) == fact_reads


# --- One current copy of each document (`document_versions`) --------------------------

_GUILD = 456
_BOT = 42
_THREAD_ID = 123


class _Discord:
    """Discord's copy of one thread: fetches read it, sends and edits change it.

    `fail_edit[message id]` lists (error, applied) for that message's next edits: the
    edit is applied first or not, then the error raised, as a timeout after Discord
    took an edit. `refuse_empty` answers 50006 for an edit that would leave a message
    with no text, embed or file, as Discord may; nothing is applied then.
    """

    def __init__(self, thread: discord.Thread) -> None:
        self.thread = cast(MagicMock, thread)
        self.state: dict[int, dict[str, Any]] = {}
        self._ids = iter(range(100, 10_000))
        self.edits: list[tuple[int, dict[str, Any]]] = []
        self.fail_edit: dict[int, list[tuple[BaseException, bool]]] = {}
        self.unreadable: set[int] = set()
        self.refuse_empty = False
        # Database connections checked out at each Discord call: none may be held across one.
        self.pool: Any = None
        self.held_during_calls: list[int] = []
        self.thread.fetch_message = AsyncMock(side_effect=self.fetch)
        self.thread.send = AsyncMock(side_effect=self.send)

    def add(
        self,
        *,
        content: str = "",
        files: tuple[tuple[str, bytes], ...] = (),
        components: list[dict[str, Any]] | None = None,
        webhook: bool = False,
    ) -> int:
        message_id = next(self._ids)
        self.state[message_id] = {
            "content": content,
            "attachments": [_attachment(name, body) for name, body in files],
            "components": components or [],
            "webhook": webhook,
        }
        return message_id

    def message(self, message_id: int) -> MagicMock:
        held = self.state[message_id]
        message = MagicMock(spec=discord.Message)
        message.id = message_id
        message.content = held["content"]
        message.embeds = []
        message.attachments = list(held["attachments"])
        message.components = [discord.components.ActionRow(row) for row in held["components"]]
        message.flags = discord.MessageFlags()
        message.webhook_id = 30 if held["webhook"] else None
        message.application_id = 10 if held["webhook"] else None
        message.author.id = _BOT
        message.author.name = "Daimon"

        async def edit(**kwargs: Any) -> MagicMock:
            return await self.edit(message_id, **kwargs)

        message.edit = AsyncMock(side_effect=edit)
        return message

    def names(self, message_id: int) -> list[str]:
        return [attachment.filename for attachment in self.state[message_id]["attachments"]]

    def _call(self) -> None:
        if self.pool is not None:
            self.held_during_calls.append(self.pool.checkedout())

    async def fetch(self, message_id: int) -> MagicMock:
        self._call()
        if message_id in self.unreadable:
            raise discord.NotFound(MagicMock(status=404), "Unknown Message")
        return self.message(message_id)

    async def send(self, **kwargs: Any) -> MagicMock:
        file = kwargs["file"]
        content = kwargs.get("content", "")
        return self.message(self.add(content=content, files=((file.filename, file.fp.read()),)))

    async def answer_edit(self, message: discord.Message, **kwargs: Any) -> MagicMock:
        assert kwargs.pop("_allow_replacement") is False
        return await self.edit(message.id, **kwargs)

    async def edit(self, message_id: int, **kwargs: Any) -> MagicMock:
        self._call()
        self.edits.append((message_id, dict(kwargs)))
        failure, applied = (self.fail_edit.get(message_id) or [(None, True)]).pop(0)
        held = self.state[message_id]
        attachments = [
            _attachment(item.filename, item.fp.read()) if isinstance(item, discord.File) else item
            for item in kwargs.get("attachments", held["attachments"])
        ]
        content = kwargs.get("content", held["content"])
        if self.refuse_empty and not content and not attachments:
            raise discord.HTTPException(
                MagicMock(status=400, reason="Bad Request"),
                {"code": 50006, "message": "Cannot send an empty message"},
            )
        if applied:
            held["attachments"] = attachments
            held["content"] = content
            if "view" in kwargs:
                view = kwargs["view"]
                held["components"] = view.to_components() if view is not None else []
        if failure is not None:
            raise failure
        return self.message(message_id)


async def _document_world(
    engine: AsyncEngine, *, on: bool = True
) -> tuple[async_sessionmaker[AsyncSession], uuid.UUID]:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(_GUILD))
        if on:
            await set_workspace_feature(
                session,
                None,
                tenant_id=tenant.id,
                platform="discord",
                key="document_versions",
                value="on",
                account_id=None,
                surface="cli",
            )
    return sessions, tenant.id


def _bot_client() -> MagicMock:
    client = MagicMock()
    client.user.id = _BOT
    client.application_id = 10
    return client


def _versions(
    sessions: async_sessionmaker[AsyncSession],
    thread: discord.Thread,
    tenant_id: uuid.UUID,
    *,
    client: discord.Client | None = None,
    person: bool = True,
    clock: datetime | None = None,
) -> DocumentVersions:
    return DocumentVersions(
        sessions=sessions,
        settings=None,
        client=client or _bot_client(),
        tenant_id=tenant_id,
        conversation=thread,
        session_id="sesn_1",
        requester_id=7,
        person_started=person,
        **({"clock": lambda: clock} if clock is not None else {}),
    )


def _outputs(*files: tuple[str, bytes]) -> tuple[AsyncAnthropic, list[str]]:
    """A session listing of these files, named as saved (a catch-all type keeps the name)."""
    deleted: list[str] = []
    contents = {f"file_{name}": body for name, body in files}
    router = MARouter()
    router.add(
        "GET",
        r"/v1/files",
        lambda request, match: list_response(
            [
                file_meta(
                    id=f"file_{name}",
                    created_at=NOW,
                    filename=name,
                    mime_type="application/octet-stream",
                    size_bytes=len(body),
                ).model_dump(mode="json")
                for name, body in files
            ]
        ),
    )
    router.add(
        "GET",
        r"/v1/files/([^/]+)/content",
        lambda request, match: httpx.Response(200, content=contents[match.group(1)]),
    )

    def on_delete(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        deleted.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "file_deleted"})

    router.add("DELETE", r"/v1/files/([^/]+)", on_delete)
    return build_fake_anthropic(router.dispatch), deleted


async def _deliver(
    world: _Discord,
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *files: tuple[str, bytes],
    answer: int | None = None,
    person: bool = True,
    clock: datetime | None = None,
) -> list[str]:
    client, deleted = _outputs(*files)
    await deliver_session_outputs(
        _runtime(client, "sesn_1"),
        world.thread,
        may_post=_allowed,
        notice_thread_ids=set(),
        answer=AnswerMessage(message_id=answer, edit=world.answer_edit) if answer else None,
        sleep=_no_sleep,
        versions=_versions(sessions, world.thread, tenant_id, person=person, clock=clock),
    )
    return deleted


async def _rows(sessions: async_sessionmaker[AsyncSession]) -> list[dict[str, Any]]:
    async with sessions() as session:
        found = await session.execute(
            text(
                "SELECT id, filename, version_no, fold_state, superseded_at, superseded_by, "
                "content, message_id, claimed_at FROM delivered_files "
                "ORDER BY delivered_at, version_no"
            )
        )
        return [dict(row._mapping) for row in found]  # pyright: ignore[reportPrivateUsage]


def _press(
    sessions: async_sessionmaker[AsyncSession],
    *,
    channel_id: int = _THREAD_ID,
    guild_id: int | None = _GUILD,
) -> Any:
    interaction = MagicMock()
    interaction.client.runtime.sessionmaker = sessions
    interaction.guild_id = guild_id
    interaction.channel_id = channel_id
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    return interaction


async def _tap(interaction: Any, custom_id: str) -> dict[str, Any]:
    match = re.fullmatch(CUSTOM_ID_TEMPLATE, custom_id)
    assert match is not None, "the button's id is one the bot dispatches"
    button = await VersionButton.from_custom_id(interaction, MagicMock(), match)
    await button.callback(interaction)
    return interaction.followup.send.await_args.kwargs


async def test_a_newer_version_takes_the_older_copy_off_its_answer_and_a_tap_gives_it_back(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    world.pool = db_committing_engine.pool
    own_row = {
        "type": 1,
        "components": [{"type": 2, "style": 2, "label": "Hand over", "custom_id": "other:1"}],
    }
    first = world.add(content="Here is the draft.", files=(("table.png", b"png"),))
    world.state[first]["components"] = [own_row]
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    second = world.add(content="Here is the next draft.")

    deleted = await _deliver(
        world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second
    )

    assert deleted == ["file_acme-sow-v2.pdf"]
    assert world.names(second) == ["acme-sow-v2.pdf"], "the new version lands as today"
    assert world.held_during_calls and set(world.held_during_calls) == {0}, (
        "no database connection is held across a Discord call"
    )
    older = world.message(first)
    assert older.content == "Here is the draft.", "the older answer keeps its text"
    assert world.names(first) == ["table.png"], "only that one file leaves; others stay"
    fold_edits = [kwargs for message_id, kwargs in world.edits if message_id == first][1:]
    assert len(fold_edits) == 1 and set(fold_edits[0]) == {"attachments", "view"}, (
        "one edit, which never touches the text or embeds"
    )
    own, added = older.components
    assert [child.custom_id for child in own.children] == ["other:1"], "its own button stays"
    link, get = added.children
    assert link.label == "Newer version ↗"
    assert link.url == f"https://discord.com/channels/{_GUILD}/{_THREAD_ID}/{second}"
    old_row, new_row = await _rows(sessions)
    assert get.label == "Get version 1"
    assert get.custom_id == f"dv:{tenant_id}:{old_row['id']}"
    assert (old_row["fold_state"], old_row["superseded_by"], old_row["content"]) == (
        "folded",
        new_row["id"],
        b"draft one",
    ), "the older copy's bytes are kept for its button"
    assert (new_row["version_no"], new_row["fold_state"], new_row["content"]) == (2, "none", None)

    interaction = _press(sessions)
    sent = await _tap(interaction, get.custom_id)
    interaction.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    assert sent["ephemeral"] is True, "only the person who taps gets the file"
    assert (sent["file"].filename, sent["file"].fp.read()) == ("acme-sow-v1.pdf", b"draft one")

    private = _press(sessions, guild_id=None)
    sent = await _tap(private, get.custom_id)
    private.response.defer.assert_awaited_once_with()
    assert "ephemeral" not in sent, "in a private chat the version is an ordinary message"
    assert sent["file"].fp.read() == b"draft one"

    for elsewhere, why in (
        (_press(sessions, channel_id=999), "another thread"),
        (_press(sessions, guild_id=789), "another server"),
    ):
        refused = await _tap(elsewhere, get.custom_id)
        assert "\n".join(component_text(refused["view"].to_components())) == GONE, (
            f"{why} gets the notice"
        )
        assert "file" not in refused, f"{why} never gets the file, though it is kept"

    async with sessions.begin() as session:
        await session.execute(
            text("UPDATE delivered_files SET content = NULL WHERE id = :id"), {"id": old_row["id"]}
        )
    gone = await _tap(_press(sessions), get.custom_id)
    assert (
        "\n".join(component_text(gone["view"].to_components())) == GONE
        and gone["ephemeral"] is True
    )


@pytest.mark.parametrize("failure", ["fetch", "read", "store", "edit_refused", "edit_lost"])
async def test_a_fold_that_fails_leaves_the_older_answer_as_it_was(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    if failure == "fetch":
        world.unreadable.add(first)
    elif failure == "read":
        [attachment] = world.state[first]["attachments"]
        attachment.read = AsyncMock(side_effect=discord.HTTPException(MagicMock(status=500), ""))
    elif failure == "store":
        monkeypatch.setattr(
            delivered_store, "keep_content", AsyncMock(side_effect=RuntimeError("db down"))
        )
    elif failure == "edit_refused":
        world.fail_edit[first] = [(discord.ClientException("own webhook token unavailable"), False)]
    else:
        world.fail_edit[first] = [(TimeoutError(), False)]
    second = world.add(content="Here is the next draft.")

    deleted = await _deliver(
        world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second
    )

    assert deleted == ["file_acme-sow-v2.pdf"] and world.names(second) == ["acme-sow-v2.pdf"]
    assert world.names(first) == ["acme-sow-v1.pdf"], "the older copy stays on its answer"
    assert world.message(first).components == [] and world.message(first).content == (
        "Here is the draft."
    )
    old_row, _new_row = await _rows(sessions)
    assert (old_row["fold_state"], old_row["superseded_by"]) == ("failed", None)
    if failure.startswith("edit"):
        assert old_row["content"] == b"draft one", "the bytes were committed before the edit"


async def test_an_edit_that_applied_before_failing_is_reconciled_as_done(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    world.fail_edit[first] = [(_server_error(504), True)]
    second = world.add(content="Here is the next draft.")

    await _deliver(world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second)

    assert world.names(first) == []
    [added] = world.message(first).components
    assert [child.label for child in added.children] == ["Newer version ↗", "Get version 1"]
    assert len([m for m, _ in world.edits if m == first]) == 2, "no blind second fold edit"
    old_row, _new_row = await _rows(sessions)
    assert old_row["fold_state"] == "folded"


async def test_two_copies_from_one_turn_both_stay_and_a_later_one_replaces_neither(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Two drafts.")
    await _deliver(
        world,
        sessions,
        tenant_id,
        ("acme-sow-v1.pdf", b"one"),
        ("acme-sow-v2.pdf", b"two"),
        answer=first,
    )
    second = world.add(content="A third.")

    await _deliver(world, sessions, tenant_id, ("acme-sow-v3.pdf", b"three"), answer=second)

    assert world.names(first) == ["acme-sow-v1.pdf", "acme-sow-v2.pdf"]
    assert world.message(first).components == []
    rows = await _rows(sessions)
    assert [(row["version_no"], row["fold_state"]) for row in rows] == [
        (1, "none"),
        (2, "none"),
        (3, "none"),
    ]


@pytest.mark.parametrize(
    ("older", "case"),
    [
        ("report-v1.pdf", "generic name"),
        ("acme-sow-v1.pdf", "15 days old"),
        ("acme-sow-v1.pdf", "over 10 MiB"),
        ("acme-sow-v1.pdf", "unattended turn"),
        ("acme-sow-v1.pdf", "setting off"),
    ],
)
async def test_a_copy_the_guards_protect_stays_and_both_are_recorded(
    db_clean: None, db_committing_engine: AsyncEngine, older: str, case: str
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine, on=case != "setting off")
    world = _Discord(_thread(limit=25 * _MIB))
    body = b"x" * (FOLD_MAX_BYTES + 1) if case == "over 10 MiB" else b"draft one"
    first = world.add(content="Here is the draft.")
    aged = datetime.now(UTC) - timedelta(days=15) if case == "15 days old" else None
    await _deliver(world, sessions, tenant_id, (older, body), answer=first, clock=aged)
    second = world.add(content="Here is the next draft.")

    await _deliver(
        world,
        sessions,
        tenant_id,
        (older.replace("v1", "v2"), b"draft two"),
        answer=second,
        person=case != "unattended turn",
    )

    assert world.names(first) == [older], f"{case}: the older copy stays"
    assert world.message(first).components == []
    rows = await _rows(sessions)
    assert [row["fold_state"] for row in rows] == ["none", "none"], "both are recorded"


@pytest.mark.parametrize("broken", ["record_delivery", "current_copies", "claim_fold"])
async def test_a_failed_record_or_fold_never_delivers_the_file_again(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    broken: str,
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    monkeypatch.setattr(delivered_store, broken, MagicMock(side_effect=RuntimeError("db down")))
    second = world.add(content="Here is the next draft.")

    deleted = await _deliver(
        world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second
    )

    assert deleted == ["file_acme-sow-v2.pdf"], "the listing entry goes: no second delivery"
    posted = [name for message_id in world.state for name in world.names(message_id)]
    assert posted.count("acme-sow-v2.pdf") == 1
    assert world.names(first) == ["acme-sow-v1.pdf"]


async def test_a_file_that_was_all_its_message_held_leaves_a_line_of_text(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """A file posted on its own has no text; if Discord refuses a message of buttons alone,
    the older message says what it is."""
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    world.refuse_empty = True
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"))
    [first] = world.state

    await _deliver(world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"))

    older = world.message(first)
    assert (older.content, world.names(first)) == (EARLIER_TEXT, [])
    [added] = older.components
    assert [child.label for child in added.children] == ["Newer version ↗", "Get version 1"]


async def test_two_documents_on_one_answer_each_get_buttons_that_name_them(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Both formats.")
    await _deliver(
        world,
        sessions,
        tenant_id,
        ("acme-sow-v1.pdf", b"pdf one"),
        ("acme-sow-v1.docx", b"docx one"),
        answer=first,
    )
    second = world.add(content="Both, revised.")

    await _deliver(
        world,
        sessions,
        tenant_id,
        ("acme-sow-v2.pdf", b"pdf two"),
        ("acme-sow-v2.docx", b"docx two"),
        answer=second,
    )

    assert world.names(first) == []
    pdf, docx = world.message(first).components
    assert [child.label for child in pdf.children] == ["Newer version ↗", "Get version 1"]
    assert [child.label for child in docx.children] == [
        "Newer version of acme-sow-v1.docx ↗",
        "Get version 1 of acme-sow-v1.docx",
    ], "a second pair on one answer says which file it is"


async def test_a_webhook_answer_takes_the_buttons_through_the_real_transport(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """An agent's named answer is a webhook message. discord.py refuses a dispatchable view
    on a webhook without the bot's state; the transport's webhooks carry it, so the fold's
    edit reaches Discord with the buttons, through the webhook, with the text untouched."""
    sessions, tenant_id = await _document_world(db_committing_engine)
    _webhooks.clear()
    client = discord.Client(intents=discord.Intents.none())
    client._connection.application_id = 10  # pyright: ignore[reportPrivateUsage]
    client.http.channel_webhooks = AsyncMock(  # type: ignore[method-assign]
        return_value=[
            {
                "id": "30",
                "type": 1,
                "token": "in-memory-test-token",
                "application_id": "10",
                "channel_id": "20",
                "guild_id": str(_GUILD),
                "name": "Daimon agents",
                "avatar": None,
            }
        ]
    )
    thread = cast(MagicMock, _thread())
    thread.parent = MagicMock(spec=discord.TextChannel)
    thread.parent.id = 20
    thread.locked = False
    world = _Discord(thread)
    first = world.add(
        content="Here is the draft.", files=(("acme-sow-v1.pdf", b"one"),), webhook=True
    )
    [attachment] = world.state[first]["attachments"]
    async with sessions.begin() as session:
        await delivered_store.record_delivery(
            session,
            NewDelivery(
                tenant_id=tenant_id,
                platform="discord",
                channel_id=str(_THREAD_ID),
                session_id="sesn_0",
                delivery_batch=uuid.uuid4(),
                filename="acme-sow-v1.pdf",
                document_key="acme-sow.pdf",
                content_type="application/pdf",
                size_bytes=3,
                delivered_at=datetime.now(UTC) - timedelta(hours=1),
                message_id=str(first),
                attachment_id=str(attachment.id),
            ),
        )
    second = world.add(content="Here is the next draft.", files=(("acme-sow-v2.pdf", b"two"),))
    edits: list[dict[str, Any]] = []

    class _Adapter:
        async def edit_webhook_message(
            self, webhook_id: int, token: str, message_id: int, **kwargs: Any
        ) -> dict[str, Any]:
            edits.append({"webhook_id": webhook_id, "message_id": message_id, **kwargs})
            return {
                "id": str(message_id),
                "channel_id": str(_THREAD_ID),
                "type": 0,
                "content": "Here is the draft.",
                "author": {"id": "30", "username": "Research", "discriminator": "0000"},
                "attachments": [],
                "embeds": [],
                "mentions": [],
                "mention_roles": [],
                "pinned": False,
                "mention_everyone": False,
                "tts": False,
                "timestamp": "2026-11-30T00:00:00+00:00",
                "edited_timestamp": None,
                "flags": 0,
                "components": kwargs["payload"]["components"],
                "webhook_id": "30",
                "application_id": "10",
            }

    versions = _versions(sessions, thread, tenant_id, client=client)
    versions.landed(
        world.message(second),
        world.state[second]["attachments"][0].id,
        filename="acme-sow-v2.pdf",
        shown="acme-sow-v2.pdf",
        content_type="application/pdf",
        size_bytes=3,
    )
    reset = async_context.set(_Adapter())  # type: ignore[arg-type]
    try:
        await versions.settle()
    finally:
        async_context.reset(reset)

    [edit] = edits
    assert (edit["webhook_id"], edit["message_id"], edit["thread_id"]) == (30, first, _THREAD_ID)
    assert edit["with_components"] is True, "sent as an interactive webhook edit"
    payload = edit["payload"]
    assert "content" not in payload and "embeds" not in payload, "the text stays as it was"
    assert payload["attachments"] == []
    [row] = payload["components"]
    link, get = row["components"]
    assert link["url"].endswith(f"/{second}") and get["custom_id"].startswith(f"dv:{tenant_id}:")
    old_row, _new_row = await _rows(sessions)
    assert old_row["fold_state"] == "folded"

    stateless = discord.Webhook.partial(30, "in-memory-test-token", session=MagicMock())
    view = discord.ui.View(timeout=None).add_item(
        VersionButton(tenant_id=str(tenant_id), row_id=str(old_row["id"]))
    )
    with pytest.raises(ValueError, match="associated state"):
        await stateless.edit_message(first, view=view)


def test_only_a_turn_a_person_started_may_replace_a_copy() -> None:
    person = SimpleNamespace(grant=SimpleNamespace(human_invocation=True))
    wake = SimpleNamespace(grant=SimpleNamespace(human_invocation=False))
    assert started_by_person(person) is True  # type: ignore[arg-type]
    assert started_by_person(wake) is False  # type: ignore[arg-type]
    assert started_by_person(SimpleNamespace(grant=None)) is False  # type: ignore[arg-type]


def _land(versions: DocumentVersions, world: _Discord, message_id: int) -> None:
    [attachment] = world.state[message_id]["attachments"]
    versions.landed(
        world.message(message_id),
        attachment.id,
        filename=attachment.filename,
        shown=attachment.filename,
        content_type="application/pdf",
        size_bytes=attachment.size,
    )


async def test_a_copy_pruned_while_its_bytes_are_read_keeps_its_file(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """No row took the bytes, so nothing could hand the file back: it stays on its answer."""
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    [attachment] = world.state[first]["attachments"]
    [old_row] = await _rows(sessions)

    async def read_while_pruned() -> bytes:
        async with sessions.begin() as session:
            await session.execute(
                text("DELETE FROM delivered_files WHERE id = :id"), {"id": old_row["id"]}
            )
        return b"draft one"

    attachment.read = AsyncMock(side_effect=read_while_pruned)
    second = world.add(content="Here is the next draft.")

    await _deliver(world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second)

    assert world.names(first) == ["acme-sow-v1.pdf"] and world.message(first).components == []
    assert [m for m, _ in world.edits if m == first][1:] == [], "no fold edit was sent"


async def test_a_sweep_that_settles_late_never_folds_a_newer_message(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """A delivers first and B second, but B's sweep settles first: B is newer, so A's late
    record must not take B's file away."""
    sessions, tenant_id = await _document_world(db_committing_engine)
    thread = _thread()
    world = _Discord(thread)
    first = world.add(content="Draft A.", files=(("acme-sow-v1.pdf", b"one"),))
    second = world.add(content="Draft B.", files=(("acme-sow-v2.pdf", b"two"),))
    early, late = _versions(sessions, thread, tenant_id), _versions(sessions, thread, tenant_id)
    _land(early, world, first)
    _land(late, world, second)

    await late.settle()
    await early.settle()

    assert (world.names(first), world.names(second)) == (["acme-sow-v1.pdf"], ["acme-sow-v2.pdf"])
    assert world.edits == [], "never folded backward"
    assert [row["fold_state"] for row in await _rows(sessions)] == ["none", "none"]


async def test_a_cancel_during_the_edit_still_records_the_fold(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    thread = _thread()
    world = _Discord(thread)
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    second = world.add(content="Here is the next draft.", files=(("acme-sow-v2.pdf", b"two"),))
    versions = _versions(sessions, thread, tenant_id)
    _land(versions, world, second)
    editing, release = asyncio.Event(), asyncio.Event()
    applied = world.edit

    async def slow_edit(message_id: int, **kwargs: Any) -> MagicMock:
        editing.set()
        await release.wait()
        return await applied(message_id, **kwargs)

    world.edit = slow_edit  # type: ignore[method-assign]
    settling = asyncio.create_task(versions.settle())
    await asyncio.wait_for(editing.wait(), 5)
    settling.cancel()
    await asyncio.sleep(0)
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await settling
    assert world.names(first) == [], "Discord applied the edit"
    old_row, _new_row = await _rows(sessions)
    assert (old_row["fold_state"], old_row["superseded_at"] is not None) == ("folded", True), (
        "the cancel waited for the edit's record"
    )


@pytest.mark.parametrize("case", ["stale, file there", "stale, file gone", "fresh"])
async def test_a_claim_is_left_alone_while_fresh_and_settled_from_the_message_once_stale(
    db_clean: None, db_committing_engine: AsyncEngine, case: str
) -> None:
    sessions, tenant_id = await _document_world(db_committing_engine)
    world = _Discord(_thread())
    first = world.add(content="Here is the draft.")
    await _deliver(world, sessions, tenant_id, ("acme-sow-v1.pdf", b"draft one"), answer=first)
    age = timedelta(minutes=1 if case == "fresh" else 11)
    async with sessions.begin() as session:
        await session.execute(
            text("UPDATE delivered_files SET fold_state = 'folding', claimed_at = :at"),
            {"at": datetime.now(UTC) - age},
        )
    if case == "stale, file gone":
        world.state[first]["attachments"] = []  # the cut-off fold's edit had landed
    second = world.add(content="Here is the next draft.")

    await _deliver(world, sessions, tenant_id, ("acme-sow-v2.pdf", b"draft two"), answer=second)

    old_row, _new_row = await _rows(sessions)
    fold_edits = [m for m, _ in world.edits if m == first][1:]
    if case == "stale, file there":
        assert old_row["fold_state"] == "folded" and world.names(first) == [], (
            "released, then folded by this sweep"
        )
        assert len(fold_edits) == 1
    elif case == "stale, file gone":
        assert (old_row["fold_state"], old_row["superseded_at"] is not None) == ("failed", True)
        assert fold_edits == [], "recorded as replaced; nothing left to fold"
    else:
        assert (old_row["fold_state"], fold_edits) == ("folding", []), "another fold has it"
        assert world.names(first) == ["acme-sow-v1.pdf"]
