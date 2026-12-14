"""The history tools (`tools/history`): one contract for every tool, checked against every
tool the pack registers, and each check `begin` makes, in its order.

Found from the code: the pack's tools are exactly `HISTORY_SEARCH_TOOLS`, each read-only,
each starting with `_host.begin` with its own name, and each answering with the host's
result, marked as other people's text. Through the real server, Off and Report only offer
no history tool and refuse each call before any of its code runs. What is read where is
`daimon.core.history_search`'s, tested with the store in `core/tests/test_history_search.py`.
"""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import json
import typing
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.history_connections import HistoryConnections, Waits
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.mcp.tools import history
from daimon.adapters.mcp.tools.history import _host, chat
from daimon.core import history_search, private_answer
from daimon.core.call_place import CallPlace
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.features.tool_gate import gated_tools
from daimon.core.history_copy import RECORDER_KEY, PersonDrive, PersonRecorder
from daimon.core.history_search import (
    Asking,
    Filters,
    Found,
    MeetingPart,
    Message,
    PostPart,
    Reading,
    RoomCopy,
)
from daimon.core.private_answer import Withheld
from daimon.core.recorder_api import RECORDER_URL, RenewalBusy
from daimon.core.staged_tools.history_search import HISTORY_SEARCH_TOOLS
from daimon.core.stores import space_keys
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.platform_names import KnownName
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.recorder_tools import refused_arguments
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.tools import FunctionTool, Tool
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

PACK = Path(history.__file__).parent
SERVER, ROOM, THREAD = "700000000000000001", "720000000000000001", "720000000000000004"
KEY = f"discord:{SERVER}:"
SENT = dt.datetime(2026, 12, 1, 9, 30, tzinfo=dt.UTC)


async def _pack_tools() -> dict[str, Tool]:
    mcp = FastMCP("pack")
    history.register_tools(mcp, cast(McpRuntime, SimpleNamespace(session_factory=None)))
    return {t.name: t for t in await mcp.local_provider.list_tools()}


def _tool_functions() -> list[tuple[Path, ast.AsyncFunctionDef]]:
    found: list[tuple[Path, ast.AsyncFunctionDef]] = []
    for path in sorted(PACK.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.AsyncFunctionDef) and any(
                isinstance(d, ast.Call) and ast.unparse(d.func) == "mcp.tool"
                for d in node.decorator_list
            ):
                found.append((path, node))
    return found


def _first_await(node: ast.AsyncFunctionDef) -> ast.Call | None:
    awaits = [n for n in ast.walk(node) if isinstance(n, ast.Await)]
    first = min(awaits, key=lambda n: (n.lineno, n.col_offset), default=None)
    return first.value if first is not None and isinstance(first.value, ast.Call) else None


async def test_the_pack_registers_exactly_the_switch_s_tools_each_a_read() -> None:
    tools = await _pack_tools()
    assert set(tools) == HISTORY_SEARCH_TOOLS
    assert gated_tools(("history_search",)) >= HISTORY_SEARCH_TOOLS, "Off hides every one"
    for name, tool in tools.items():
        hints = tool.annotations
        assert hints is not None and hints.readOnlyHint is True, name
        assert hints.destructiveHint is False, name


def test_every_tool_s_first_step_is_begin_with_its_own_name() -> None:
    functions = _tool_functions()
    assert {f.name for _, f in functions} == HISTORY_SEARCH_TOOLS
    for path, function in functions:
        first = _first_await(function)
        assert first is not None and ast.unparse(first.func) == "_host.begin", (path, function.name)  # fmt: skip
        name = first.args[2]
        assert isinstance(name, ast.Constant) and name.value == function.name, (path, function.name)  # fmt: skip


async def test_every_tool_answers_through_the_host_s_result_with_the_untrusted_marker() -> None:
    tools = await _pack_tools()
    for path, function in _tool_functions():
        tool = cast(FunctionTool, tools[function.name])
        answer = typing.get_type_hints(tool.fn)["return"]
        assert isinstance(answer, type) and issubclass(answer, _host.Answer), function.name
        props = (tool.output_schema or {}).get("properties", {})
        assert props.get("trust", {}).get("default") == "untrusted", function.name
        returns = [n for n in ast.walk(function) if isinstance(n, ast.Return)]
        assert returns, (path, function.name)
        for node in returns:
            built = node.value
            assert isinstance(built, ast.Call) and ast.unparse(built.func) == answer.__name__, (
                path,
                function.name,
                ast.unparse(node),
            )


# --- begin's checks, in order -----------------------------------------------------------


def _runtime(sessions: async_sessionmaker[AsyncSession], *, reader: bool = True) -> McpRuntime:
    settings = Settings(
        database=DatabaseSettings(
            url=PostgresDsn("postgresql+asyncpg://u:p@h/d"),
            reader_url=SecretStr("postgresql+asyncpg://reader:p@h/d") if reader else None,
        ),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
    )
    return cast(
        McpRuntime,
        SimpleNamespace(session_factory=sessions, settings=settings, history=HistoryConnections()),
    )


async def _switch(
    sessions: async_sessionmaker[AsyncSession], tenant: uuid.UUID, value: str
) -> None:
    async with sessions() as session, session.begin():
        await set_feature_value(
            session, tenant_id=tenant, target=FeatureTarget("workspace"),
            key="history_search", value=value, set_by=None, surface="cli",
        )  # fmt: skip


@pytest.mark.parametrize("value", ["off", "shadow"])
async def test_below_on_begin_refuses_before_anything_else(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    value: str,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    await _switch(db_session_factory, tenant, value)

    async def auth(_: object) -> Any:
        return SimpleNamespace(tenant_id=tenant)

    async def never(*_: object) -> Any:
        raise AssertionError("placed a call below On")

    monkeypatch.setattr(_host, "_auth", auth)
    monkeypatch.setattr(_host, "call_place", never)
    with pytest.raises(ToolError, match="turned off here"):
        await _host.begin(_runtime(db_session_factory), cast(Any, None), "search_history")


async def test_on_begin_needs_the_reader_login_then_a_known_place(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    await _switch(db_session_factory, tenant, "on")
    places = [CallPlace.unknown(tenant, "discord"), _place(tenant)]

    async def auth(_: object) -> Any:
        return SimpleNamespace(tenant_id=tenant)

    async def call_place(*_: object) -> CallPlace:
        return places.pop(0)

    monkeypatch.setattr(_host, "_auth", auth)
    monkeypatch.setattr(_host, "call_place", call_place)
    with pytest.raises(ToolError, match="isn't set up"):
        await _host.begin(_runtime(db_session_factory, reader=False), cast(Any, None), "search_history")  # fmt: skip
    with pytest.raises(ToolError, match="couldn't tell where"):
        await _host.begin(_runtime(db_session_factory), cast(Any, None), "search_history")
    ask = await _host.begin(_runtime(db_session_factory), cast(Any, None), "get_history_item")
    assert (ask.place, ask.tool, ask.check) == (_place(tenant), "get_history_item", None)
    assert (ask.within, ask.checks) == (dt.timedelta(minutes=30), 10)
    with pytest.raises(RuntimeError, match="HISTORY_SEARCH_TOOLS"):
        await _host.begin(_runtime(db_session_factory), cast(Any, None), "not_a_history_tool")


async def test_content_held_back_is_said_and_noted_for_the_room_s_offer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Held back content is said to the agent in one sentence, and noted for the offer the
    room shows its asker after the turn (`private_answer.record_withheld`; the history store
    keeps the note, `test_history_withheld`). The agent's sentences offer nothing: the
    room's card does."""
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    await _switch(db_session_factory, tenant, "on")
    place = _place(tenant)
    assert isinstance(private_answer.WITHHELD, private_answer.HistoryNotes)
    noted: list[Withheld] = []

    class Notes:
        async def record(self, session: AsyncSession, note: Withheld) -> None:
            noted.append(note)

        async def withheld(self, session: AsyncSession, note: Withheld) -> bool:
            return note in noted

    monkeypatch.setattr(private_answer, "WITHHELD", Notes())
    assert await _host.held_back(_runtime(db_session_factory), place) == _host.HELD_BACK
    assert noted == [Withheld(tenant, "discord", ROOM, "730000000000000001")]
    texts = [v for v in vars(chat).values() if isinstance(v, str)] + [_host.HELD_BACK]
    assert not [t for t in texts if "private" in t.casefold()]


# --- what a tool returns -----------------------------------------------------------------


def _place(tenant: uuid.UUID) -> CallPlace:
    return CallPlace(tenant, "turn", "discord", "channel", None, "730000000000000001", ROOM)


def _message(msg_id: str, *, matched: bool = True, room: str = ROOM, **kw: Any) -> Message:
    return Message(
        window=uuid.UUID(int=int(room[-1])),
        id=msg_id,
        unit=KEY + ROOM,
        room=KEY + room,
        thread=KEY + room if room != ROOM else None,
        sent_at=SENT + dt.timedelta(minutes=int(msg_id)),
        author=kw.pop("author", "730000000000000002"),
        bot=kw.pop("bot", False),
        text=kw.pop("text", f"launch note {msg_id}"),
        edited_at=None,
        files=kw.pop("files", ()),
        matched=matched,
    )


async def _call(
    monkeypatch: pytest.MonkeyPatch, tool: str, arguments: dict[str, Any], found: Found
) -> Any:
    """Call `tool` with `begin` and the read faked, and its result as the client reads it."""
    tenant = uuid.uuid4()
    asked: list[tuple[str, Any]] = []

    async def begin(_runtime: object, _ctx: object, name: str) -> Asking:
        return Asking(cast(Any, _Sessions()), cast(Any, None), _place(tenant), name, None, dt.timedelta(1), 0)  # fmt: skip

    async def search(ask: Asking, query: str, filters: Filters, *, limit: int) -> Found:
        asked.append((query, (filters, limit)))
        return found

    async def open_window(ask: Asking, window: uuid.UUID, *, after: str | None = None) -> Found:
        asked.append(("open", (window, after)))
        return found

    async def read_messages(
        ask: Asking, reading: Reading, *, limit: int, after: str | None = None
    ) -> Found:
        asked.append(("read", (reading, limit, after)))
        return found

    async def copy_status(ask: Asking) -> tuple[RoomCopy, ...]:
        asked.append(("status", None))
        return STATUS

    async def held_back(_runtime: object, _place: CallPlace) -> str:
        return _host.HELD_BACK

    async def users(*_: object, **__: object) -> dict[str, KnownName]:
        return {"730000000000000002": KnownName("Ben", "ben")}

    async def rooms(*_: object, **__: object) -> dict[str, str]:
        return {ROOM: "general", THREAD: "launch plan"}

    monkeypatch.setattr(_host, "begin", begin)
    monkeypatch.setattr(_host, "held_back", held_back)
    monkeypatch.setattr(history_search, "search", search)
    monkeypatch.setattr(history_search, "open_window", open_window)
    monkeypatch.setattr(history_search, "read_messages", read_messages)
    monkeypatch.setattr(history_search, "copy_status", copy_status)
    monkeypatch.setattr(chat, "get_user_names", users)
    monkeypatch.setattr(chat, "get_channel_names", rooms)
    mcp = FastMCP("pack")
    history.register_tools(mcp, cast(McpRuntime, SimpleNamespace(session_factory=None)))
    async with Client(mcp) as client:
        result = await client.call_tool(tool, arguments)
    return result.structured_content, asked


class _Sessions:
    def __call__(self) -> _Sessions:
        return self

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: object) -> None:
        return None


async def test_a_search_names_people_and_rooms_and_says_what_was_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    found = Found(
        windows=(
            (_message("1"), _message("2", matched=False), _message("3", bot=True, author="9")),
            (_message("4", room=THREAD, files=("plan.pdf",)),),
        ),
        held_back=True,
        unconfirmed=True,
    )
    answer, asked = await _call(
        monkeypatch,
        "search_history",
        {"query": "launch", "since": "2026-12-01", "limit": 99},
        found,
    )
    assert asked == [("launch", (Filters(since=SENT.replace(hour=0, minute=0)), 20))]
    assert answer["trust"] == "untrusted"
    first, second = answer["results"]
    assert [m["text"] for m in first["messages"]] == ["launch note 1", "launch note 3"]
    assert [m["who"] for m in first["messages"]] == ["Ben", "someone (an app)"]
    assert first["where"] == "#general" and first["item"] == str(uuid.UUID(int=1))
    assert first["messages"][0]["link"] == f"https://discord.com/channels/{SERVER}/{ROOM}/1"
    assert first["messages"][0]["when"] == "2026-12-01 09:31 UTC"
    assert second["where"] == "#general, thread launch plan"
    assert second["messages"][0]["files"] == ["plan.pdf"]
    assert answer["held_back"] == _host.HELD_BACK
    assert answer["note"] == chat.UNCONFIRMED


async def test_a_meeting_part_is_shown_by_its_title_and_opened_whole(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search shows each matching part of a meeting, cut like a message; the item opens
    the part whole. A search with meetings only says nothing about finding nothing."""
    long = "Ana: " + "the budget is fine. " * 80
    part = MeetingPart(uuid.UUID(int=9), "m-1", "col-1", "Planning", SENT, long, True)
    answer, _ = await _call(monkeypatch, "search_history", {"query": "budget"}, Found(meetings=(part,)))  # fmt: skip
    (shown,) = answer["meetings"]
    assert shown["meeting"] == "Planning" and shown["when"] == "2026-12-01 09:30 UTC"
    assert len(shown["text"]) == chat.TEXT_CHARS and shown["item"] == str(uuid.UUID(int=9))
    assert answer["results"] == [] and answer["note"] is None
    opened, asked = await _call(monkeypatch, "get_history_item", {"item": shown["item"]}, Found(meetings=(part,)))  # fmt: skip
    assert asked == [("open", (uuid.UUID(int=9), None))]
    assert opened["meetings"][0]["text"] == long and opened["note"] is None


async def test_a_company_post_is_shown_with_its_link_and_opened_whole(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search shows each matching company post, cut like a message, with its article's
    title and its link; the item opens the post whole."""
    long = "We are hiring. " * 100
    post = PostPart(uuid.UUID(int=7), "urn:li:share:7001", "Join us", SENT, long, True)
    answer, _ = await _call(monkeypatch, "search_history", {"query": "hiring"}, Found(posts=(post,)))  # fmt: skip
    (shown,) = answer["posts"]
    assert (shown["article"], shown["when"]) == ("Join us", "2026-12-01 09:30 UTC")
    assert shown["link"] == "https://www.linkedin.com/feed/update/urn:li:share:7001/"
    assert len(shown["text"]) == chat.TEXT_CHARS and shown["item"] == str(uuid.UUID(int=7))
    assert answer["results"] == [] and answer["note"] is None
    opened, _ = await _call(monkeypatch, "get_history_item", {"item": shown["item"]}, Found(posts=(post,)))  # fmt: skip
    assert opened["posts"][0]["text"] == long and opened["note"] is None


async def test_nothing_found_or_still_copying_is_said_in_plain_words(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answer, _ = await _call(monkeypatch, "search_history", {"query": "x"}, Found(waiting=True))
    assert answer["results"] == [] and answer["held_back"] is None
    assert answer["note"] == f"{chat.NOTHING_FOUND} {chat.WAITING}"
    item = str(uuid.UUID(int=7))
    answer, asked = await _call(monkeypatch, "get_history_item", {"item": item}, Found())
    assert asked == [("open", (uuid.UUID(int=7), None))] and answer["note"] == chat.NOT_SHOWN
    with pytest.raises(ToolError, match="isn't one Daimon gave"):
        await _call(monkeypatch, "get_history_item", {"item": "general"}, Found())
    with pytest.raises(ToolError, match="must be a date"):
        await _call(monkeypatch, "search_history", {"query": "x", "until": "friday"}, Found())


async def test_opening_an_item_shows_every_message_whole_and_a_long_one_in_parts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search cuts a long message short; opening its item shows it whole. A part that
    goes on gives `more`, which opens the next part where it ended; a bad one is refused.
    (Where a part ends is the core's: `test_history_search.py`, with the store.)"""
    long = "word " * 400
    found = Found(windows=((_message("1", text=long), _message("2", matched=False)),))
    item = str(uuid.UUID(int=1))
    answer, _ = await _call(monkeypatch, "search_history", {"query": "launch"}, found)
    assert len(answer["results"][0]["messages"][0]["text"]) == chat.TEXT_CHARS
    answer, asked = await _call(monkeypatch, "get_history_item", {"item": item}, found)
    assert [m["text"] for m in answer["results"][0]["messages"]] == [long, "launch note 2"]
    assert answer["note"] is None and answer["more"] is None
    assert asked == [("open", (uuid.UUID(int=1), None))]

    part = replace(found, more_after="2")
    answer, _ = await _call(monkeypatch, "get_history_item", {"item": item}, part)
    assert answer["more"] == f"{item}/2" and answer["note"] == chat.MORE
    _, asked = await _call(monkeypatch, "get_history_item", {"item": answer["more"]}, found)
    assert asked == [("open", (uuid.UUID(int=1), "2"))]
    with pytest.raises(ToolError, match="isn't one Daimon gave"):
        await _call(monkeypatch, "get_history_item", {"item": f"{item}/later"}, found)


STATUS = (
    RoomCopy(KEY + ROOM, "shown", SENT, SENT - dt.timedelta(days=400)),
    RoomCopy(KEY + THREAD, "unreadable", None, None),
    RoomCopy("meetings:col-1", "copying", None, None, "Team calls"),
    RoomCopy("meetings:col-2", "sign_in", SENT, None, "Board calls"),
    RoomCopy("posts:company", "two_pages", SENT, None),
    RoomCopy("drive:rootfolder01", "sign_in", SENT, None),
)


async def test_a_reading_lists_messages_whole_and_reads_on_from_where_it_ended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    long = "word " * 400
    found = Found(listed=(_message("1", text=long), _message("2")), more_after="2")
    answer, asked = await _call(
        monkeypatch,
        "read_history_messages",
        {"room": "<#720000000000000001>", "words": "launch", "newest_first": True, "limit": 999},
        found,
    )
    reading = Reading(room=(ROOM,), words="launch", newest_first=True)
    assert asked == [("read", (reading, chat.READ_MAX, None))]
    assert [m["text"] for m in answer["messages"]] == [long, "launch note 2"]
    assert (answer["more"], answer["note"]) == ("2", chat.READ_MORE)
    _, asked = await _call(monkeypatch, "read_history_messages", {"after": "2"}, Found())
    assert asked == [("read", (Reading(), chat.READ_LIMIT, "2"))]
    answer, _ = await _call(monkeypatch, "read_history_messages", {}, Found(held_back=True))
    assert (answer["note"], answer["held_back"]) == (chat.NO_MESSAGES, _host.HELD_BACK)
    with pytest.raises(ToolError, match="isn't a place to read on from"):
        await _call(monkeypatch, "read_history_messages", {"after": "yesterday"}, Found())


async def test_the_status_names_each_room_and_says_what_its_copy_means_for_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answer, asked = await _call(monkeypatch, "history_status", {}, Found())
    assert asked == [("status", None)]
    assert answer["rooms"] == [
        {
            "room": "#general",
            "state": chat.STATES["shown"],
            "up_to_date_at": "2026-12-01 09:30 UTC",
            "since": "2025-10-27 09:30 UTC",
        },
        {
            "room": "#launch plan",
            "state": chat.STATES["unreadable"],
            "up_to_date_at": None,
            "since": None,
        },
    ]
    assert answer["meetings"] == [
        {"meetings": "Team calls", "state": chat.MEETING_STATES["copying"], "up_to_date_at": None},
        {
            "meetings": "Board calls",
            "state": chat.MEETING_STATES["sign_in"],
            "up_to_date_at": "2026-12-01 09:30 UTC",
        },
    ]
    assert answer["posts"] == {
        "state": chat.POSTS_STATES["two_pages"],
        "up_to_date_at": "2026-12-01 09:30 UTC",
    }
    assert "folders" not in answer, "no Drive folder is listed while no Drive file can show"


async def test_the_embeddings_key_alone_turns_meaning_on_with_one_client_per_application(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    await _switch(db_session_factory, tenant, "on")

    async def auth(_: object) -> Any:
        return SimpleNamespace(tenant_id=tenant)

    async def call_place(*_: object) -> CallPlace:
        return _place(tenant)

    monkeypatch.setattr(_host, "_auth", auth)
    monkeypatch.setattr(_host, "call_place", call_place)
    runtime = _runtime(db_session_factory)
    assert (await _host.begin(runtime, cast(Any, None), "search_history")).meaning is None
    runtime.settings.history_search.embeddings_key = SecretStr("provider-key")
    first = await _host.begin(runtime, cast(Any, None), "search_history")
    second = await _host.begin(runtime, cast(Any, None), "history_status")
    assert first.meaning is not None and first.meaning == second.meaning
    await runtime.history.close()
    third = await _host.begin(runtime, cast(Any, None), "search_history")
    assert third.meaning != first.meaning, "a closed application's client is not reused"
    await runtime.history.close()


# --- Drive as it is now --------------------------------------------------------------------

WAY = PersonDrive("person-token-0123456789", SENT + dt.timedelta(hours=1), "ana@example.test")


async def test_a_drive_file_is_opened_as_the_person_and_anything_else_is_no() -> None:
    """One read of the file's id and trash with the person's token: open only when Drive
    answers with that file out of the trash. In the trash, a refusal, a failure, another
    file, a redirect (not followed), a body that is not an object, an id that is not
    Drive's, a token that is not a token and one past its expiry are no, the last three
    without a call."""
    seen, client = _discord(
        httpx.Response(200, json={"id": "docfile00001", "trashed": False}),
        httpx.Response(200, json={"id": "docfile00001", "trashed": True}),
        httpx.Response(404),
        httpx.Response(500),
        httpx.Response(200, json={"id": "docfile00009", "trashed": False}),
        httpx.Response(302, headers={"location": "https://drive.example.test/x"}),
        httpx.Response(200, json=[]),
    )
    opens = _host.DriveFiles(client, clock=lambda: SENT)
    assert [await opens(WAY, "docfile00001") for _ in range(7)] == [True] + [False] * 6
    assert seen[0].url.path == "/drive/v3/files/docfile00001"
    assert dict(seen[0].url.params) == {"fields": "id,trashed", "supportsAllDrives": "true"}
    assert seen[0].headers["Authorization"] == f"Bearer {WAY.token}"
    assert len(seen) == 7
    assert not await opens(WAY, "../about") and not await opens(replace(WAY, token="x"), "docfile00001")  # fmt: skip
    late = _host.DriveFiles(client, clock=lambda: WAY.expires_at)
    assert not await late(WAY, "docfile00001") and len(seen) == 7


@pytest.mark.parametrize(
    "address",
    [
        "http://www.googleapis.com/drive/v3/files",
        "https://drive.example.test/drive/v3/files",
        "https://www.googleapis.com.example.test/drive/v3/files",
        "https://www.googleapis.com:8443/drive/v3/files",
        "https://user@www.googleapis.com/drive/v3/files",
    ],
    ids=["plain-http", "another-host", "suffixed-host", "another-port", "userinfo"],
)
async def test_a_person_s_drive_token_goes_to_drive_s_https_api_alone(
    monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    seen, client = _discord(httpx.Response(200, json={"id": "docfile00001", "trashed": False}))
    monkeypatch.setattr(_host, "DRIVE_FILES", address)
    assert not await _host.DriveFiles(client, clock=lambda: SENT)(WAY, "docfile00001")
    assert seen == []


SIGNED = PersonRecorder("person-token-0123456789", SENT + dt.timedelta(hours=1), "ana@example.test")


def _session(*answer: httpx.Response) -> tuple[httpx.Response, ...]:
    """The recorder's session opening (its id, then the notice that it is open), then
    `answer` to the call."""
    opened = httpx.Response(
        200, json={"jsonrpc": "2.0", "id": 1, "result": {}}, headers={"mcp-session-id": "s1"}
    )
    return (opened, httpx.Response(202), *answer)


def _called(result: dict[str, object]) -> httpx.Response:
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 2, "result": result})


def _recorder(*replies: httpx.Response) -> tuple[list[httpx.Request], httpx.AsyncClient]:
    """`_discord` for the recorder: a tool call whose arguments do not fit the tool's declared
    schema is refused as the recorder's input validation does, and takes no reply."""
    seen: list[httpx.Request] = []
    queue = list(replies)

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        body = json.loads(request.content)
        if body.get("method") == "tools/call":
            params = body["params"]
            refused = refused_arguments(params["name"], params["arguments"])
            if refused is not None:
                result = {"isError": True, "content": [{"type": "text", "text": refused}]}
                return httpx.Response(
                    200, json={"jsonrpc": "2.0", "id": body["id"], "result": result}
                )
        return queue.pop(0)

    return seen, httpx.AsyncClient(transport=httpx.MockTransport(handle))


MEETING: dict[str, object] = {
    "id": "meeting-0001",
    "title": "Planning",
    "dateCreated": "2026-03-30T10:00:00Z",
    "status": {"value": "active"},
}
"""The recorder's answer for the meeting, in the fields that prove it came back."""


async def test_a_meeting_is_opened_at_the_recorder_as_the_person_and_anything_else_is_no() -> None:
    """The meeting read in a session of its own, with the person's token: open only when the
    recorder answers with it. Not found, a refused token (not tried again), a failure and a
    redirect (not followed) are no; an id that is not one, a token that is not a token and
    one past its expiry are no without a call."""
    seen, client = _recorder(
        *_session(_called({"structuredContent": MEETING})),
        *_session(_called({"isError": True, "content": [{"type": "text", "text": "Not found"}]})),
        httpx.Response(401),
        *_session(httpx.Response(500)),
        *_session(httpx.Response(302, headers={"location": "https://meet.example.test/x"})),
    )
    opens = _host.RecorderMeetings(client, clock=lambda: SENT)
    assert [await opens(SIGNED, "meeting-0001") for _ in range(5)] == [True] + [False] * 4
    assert {str(r.url) for r in seen} == {RECORDER_URL}
    assert all(r.headers["Authorization"] == f"Bearer {SIGNED.token}" for r in seen)
    called = json.loads(seen[2].content)
    assert called["params"] == {"name": "get_meeting", "arguments": {"videoId": "meeting-0001"}}
    assert seen[2].headers["Mcp-Session-Id"] == "s1"
    assert len(seen) == 3 + 3 + 1 + 3 + 3, "a refused token is not tried again"
    assert not await opens(SIGNED, "a meeting/../x")
    assert not await opens(replace(SIGNED, token="x"), "meeting-0001")
    late = _host.RecorderMeetings(client, clock=lambda: SIGNED.expires_at)
    assert not await late(SIGNED, "meeting-0001") and len(seen) == 13


@pytest.mark.parametrize(
    "result",
    [
        {"content": [{"type": "text", "text": "Video not found"}]},
        {"content": [{"type": "text", "text": "[1, 2]"}]},
        {"structuredContent": {}},
        {"structuredContent": MEETING | {"id": "meeting-0002"}},
        {"structuredContent": {"error": "role doesn't allow access to the requested video"}},
        {"structuredContent": MEETING | {"error": "role doesn't allow access"}},
        {"structuredContent": {k: v for k, v in MEETING.items() if k != "dateCreated"}},
        {"structuredContent": MEETING | {"status": {"value": "deleted"}}},
    ],
    ids=[
        "not-json",
        "not-an-object",
        "empty",
        "another-meeting",
        "error-as-success",
        "error-beside-the-meeting",
        "no-time",
        "not-active",
    ],
)
async def test_only_the_recorder_s_answer_for_that_meeting_opens_it(
    result: dict[str, object],
) -> None:
    """An answer that is not the documented meeting read of that id opens nothing, however
    it is shaped; the same answer for the meeting asked for does."""
    _seen, client = _recorder(*_session(_called(result)))
    assert not await _host.RecorderMeetings(client, clock=lambda: SENT)(SIGNED, "meeting-0001")
    _seen, client = _recorder(
        *_session(_called({"content": [{"type": "text", "text": json.dumps(MEETING)}]}))
    )
    assert await _host.RecorderMeetings(client, clock=lambda: SENT)(SIGNED, "meeting-0001")


async def test_a_token_that_expires_while_the_session_opens_is_not_sent_again() -> None:
    """The expiry is checked before every request: a token that runs out after the session's
    first request is not put on the next, and the meeting is not opened."""
    times = iter([SENT, SIGNED.expires_at])
    seen, client = _recorder(*_session(_called({"structuredContent": MEETING})))
    opens = _host.RecorderMeetings(client, clock=lambda: next(times, SIGNED.expires_at))
    assert not await opens(SIGNED, "meeting-0001")
    assert [json.loads(r.content)["method"] for r in seen] == ["initialize"]


@pytest.mark.parametrize(
    "address",
    [
        "http://app.bluedothq.com/api/v1/mcp",
        "https://meet.example.test/api/v1/mcp",
        "https://app.bluedothq.com.example.test/api/v1/mcp",
        "https://app.bluedothq.com:8443/api/v1/mcp",
        "https://user@app.bluedothq.com/api/v1/mcp",
    ],
    ids=["plain-http", "another-host", "suffixed-host", "another-port", "userinfo"],
)
async def test_a_person_s_recorder_token_goes_to_the_recorder_s_https_endpoint_alone(
    monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    seen, client = _recorder(*_session(_called({"structuredContent": MEETING})))
    monkeypatch.setattr(_host, "RECORDER_URL", address)
    assert not await _host.RecorderMeetings(client, clock=lambda: SENT)(SIGNED, "meeting-0001")
    assert seen == []


class _Renewing:
    """Stands in for a person's saved sign-in (`recorder_sign_in.person_sign_in`): counts
    each renewal started and each `access`, answers after `gate` opens."""

    def __init__(self, answer: str | Exception = "renewed-token-0123456789") -> None:
        self.answer = answer
        self.started: list[dict[str, Any]] = []
        self.asked: list[str | None] = []
        self.gate = asyncio.Event()
        self.gate.set()
        self.done = False

    def __call__(self, *args: Any, **kwargs: Any) -> _Renewing:
        self.started.append({"args": args, "until": kwargs["wait_until"]()})
        return self

    async def access(self, *, stale: str | None = None) -> str:
        self.asked.append(stale)
        await self.gate.wait()
        self.done = True
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


OWNED = replace(
    SIGNED,
    expires_at=SENT + dt.timedelta(seconds=30),
    tenant_id=uuid.uuid4(),
    account_id=uuid.uuid4(),
)
"""A saved token of the person's that is due: under a minute left."""


def _opened_thrice() -> tuple[httpx.Response, ...]:
    return tuple(r for _ in range(3) for r in _session(_called({"structuredContent": MEETING})))


async def test_a_saved_token_is_had_once_for_all_of_a_call_s_checks_within_its_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three meetings checked at once: the saved sign-in is asked once for its token, within
    the call's budget, and never told the saved token is stale (only the database's clock
    says whether it is due); every check sends the token it gave. A token with no saved
    sign-in behind it is used as it is."""
    renewing = _Renewing()
    monkeypatch.setattr(_host, "person_sign_in", renewing)
    seen, client = _recorder(*_opened_thrice())
    sessions = cast(async_sessionmaker[AsyncSession], object())
    budget = dt.timedelta(seconds=3)
    opens = _host.RecorderMeetings(client, sessions=sessions, budget=budget, clock=lambda: SENT)
    got = await asyncio.gather(*(opens(OWNED, "meeting-0001") for _ in range(3)))
    assert got == [True] * 3 and renewing.asked == [None]
    assert [s["until"] for s in renewing.started] == [SENT + budget]
    assert renewing.started[0]["args"][1:3] == (OWNED.tenant_id, OWNED.account_id)
    assert {r.headers["Authorization"] for r in seen} == {"Bearer renewed-token-0123456789"}

    seen, client = _recorder(*_session(_called({"structuredContent": MEETING})))
    fresh = _host.RecorderMeetings(client, sessions=sessions, clock=lambda: SENT)
    assert await fresh(replace(OWNED, account_id=None), "meeting-0001")
    assert len(renewing.started) == 1
    assert {r.headers["Authorization"] for r in seen} == {f"Bearer {OWNED.token}"}


@pytest.mark.parametrize("host", ["an hour slow", "an hour fast"])
async def test_the_database_s_clock_decides_whether_a_saved_token_is_due_not_the_host_s(
    db_committing_engine: AsyncEngine, host: str
) -> None:
    """The live check on the real saved sign-in, with this host's clock an hour wrong. Slow,
    it would take a token the database says has ended for fresh: the token is renewed once,
    and the meeting opens with the renewed one. Fast, it would renew a token the database
    says is fresh: nothing is sent to the sign-in host, and the saved token opens it."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    ended = host == "an hour slow"
    saved_token, renewed_token = "saved-token-0123456789", "renewed-token-0123456789"
    expires = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=-1 if ended else 10)
    async with sessions.begin() as s:
        tenant = await make_tenant(s, workspace_id=f"w-{uuid.uuid4().hex[:10]}")
        account = await make_account(s, tenant=tenant)
        await space_keys.save_person_copy_key(
            s,
            tenant_id=tenant.id,
            account_id=account.id,
            name=RECORDER_KEY,
            access_token=saved_token,
            refresh_token="saved-refresh",
            client_id="client-1",
            token_endpoint="https://signin.bluedothq.com/oauth/token",
            expires_at=expires,
        )
    renewals: list[httpx.Request] = []
    meeting = list(_session(_called({"structuredContent": MEETING})))
    calls: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.host == "signin.bluedothq.com":
            renewals.append(request)
            answer = {"access_token": renewed_token, "refresh_token": "r2", "expires_in": 900}
            return httpx.Response(200, json=answer)
        calls.append(request)
        return meeting.pop(0)

    skew = dt.timedelta(hours=-1 if ended else 1)
    person = PersonRecorder(saved_token, expires, "ana@example.test", tenant.id, account.id)
    try:
        opens = _host.RecorderMeetings(
            httpx.AsyncClient(transport=httpx.MockTransport(handle)),
            sessions=sessions,
            clock=lambda: dt.datetime.now(dt.UTC) + skew,
        )
        assert await opens(person, "meeting-0001")
        assert len(renewals) == (1 if ended else 0)
        used = renewed_token if ended else saved_token
        assert calls and {r.headers["Authorization"] for r in calls} == {f"Bearer {used}"}
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant.id)


async def test_a_renewal_that_fails_opens_nothing_and_one_cut_off_runs_to_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A renewal that fails (refused, busy elsewhere past the budget) opens nothing and calls
    the recorder for nothing. A check cut off by the call's deadline leaves the renewal it
    started running, so its answer is saved rather than left half done."""
    sessions = cast(async_sessionmaker[AsyncSession], object())
    monkeypatch.setattr(_host, "person_sign_in", _Renewing(RenewalBusy("busy")))
    seen, client = _recorder()
    opens = _host.RecorderMeetings(client, sessions=sessions, clock=lambda: SENT)
    assert not await opens(OWNED, "meeting-0001") and seen == []

    slow = _Renewing()
    slow.gate.clear()
    monkeypatch.setattr(_host, "person_sign_in", slow)
    seen, client = _recorder()
    opens = _host.RecorderMeetings(client, sessions=sessions, clock=lambda: SENT)
    check = asyncio.ensure_future(opens(OWNED, "meeting-0001"))
    await asyncio.sleep(0)
    check.cancel()
    slow.gate.set()
    for _ in range(5):
        await asyncio.sleep(0)
    assert check.cancelled() and slow.done and seen == []
    assert not _host._UNDER_WAY  # pyright: ignore[reportPrivateUsage]


# --- Discord as it is now ------------------------------------------------------------------


def _discord(*replies: httpx.Response) -> tuple[list[httpx.Request], httpx.AsyncClient]:
    seen: list[httpx.Request] = []
    queue = list(replies)

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return queue.pop(0)

    return seen, httpx.AsyncClient(transport=httpx.MockTransport(handle))


async def test_discord_s_messages_are_read_after_an_id_and_each_refusal_is_told_apart() -> None:
    seen, client = _discord(
        httpx.Response(
            200,
            json=[
                {"id": "11", "edited_timestamp": None},
                {"id": "12", "edited_timestamp": "2026-12-01T09:30:00.123000+00:00"},
            ],
        ),
        httpx.Response(403, json={"code": 50001}),
        httpx.Response(404, json={"code": 10003}),
        httpx.Response(500),
        httpx.Response(200, json={"not": "a list"}),
    )
    check = _host.DiscordMessages("bot-token", client=client, waits=Waits())
    assert await check(ROOM, "10") == [
        ("11", None),
        ("12", dt.datetime(2026, 12, 1, 9, 30, 0, 123000, tzinfo=dt.UTC)),
    ]
    assert [await check(ROOM, "10") for _ in range(4)] == ["denied", "denied", "failed", "failed"]
    assert seen[0].url.path == f"/api/v10/channels/{ROOM}/messages"
    assert dict(seen[0].url.params) == {"after": "10", "limit": "100"}
    assert seen[0].headers["Authorization"] == "Bot bot-token"


async def test_discord_s_waits_hold_for_every_check_of_the_bot_in_the_application() -> None:
    """A 429 for a channel holds that channel for its `retry_after`; a global one holds
    every channel; a used-up allowance holds its channel until it resets. Each held check
    answers "limited" without asking, for every check of the same bot sharing the waits,
    and only for that bot."""
    now = [1000.0]
    waits = Waits()
    seen, client = _discord(
        httpx.Response(429, json={"retry_after": 2.5, "global": False}),
        httpx.Response(200, json=[], headers={"X-RateLimit-Remaining": "0",
                                              "X-RateLimit-Reset-After": "1"}),
        httpx.Response(429, json={"retry_after": 30, "global": True}),
        httpx.Response(200, json=[]),
    )  # fmt: skip
    one = _host.DiscordMessages("bot-token", client=client, waits=waits, clock=lambda: now[0])
    other = _host.DiscordMessages("bot-token", client=client, waits=waits, clock=lambda: now[0])
    assert await one(ROOM, "1") == "limited"
    assert await other(ROOM, "1") == "limited", "another call of the same bot waits too"
    assert await other(THREAD, "1") == [], "another channel does not"
    assert await one(THREAD, "1") == "limited", "its allowance is used up"
    now[0] += 3
    assert await one(ROOM, "1") == "limited"
    assert len(seen) == 3
    assert await other(THREAD, "1") == "limited", "a global wait holds every channel"
    another = _host.DiscordMessages("another-bot", client=client, waits=waits)
    assert await another(ROOM, "1") == []
    assert len(seen) == 4


def test_expired_waits_go_and_a_full_table_folds_without_dropping_an_active_wait() -> None:
    waits = Waits(kept=3)
    waits.hold("bot", "1", until=10.0, now=0.0)
    waits.hold("bot", "2", until=50.0, now=0.0)
    assert waits.until("bot", "1", now=20.0) <= 20.0 and len(waits) == 1, "expired, gone"
    for channel in ("3", "4", "5"):
        waits.hold("bot", channel, until=40.0, now=20.0)
    assert len(waits) == 1, "past the bound, the bot's waits fold into one"
    assert waits.until("bot", "9", now=30.0) == 50.0, "the latest wait holds every channel"
    waits.hold("other", "1", until=25.0, now=30.0)
    assert waits.until("other", "1", now=30.0) <= 30.0, "a wait already over is kept nowhere"


async def test_the_application_s_lifespan_closes_the_history_connections_and_a_new_one_reopens(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    built: list[HistoryConnections] = []

    def track() -> HistoryConnections:
        built.append(HistoryConnections())
        return built[-1]

    monkeypatch.setattr("daimon.adapters.mcp.server.HistoryConnections", track)
    mcp = _server(db_session_factory)
    (history,) = built
    opened: list[tuple[httpx.AsyncClient, Any]] = []
    for _ in range(2):
        async with mcp._lifespan_manager():  # pyright: ignore[reportPrivateUsage]
            opened.append((history.client(), history.engine("postgresql+asyncpg://r:p@h/d")))
            assert history.client() is opened[-1][0], "one client while it runs"
        assert opened[-1][0].is_closed
        assert history._client is None and history._engines == {}  # pyright: ignore[reportPrivateUsage]
    assert opened[0][0] is not opened[1][0] and opened[0][1] is not opened[1][1]


@pytest.mark.parametrize("scheme", ["postgresql", "postgres", "postgresql+asyncpg"])
def test_each_reader_url_the_settings_accept_builds_an_engine(scheme: str) -> None:
    url = SecretStr(f"{scheme}://reader:p@h/d")
    history = HistoryConnections()
    runtime = cast(McpRuntime, SimpleNamespace(history=history, settings=Settings(
        database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d"), reader_url=url),
        anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
    )))  # fmt: skip
    assert _host.reader(runtime) is not None
    (engine,) = history._engines.values()  # pyright: ignore[reportPrivateUsage]
    assert engine.dialect.driver == "asyncpg"
    with pytest.raises(ValueError, match="must be a postgresql"):
        DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d"), reader_url=SecretStr("mysql://r:p@h/d"))  # fmt: skip


# --- the real server -----------------------------------------------------------------------


def _server(sessionmaker: async_sessionmaker[AsyncSession]) -> FastMCP:
    app = create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                legacy_token_cutoff=dt.datetime.now(dt.UTC) + dt.timedelta(hours=1),
                jwt_secret=SecretStr("a" * 32),
                public_url=HttpUrl("https://x/mcp"),
            ),
        ),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
    )
    return app.state.mcp


async def test_off_and_report_only_offer_no_history_tool_and_run_none_of_its_code(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Through the real server: Off and Report only neither list nor find a history tool,
    and the gate refuses each call before `begin`. On offers them, and each call reaches
    its tool, which says the search isn't set up on a Daimon with no reader login."""
    began: list[str] = []
    real_begin = _host.begin

    async def begin(*args: Any, **kwargs: Any) -> Any:
        began.append(args[2])
        return await real_begin(*args, **kwargs)

    monkeypatch.setattr(_host, "begin", begin)
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    token = AccessToken(
        token="t", client_id="c", scopes=[],
        claims={"sub": str(uuid.uuid4()), "role": "user", "tenant_id": str(tenant), "platform": "cli"},
    )  # fmt: skip
    monkeypatch.setattr(
        "daimon.adapters.mcp.middleware.mcp_identity.get_access_token", lambda: token
    )
    arguments = {
        "search_history": {"query": "launch"},
        "get_history_item": {"item": "x"},
        "read_history_messages": {},
        "history_status": {},
    }
    listed: dict[str, set[str]] = {}
    refusals: dict[str, set[str]] = {}
    async with Client(_server(db_session_factory)) as client:
        for value in ("off", "shadow", "on"):
            if value != "off":
                await _switch(db_session_factory, tenant, value)
            found = await client.call_tool(
                "search_tools", {"query": "search read history messages item status"}
            )
            shown = {t.name for t in await client.list_tools()} | {
                name for name in HISTORY_SEARCH_TOOLS if name in str(found.content)
            }
            listed[value] = shown & HISTORY_SEARCH_TOOLS
            refusals[value] = set()
            for name in sorted(HISTORY_SEARCH_TOOLS):
                try:
                    await client.call_tool(name, arguments[name])
                except ToolError as exc:
                    refusals[value].add(str(exc))
            if value != "on":
                assert began == [], f"{value}: a tool's code ran"
    assert listed == {"off": set(), "shadow": set(), "on": set(HISTORY_SEARCH_TOOLS)}
    for value in ("off", "shadow"):
        assert all("is turned off here" in r for r in refusals[value]), refusals[value]
    assert began == sorted(HISTORY_SEARCH_TOOLS), "On, each call reaches its tool"
    assert refusals["on"] == {_host.NOT_SET_UP}


async def test_a_room_and_a_person_are_named_as_people_say_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A room by its name or a mention, a person by their name or a mention. A room name
    that matches none finds nothing, never saying which rooms exist; a person's name that
    matches several asks which."""

    async def channels(*_: object, **__: object) -> list[Any]:
        return [SimpleNamespace(channel_id=ROOM, name="general")]

    async def people(*_: object, query: str, **__: object) -> dict[str, KnownName]:
        found = {"730000000000000002": KnownName("Ben"), "730000000000000005": KnownName("Bena")}
        return {i: n for i, n in found.items() if query.casefold() in (n.label or "").casefold()}

    monkeypatch.setattr(chat, "list_channel_names", channels)
    monkeypatch.setattr(chat, "search_user_names", people)
    for given, rooms in (("#General", (ROOM,)), (f"<#{THREAD}>", (THREAD,)), ("secret", ("",))):
        _, asked = await _call(
            monkeypatch, "search_history", {"query": "x", "room": given}, Found()
        )
        assert asked[0][1][0].room == rooms, given
    _, asked = await _call(monkeypatch, "search_history", {"query": "x", "person": "@Ben"}, Found())
    assert asked[0][1][0].author == "730000000000000002", "an exact name wins"
    _, asked = await _call(
        monkeypatch, "search_history", {"query": "x", "person": "<@42>"}, Found()
    )
    assert asked[0][1][0].author == "42"
    with pytest.raises(ToolError, match="More than one person matches Be: Ben, Bena"):
        await _call(monkeypatch, "search_history", {"query": "x", "person": "Be"}, Found())
    with pytest.raises(ToolError, match="doesn't know anyone called Cy"):
        await _call(monkeypatch, "search_history", {"query": "x", "person": "Cy"}, Found())
