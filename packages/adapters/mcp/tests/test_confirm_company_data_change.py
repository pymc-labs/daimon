"""The person's own app confirms: the stored change is sent once at most, and the answer is true."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.adapters.mcp import company_data_changes as changes
from daimon.adapters.mcp.door_write_transport import WriteSuppressed, WriteUnconfirmed
from daimon.adapters.mcp.tools import hub as hub_tools
from daimon.adapters.mcp.tools.hub_changes import SIGN_IN
from daimon.core.stores import company_data_changes as store
from daimon.testing.asgi import mcp_session
from sqlalchemy.ext.asyncio import async_sessionmaker

from packages.core.tests import test_personal_access as private

from .test_agent_company_data import Setup
from .test_company_data_changes import certified_room as certified_room
from .test_company_data_changes import chat as chat
from .test_company_data_changes import evidence_time as evidence_time
from .test_company_data_changes import on as on
from .test_company_data_changes import pinned_identity as pinned_identity
from .test_company_data_changes import prepare, rows, sql, switch
from .test_company_data_changes import sessions as sessions

NOTHING = changes.NOTHING


class Stopped(BaseException):
    """The process is gone: nothing after this line runs."""


# Synthetic receiver replies exercise each supported outcome.
def answer(text: str = "raw", *, effect: str | None = None, wrong: bool = False, **meta: str):
    said = {"daimon/effect": effect, **meta} if effect else meta
    result = {"content": [{"type": "text", "text": text}], "isError": wrong, "_meta": said}
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "result": result}).encode()
    return 200, "application/json", False, body


class Wire:
    """The sender's own order, with a place to stop at each step."""

    def __init__(self) -> None:
        self.desk: changes.ChangeDesk
        self.sent: list[bytes] = []
        self.answer: Any = answer(effect="changed")
        self.at: dict[str, Callable[[], Awaitable[None]]] = {}
        self.read_s = 0.0

    async def reach(self, step: str) -> None:
        if step in self.at:
            await self.at[step]()

    async def __call__(self, *, body, consume, guard, io_seconds, **_: object):
        self.read_s = io_seconds
        await self.reach("connected")
        try:
            async with guard(0.0):
                await self.reach("committed")
                assert consume()
                self.sent.append(body)
        except Exception:
            raise WriteSuppressed("write not sent") from None
        await self.reach("sent")
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture
async def wire(on: Setup) -> Wire:
    made = Wire()
    made.desk = on.make_desk(exchange=made)
    on.hub = on.make_hub(desk=made.desk)
    return made


async def stop() -> None:
    raise Stopped


async def age(chat: Setup, **ago: timedelta) -> None:
    """Move times back, as if that long had passed."""
    times = ", ".join(
        f"{name} = pg_catalog.clock_timestamp() - CAST(:{name} AS interval)" for name in ago
    )
    await sql(chat, f"UPDATE company_data_changes SET {times}", **ago)


async def confirm(
    chat: Setup, *, tool: str = "confirm_change", bearer: str = "fresh", **changed: object
) -> tuple[bool, str]:
    row = (await rows(chat))[-1]
    given = {"change": row.change, "request": row.code, "details": row.details} | changed
    given = {name: value for name, value in given.items() if value is not None}
    result = await chat.ask_hub(tool, bearer=bearer, **given)
    return bool(result.get("isError")), result["content"][0]["text"]


async def check(chat: Setup) -> dict[str, Any]:
    row = (await rows(chat))[-1]
    return await chat.ask_hub("check_change", bearer="fresh", request=row.code)


async def test_five_confirmations_at_once_send_once(on: Setup, wire: Wire) -> None:
    await prepare(on)
    said = await asyncio.gather(*(confirm(on) for _ in range(5)))
    assert len(wire.sent) == 1
    assert (False, "It was saved.") in said
    assert await confirm(on) == (False, "It was saved."), "a later one gets the stored result"
    assert len(wire.sent) == 1


@pytest.mark.parametrize(
    ("point", "sends", "then"),
    [
        ("before-claim", 0, "waiting"),
        ("connected", 0, "not_sent"),
        ("committed", 0, "unknown"),
        ("sent", 1, "unknown"),
        ("before-result", 1, "unknown"),
    ],
)
async def test_a_stop_at_every_step_sends_once_at_most_and_says_what_is_known(
    on: Setup, wire: Wire, monkeypatch: pytest.MonkeyPatch, point: str, sends: int, then: str
) -> None:
    await prepare(on)
    (row,) = await rows(on)

    async def gone(*_: object, **__: object) -> None:
        raise Stopped

    async def once() -> None:
        with pytest.raises(Stopped) if point == "before-claim" else nullcontext():
            await wire.desk.confirm(
                kind="everyday",
                change=row.change,
                code=row.code,
                details=None,
                platform_user_id=row.platform_user_id,
                accounts=[row.account_id],
                token="fresh",
                expires_at=datetime.now(UTC) + timedelta(hours=1),
                wait_left=lambda: 5.0,
            )

    with monkeypatch.context() as patched:
        if point == "before-claim":
            patched.setattr(store, "claim", gone)
        elif point == "before-result":
            patched.setattr(store, "settle", gone)
        else:
            wire.at[point] = stop
        await once()
    wire.at.clear()
    assert len(wire.sent) == sends
    if point != "before-claim":
        assert (await check(on))["structuredContent"]["state"] == "running"
        await age(on, claimed_at=store.START_WITHIN)
        if then == "unknown":
            await age(on, dispatch_started_at=store.UNKNOWN_AFTER)
    assert (await check(on))["structuredContent"]["state"] == then
    if then != "waiting":
        assert (await confirm(on))[0]
        assert len(wire.sent) == sends, "nothing sends it again"


@pytest.mark.parametrize(
    ("changed", "words"),
    [
        ({"change": "Edit this page. Title: [Plan ]."}, changes.DIFFERENT),
        ({"details": "extra"}, changes.DIFFERENT),
        ({"tool": "confirm_sensitive_change"}, "This change needs confirm_change."),
        ({"bearer": "other"}, changes.NOT_FOUND),
        ({"bearer": "hub"}, SIGN_IN),
        ({"request": "2222-2222"}, changes.NOT_FOUND),
    ],
    ids=["one-character", "extra-details", "wrong-tool", "wrong-person", "no-end", "no-request"],
)
async def test_what_is_not_exactly_the_person_s_change_sends_nothing(
    on: Setup, wire: Wire, changed: dict[str, Any], words: str
) -> None:
    await prepare(on)
    refused, said = await confirm(on, **changed)
    assert refused and words in said
    assert wire.sent == [] and (await rows(on))[0].status == "waiting"
    windows = (await rows(on))[0].change + "\r\n "
    assert not (await confirm(on, change=windows))[0], "only line ends and outer spaces differ"


@pytest.mark.parametrize("tool", ["confirm_change", "confirm_sensitive_change"])
async def test_a_file_change_needs_its_own_confirmation_tool(
    on: Setup, wire: Wire, tool: str
) -> None:
    await prepare(on)
    await sql(on, "UPDATE company_data_changes SET kind = 'file'")
    assert await confirm(on, tool=tool) == (
        True,
        "Nothing changed. This change needs allow_document_edits.",
    )
    assert wire.sent == [] and (await rows(on))[0].status == "waiting"


async def test_missing_details_send_nothing(on: Setup, wire: Wire) -> None:
    await prepare(on, arguments={"title": "w" * 90})
    row = (await rows(on))[0]
    refused, said = await confirm(on, details="")
    assert refused and said == changes.DIFFERENT and wire.sent == []
    assert not (await confirm(on, details=row.details))[0]


@pytest.mark.parametrize("fact", ["switch", "space", "late"])
async def test_a_fact_that_changes_after_the_first_check_sends_nothing(
    on: Setup, wire: Wire, fact: str
) -> None:
    await prepare(on)

    async def changes_now() -> None:
        if fact == "switch":
            await switch(on, enabled=False)
        elif fact == "space":
            await private._set_spaces(on.room, {})
        else:
            await age(on, claimed_at=store.START_WITHIN)

    wire.at["connected"] = changes_now
    refused, said = await confirm(on)
    assert refused and said.startswith("Nothing changed.")
    assert wire.sent == []
    assert (await check(on))["structuredContent"]["state"] == "not_sent"


async def test_switching_off_in_a_second_app_stops_a_claimed_change(on: Setup, wire: Wire) -> None:
    peer_sessions = async_sessionmaker(**on.room.sessions.kw)
    peer = replace(on, hub=on.make_hub(desk=on.make_desk(sessions=peer_sessions)))
    await prepare(on)

    async def turn_off_from_peer() -> None:
        assert (await check(peer))["structuredContent"]["state"] == "running"
        async with peer_sessions.begin() as db:
            await store.set_switch(db, enabled=False)

    wire.at["connected"] = turn_off_from_peer
    refused, said = await confirm(on)
    assert refused and said.replace("\n", " ") == changes.OFF
    assert not wire.sent
    assert (await check(peer))["structuredContent"]["state"] == "not_sent"


async def test_an_entry_that_changed_since_sends_nothing(on: Setup, wire: Wire) -> None:
    await prepare(on)
    await sql(on, "UPDATE company_data_changes SET registration = 'another entry'")
    refused, said = await confirm(on)
    assert refused and "The connection changed" in said and wire.sent == []


@pytest.mark.parametrize(
    ("reply", "state", "words"),
    [
        (answer(effect="changed"), "changed", "It was saved."),
        (answer("Same.", effect="unchanged"), "unchanged", "It was already so.\nSame."),
        (answer("Which?", effect="needs_input"), "needs_input", "Nothing changed.\nWhich?"),
        (answer("1 of 2", effect="partial"), "partial", "Only part of this was done.\n1 of 2"),
        (
            answer("1 of 2", effect="partial", wrong=True),
            "partial",
            "Only part of this was done.\n1 of 2",
        ),
        (
            answer("1 of 2", effect="partial", wrong=True, **{"daimon/outcome": "unconfirmed"}),
            "partial",
            "Only part of this was done.\n1 of 2",
        ),
        (answer("Which?", effect="needs_input", wrong=True), "needs_input", f"{NOTHING}\nWhich?"),
        (answer("Hm.", effect="changed", wrong=True), "unknown", f"{changes.UNKNOWN}\nHm."),
        (answer("Fine"), "unknown", f"{changes.UNKNOWN}\nFine"),
        (
            answer(
                "Maybe. For you, not to pass on: call again.",
                wrong=True,
                **{"daimon/outcome": "unconfirmed"},
            ),
            "unknown",
            f"{changes.UNKNOWN}\nMaybe.",
        ),
        (answer("No page.", wrong=True), "refused", "Nothing changed.\nNo page."),
        ((502, "text/html", False, b""), "unknown", changes.UNKNOWN),
        (WriteUnconfirmed("lost"), "unknown", changes.UNKNOWN),
    ],
    ids=[
        "changed",
        "unchanged",
        "needs-input",
        "partial",
        "partial-error",
        "partial-unconfirmed",
        "needs-input-error",
        "changed-error",
        "unmarked",
        "unconfirmed",
        "refused",
        "gateway",
        "lost",
    ],
)
async def test_the_answer_says_what_happened_and_stays(
    on: Setup, wire: Wire, reply: Any, state: str, words: str
) -> None:
    wire.answer = reply
    await prepare(on)
    refused, said = await confirm(on)
    assert (refused, said) == (state not in ("changed", "unchanged"), words)
    later = await check(on)
    assert later["structuredContent"]["state"] == state
    assert later["content"][0]["text"] == words and not later.get("isError")
    if state == "changed":
        assert later["structuredContent"]["data"] == "raw"
    assert wire.read_s == changes.READ_S


@pytest.mark.parametrize(
    "framing", ["http-status", "session-header", "wrong-id", "invalid-result", "incomplete-stream"]
)
async def test_a_rejected_receiver_answer_cannot_state_an_effect(
    on: Setup, wire: Wire, framing: str
) -> None:
    status, media, session, body = answer("1 of 2", effect="partial", wrong=True)
    if framing == "http-status":
        status = 500
    elif framing == "session-header":
        session = True
    elif framing == "wrong-id":
        body = body.replace(b'"id": 1', b'"id": 2')
    elif framing == "invalid-result":
        body = body.replace(b'"content": [', b'"not-content": [')
    else:
        media, body = "text/event-stream", b"data: " + body + b"\n"
    wire.answer = (status, media, session, body)
    await prepare(on)
    assert await confirm(on) == (True, changes.UNKNOWN)
    assert (await check(on))["structuredContent"]["state"] == "unknown"
    assert len(wire.sent) == 1


async def test_the_receiver_decides_a_space_s_single_integrations(on: Setup, wire: Wire) -> None:
    """Daimon knows only that the Space has the company's server. The server refuses the rest."""
    wire.answer = answer("This Space doesn't have Notion.", wrong=True)
    spaces = {"north": private._member(attachments={"company": {"integrations": ["dub"]}})}
    await private._set_spaces(on.room, spaces)
    await prepare(on)
    assert await confirm(on) == (True, "Nothing changed.\nThis Space doesn't have Notion.")
    assert len(wire.sent) == 1


async def test_a_slow_change_answers_in_time_and_goes_on(
    on: Setup, wire: Wire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hub_tools, "HUB_REQUEST_S", 0.7)
    monkeypatch.setattr(hub_tools, "HUB_FINISH_S", 0.2)
    release = asyncio.Event()

    async def wait() -> None:
        await release.wait()

    wire.at["sent"] = wait
    await prepare(on)
    assert await confirm(on) == (False, changes.RUNNING), "time up is an ordinary answer"
    release.set()
    await asyncio.gather(*wire.desk._running)  # pyright: ignore[reportPrivateUsage]
    assert (await check(on))["structuredContent"]["state"] == "changed"


async def test_off_refuses_a_confirmation_and_still_answers_a_check(on: Setup, wire: Wire) -> None:
    await prepare(on)
    await switch(on, enabled=False)
    assert await confirm(on) == (True, changes.OFF) and wire.sent == []
    assert (await check(on))["structuredContent"]["state"] == "expired"
    await switch(on, enabled=True)
    assert await confirm(on) == (True, changes.EXPIRED), "on again gives nothing back"


async def test_each_kind_has_its_own_hourly_limit(
    on: Setup, wire: Wire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(store.PER_HOUR, "everyday", 1)
    await prepare(on)
    assert not (await confirm(on))[0]
    await prepare(on, arguments={"title": "Second"})
    refused, said = await confirm(on)
    assert refused and "in the last hour" in said and len(wire.sent) == 1


async def test_the_tools_carry_the_labels_apps_ask_by(on: Setup) -> None:
    app = on.hub.http_app(path="/mcp", stateless_http=True, json_response=True)
    listed: Any = await mcp_session(app, token="fresh", method="tools/list", params={}, path="/mcp")
    tools = {tool["name"]: tool for tool in listed["result"]["tools"]}
    for name in ("confirm_change", "confirm_sensitive_change", "allow_document_edits"):
        assert tools[name]["annotations"] == {
            "readOnlyHint": False,
            "destructiveHint": True,
            "idempotentHint": True,
            "openWorldHint": True,
        }
        assert tools[name]["_meta"]["anthropic/requiresUserInteraction"] is True
        assert sorted(tools[name]["inputSchema"]["required"]) == ["change", "request"]
    for name in ("confirm_change", "confirm_sensitive_change"):
        assert "Google Calendar" in tools[name]["description"]
    for name in ("confirm_change", "check_change"):
        assert "Google files" in " ".join(tools[name]["description"].split())
    assert tools["check_change"]["annotations"]["readOnlyHint"] is True
    assert tools["stop_document_edits"]["annotations"] == {
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }, "an app need not ask before a stop"
