"""An agent prepares a change; the person's own app gets the exact words and nothing is sent."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.adapters.mcp import company_data_changes
from daimon.adapters.mcp.company_data_changes import BAD_TEAM, CHAT, NOTHING, OFF
from daimon.adapters.mcp.personal_decision import AgentChatDriver, PersonalRefused, Reason
from daimon.adapters.mcp.personal_relay import refusal_answer
from daimon.adapters.mcp.tools import agent_company_data, hub_changes
from daimon.core.door_arguments import ExactArguments
from daimon.core.stores import company_data_changes as store
from daimon.core.stores.session_settle_state import has_read_company_data
from daimon.core.stores.workspace_members import replace_members
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing.factories import make_tenant
from daimon_door import PersonalCaller, Read
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from .test_agent_company_data import ASKER, GRANT, GUILD, SESSION, Setup, _calls
from .test_agent_company_data import certified_room as certified_room
from .test_agent_company_data import chat as chat
from .test_agent_company_data import evidence_time as evidence_time
from .test_agent_company_data import pinned_identity as pinned_identity
from .test_agent_company_data import sessions as sessions


async def switch(chat: Setup, *, enabled: bool) -> None:
    async with chat.room.sessions.begin() as db:
        await store.set_switch(db, enabled=enabled)


@pytest.fixture
async def on(chat: Setup) -> Setup:
    await switch(chat, enabled=True)
    return chat


async def prepare(chat: Setup, tool: str = "edit", **more: object) -> tuple[bool, str]:
    arguments = more.pop("arguments", {"title": "Plan"})
    return await chat.call(
        "prepare_company_data_change",
        await chat.token(),
        tool=tool,
        arguments=arguments,
        **more,
    )


async def sql(chat: Setup, statement: str, **values: object) -> list[SimpleNamespace]:
    async with chat.room.sessions.begin() as db:
        found = await db.execute(text(statement), values)
        return [SimpleNamespace(**row) for row in found.mappings()] if found.returns_rows else []


async def rows(chat: Setup) -> list[SimpleNamespace]:
    return await sql(chat, "SELECT * FROM company_data_changes ORDER BY created_at")


async def end(chat: Setup, status: str) -> None:
    now = "pg_catalog.clock_timestamp()"
    await sql(
        chat,
        f"UPDATE company_data_changes SET status = :status, claim_id = gen_random_uuid(), "
        f"claimed_at = {now}, dispatch_started_at = {now}, finished_at = {now}",
        status=status,
    )


async def test_an_agent_prepares_and_nothing_is_sent(on: Setup) -> None:
    refused, said = await prepare(on)
    (row,) = await rows(on)
    assert not refused and row.code in said and "Nothing has changed yet" in said
    assert row.change == "Edit this page. Title: [Plan]."
    assert (row.kind, row.details, row.status) == ("everyday", None, "waiting")
    assert row.arguments == '{"title":"Plan"}'
    assert on.seen == [], "the company's server hears nothing"


async def test_the_same_change_asked_twice_is_one_request(on: Setup) -> None:
    said = [await prepare(on), await prepare(on)]
    assert len(await rows(on)) == 1
    codes = {re.search(r"[2-9A-Z]{4}-[2-9A-Z]{4}", words)[0] for _, words in said}  # type: ignore[index]
    assert len(codes) == 1


@pytest.mark.parametrize("elsewhere", ["changed", "unknown", "partial"])
async def test_a_waiting_change_takes_precedence_over_a_later_result_elsewhere(
    on: Setup, elsewhere: store.Result
) -> None:
    await prepare(on)
    (waiting,) = await on.app.state.change_desk.waiting(
        conversation=GRANT, account_id=on.person.account_id
    )
    async with on.room.sessions.begin() as db:
        other = await store.store(db, replace(waiting, id=uuid4(), conversation=str(uuid4())))
        claim = await store.claim(db, other)
        assert claim is not None
        assert await store.start_dispatch(db, other.id, claim)
        assert await store.settle(db, other.id, claim, elsewhere)
    refused, said = await prepare(on, retry_of=None if elsewhere == "changed" else other.code)
    assert not refused and waiting.code in said
    assert [row.code for row in await rows(on) if row.status == "waiting"] == [waiting.code]


@pytest.mark.parametrize("status", ["claimed", "unknown", "partial"])
async def test_switch_turned_off_during_prepare_refuses_a_repeat(
    on: Setup, status: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await prepare(on)
    await end(on, status)
    desk = on.app.state.change_desk
    admit = desk._admit

    async def turn_off_then_admit(*args, **kwargs):
        await switch(on, enabled=False)
        return await admit(*args, **kwargs)

    monkeypatch.setattr(desk, "_admit", turn_off_then_admit)
    assert await prepare(on) == (True, OFF)
    assert len(await rows(on)) == 1


async def test_prepare_claim_and_switch_off_finish_in_switch_first_order(
    on: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    await prepare(on)
    (waiting,) = await on.app.state.change_desk.waiting(
        conversation=GRANT, account_id=on.person.account_id
    )
    before_person = asyncio.Event()
    switching_off = asyncio.Event()
    earlier_same = store.earlier_same

    async def before_person_lock(db: AsyncSession, change: store.Prepared, exact: ExactArguments):
        before_person.set()
        await switching_off.wait()
        return await earlier_same(db, change, exact)

    monkeypatch.setattr(store, "earlier_same", before_person_lock)
    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        preparing = tasks.create_task(prepare(on, arguments={"title": "Another page"}))
        await before_person.wait()
        async with (
            on.room.sessions.kw["bind"].connect() as connection,
            AsyncSession(bind=connection) as db,
        ):
            async with db.begin():
                assert await store.claim(db, waiting) is not None
                try:
                    async with db.begin_nested():
                        await db.execute(
                            text("SELECT * FROM company_data_switch FOR UPDATE NOWAIT")
                        )
                except DBAPIError as error:
                    assert getattr(error.orig, "sqlstate", None) == "55P03"
                    held_switch = True
                else:
                    held_switch = False
            async with db.begin():
                switching_off.set()
                assert not (await store.set_switch(db, enabled=False)).enabled
    assert held_switch, "prepare must hold the switch before asking for the person's lock"
    assert not preparing.result()[0]
    assert not await on.app.state.change_desk.waiting(
        conversation=GRANT, account_id=on.person.account_id
    )


@pytest.mark.parametrize("name", ["Acme\x1b[2K", "Acme\rWest", "Acme\u202eWest", "Acme\u200bWest"])
async def test_workspace_names_use_the_same_text_check_as_arguments(on: Setup, name: str) -> None:
    async with on.room.sessions.begin() as db:
        other = await make_tenant(db, workspace_id="123456789123456789", platform="discord")
        for tenant_id, label in ((other.id, "Other"), (on.room.tenant_id, name)):
            await replace_members(
                db,
                tenant_id=tenant_id,
                members={ASKER: False},
                workspace_name=label,
                now=datetime.now(UTC),
            )
    refused, said = await prepare(on)
    assert not refused and f"Server {GUILD}" in said and name not in said


async def test_a_missing_workspace_refuses_plainly(
    on: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with on.room.sessions.begin() as db:
        other = await make_tenant(db, workspace_id="123456789123456789", platform="discord")
        await replace_members(
            db,
            tenant_id=other.id,
            members={ASKER: False},
            workspace_name="Other",
            now=datetime.now(UTC),
        )
    monkeypatch.setattr(
        company_data_changes, "list_tenants_by_platform", AsyncMock(return_value=[other])
    )
    assert await prepare(on) == (True, f"{NOTHING} {refusal_answer('membership')[1]}")
    assert await rows(on) == []


@pytest.mark.parametrize("status", ["unknown", "partial"])
async def test_an_uncertain_change_is_asked_again_only_by_name(on: Setup, status: str) -> None:
    await prepare(on)
    await end(on, status)
    (first,) = await rows(on)
    assert first.code in (await prepare(on))[1] and len(await rows(on)) == 1
    refused, _ = await prepare(on, retry_of=first.code)
    again = (await rows(on))[1]
    assert not refused and again.change.startswith(
        "Daimon tried this at " if status == "unknown" else "Part of this was already done at "
    )


async def test_a_change_already_made_says_so_in_the_line(on: Setup) -> None:
    await prepare(on)
    await end(on, "changed")
    await prepare(on)
    assert (await rows(on))[1].change.startswith("You already did this at ")


@pytest.mark.parametrize("dispatched", [False, True])
async def test_a_previous_change_time_is_shown_in_utc(on: Setup, dispatched: bool) -> None:
    await prepare(on)
    (waiting,) = await on.app.state.change_desk.waiting(
        conversation=GRANT, account_id=on.person.account_id
    )
    local = datetime(2026, 12, 23, 1, 23, tzinfo=timezone(timedelta(hours=8)))
    earlier = replace(
        waiting,
        state="changed",
        created_at=local,
        dispatch_started_at=local if dispatched else None,
    )
    assert company_data_changes._before(earlier) == "You already did this at 17:23 UTC. "  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("tool", "arguments", "why"),
    [
        ("chat", {"title": "x"}, CHAT),
        ("summary", {}, "can't use this tool"),
        ("invented", {}, "can't use this tool"),
        ("share", {"people": ["a"], "role": "reader"}, BAD_TEAM),
        ("share", {"team": " north", "people": ["a"], "role": "reader"}, BAD_TEAM),
        ("share", {"team": "", "people": ["a"], "role": "reader"}, BAD_TEAM),
        ("edit", {"title": "a\u202eb"}, "can't be shown"),
        ("edit", {"title": "x", "note": "y"}, "no label"),
        ("share", {"team": "n", "people": ["a"] * 51, "role": "r"}, "50 or fewer"),
    ],
)
async def test_what_an_app_may_not_change_is_never_stored(
    on: Setup, tool: str, arguments: dict[str, object], why: str
) -> None:
    refused, said = await prepare(on, tool, arguments=arguments)
    assert refused and why in said and "Nothing changed." in said, said
    assert await rows(on) == []
    async with asyncio.timeout(5):
        while not (counted := await _calls(on)):
            await asyncio.sleep(0.05)
    (call,) = counted
    assert (call.tool, call.outcome) == ("other" if tool == "invented" else tool, "refused")
    assert call.reason == (
        "change_needs_chat" if why == CHAT else "tool" if "use this tool" in why else "not_prepared"
    )


async def test_a_prepared_change_is_not_a_call_yet(on: Setup) -> None:
    assert not (await prepare(on))[0]
    await asyncio.sleep(0)
    assert await _calls(on) == []


async def test_switched_off_prepares_and_lists_nothing(chat: Setup) -> None:
    assert await prepare(chat) == (True, OFF)
    listed = (await chat.call("find_company_data", await chat.token()))[1]
    assert [tool["name"] for tool in json.loads(listed)] == ["summary"]


@pytest.mark.parametrize("chat", ["cardless"], indirect=True)
async def test_the_list_names_the_changes_an_app_may_confirm(on: Setup) -> None:
    bearer = await on.token()
    listed = (await on.call("find_company_data", bearer))[1]
    assert [tool["name"] for tool in json.loads(listed)] == ["summary", "edit", "share"]
    assert "inputSchema" in (await on.call("find_company_data", bearer, names=["edit"]))[1]


def _reply(chat: Setup, start: datetime, end: datetime, *, idle: bool = True) -> None:
    chat.hub_events[:] = [
        *(
            [
                {
                    "id": "sevt_idle",
                    "type": "session.status_idle",
                    "stop_reason": {"type": "end_turn", "event_ids": []},
                    "processed_at": end.isoformat(),
                }
            ]
            if idle
            else []
        ),
        {
            "id": "sevt_answer",
            "type": "agent.message",
            "content": [{"type": "text", "text": "Done."}],
            "processed_at": end.isoformat(),
        },
        {
            "id": "sevt_b",
            "type": "user.message",
            "content": [{"type": "text", "text": "Show it"}],
            "processed_at": start.isoformat(),
        },
    ]


@pytest.mark.parametrize("file_confirmation", [True, False], ids=["configured", "unavailable"])
async def test_a_waiting_file_needs_its_confirmation_tool(
    on: Setup, file_confirmation: bool
) -> None:
    if not file_confirmation:
        on.hub = on.make_hub(desk=on.app.state.change_desk)
    started = datetime.now(UTC)
    await prepare(on)
    await sql(on, "UPDATE company_data_changes SET kind = 'file'")
    _reply(on, started, datetime.now(UTC))
    reply = await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION)
    assert not reply.get("isError"), reply
    result = reply["structuredContent"]
    assert result["messages"] == ["Done."]
    (file,) = await rows(on)
    assert file.kind == "file"
    if file_confirmation:
        assert result["changes"] == [
            {"tool": "allow_document_edits", "change": file.change, "request": file.code}
        ]
        assert file.change in reply["content"][-1]["text"]
    else:
        assert "changes" not in result


async def test_the_person_s_app_gets_what_waits_with_the_answer(on: Setup) -> None:
    started = datetime.now(UTC)
    _, prepared = await prepare(on)
    await prepare(on, "share", arguments={"team": "n", "people": ["a" * 90], "role": "reader"})
    for state in ("starting", "running"):
        if state == "running":
            _reply(on, started, datetime.now(UTC), idle=False)
        progress = await on.ask_hub(
            "await_turn", daimon_id=str(on.agent), handle=SESSION, wait_seconds=0
        )
        assert "changes" not in progress["structuredContent"]
    _reply(on, started, datetime.now(UTC))
    result = await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION)
    assert not result.get("isError"), result
    newest, first = result["structuredContent"]["changes"]
    edit, share = await rows(on)
    assert first["change"] == edit.change and first["request"] == edit.code
    assert newest["change"] == share.change and newest["request"] == share.code
    assert newest["details"] == share.details
    assert edit.change in result["content"][-1]["text"]
    assert first["tool"] == "confirm_change" and first["tool"] in prepared
    assert newest["tool"] == "confirm_sensitive_change"
    assert all(
        value["tool"] in text["text"]
        for value, text in zip((newest, first), result["content"][-2:], strict=True)
    )
    await switch(on, enabled=False)
    assert (
        "changes"
        not in (await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION))[
            "structuredContent"
        ]
    )


async def test_hub_instructions_describe_only_registered_tools(on: Setup) -> None:
    assert "The tools for a change" in on.hub.instructions


async def test_a_waiting_change_is_absent_from_later_answers(on: Setup) -> None:
    started = datetime.now(UTC)
    await prepare(on)
    _reply(on, started, datetime.now(UTC))
    current = await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION)
    assert current["structuredContent"]["changes"]

    _reply(on, datetime.now(UTC), datetime.now(UTC) + timedelta(seconds=1))
    later = await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION)
    assert later["structuredContent"]["messages"] == ["Done."]
    assert "changes" not in later["structuredContent"]


@pytest.mark.parametrize("chat", ["hub-replies"], indirect=True)
@pytest.mark.parametrize("bearer", ["member", "admin"])
async def test_another_person_cannot_read_the_waiting_change(on: Setup, bearer: str) -> None:
    started = datetime.now(UTC)
    await prepare(on)
    _reply(on, started, datetime.now(UTC))
    mine = await on.ask_hub("await_turn", daimon_id=str(on.agent), handle=SESSION)
    assert mine["structuredContent"]["changes"]
    other = await on.ask_hub("await_turn", bearer=bearer, daimon_id=str(on.agent), handle=SESSION)
    assert other.get("isError") and "conversation not found" in str(other["content"]), other
    assert (await rows(on))[0].change not in str(other)


@pytest.mark.parametrize("tool", ["ask", "await_turn"])
async def test_a_finished_answer_survives_a_waiting_change_lookup_failure(
    on: Setup, tool: str
) -> None:
    started = datetime.now(UTC)
    await prepare(on)
    _reply(on, started, datetime.now(UTC) + timedelta(seconds=1))
    engine = on.room.sessions.kw["bind"].sync_engine
    attempts = []

    def fail(_conn, _cursor, statement, params, *_):
        if "FROM company_data_changes" in statement:
            attempts.append(statement)
            raise OperationalError(statement, params, OSError("test database disconnected"))

    event.listen(engine, "before_cursor_execute", fail)
    try:
        extra = {"message": "Show it"} if tool == "ask" else {}
        result = await on.ask_hub(tool, daimon_id=str(on.agent), handle=SESSION, **extra)
    finally:
        event.remove(engine, "before_cursor_execute", fail)
    assert len(attempts) == 1
    assert not result.get("isError"), result
    assert result["content"][0]["text"] == "Done."
    assert "changes" not in result["structuredContent"]


@pytest.mark.parametrize(
    ("client", "marked", "asks"),
    [
        ("claude-code/2.1.356 (cli)", True, True),
        ("claude-code/2.2.0 (cli, agent)", True, True),
        ("claude-code/2.1.356 (cli)", False, False),
        ("claude-code/2.1.355 (cli)", True, False),
        ("claude-code/2.1.357 (sdk-cli)", True, False),
        ("codex/0.177.4", True, False),
        ("", True, False),
    ],
)
def test_only_an_app_that_always_asks_is_told_to_call(
    monkeypatch: pytest.MonkeyPatch, client: str, marked: bool, asks: bool
) -> None:
    monkeypatch.setattr(hub_changes, "get_http_headers", lambda **_: {"user-agent": client})
    meta = SimpleNamespace(model_extra={"claudecode/toolUseId": "t"} if marked else {})
    ctx = SimpleNamespace(request_context=SimpleNamespace(meta=meta))
    assert hub_changes._app_asks(ctx) is asks  # type: ignore[arg-type]


REFUSED = ("refused", "not_prepared")


@pytest.mark.parametrize("chat", ["connected-teams"], indirect=True)
@pytest.mark.parametrize(
    ("arguments", "teams", "is_error", "refusal", "counted"),
    [
        ({"team": "Sales"}, ["Marketing", "Sales"], False, None, None),
        ({"team": "Sales"}, ["Marketing"], False, "That team isn't connected.", REFUSED),
        ({"team": "Sales"}, [], False, "That team isn't connected.", REFUSED),
        ({"team": "Sales"}, [], True, "Try again.", ("tool_error", None)),
        ({"team": "Sales"}, None, False, "Try again.", ("failed", "invalid_response")),
        ({}, ["Marketing", "Sales"], False, "Call connected_teams", REFUSED),
    ],
    ids=["connected", "unknown", "none", "failed", "malformed", "unnamed"],
)
async def test_prepare_checks_the_named_team_as_the_person_without_recording_a_read(
    on: Setup,
    arguments: dict[str, str],
    teams: list[str] | None,
    is_error: bool,
    refusal: str | None,
    counted: tuple[str, str | None] | None,
) -> None:
    on.answer.update(
        isError=is_error,
        structuredContent={"tool": "share", "connection": "Example", "teams": teams},
    )
    refused, said = await prepare(on, "share", arguments={"people": ["Rae"], **arguments})
    if refusal is None:
        assert not refused and "Team: [Sales]" in said
        assert len(await rows(on)) == 1
    else:
        assert refused and said.startswith("Nothing changed.") and refusal in said
        assert await rows(on) == []
        async with asyncio.timeout(5):
            while not (calls := await _calls(on)):
                await asyncio.sleep(0.05)
        assert [(call.tool, call.outcome, call.reason) for call in calls] == [("share", *counted)]
    if arguments:
        [(query, document)] = on.team_queries
        assert query == {"tool": "share"}
        assert isinstance(document.operation, Read)
        assert isinstance(document.caller, PersonalCaller)
        assert document.caller.person.account == str(on.person.account_id)
        assert on.seen == ["tools/call"], "only the team lookup reaches the company server"
    else:
        assert not on.seen
    async with on.room.sessions() as db:
        assert not await has_read_company_data(db, managed_session_id=SESSION)


async def test_an_entry_without_the_team_tool_still_prepares_without_a_read(on: Setup) -> None:
    refused, said = await prepare(on, "share", arguments={"team": "Sales", "people": ["Rae"]})
    assert not refused and "Team: [Sales]" in said
    assert len(await rows(on)) == 1 and not on.seen
    async with on.room.sessions() as db:
        assert not await has_read_company_data(db, managed_session_id=SESSION)


@pytest.mark.parametrize("chat", ["connected-teams"], indirect=True)
@pytest.mark.parametrize(
    ("reason", "message"),
    [
        ("membership", refusal_answer("membership")[1]),
        ("spaces_off", refusal_answer("spaces_off")[1]),
        ("driver", agent_company_data.BUSY),
    ],
)
async def test_team_lookup_preserves_the_access_refusal(
    on: Setup, monkeypatch: pytest.MonkeyPatch, reason: Reason, message: str
) -> None:
    monkeypatch.setattr(AgentChatDriver, "confirm", AsyncMock(side_effect=PersonalRefused(reason)))
    assert await prepare(on, "share", arguments={"team": "Sales"}) == (True, f"{NOTHING} {message}")
    assert not on.seen and await rows(on) == []


@pytest.mark.parametrize("chat", ["connected-teams"], indirect=True)
async def test_a_denied_change_sends_no_team_lookup(on: Setup) -> None:
    on.app.state.change_desk._settings.tool_safety = ToolSafetyPolicy(denied=("company/share",))
    on.answer["structuredContent"] = {"tool": "share", "connection": "Example", "teams": []}
    assert await prepare(on, "share", arguments={"team": "Sales"}) == (
        True,
        f"{NOTHING} This person can't use this tool here.",
    )
    assert not on.seen and await rows(on) == []
