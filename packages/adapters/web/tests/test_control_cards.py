"""Call cards in the web chat: raised from the MCP process's notice, pressed in the chat."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from daimon.adapters.web import turns as turns_module
from daimon.adapters.web.control_cards import WebControlCards
from daimon.core.config import McpSettings
from daimon.core.described.facts import Today
from daimon.core.described.presentation import NOTEBOOK_AFTER, Presentation
from daimon.core.described.shape import Described, Part
from daimon.core.described.table import TABLE
from daimon.core.extend import NOT_UNDOABLE, OpDecl, ToolDecl
from daimon.core.host_calls import (
    ALREADY_RAN_TEXT,
    CHANGED_TEXT,
    NOT_RUN_TEXT,
    WAKE_SEED,
    CallWake,
    ConfirmedCallRunner,
    SendOpening,
    confirmed_call_prefix,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import host_call_cards as cards
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import WebMessageBlocks
from daimon.core.stores.web_notices import WebControlNotice, parse_web_notice
from daimon.core.turn.mutation_gate import initial_send_prefix
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.untrusted import render_untrusted
from daimon.core.web_identity import thread_key
from daimon.testing.turn_router import AGENT_ID, build_turn_router
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import Workspace, build_turns, funded_workspace, one_session, signed_in
from .chat_support import test_settings as settings_for_tests
from .conftest import PUBLIC_URL, WebClientFactory, web_settings


def _text(said: str) -> TurnState:
    return TurnState(content=[TextBlock(kind="text", text=said)])


async def _call_card(
    factory: async_sessionmaker[AsyncSession],
    ws: Workspace,
    thread_key: str,
    requester: str,
    reference: dict[str, object] | None = None,
    tool: str = "publish_report",
) -> str:
    """A posted host call card for `tool` in `thread_key`; its web card id."""
    async with factory.begin() as session:
        created = await cards.create_card(
            session,
            tenant_id=ws.tenant_id,
            origin_id=uuid.uuid4(),
            requester_account_id=ws.person.account_id,
            requester_platform_user_id=requester,
            platform="web",
            channel_id=f"web:{ws.person.id}",
            thread_id=thread_key,
            executing_agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT_ID),
            executing_ma_agent_id=AGENT_ID,
            agent_name="Daimon",
            tool_name=tool,
            args_digest="d",
            reference={"route": "daimon", "args": {}, **(reference or {})},
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        assert created is not None, "the card is recorded"
        card_id = f"hcc:{created.row.id}"
        await cards.mark_posted(session, card_id=created.row.id, message_id=card_id)
    return card_id


async def _press(
    web_client: WebClientFactory,
    factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    answer: str,
    *,
    requester: str | None = None,
    reference: dict[str, object] | None = None,
    owner: bool = False,
) -> tuple[httpx.Response, list[str], list[object], dict[str, Any]]:
    """The first turn posts a call card; then the person presses `answer` on it. With
    `owner`, the card is bound to the made-up owner tool and pressed in the web app's
    own controls given its description and words (the seam only tests pass)."""
    ws = await funded_workspace(factory)
    turns = build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    if owner:
        turns.controls = WebControlCards(
            settings_for_tests(),
            turns.deps,
            turns.lifecycles.get,
            table=_OWNER_TABLE,
            presentations=_OWNER_WORDS,
        )
    token = await signed_in(factory, ws.person)
    asked: list[str] = []
    prefixes: list[object] = []
    card: dict[str, Any] = {}

    async def turn(*_args: object, **kw: Any) -> SimpleNamespace:
        asked.append(kw["user_message"])
        prefixes.append(initial_send_prefix.get())
        if len(asked) == 1:
            card_id = await _call_card(
                factory, ws, kw["thread_id"], requester or str(ws.person.id), reference
            )
            card["id"] = card_id
            await turns.on_notice(
                WebControlNotice(
                    thread_id=kw["thread_id"], card_id=card_id, title="Daimon wants to run it"
                )
            )
        said = _text("Waiting." if len(asked) == 1 else "Done.")
        await kw["lifecycle"].on_render(said)
        return SimpleNamespace(state=said)

    async def wake(text: str) -> str:
        return f"ran\n\n{text}"

    def prefix(*_: object, **__: object) -> SendOpening:
        return wake

    turns.wake_prefix = prefix
    with (
        one_session(),
        patch("daimon.adapters.web.turns.run_prepared_turn", turn),
    ):
        async with web_client(web_settings(), sessionmaker=factory, turns=turns) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": PUBLIC_URL})
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            await client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "publish it"},
            )
            pressed = await client.post(
                f"/api/chat/sessions/{sid}/cards/{card['id']}", json={"answer": answer}
            )
            await turns.drain(10)
            detail = (await client.get(f"/api/chat/sessions/{sid}")).json()
    return pressed, asked, prefixes, detail


_TOOL = "publish_report"
_AFTER = "Published on the card. Tell the person where it is."
#: A made-up owner description under the card's tool name, and its words.
_OWNER_TABLE: dict[str, Described] = {
    _TOOL: Described(
        tool=ToolDecl(
            _TOOL,
            "Publish a report.",
            OpDecl("send", "report_out", NOT_UNDOABLE, destination="recipients"),
        ),
        family="made_up",
        today=Today(),
        owner_feature="require_routine_destination",
        parts=(
            Part(
                "outside",
                OpDecl("send", "report_out", NOT_UNDOABLE, destination="recipients"),
                rule="owner",
            ),
        ),
        pick=lambda _: "outside",
    )
}
_OWNER_WORDS: dict[tuple[str, str | None], Presentation] = {
    (_TOOL, "outside"): Presentation(
        title=lambda _: "Publish the report?",
        lines=lambda _: ("Anyone with the link sees it.",),
        after=_AFTER,
    )
}
_BOUND: dict[str, object] = {"digest": 2, "part": "outside", "revision": 1, "rule": "owner"}


def _card_of(detail: dict[str, Any]) -> dict[str, Any]:
    shown = [m["card"] for m in detail["messages"] if m.get("card")]
    assert len(shown) == 1, f"one card shows in the chat: {shown}"
    return shown[0]


async def test_an_approved_call_carries_on_in_its_wake_turn(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Approve settles the card and runs the wake turn with the approved call's prefix."""
    pressed, asked, prefixes, detail = await _press(
        web_client, db_session_factory, tmp_path, "approve"
    )

    assert pressed.status_code == 200, pressed.text
    assert len(asked) == 2, "the press's reply is the wake turn"
    assert asked[1].endswith(WAKE_SEED), "today's words end the message, as they always have"
    assert prefixes[0] is None and prefixes[1] is not None, "only the wake turn runs the call"
    card = _card_of(detail)
    assert (card["kind"], card["state"]) == ("approval", "approved"), card


async def test_a_denied_call_settles_the_card_and_starts_no_turn(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Deny closes the card and nothing runs."""
    pressed, asked, _, detail = await _press(web_client, db_session_factory, tmp_path, "deny")

    assert pressed.status_code == 200 and pressed.json()["type"] == "settled", pressed.text
    assert len(asked) == 1, "no wake turn runs"
    assert _card_of(detail)["state"] == "denied", "the card reads as denied"


async def test_an_approved_owner_cards_wake_leaves_its_words_to_the_opening(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The wake turn of an approved owner card runs the approved call first, and its own
    message carries neither the card's words nor the words every card wakes with: the
    opening puts the card's words after its result
    (`test_an_approved_notebook_cards_wake_sends_its_result_then_its_words`)."""
    pressed, asked, prefixes, _ = await _press(
        web_client, db_session_factory, tmp_path, "approve", reference=_BOUND, owner=True
    )

    assert pressed.status_code == 200, pressed.text
    assert len(asked) == 2, asked
    assert _AFTER not in asked[1] and WAKE_SEED not in asked[1], asked
    assert prefixes[1] is not None, "the wake turn runs the approved call"


async def test_a_card_whose_tool_changed_closes_and_starts_no_turn(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """An owner card bound to a part the tool no longer has: Approve closes it with the
    changed line, and no wake turn starts."""
    bound: dict[str, object] = {"digest": 2, "part": "gone", "revision": 1, "rule": "owner"}
    pressed, asked, _, detail = await _press(
        web_client, db_session_factory, tmp_path, "approve", reference=bound
    )

    assert pressed.status_code == 200, pressed.text
    assert CHANGED_TEXT in pressed.text, pressed.text
    assert len(asked) == 1, "no wake turn runs"
    card = _card_of(detail)
    assert (card["state"], card["footer"]) == ("denied", CHANGED_TEXT), card


@pytest.mark.parametrize("owner", [False, True], ids=["today", "owner"])
async def test_only_the_requester_may_press(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    owner: bool,
) -> None:
    """Someone else's card is refused and stays pending: today's card, and an owner card."""
    pressed, asked, _, detail = await _press(
        web_client,
        db_session_factory,
        tmp_path,
        "approve",
        requester="someone-else",
        reference=_BOUND if owner else None,
        owner=owner,
    )

    assert pressed.status_code == 409, "another person's card is refused"
    assert len(asked) == 1, "no wake turn runs"
    assert _card_of(detail)["state"] == "pending", "the card is left as it was"


def _first_messages(sent: list[dict[str, Any]]) -> list[str]:
    """The text of each person's message sent to the model, in order."""
    return [
        block["text"]
        for body in sent
        for event in body.get("events", [])
        if event.get("type") == "user.message"
        for block in event.get("content", [])
        if block.get("type") == "text"
    ]


def _stand_in_wake(
    reached: list[str], *, ran_before: bool = False
) -> Callable[..., SendOpening | None]:
    """The web app's wake hook with only the call's transport stood in: it reaches no
    server, records the tool it was asked for, and so the card reads as not run. With
    `ran_before`, it looks in another thread, which has no approved call: the wake finds
    nothing, as when an earlier wake already ran it."""

    async def call_tool(_token: str, name: str, _args: Mapping[str, object]) -> object:
        reached.append(name)
        return None

    def prefix(
        sessionmaker: async_sessionmaker[AsyncSession], _mcp: McpSettings, wake: CallWake
    ) -> SendOpening:
        executing = derive_agent_uuid(tenant_id=wake.tenant_id, ma_agent_id=wake.target_ma_agent_id)
        runner = ConfirmedCallRunner(
            sessionmaker=sessionmaker,
            secret=b"s" * 32,
            tenant_id=wake.tenant_id,
            platform=wake.platform,
            thread_id="web:elsewhere" if ran_before else wake.thread_id,
            executing_agent_id=executing,
            call_tool=call_tool,
            clock=lambda: datetime.now(UTC),
        )
        return confirmed_call_prefix(runner, wake.seed)

    return prefix


def _not_run(tool: str) -> str:
    """The opening of a wake whose one approved call, of `tool`, reached no server."""
    result = render_untrusted(
        NOT_RUN_TEXT, source=f"tool:{tool}", tag="confirmed_call", attrs={"status": "failed"}
    )
    return f"Calls the person approved on a card ran before this message:\n\n{result}"


@pytest.mark.parametrize("ran_before", [False, True], ids=["runs", "ran before"])
async def test_an_approved_notebook_cards_wake_sends_its_result_then_its_words(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    ran_before: bool,
) -> None:
    """The web app's whole wake path for a notebook's card: Approve in the chat, the chat's
    wake turn with the opening hook the web app hands it, and the real driver assembling
    the first message the model gets. That message is the approved call's result, then the
    notebook's own words, and nothing else. Only the call's transport is a stand-in: it
    reaches no server, so the card reads as not run. A wake that finds its call already
    ran opens with `ALREADY_RAN_TEXT`, never the notebook's words, which say the result is
    above, and never with nothing."""
    factory = db_session_factory
    ws = await funded_workspace(factory)
    sent: list[dict[str, Any]] = []
    turns = build_turns(
        factory, build_turn_router(str(ws.tenant_id), sent_event_bodies=sent), tmp_path
    )
    token = await signed_in(factory, ws.person)
    reached: list[str] = []
    args = {"slug": "q3-forecast"}
    described = TABLE["create_notebook_upload_url"]
    part = described.picked(args)
    bound: dict[str, object] = {
        "digest": 2,
        "part": None if part is None else part.name,
        "revision": described.revision,
        "rule": "owner",
        "args": args,
    }
    turns.wake_prefix = _stand_in_wake(reached, ran_before=ran_before)
    with one_session():
        async with web_client(web_settings(), sessionmaker=factory, turns=turns) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": PUBLIC_URL})
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            key = thread_key(uuid.UUID(sid))
            card_id = await _call_card(
                factory, ws, key, str(ws.person.id), bound, tool="create_notebook_upload_url"
            )
            await turns.on_notice(
                WebControlNotice(thread_id=key, card_id=card_id, title="Publish notebook?")
            )
            pressed = await client.post(
                f"/api/chat/sessions/{sid}/cards/{card_id}", json={"answer": "approve"}
            )
            await turns.drain(10)

    assert pressed.status_code == 200, pressed.text
    [first] = _first_messages(sent)
    if ran_before:
        assert reached == [], "nothing ran"
        assert first.startswith(f"{ALREADY_RAN_TEXT}\n\n"), first
        assert NOTEBOOK_AFTER not in first and WAKE_SEED not in first, first
    else:
        assert reached == ["create_notebook_upload_url"], "the wake ran the approved call once"
        opening = _not_run("create_notebook_upload_url")
        assert first.startswith(f"{opening}\n\n{NOTEBOOK_AFTER}\n\n"), first
        assert WAKE_SEED not in first and first.count(NOTEBOOK_AFTER) == 1, first
    assert "<turn_controls>" in first, "the turn's own framing is kept"


async def test_a_wake_keeps_the_persons_words_that_quote_a_cards_words(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The person once pasted a notebook card's words into the chat, then approved a card
    that has none of its own. The wake's first message replays the conversation, as a
    recovered session's does: the result comes first, the person's words come through
    whole, and the words every card wakes with come once, last, where they always were.
    The real driver sends it; only the call's transport is a stand-in, and the reseed
    stands in for the lost session."""
    factory = db_session_factory
    ws = await funded_workspace(factory)
    sent: list[dict[str, Any]] = []
    turns = build_turns(
        factory, build_turn_router(str(ws.tenant_id), sent_event_bodies=sent), tmp_path
    )
    token = await signed_in(factory, ws.person)
    reached: list[str] = []
    turns.wake_prefix = _stand_in_wake(reached)

    async def recovered(*args: Any, **kwargs: Any) -> Any:
        kwargs["user_message"] = await kwargs["reseed_user_message"]()
        return await run_prepared_turn(*args, **kwargs)

    with one_session(), patch.object(turns_module, "run_prepared_turn", recovered):
        async with web_client(web_settings(), sessionmaker=factory, turns=turns) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": PUBLIC_URL})
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            async with factory.begin() as session:
                await chat_store.insert_user_message(
                    session,
                    tenant_id=ws.tenant_id,
                    thread_id=uuid.UUID(sid),
                    message_id=uuid.uuid4(),
                    content=NOTEBOOK_AFTER,
                    blocks=WebMessageBlocks(),
                )
            key = thread_key(uuid.UUID(sid))
            card_id = await _call_card(factory, ws, key, str(ws.person.id))
            await turns.on_notice(
                WebControlNotice(thread_id=key, card_id=card_id, title="Daimon wants to run it")
            )
            pressed = await client.post(
                f"/api/chat/sessions/{sid}/cards/{card_id}", json={"answer": "approve"}
            )
            await turns.drain(10)

    assert pressed.status_code == 200, pressed.text
    assert reached == [_TOOL], "the wake ran the approved call once"
    [first] = _first_messages(sent)
    assert first.startswith(f"{_not_run(_TOOL)}\n\n") and first.endswith(WAKE_SEED), first
    assert f'<turn role="user">{NOTEBOOK_AFTER}</turn>' in first, "the person's words are whole"
    assert first.count(WAKE_SEED) == 1, first


def test_a_control_notice_round_trips() -> None:
    """The listener reads back what the MCP process sends."""
    sent = WebControlNotice(thread_id="web:t", card_id="hcc:x", title="t", details=("a",))

    assert parse_web_notice(sent.model_dump_json()) == sent, "the notice parses as sent"
