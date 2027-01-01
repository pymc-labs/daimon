"""Call cards in the web chat: raised from the MCP process's notice, pressed in the chat."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
from daimon.core.host_calls import WAKE_SEED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import host_call_cards as cards
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.pending_skill_adds import record_pending_skill_add
from daimon.core.stores.web_notices import WebControlNotice, parse_web_notice
from daimon.core.turn.mutation_gate import initial_send_prefix
from daimon.core.turn.prepare import PreparedTurn
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.state import TextBlock, TurnState
from daimon.testing.turn_fakes import read_running_origin
from daimon.testing.turn_router import AGENT_ID, AGENT_TEXT, build_turn_router
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import (
    Workspace,
    build_turns,
    funded_workspace,
    one_session,
    own_transactions,  # noqa: F401
    signed_in,
    turn_ended,
)
from .conftest import PUBLIC_URL, WebClientFactory, web_settings


def _text(said: str) -> TurnState:
    return TurnState(content=[TextBlock(kind="text", text=said)])


async def _call_card(
    factory: async_sessionmaker[AsyncSession], ws: Workspace, thread_key: str, requester: str
) -> str:
    """A posted host call card in `thread_key`; its web card id."""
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
            tool_name="publish_report",
            args_digest="d",
            reference={"route": "daimon", "args": {}},
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        assert created is not None, "the card is recorded"
        card_id = f"hcc:{created.row.id}"
        await cards.mark_posted(session, card_id=created.row.id, message_id=card_id)
    return card_id


@dataclass(frozen=True)
class Ran:
    """How the chat admitted and ran one turn."""

    prefix: object
    admitted: tuple[str, bool | None, bool]
    """Its origin, whether it is attended, and whether a person's message started it."""
    own_words: str | None
    rendered_as: str


def _ran(prepared: PreparedTurn, kw: dict[str, Any]) -> Ran:
    request, grant = prepared.admission.request, prepared.admission.grant
    assert request is not None and grant is not None
    return Ran(
        prefix=initial_send_prefix.get(),
        admitted=(request.origin, request.attended, grant.human_invocation),
        own_words=kw["request_text"],
        rendered_as=kw.get("origin", "chat"),
    )


async def _press(
    web_client: WebClientFactory,
    factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    answer: str,
    *,
    requester: str | None = None,
    then: str | None = None,
    stamped: list[tuple[TurnOriginRow, int | None]] | None = None,
) -> tuple[httpx.Response, list[str], list[Ran], dict[str, Any]]:
    """The first turn posts a call card; then the person presses `answer` on it, and says
    `then`. The turns after the first really run; `stamped` gets the wake turn's origin and
    the previews still open as the approved call finds them."""
    ws = await funded_workspace(factory)
    turns = build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(factory, ws.person)
    asked: list[str] = []
    ran: list[Ran] = []
    card: dict[str, Any] = {}

    async def turn(deps: Any, prepared: PreparedTurn, **kw: Any) -> Any:
        asked.append(kw["user_message"])
        ran.append(_ran(prepared, kw))
        if len(asked) > 1:
            return await run_prepared_turn(deps, prepared, **kw)
        origin = await read_running_origin(factory, ws.tenant_id, "web")
        async with factory.begin() as session:
            await record_pending_skill_add(
                session,
                origin=origin,
                ma_agent_id=AGENT_ID,
                content_hash="h",
                now=datetime.now(UTC),
            )
        card_id = await _call_card(factory, ws, kw["thread_id"], requester or str(ws.person.id))
        card["id"] = card_id
        await turns.on_notice(
            WebControlNotice(
                thread_id=kw["thread_id"], card_id=card_id, title="Daimon wants to run it"
            )
        )
        said = _text("Waiting.")
        await kw["lifecycle"].on_render(said)
        return SimpleNamespace(state=said)

    async def wake() -> str:
        if stamped is not None:
            async with factory() as session:
                previews = await session.scalar(
                    text("SELECT count(*) FROM pending_skill_adds WHERE consumed_at IS NULL")
                )
            stamped.append((await read_running_origin(factory, ws.tenant_id, "web"), previews))
        async with factory.begin() as session:  # as Daimon's own server takes and runs it
            taken = await cards.consume(
                session,
                card_id=uuid.UUID(card["id"].removeprefix("hcc:")),
                tool_name="publish_report",
                args_digest="d",
                executing_agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=AGENT_ID),
                requester_account_id=ws.person.account_id,
                now=datetime.now(UTC),
            )
            assert taken is not None, "the approved call waits for its turn"
            await cards.finish(session, card_id=taken.id, status="applied", outcome="Published.")
        return "ran"

    with (
        one_session(),
        patch("daimon.adapters.web.turns.run_prepared_turn", turn),
        patch("daimon.adapters.web.chat.wake_prefix", lambda *_a, **_k: wake),  # pyright: ignore[reportUnknownLambdaType]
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
            await turn_ended(turns, sid)
            pressed = await client.post(
                f"/api/chat/sessions/{sid}/cards/{card['id']}", json={"answer": answer}
            )
            await turns.drain(10)
            if then is not None:
                turns.draining = False  # the wake has ended; take the next turn
                await client.post(
                    f"/api/chat/sessions/{sid}/messages",
                    json={"id": str(uuid.uuid4()), "content": then},
                )
                await turns.drain(10)
            detail = (await client.get(f"/api/chat/sessions/{sid}")).json()
    return pressed, asked, ran, detail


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
    pressed, asked, ran, detail = await _press(web_client, db_session_factory, tmp_path, "approve")

    assert pressed.status_code == 200, pressed.text
    assert len(asked) == 2 and asked[1].endswith(WAKE_SEED), "the press's reply is the wake turn"
    assert ran[0].prefix is None and ran[1].prefix is not None, "only the wake turn runs the call"
    card = _card_of(detail)
    assert (card["kind"], card["state"]) == ("approval", "approved"), card


async def test_the_turn_a_press_wakes_is_attended_but_no_persons_message(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """As on Discord, Slack and Teams. What the person types next is their own again."""
    stamped: list[tuple[TurnOriginRow, int | None]] = []
    _, asked, ran, detail = await _press(
        web_client, db_session_factory, tmp_path, "approve", then="Thanks", stamped=stamped
    )

    assert len(ran) == 3 and asked[2].endswith("Thanks"), asked
    assert [turn.admitted for turn in ran] == [
        ("chat", None, True),
        ("confirmed_call", True, False),
        ("chat", None, True),
    ]
    assert [turn.own_words for turn in ran] == ["publish it", None, "Thanks"], (
        "the cue is not kept or sent on as the person's question"
    )
    assert {turn.rendered_as for turn in ran} == {"chat"}, "its answer reads as any reply"
    [(origin, previews)] = stamped
    assert (origin.attended, origin.human_invocation) == (True, False)
    assert previews == 1, "the cue answers no preview that waits for the person's yes"
    shown = [m["content"] for m in detail["messages"] if m["role"] == "assistant"]
    assert shown == ["Waiting.", AGENT_TEXT, AGENT_TEXT], "every reply shows in the chat"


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


async def test_only_the_requester_may_press(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Someone else's card is refused and stays pending."""
    pressed, asked, _, detail = await _press(
        web_client, db_session_factory, tmp_path, "approve", requester="someone-else"
    )

    assert pressed.status_code == 409, "another person's card is refused"
    assert len(asked) == 1, "no wake turn runs"
    assert _card_of(detail)["state"] == "pending", "the card is left as it was"


def test_a_control_notice_round_trips() -> None:
    """The listener reads back what the MCP process sends."""
    sent = WebControlNotice(thread_id="web:t", card_id="hcc:x", title="t", details=("a",))

    assert parse_web_notice(sent.model_dump_json()) == sent, "the notice parses as sent"
