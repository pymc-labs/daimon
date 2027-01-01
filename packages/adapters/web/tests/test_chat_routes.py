"""`/api/chat/*` as the web app calls it, over real turns."""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.web import caller as caller_module
from daimon.adapters.web import stream as stream_module
from daimon.adapters.web.turns import WebTurns
from daimon.core import web_roles_rules
from daimon.core.output_delivery import DeliverableFile
from daimon.core.output_runtime import AnthropicOutputRuntime
from daimon.core.stores import file_uploads, tenants
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import WebMessageBlocks, WebPersonRow
from daimon.core.turn.state import TextBlock, ToolUseBlock, TurnState
from daimon.testing.factories import make_tenant_config
from daimon.testing.hang_limit import hang_limit
from daimon.testing.outsiders import hold_audience, link_discord_member
from daimon.testing.turn_router import AGENT_ID, AGENT_TEXT, ENV_ID, build_turn_router
from daimon.testing.watch_fixtures import make_readable, make_unreadable
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME, ma_session
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .chat_support import (
    Workspace,
    build_turns,
    funded_workspace,
    new_thread,
    one_session,
    person_becomes,
    signed_in,
    sse_frames,
)
from .conftest import PUBLIC_URL, WebClientFactory, web_settings

_OWN = {"X-Daimon-Web": "1", "Origin": PUBLIC_URL}


_OUTPUTS = AnthropicOutputRuntime(
    AsyncAnthropic(api_key="test-key"),
    "sesn_web",
    scope=Scope.legacy_host_authorized(call_site="test_web_outputs"),
)


async def _client(
    web_client: WebClientFactory,
    factory: async_sessionmaker[AsyncSession],
    ws: Workspace,
    turns: WebTurns,
) -> Any:
    client = web_client(web_settings(), sessionmaker=factory, turns=turns)
    return client


def _sign(client: httpx.AsyncClient, token: str) -> None:
    client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
    client.headers.update(_OWN)


async def test_a_chat_from_new_to_answered(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)

    with one_session():
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            [agent] = (await client.get("/api/chat/agents")).json()
            assert (agent["id"], agent["name"]) == (AGENT_ID, DEFAULT_AGENT_NAME)
            session = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()
            assert (session["title"], session["agent"]["id"]) == ("New chat", AGENT_ID)
            sid, mid = session["id"], str(uuid.uuid4())

            res = await client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": mid, "content": "  How did   spend change?", "attachments": []},
            )
            assert res.headers["content-type"].startswith("text/event-stream"), res.text
            frames = sse_frames(res.text)
            again = await client.post(
                f"/api/chat/sessions/{sid}/messages", json={"id": mid, "content": "x"}
            )
            await turns.drain(10)
            detail = (await client.get(f"/api/chat/sessions/{sid}")).json()
            listed = (await client.get("/api/chat/sessions")).json()
            gone = await client.get(f"/api/chat/sessions/{sid}/stream")
            missed = await client.get(
                f"/api/chat/sessions/{sid}/stream", headers={"Last-Event-ID": frames[-2][0]}
            )

    epochs = {i.split(":")[0] for i, _ in frames}
    ids = [int(i.split(":")[1]) for i, _ in frames]
    assert len(epochs) == 1, "every event id carries its turn"
    assert ids == sorted(ids) and frames[-1][1]["type"] == "done", frames
    assert frames[-1][1]["message"]["content"] == AGENT_TEXT
    assert again.status_code == 200 and sse_frames(again.text)[-1] == frames[-1], (
        "a retry re-attaches"
    )
    assert [m["role"] for m in detail["messages"]] == ["user", "assistant"]
    assert "resume_from" not in detail and detail["session"]["running"] is False
    assert [s["title"] for s in listed] == ["How did spend change?"]
    assert gone.status_code == 404, "nothing running"
    assert sse_frames(missed.text) == frames[-1:], "a reader who missed the end gets it"


async def test_a_picked_agent_chat_answers_with_a_different_workspace_default(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as db:
        tenant = await tenants.get_tenant(db, ws.tenant_id)
        assert tenant is not None
        await make_tenant_config(db, tenant=tenant, agent_name="another-agent")
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)

    with one_session():
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            agents = (await client.get("/api/chat/agents")).json()
            assert AGENT_ID in {agent["id"] for agent in agents}
            opened = await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})
            assert opened.status_code == 200, opened.text
            sid = opened.json()["id"]
            reply = await client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "hello", "attachments": []},
            )
            await turns.drain(10)

    assert sse_frames(reply.text)[-1][1]["message"]["content"] == AGENT_TEXT


async def test_a_running_turn_is_resumed_from_the_last_event_seen(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)
    started = asyncio.Event()

    async def run_until_stopped(*_args: object, **kw: Any) -> SimpleNamespace:
        await kw["lifecycle"].on_render(TurnState(content=[TextBlock(kind="text", text="Half")]))
        started.set()
        await kw["cancel"].wait()
        return SimpleNamespace(state=TurnState())

    with one_session(), patch("daimon.adapters.web.turns.run_prepared_turn", run_until_stopped):
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            body = {"id": str(uuid.uuid4()), "content": "hi"}
            post = asyncio.create_task(client.post(f"/api/chat/sessions/{sid}/messages", json=body))
            await started.wait()
            busy = await client.post(
                f"/api/chat/sessions/{sid}/messages", json={"id": str(uuid.uuid4()), "content": "b"}
            )
            detail = (await client.get(f"/api/chat/sessions/{sid}")).json()
            newest = (await client.get(f"/api/chat/sessions/{sid}", params={"limit": 1})).json()
            earlier = (
                await client.get(f"/api/chat/sessions/{sid}", params={"before": newest["next"]})
            ).json()
            resumed = asyncio.create_task(
                client.get(
                    f"/api/chat/sessions/{sid}/stream",
                    headers={"Last-Event-ID": detail["resume_from"]},
                )
            )
            foreign = asyncio.create_task(
                client.get(
                    f"/api/chat/sessions/{sid}/stream",
                    headers={"Last-Event-ID": "0123456789ab:1"},
                )
            )
            await asyncio.sleep(0.05)
            stop = await client.post(f"/api/chat/sessions/{sid}/stop")
            first, later, other = await post, await resumed, await foreign
            await turns.drain(10)

    assert busy.status_code == 409, "one turn at a time"
    live = detail["messages"][-1]
    assert (live["content"], live["streaming"]) == ("Half", True)
    assert detail["session"]["running"] is True
    assert [m["content"] for m in earlier["messages"]] == ["hi"] and "resume_from" not in earlier, (
        "an earlier page carries no live reply"
    )
    assert stop.json() == {"ok": True}
    later_frames = sse_frames(later.text)
    assert [e["type"] for _, e in later_frames] == ["done"], "only what came after"
    assert later_frames[-1] == sse_frames(first.text)[-1]
    assert [e["type"] for _, e in sse_frames(other.text)][-1] == "done", (
        "another turn's id is answered with the reply as it stands, not a stray tail"
    )
    assert sse_frames(other.text)[0][1]["type"] != "delta", "it starts from a snapshot"
    assert later_frames[-1][1]["message"]["stopped"] is True


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize(
    ("change", "shown", "again"),
    [
        ("none", ["Half", " more", "done"], 404),
        ("linked", ["Half", " more", "done"], 404),
        ("unreadable", ["Half", " more", "done"], 404),
        ("suspended", ["Half"], 403),
        ("left", ["Half"], 403),
    ],
)
async def test_an_open_answer_stops_for_a_viewer_who_is_no_longer_here(
    web_client: WebClientFactory,
    db_committing_engine: AsyncEngine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    shown: list[str],
    again: int,
) -> None:
    """Connecting again asks the ordinary check (404: the answer has ended). While the person
    cannot be read, the stream is held and then goes on."""
    # The turn, the stream and the change each hold a connection of their own.
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    ws = await funded_workspace(factory)
    turns = build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(factory, ws.person)
    halfway, changed, unread = asyncio.Event(), asyncio.Event(), asyncio.Event()

    def wrote(part: bytes) -> None:
        if b'"Half"' in part:
            halfway.set()

    async def asked(db: AsyncSession, **who: uuid.UUID) -> WebPersonRow | None:
        try:
            return await web_roles_rules.person_still_here(db, **who)
        except SQLAlchemyError:
            unread.set()
            raise

    monkeypatch.setattr(caller_module, "person_still_here", asked, raising=False)

    async def run_in_halves(*_args: object, **kw: Any) -> SimpleNamespace:
        await kw["lifecycle"].on_render(TurnState(content=[TextBlock(kind="text", text="Half")]))
        await changed.wait()
        state = TurnState(content=[TextBlock(kind="text", text="Half more")])
        await kw["lifecycle"].on_render(state)
        return SimpleNamespace(state=state)

    with (
        monkeypatch.context() as quick,
        one_session(),
        patch("daimon.adapters.web.turns.run_prepared_turn", run_in_halves),
    ):
        quick.setattr(stream_module, "VIEWER_ASKED_S", 0.0, raising=False)
        quick.setattr(stream_module, "VIEWER_RETRY_S", 0.01, raising=False)
        async with web_client(
            web_settings(), sessionmaker=factory, turns=turns, wrote=wrote
        ) as client:
            _sign(client, token)
            opened = await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})
            url = f"/api/chat/sessions/{opened.json()['id']}"
            body = {"id": str(uuid.uuid4()), "content": "hi"}
            post = asyncio.create_task(client.post(f"{url}/messages", json=body))
            async with hang_limit("the browser to get half the answer"):
                await halfway.wait()
            await person_becomes(factory, ws.person, change)
            try:
                if change == "unreadable":
                    async with factory.begin() as db:
                        await make_unreadable(db, "web_people")
                changed.set()
                await turns.drain(10)
                if change == "unreadable":
                    async with hang_limit("a read of the person to fail"):
                        await unread.wait()
                    assert not post.done(), "the turn is over and its stream still held"
            finally:
                async with factory.begin() as db:
                    await make_readable(db, "web_people")
            async with hang_limit("the stream to end"):
                answer = await post
            resumed = await client.get(f"{url}/stream")
    events = [e for _, e in sse_frames(answer.text)]
    assert [e.get("text", e["type"]) for e in events if e["type"] in ("delta", "done")] == shown
    assert resumed.status_code == again, resumed.text


async def test_deleting_a_chat_mid_turn_stops_the_turn_and_drops_its_files(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)
    started = asyncio.Event()
    stopped: list[bool] = []

    async def run_until_stopped(*_args: object, **kw: Any) -> SimpleNamespace:
        tool = ToolUseBlock(
            kind="tool_use",
            id="t1",
            type="agent.tool_use",
            name="bash",
            input={},
            status="complete",
        )
        state = TurnState(content=[tool, TextBlock(kind="text", text="Done")])
        await kw["lifecycle"].on_render(state)
        started.set()
        await kw["cancel"].wait()
        stopped.append(True)
        # The turn ended on its own as the stop landed: its files are swept all the same.
        kw["cancel"].clear()
        return SimpleNamespace(state=state, ma_session_id="sesn_web", outputs=_OUTPUTS)

    async def sweep(*_args: object, post: Any, **_kw: Any) -> int:
        file = DeliverableFile(
            file_id="f1", filename="r.csv", mime_type="text/csv", size_bytes=4, content=b"a,b\n"
        )
        await post(file)
        return 1

    with (
        one_session(),
        patch("daimon.adapters.web.turns.run_prepared_turn", run_until_stopped),
        patch("daimon.adapters.web.turns.sweep_outputs", sweep),
    ):
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            body = {"id": str(uuid.uuid4()), "content": "hi"}
            post = asyncio.create_task(client.post(f"/api/chat/sessions/{sid}/messages", json=body))
            await started.wait()
            deleted = await client.delete(f"/api/chat/sessions/{sid}")
            await post
            await turns.drain(10)
    async with db_session_factory() as db:
        held = await file_uploads.person_upload_bytes(db, person_id=ws.person.id)
    assert deleted.json() == {"ok": True}, "the chat is deleted"
    assert stopped == [True], "the delete stopped the running turn"
    assert held == 0, "a file stored for a reply nobody keeps is deleted"


async def test_someone_elses_chat_is_not_found(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    other = await funded_workspace(db_session_factory)
    mine, theirs = await signed_in(db_session_factory, ws.person), None

    async with await _client(web_client, db_session_factory, ws, turns) as client:
        _sign(client, mine)
        sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()["id"]
        unknown = await client.post("/api/chat/sessions", json={"agent_id": "ag_nope"})
    theirs = await signed_in(db_session_factory, other.person)
    async with await _client(web_client, db_session_factory, other, turns) as client:
        _sign(client, theirs)
        seen = await client.get(f"/api/chat/sessions/{sid}")
        renamed = await client.patch(f"/api/chat/sessions/{sid}", json={"title": "mine"})
        deleted = await client.delete(f"/api/chat/sessions/{sid}")

    assert unknown.status_code == 404
    assert [r.status_code for r in (seen, renamed, deleted)] == [404, 404, 404]


async def test_rename_feedback_and_delete(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)

    with one_session():
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            res = await client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "hi"},
            )
            reply_id = sse_frames(res.text)[-1][1]["message"]["id"]
            await turns.drain(10)
            renamed = await client.patch(f"/api/chat/sessions/{sid}", json={"title": " Q3  spend "})
            up = await client.post(f"/api/chat/messages/{reply_id}/feedback", json={"rating": "up"})
            rated = (await client.get(f"/api/chat/sessions/{sid}")).json()["messages"][-1]
            await client.post(f"/api/chat/messages/{reply_id}/feedback", json={"rating": "none"})
            cleared = (await client.get(f"/api/chat/sessions/{sid}")).json()["messages"][-1]
            deleted = await client.delete(f"/api/chat/sessions/{sid}")
            after = await client.get(f"/api/chat/sessions/{sid}")

    assert renamed.json()["title"] == "Q3 spend"
    assert up.json() == {"ok": True} and rated["feedback"] == "up"
    assert cleared["feedback"] is None
    assert deleted.json() == {"ok": True} and after.status_code == 404


async def test_an_upload_is_kept_for_a_later_message(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)

    async with await _client(web_client, db_session_factory, ws, turns) as client:
        _sign(client, token)
        res = await client.post(
            "/api/chat/uploads", files={"file": ("notes.txt", b"hello", "text/plain")}
        )

    body = res.json()
    assert (body["name"], body["size"]) == ("notes.txt", 5), res.text
    async with db_session_factory() as db:
        row = await file_uploads.get_upload(db, tenant_id=ws.tenant_id, handle_id=body["id"])
    assert row is not None and row.content == b"hello"


async def test_a_person_from_outside_chats_attaches_a_file_and_sees_their_credit(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A Discord member with no internal role while `audience_hold` is on."""
    ws = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as db:
        await hold_audience(db, ws.tenant_id)
        await link_discord_member(
            db, tenant_id=ws.tenant_id, account_id=ws.person.account_id, internal=False
        )
    router = build_turn_router(str(ws.tenant_id))
    made = ma_session(id="ses_mine", agent_id=AGENT_ID, environment_id=ENV_ID)
    router.add_session(made)
    body = made.model_dump(mode="json")
    router.add("POST", r"/v1/sessions$", lambda _r, _m: httpx.Response(200, json=body))
    turns = build_turns(db_session_factory, router, tmp_path)
    token = await signed_in(db_session_factory, ws.person)

    async with await _client(web_client, db_session_factory, ws, turns) as client:
        _sign(client, token)
        upload = await client.post(
            "/api/chat/uploads", files={"file": ("notes.txt", b"hello", "text/plain")}
        )
        opened = await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})
        file = {"id": upload.json()["id"], "name": "notes.txt", "size": 5}
        sent = await client.post(
            f"/api/chat/sessions/{opened.json()['id']}/messages",
            json={"id": str(uuid.uuid4()), "content": "Read it", "attachments": [file]},
        )
        await turns.drain(10)
        credit = await client.get("/api/credits/mine")
        agents = await client.get("/api/agents")
    assert sse_frames(sent.text)[-1][1]["message"]["content"] == AGENT_TEXT, sent.text
    assert (upload.status_code, credit.status_code, agents.status_code) == (200, 200, 403)


async def test_a_long_chat_is_read_from_its_end_and_paged_back(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    thread, _ = await new_thread(db_session_factory, ws, "m0")
    for n in range(1, 5):
        async with db_session_factory.begin() as db:
            await chat_store.insert_user_message(
                db,
                tenant_id=ws.tenant_id,
                thread_id=thread.id,
                message_id=uuid.uuid4(),
                content=f"m{n}",
                blocks=WebMessageBlocks(),
            )
    other, _ = await new_thread(db_session_factory, ws, "other")
    token = await signed_in(db_session_factory, ws.person)

    async with await _client(web_client, db_session_factory, ws, turns) as client:
        _sign(client, token)
        url = f"/api/chat/sessions/{thread.id}"
        newest = (await client.get(url, params={"limit": 2})).json()
        earlier = (await client.get(url, params={"limit": 2, "before": newest["next"]})).json()
        oldest = (await client.get(url, params={"limit": 2, "before": earlier["next"]})).json()
        whole = (await client.get(url)).json()
        chats = await client.get("/api/chat/sessions", params={"limit": 1})
        rest = await client.get(
            "/api/chat/sessions",
            params={"limit": 1, "cursor": chats.headers["X-Next-Cursor"]},
        )

    texts = lambda page: [m["content"] for m in page["messages"]]  # noqa: E731
    assert texts(newest) == ["m3", "m4"], "the newest messages, oldest first"
    assert texts(earlier) == ["m1", "m2"], "the page before follows"
    assert texts(oldest) == ["m0"] and "next" not in oldest, "the first page of a chat has no next"
    assert texts(whole) == ["m0", "m1", "m2", "m3", "m4"] and "next" not in whole, (
        "a chat that fits in a page comes whole, as before"
    )
    assert [c["id"] for c in chats.json()] == [str(other.id)], "chats list newest first"
    assert [c["id"] for c in rest.json()] == [str(thread.id)], "the next page holds the other chat"
    assert "X-Next-Cursor" not in rest.headers, "the last page names no next one"


async def test_a_send_reads_who_the_person_acts_as_once(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    ws = await funded_workspace(db_session_factory)
    turns = build_turns(db_session_factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    token = await signed_in(db_session_factory, ws.person)
    asked: list[str] = []
    real = caller_module.principal_of

    async def counting(*args: Any, **kwargs: Any) -> Any:
        asked.append("principal")
        return await real(*args, **kwargs)

    with one_session(), patch.object(caller_module, "principal_of", counting):
        async with await _client(web_client, db_session_factory, ws, turns) as client:
            _sign(client, token)
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            asked.clear()
            sent = await client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "hi", "attachments": []},
            )
            await turns.drain(10)

    assert sent.status_code == 200, sent.text
    assert len(asked) == 1, f"the chat check and the turn share one lookup, not {len(asked)}"
