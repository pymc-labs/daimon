"""Approval cards: a card ends the reply so far, and its answer carries the turn on."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from daimon.adapters.web.cards import WebCards
from daimon.core.confirmation import ApprovedConfirmation, ConfirmationAnswer, ConfirmationPrompt
from daimon.core.posted_controls.confirmation import NOT_READY_MESSAGE
from daimon.core.posted_controls.tool_rule_confirmation import ONLY_ADMIN_MESSAGE
from daimon.core.stores import turn_outcomes
from daimon.core.turn.outcomes import drain_outcomes
from daimon.core.turn.state import TextBlock, TurnState
from daimon.testing.coordination import (
    LIVE_SAVE_CASES,
    assert_saved_rule,
    check_rule_shutdown,
    intervening_rule,
)
from daimon.testing.turn_router import AGENT_ID, build_turn_router
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .chat_support import (
    SESSION_ID,
    build_turns,
    funded_workspace,
    one_session,
    own_transactions,  # noqa: F401
    signed_in,
    sse_frames,
)
from .conftest import PUBLIC_URL, WebClientFactory, web_settings


def _text(text: str) -> TurnState:
    return TurnState(content=[TextBlock(kind="text", text=text)])


async def _chat(
    web_client: WebClientFactory,
    factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    script: Any,
    *,
    confirm: Any = None,
    prepare: Any = None,
    post_wait_s: float | None = None,
    on_turns: Any = None,
) -> Any:
    """Run a script against a chat whose turn asks for one approval."""
    assert isinstance(factory.kw.get("bind"), AsyncEngine)
    ws = await funded_workspace(factory)
    if prepare is not None:
        await prepare(ws)
    turns = build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    if post_wait_s is not None:
        turns.cards = WebCards(factory, post_wait_s=post_wait_s)
    if on_turns is not None:
        on_turns(turns)
    token = await signed_in(factory, ws.person)
    answers: list[ConfirmationAnswer] = []
    owners = []
    failures: list[BaseException] = []

    class Finished(asyncio.Event):
        async def wait(self) -> bool:
            assert owners, "the prepared turn never started"
            assert turns.cards.open_card(thread_id) is None, "the card is still unanswered"
            await super().wait()
            if failures:
                raise failures[0]
            owners[0].result()
            return True

    finished = Finished()

    async def turn_with_a_card(*args: object, **kw: Any) -> SimpleNamespace:
        owner = asyncio.current_task()
        assert owner is not None
        owners.append(owner)
        owner.add_done_callback(lambda _: finished.set())
        try:
            return await prepared(*args, **kw)
        except BaseException as error:
            failures.append(error)
            raise

    async def prepared(*_args: object, **kw: Any) -> SimpleNamespace:
        await kw["lifecycle"].on_render(_text("I'll post it."))
        prompt = ConfirmationPrompt(
            title="Post to #general?",
            consequence="The message will be visible in the channel.",
            detail_lines=("Message: ready",),
            requester_platform_user_id=str(ws.person.id),
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        hook = kw["confirm_write"]
        response = await (hook(prompt) if confirm is None else confirm(hook, prompt, ws))
        answers.append(response.answer if isinstance(response, ApprovedConfirmation) else response)
        done = _text("I'll post it. Posted." if answers[-1] == "approved" else "I'll post it.")
        await kw["lifecycle"].on_render(done)
        return SimpleNamespace(state=done)

    with one_session(), patch("daimon.adapters.web.turns.run_prepared_turn", turn_with_a_card):
        async with web_client(web_settings(), sessionmaker=factory, turns=turns) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": PUBLIC_URL})
            sid = (await client.post("/api/chat/sessions", json={"agent_id": AGENT_ID})).json()[
                "id"
            ]
            thread_id = uuid.UUID(sid)
            loop = asyncio.get_running_loop()
            sample = loop.create_future()
            handle = None
            try:
                try:
                    async with asyncio.timeout(10):
                        result = await script(client, sid, finished)
                except BaseException:
                    if failures:
                        raise failures[0] from None
                    raise

                open_before_drain = turns.cards.open_card(thread_id)
                first_yield: list[str | None] = []

                def observe_first_yield() -> None:
                    if sample.done():
                        return
                    try:
                        sample.set_result(turns.cards.open_card(thread_id))
                    except BaseException as error:
                        sample.set_exception(error)

                if open_before_drain is not None:
                    handle = loop.call_soon(observe_first_yield)
                async with asyncio.timeout(3):
                    await turns.drain(4)
                    if handle is not None:
                        first_yield.append(await sample)
                    assert len(owners) == 1, "the prepared turn must run exactly once"
                    await finished.wait()
                    await drain_outcomes()
            except BaseException as error:
                remaining = set(turns._tasks).union(owners)
                for task in remaining:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*remaining, return_exceptions=True)
                try:
                    async with asyncio.timeout(3):
                        await drain_outcomes()
                except BaseException as cleanup_error:
                    error.add_note(f"outcome cleanup also failed: {cleanup_error!r}")
                raise
            finally:
                if handle is not None:
                    handle.cancel()
                if not sample.done():
                    sample.cancel()
                elif not sample.cancelled():
                    sample.exception()
            if isinstance(result, str):
                assert open_before_drain == result, "restart must find the published card open"
            if open_before_drain is not None:
                assert first_yield == [None], "shutdown waited before claiming the open card"
            assert finished.is_set()
            async with factory() as session:
                outcomes = await turn_outcomes.list_for_tenant(session, ws.tenant_id)
            assert [(row.platform, row.session_id) for row in outcomes] == [("web", SESSION_ID)]
    return result, answers


async def test_approving_carries_the_turn_on_in_a_new_reply(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async def script(client: httpx.AsyncClient, sid: str, finished: asyncio.Event) -> Any:
        body = {"id": str(uuid.uuid4()), "content": "post it"}
        first = await client.post(f"/api/chat/sessions/{sid}/messages", json=body)
        waiting = (await client.get(f"/api/chat/sessions/{sid}")).json()
        card = sse_frames(first.text)[-1][1]["message"]["card"]
        later = await client.post(
            f"/api/chat/sessions/{sid}/cards/{card['id']}", json={"answer": "approve"}
        )
        later.raise_for_status()
        await finished.wait()
        return first, waiting, later, (await client.get(f"/api/chat/sessions/{sid}")).json()

    (first, waiting, later, detail), answers = await _chat(
        web_client, db_session_factory, tmp_path, script
    )

    events = [e for _, e in sse_frames(first.text)]
    assert [e["type"] for e in events[-2:]] == ["card", "done"], events
    card = events[-1]["message"]["card"]
    assert (card["state"], card["always_allowed"]) == ("pending", False)
    assert events[-1]["message"]["content"] == "I'll post it."
    assert waiting["session"]["running"] is False and "resume_from" not in waiting
    assert answers == ["approved"]
    assert sse_frames(later.text)[-1][1]["message"]["content"] == "Posted.", later.text
    replies = [m for m in detail["messages"] if m["role"] == "assistant"]
    assert [m["content"] for m in replies] == ["I'll post it.", "Posted."]
    assert replies[0]["card"]["state"] == "approved"


class _HeldSave:
    """The card is shown while its save is held: another transaction owns the thread row that
    every save of a reply takes first, until `release` is set."""

    def __init__(self, factory: async_sessionmaker[AsyncSession]) -> None:
        self.factory = factory
        self.release = asyncio.Event()
        self.turns: Any = None
        self.thread_ids: list[uuid.UUID] = []

    async def confirm(self, hook: Any, prompt: ConfirmationPrompt, _ws: Any) -> Any:
        locked = asyncio.Event()

        async def hold() -> None:
            async with self.factory.begin() as db:
                await db.execute(
                    text("SELECT id FROM web_threads WHERE id = :id FOR UPDATE"),
                    {"id": self.thread_ids[0]},
                )
                locked.set()
                await self.release.wait()

        holder = asyncio.create_task(hold())
        try:
            await locked.wait()
            return await hook(prompt)
        finally:  # a failed test must not leave the row locked
            self.release.set()
            await holder

    async def card_id(self) -> str:
        """The card as the browser first gets it: published, its save not yet through."""
        stream = None
        while stream is None:
            stream = self.turns.streams.running(self.thread_ids[0])
            await asyncio.sleep(0)
        async with stream._changed:  # pyright: ignore[reportPrivateUsage]
            await stream._changed.wait_for(  # pyright: ignore[reportPrivateUsage]
                lambda: any(e["type"] == "card" for _, e in stream._events)  # pyright: ignore[reportPrivateUsage]
            )
        return next(e["card"]["id"] for _, e in stream._events if e["type"] == "card")  # pyright: ignore[reportPrivateUsage]


async def test_a_press_while_the_card_is_being_saved_answers_and_streams_the_reply(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    held = _HeldSave(db_session_factory)

    async def script(client: httpx.AsyncClient, sid: str, finished: asyncio.Event) -> Any:
        held.thread_ids.append(uuid.UUID(sid))
        first = asyncio.create_task(
            client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "post it"},
            )
        )
        card_id = await held.card_id()
        press = asyncio.create_task(
            client.post(f"/api/chat/sessions/{sid}/cards/{card_id}", json={"answer": "approve"})
        )
        await asyncio.sleep(0.05)
        assert not press.done(), "the press waits for the card's save"
        held.release.set()
        later = await press
        await first
        await finished.wait()
        return later

    later, answers = await _chat(
        web_client,
        db_session_factory,
        tmp_path,
        script,
        confirm=held.confirm,
        on_turns=lambda turns: setattr(held, "turns", turns),
    )

    assert answers == ["approved"]
    later.raise_for_status()
    assert sse_frames(later.text)[-1][1]["message"]["content"] == "Posted.", later.text


async def test_a_press_that_outwaits_a_slow_save_is_refused_with_press_again_and_works_after(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    held = _HeldSave(db_session_factory)

    async def script(client: httpx.AsyncClient, sid: str, finished: asyncio.Event) -> Any:
        held.thread_ids.append(uuid.UUID(sid))
        first = asyncio.create_task(
            client.post(
                f"/api/chat/sessions/{sid}/messages",
                json={"id": str(uuid.uuid4()), "content": "post it"},
            )
        )
        card_id = await held.card_id()
        url, body = f"/api/chat/sessions/{sid}/cards/{card_id}", {"answer": "approve"}
        refused = await client.post(url, json=body)
        held.release.set()
        await first
        again = await client.post(url, json=body)
        await finished.wait()
        return refused, again

    (refused, again), answers = await _chat(
        web_client,
        db_session_factory,
        tmp_path,
        script,
        confirm=held.confirm,
        post_wait_s=0.05,
        on_turns=lambda turns: setattr(held, "turns", turns),
    )

    assert (refused.status_code, refused.json()["detail"]) == (409, NOT_READY_MESSAGE)
    again.raise_for_status()
    assert answers == ["approved"], "the card stayed usable"


async def test_always_needs_a_rule_and_stop_denies_the_card(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async def script(client: httpx.AsyncClient, sid: str, finished: asyncio.Event) -> Any:
        body = {"id": str(uuid.uuid4()), "content": "post it"}
        first = await client.post(f"/api/chat/sessions/{sid}/messages", json=body)
        card_id = sse_frames(first.text)[-1][1]["message"]["card"]["id"]
        always = await client.post(
            f"/api/chat/sessions/{sid}/cards/{card_id}", json={"answer": "always"}
        )
        unknown = await client.post(
            f"/api/chat/sessions/{sid}/cards/nope", json={"answer": "approve"}
        )
        stopped = await client.post(f"/api/chat/sessions/{sid}/stop")
        stopped.raise_for_status()
        async with asyncio.timeout(3):
            await finished.wait()
        detail = await client.get(f"/api/chat/sessions/{sid}")
        detail.raise_for_status()
        return always, unknown, detail.json()

    (always, unknown, detail), answers = await _chat(
        web_client, db_session_factory, tmp_path, script
    )

    assert (always.status_code, always.json()["detail"]) == (409, ONLY_ADMIN_MESSAGE)
    assert unknown.status_code == 409
    assert answers == ["denied"]
    replies = [m for m in detail["messages"] if m["role"] == "assistant"]
    assert replies[0]["card"]["state"] == "denied"
    assert replies[-1]["stopped"] is True


async def test_a_restart_denies_the_card_a_turn_waits_on(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async def script(client: httpx.AsyncClient, sid: str, finished: asyncio.Event) -> str:
        body = {"id": str(uuid.uuid4()), "content": "post it"}
        first = await client.post(f"/api/chat/sessions/{sid}/messages", json=body)
        card = sse_frames(first.text)[-1][1]["message"]["card"]
        assert card["state"] == "pending"
        assert not finished.is_set()
        return card["id"]

    _, answers = await _chat(web_client, db_session_factory, tmp_path, script)

    assert answers == ["denied"], "shutdown must answer the waiting turn"


@pytest.mark.parametrize("mode", ["complete", *LIVE_SAVE_CASES, "removed", "failure", "stopped"])
async def test_web_authorized_save_is_owned_before_the_existing_edit(
    web_client, db_session_factory, tmp_path, monkeypatch, mode
):
    from daimon.adapters.web import cards
    from daimon.core.confirmation import ToolRuleCardReference
    from daimon.core.posted_controls import tool_rule_confirmation as rules
    from daimon.core.stores import agent_tool_rules, web_roles

    entered, release = asyncio.Event(), asyncio.Event()
    real_write = agent_tool_rules.set_rule
    real_settle = cards._PostedCard.settle
    real_confirm = cards.PostedConfirmations.confirm
    real_save = cards.save_always_allow
    tasks, writes, order, references, people, retirements = [], [], [], [], [], []

    async def grant(ws):
        people.append(ws.person)
        async with db_session_factory.begin() as db:
            await web_roles.set_workspace_role(
                db,
                tenant_id=ws.tenant_id,
                account_id=ws.person.account_id,
                role="admin",
                granted_by_account_id=None,
            )

    def register(operation):
        task = rules.start_rule_save(operation)
        tasks.append(task)
        order.append("registered")
        return task

    def observe(self, factory, card):
        order.append(card.state)
        return real_settle(self, factory, card)

    async def capture(self, prompt, *, post, retire, **kwargs):
        async def capture_post(token):
            posted = await post(token)

            async def stop():
                await retire(posted, "stopped")

            retirements.append(stop)
            return posted

        return await real_confirm(self, prompt, post=capture_post, retire=retire, **kwargs)

    async def blocked(*args, **kwargs):
        writes.append(kwargs["tool_key"])
        order.append("entered")
        entered.set()
        await release.wait()
        return await real_write(*args, **kwargs)

    async def save(*args, **kwargs):
        if mode == "failure":
            order.append("entered")
            entered.set()
            await release.wait()
            raise RuntimeError("unexpected save error")
        return await real_save(*args, **kwargs)

    async def confirm(hook, prompt, ws):
        reference = ToolRuleCardReference(
            tenant_id=ws.tenant_id,
            agent_id=AGENT_ID,
            agent_name="tools",
            tool_key="tools/write",
            server_url="https://example.test/tools",
        )
        references.append(reference)
        return await hook(prompt.model_copy(update={"tool_rule": reference}))

    monkeypatch.setattr(cards, "start_rule_save", register)
    monkeypatch.setattr(cards, "save_always_allow", save)
    monkeypatch.setattr(cards._PostedCard, "settle", observe)
    monkeypatch.setattr(cards.PostedConfirmations, "confirm", capture)

    async def script(client, sid, finished):
        path = f"/api/chat/sessions/{sid}"
        first = await client.post(
            f"{path}/messages", json={"id": str(uuid.uuid4()), "content": "post it"}
        )
        first.raise_for_status()
        card = sse_frames(first.text)[-1][1]["message"]["card"]
        assert card["always_allowed"]
        reference = references[0]
        clicker = str(people[0].id)
        url = f"{path}/cards/{card['id']}"

        async def revoke() -> None:
            changed = await client.patch(f"/api/admin/people/{clicker}", json={"role": "member"})
            changed.raise_for_status()
            assert changed.json()["role"] == "member"

        async def persisted():
            detail = await client.get(path)
            detail.raise_for_status()
            return next(
                row["card"]
                for row in detail.json()["messages"]
                if row.get("card", {}).get("id") == card["id"]
            )

        if mode == "stale":
            await intervening_rule(db_session_factory, reference)
        if mode == "removed":
            await revoke()
        monkeypatch.setattr(agent_tool_rules, "set_rule", blocked)

        if mode == "removed":
            release.set()
            refused = await client.post(url, json={"answer": "always"})
            assert (refused.status_code, refused.json()["detail"]) == (409, ONLY_ADMIN_MESSAGE)
            assert not tasks and not writes
            assert (await persisted())["state"] == "pending"
            await assert_saved_rule(db_session_factory, reference, clicker, mode)
            approved = await client.post(url, json={"answer": "approve"})
            approved.raise_for_status()
            await finished.wait()
            assert (await persisted())["state"] == "approved"
            return

        caller = asyncio.create_task(client.post(url, json={"answer": "always"}))
        barrier = asyncio.create_task(entered.wait())
        try:
            done, _ = await asyncio.wait({caller, barrier}, return_when=asyncio.FIRST_COMPLETED)
            if caller in done:
                caller.result().raise_for_status()
            assert barrier in done and not caller.done()
            assert order == ["registered", "entered"]
            assert len(tasks) == 1
            assert tasks[0] in rules._RULE_SAVES
            assert tasks[0] is not caller
            if mode == "cancel-live":
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
                assert not tasks[0].done()
            if mode == "revoked":
                await revoke()
            if mode == "stopped":
                await retirements[0]()
                assert (await persisted())["footer"] == "Stopped"
            release.set()
            expected = {"stale": "stale", "revoked": "failed", "failure": "failed"}
            assert await asyncio.shield(tasks[0]) == expected.get(mode, "saved")
            if mode != "cancel-live":
                assert (await caller).status_code == 200
            await finished.wait()
            assert await rules.drain_rule_saves(1) == 0
            assert writes == ([] if mode == "failure" else ["tools/write"])
            await assert_saved_rule(db_session_factory, reference, clicker, mode)
            final = await persisted()
            if mode == "stopped":
                assert (final["state"], final["footer"]) == ("denied", "Stopped")
            else:
                state = "approved" if mode in expected else "always"
                assert final["state"] == state
                assert order == ["registered", "entered", state]
        finally:
            release.set()
            barrier.cancel()
            if not caller.done():
                caller.cancel()
            await asyncio.gather(barrier, caller, *tasks, return_exceptions=True)

    _, answers = await _chat(
        web_client, db_session_factory, tmp_path, script, confirm=confirm, prepare=grant
    )
    assert answers == ["approved"]


@pytest.mark.parametrize("mode", ["normal", "earlier"])
async def test_runtime_drains_rule_saves_before_disposal(monkeypatch, mode):
    from contextlib import nullcontext

    from cryptography.fernet import Fernet
    from daimon.adapters.web import runtime

    from .conftest import chat_settings

    settings = chat_settings(web=web_settings(), crypto={"keys": [Fernet.generate_key().decode()]})
    listener = asyncio.Event()
    monkeypatch.setattr(runtime, "hold_web_process_lock", lambda _engine: nullcontext())
    monkeypatch.setattr(
        runtime, "NoticeListener", lambda *_args: SimpleNamespace(run=listener.wait)
    )
    monkeypatch.setattr(runtime, "load_skill_descriptions", lambda _root: {})
    monkeypatch.setattr(runtime, "load_agent_templates", lambda _root: {})
    monkeypatch.setattr(runtime, "_stripe_client", lambda _billing: None)
    await check_rule_shutdown(
        monkeypatch, runtime, lambda: runtime.build_runtime(settings), mode=mode, engines=3
    )
