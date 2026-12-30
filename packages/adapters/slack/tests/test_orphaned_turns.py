"""The boot sweep that lays to rest Slack turns whose process died mid-flight.

Mirrors the intent of the Discord adapter's test_orphaned_turns.py, but the
row-state coverage differs on purpose. Discord's third case is a reconnect
that must not re-trigger the sweep -- that does not apply here (the sweep is
spawned once from a straight-line statement in ``main()`` and cannot run
twice in one process, see boot_sweep.py's docstring). It is replaced by two
cases unique to Slack's per-tenant token model: an uninstalled workspace
(no bot-token row) and a legacy row with no channel (every orphan already in
production before the channel column shipped). A further case covers the
sweep's own compare-and-clear: a marker rewritten mid-sweep, by a turn
admitted while the sweep was still running, must survive it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import structlog
import yarl
from cryptography.fernet import Fernet
from daimon.adapters.slack.blockkit import ERROR_COLOR
from daimon.adapters.slack.boot_sweep import retire_orphaned_turns, stop_orphan_sessions
from daimon.adapters.slack.lifecycle import SlackTurnLifecycle
from daimon.core.config import AllowedWorkspacesSettings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.tenants import set_provision_status
from daimon.core.stores.thread_sessions import (
    list_orphaned_turns,
    mark_turn_active,
)
from daimon.testing.builders import new_thread_session
from daimon.testing.stopped_clock import stopped_clock
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from slack_sdk.errors import SlackRequestError
from slack_sdk.web.async_client import AsyncWebClient
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.core.tests.test_session_compat import receiver_snapshot as receiver_snapshot

from .conftest import CHAT_OK_PAYLOAD
from .harness import build_slack_runtime, register_thread

_NOW = datetime(2026, 8, 29, 12, 0, 0, tzinfo=UTC)
_UPDATE_URL = yarl.URL("https://slack.com/api/chat.update")
_REPLIES = re.compile(r"https://slack\.com/api/conversations\.replies.*")
_POST_URL = yarl.URL("https://slack.com/api/chat.postMessage")


async def _seed_orphan(
    db_factory: async_sessionmaker[AsyncSession],
    fernet_key: str,
    *,
    team_id: str,
    thread_id: str = "1000.1",
    channel_id: str | None = "C_TEST",
    message_id: str = "1000000000.000001",
    with_token: bool = True,
    ma_session_id: str = "sesn_test",
    mark_active: bool = True,
    effective_config: Any = None,
) -> uuid.UUID:
    """Seed one tenant with a mid-flight thread_sessions row.

    ``with_token=False`` skips the ``slack_bot_tokens`` insert, reproducing an
    uninstalled workspace. ``channel_id=None`` reproduces a legacy row from
    before this phase's channel column existed.
    """
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_factory, platform="slack", workspace_id=team_id)
    if with_token:
        fernet = build_multifernet((fernet_key,))
        async with db_factory() as s:
            await upsert_slack_bot_token(
                s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
            )
            await s.commit()
    async with db_factory() as s:
        row = await new_thread_session(
            s,
            tenant_id=tenant_id,
            platform="slack",
            thread_id=thread_id,
            ma_session_id=ma_session_id,
            effective_config=effective_config,
        )
        if mark_active:
            await mark_turn_active(
                s,
                id=row.id,
                active_turn_message_id=message_id,
                active_turn_channel_id=channel_id,
                now=_NOW,
            )
        await s.commit()
    return row.id


async def test_initial_card_without_marker_survives_restart_and_next_turn_posts_again(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A process loss before marker commit leaves the posted card undiscoverable."""
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(
        db_session_factory,
        fernet_key,
        team_id="T_UNMARKED",
        mark_active=False,
    )
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    def make_lifecycle() -> SlackTurnLifecycle:
        return SlackTurnLifecycle(
            client=fake_slack_web_client.client,
            channel="C_TEST",
            thread_ts="1000.1",
            cancel=asyncio.Event(),
            author_id="U_AUTHOR",
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            register=lambda *_args: None,
            deregister=lambda _status_ts: None,
        )

    await make_lifecycle().post_initial()
    await retire_orphaned_turns(runtime, now=_NOW)
    await make_lifecycle().post_initial()

    post_calls = fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(post_calls) == 2, "the retry posts a second initial card"
    assert not update_calls, "the boot sweep cannot edit the unmarked first card"
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "the boot sweep cannot find a card whose ts was never persisted"
    )


def _show_card(
    mock: Any, ts: str, *, working: bool, thread_ts: str = "1000.1", present: bool = True
) -> None:
    """What Slack's history says the turn's card shows now (the thread, then the card)."""
    blocks: list[dict[str, Any]] = [{"type": "section", "text": {"type": "mrkdwn", "text": "Hi"}}]
    if working:
        blocks.append(
            {
                "type": "actions",
                "elements": [{"type": "button", "action_id": "cancel_turn", "value": "k"}],
            }
        )
    register_thread(
        mock,
        parent={"ts": thread_ts, "text": "question"},
        replies=[{"ts": ts, "blocks": blocks}] if present else [],
    )


def _with_card(mock: Any, ts: str, *, working: bool, **kwargs: Any) -> None:
    """`_show_card` over Slack's usual answers to an edit and a post."""
    mock.clear()
    _show_card(mock, ts, working=working, **kwargs)
    for url in (_UPDATE_URL, _POST_URL):
        mock.post(str(url), payload=CHAT_OK_PAYLOAD, repeat=True)  # pyright: ignore[reportUnknownMemberType]


_EVENTS_PATH = re.compile(r"^/v1/sessions/(?P<sid>[^/]+)/events$")


class _InterruptRecorder:
    """An MA transport that records every event sent to a session.

    Sessions named in ``failing`` answer 404, the way MA answers for a session
    that no longer exists. Anything other than an event send is a 404 too: the
    sweep has no business calling any other MA endpoint.
    """

    def __init__(self, *, failing: frozenset[str] = frozenset()) -> None:
        self.sent: list[tuple[str, str]] = []
        self._failing = failing

    def __call__(self, request: httpx.Request) -> httpx.Response:
        match = _EVENTS_PATH.match(request.url.path)
        if request.method != "POST" or match is None:
            return httpx.Response(
                404,
                json={"type": "error", "error": {"type": "not_found_error", "message": "no route"}},
            )
        sid = match["sid"]
        for event in json.loads(request.content)["events"]:
            self.sent.append((sid, event["type"]))
        if sid in self._failing:
            return httpx.Response(
                404,
                json={
                    "type": "error",
                    "error": {"type": "not_found_error", "message": "session not found"},
                },
            )
        return httpx.Response(
            200,
            json={"data": [{"id": "sevt_1", "type": "user.interrupt", "processed_at": None}]},
        )


async def test_sweep_interrupts_the_orphaned_turns_ma_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The card says the turn was interrupted; the MA session must stop too.

    MA keeps running a turn whose process died. Left running, it goes on
    billing, and the next mention in the thread reuses the session and sends
    its user.message into a session that is still running, which MA answers
    with 200 and ignores -- the new turn then renders the dead turn's answer.
    """
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(
        db_session_factory, fernet_key, team_id="T_RUNNING", ma_session_id="sesn_orphan"
    )
    recorder = _InterruptRecorder()
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(recorder)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert recorder.sent == [("sesn_orphan", "user.interrupt")], (
        "the orphaned turn's MA session must be interrupted exactly once"
    )
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_sweep_clears_a_marker_whatever_deadline_it_stored(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A turn allowed 45 minutes that died with its process is not held for the rest of them."""
    fernet_key = Fernet.generate_key().decode()
    mapping_id = await _seed_orphan(db_session_factory, fernet_key, team_id="T_LONG")
    async with db_session_factory.begin() as s:
        await mark_turn_active(
            s,
            id=mapping_id,
            active_turn_message_id="1000000000.000001",
            active_turn_channel_id="C_TEST",
            now=_NOW,
            deadline=_NOW + timedelta(minutes=45),
        )
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    await retire_orphaned_turns(runtime, now=_NOW + timedelta(minutes=1))

    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_failed_interrupt_does_not_stop_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_GONE", ma_session_id="sesn_gone")
    await _seed_orphan(
        db_session_factory,
        fernet_key,
        team_id="T_ALIVE",
        channel_id="C_ALIVE",
        message_id="5555.5",
        ma_session_id="sesn_alive",
    )
    recorder = _InterruptRecorder(failing=frozenset({"sesn_gone"}))
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(recorder)
    )

    await retire_orphaned_turns(runtime, now=_NOW)  # must not raise

    assert sorted(recorder.sent) == [
        ("sesn_alive", "user.interrupt"),
        ("sesn_gone", "user.interrupt"),
    ], "one session's failed interrupt must not skip the other's"
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "a failed interrupt must not leave the marker set"
    )


async def test_sweep_edits_the_frozen_card_and_clears_the_marker(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(
        db_session_factory,
        fernet_key,
        team_id="T_REACHABLE",
        channel_id="C_REACHABLE",
        message_id="1111.1",
    )
    _with_card(fake_slack_web_client.mock, "1111.1", working=True)
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    await retire_orphaned_turns(runtime, now=_NOW)

    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(update_calls) == 1, "exactly one chat.update for the one seeded orphan"
    body = update_calls[0].kwargs["json"]
    assert body["channel"] == "C_REACHABLE", "must edit the row's own channel"
    assert body["ts"] == "1111.1", "must edit the row's own message ts"
    card = body["attachments"][0]
    assert card["color"] == ERROR_COLOR, "an interrupted turn is an error card"
    assert card["blocks"][0]["text"]["text"] == "Daimon restarted before this request finished.", (
        "the card must say the turn was interrupted"
    )

    post_calls = fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    assert not post_calls, "the sweep edits in place, it never posts a new message"

    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "a retired turn must not be retired again on the next boot"
    )


async def test_sweep_clears_the_marker_when_the_card_is_unreachable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_UNREACHABLE")
    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "1000000000.000001", working=True)
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL),
        payload={"ok": False, "error": "message_not_found"},
        repeat=True,
    )
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    await retire_orphaned_turns(runtime, now=_NOW)  # must not raise

    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "a permanently unreachable card must not be retried on every boot"
    )


async def test_sweep_skips_the_api_call_and_still_clears_when_the_workspace_uninstalled(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_UNINSTALLED", with_token=False)
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    await retire_orphaned_turns(runtime, now=_NOW)

    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert not update_calls, "an uninstalled workspace has no token to build a client from"
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "the row must still clear so it is not retried forever"
    )


async def test_sweep_clears_a_legacy_row_with_no_channel_without_calling_slack(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_LEGACY", channel_id=None)
    runtime = build_slack_runtime(fernet_key, db_session_factory)

    await retire_orphaned_turns(runtime, now=_NOW)

    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert not update_calls, "a NULL channel means there is nothing addressable to edit"
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "a legacy pre-channel row must still clear without an API call"
    )


async def test_sweep_one_tenants_missing_token_does_not_stop_the_next_tenants_edit(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(committing_sessionmaker, fernet_key, team_id="T_NO_TOKEN", with_token=False)
    await _seed_orphan(
        committing_sessionmaker,
        fernet_key,
        team_id="T_HAS_TOKEN",
        channel_id="C_HAS_TOKEN",
        message_id="2222.2",
    )
    _with_card(fake_slack_web_client.mock, "2222.2", working=True)
    runtime = build_slack_runtime(fernet_key, committing_sessionmaker)

    await retire_orphaned_turns(runtime, now=_NOW)

    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(update_calls) == 1, "the reachable tenant's card must still be edited"
    assert update_calls[0].kwargs["json"]["channel"] == "C_HAS_TOKEN", (
        "one workspace's missing token must not divert the edit to another workspace"
    )
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "both tenants' rows must clear regardless of which one was reachable"
    )


async def test_sweep_leaves_a_marker_that_moved_while_the_sweep_was_running(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A marker rewritten between the sweep's read and its clear must survive.

    The sweep's orphan list is a snapshot taken once, up front. A marker
    rewritten after that snapshot belongs to a turn a live process now owns
    -- clearing it here would leave that turn unprotected against a second
    crash, with no future sweep able to find it. This drives the interleave
    through a callback on the fake Slack transport rather than patching the
    sweep or the store: the fake is transport-level by construction, and a
    patch-based interleave would prove nothing about the real code path.
    """
    fernet_key = Fernet.generate_key().decode()
    row_id = await _seed_orphan(
        db_session_factory,
        fernet_key,
        team_id="T_MOVED",
        channel_id="C_MOVED",
        message_id="3333.3",
    )

    async def _admit_a_fresh_turn_mid_sweep(url: yarl.URL, **kwargs: object) -> None:
        # Fires from inside the sweep's own chat_update -- the exact window
        # between the orphan read and the clear. Models a mention admitted
        # while the sweep was still working: a live process writes a new
        # marker on the same row before the sweep gets to clear it.
        async with db_session_factory() as session:
            await mark_turn_active(
                session,
                id=row_id,
                active_turn_message_id="4444.4",
                active_turn_channel_id="C_MOVED",
                now=_NOW,
            )
            await session.commit()

    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "3333.3", working=True)
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL),
        payload=CHAT_OK_PAYLOAD,
        callback=_admit_a_fresh_turn_mid_sweep,
        repeat=True,
    )
    recorder = _InterruptRecorder()
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(recorder)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert recorder.sent == [], (
        "a session whose marker moved is running a live turn and must not be interrupted"
    )
    update_calls = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(update_calls) == 1, "exactly one chat.update for the one seeded orphan"
    assert update_calls[0].kwargs["json"]["ts"] == "3333.3", (
        "the sweep must edit the ts it read at sweep start -- the frozen card, never the live one"
    )

    orphans = await list_orphaned_turns(db_session, platform="slack")
    assert [o.id for o in orphans] == [row_id], (
        "a marker written after the sweep's read belongs to a live turn and must survive the sweep"
    )
    assert orphans[0].active_turn_message_id == "4444.4", (
        "the surviving marker must be the one the mid-sweep turn wrote, not the sweep's stale read"
    )
    assert orphans[0].active_turn_channel_id == "C_MOVED", (
        "the conditional clear must null nothing at all here, not partially clear the row"
    )


async def test_a_provider_that_never_answers_does_not_hold_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every mention waits on the boot sweep, so an MA endpoint that never
    answers must cost an orphan the reads' own timeout and the interrupt's, not the adapter
    client's retry budget (MA_MAX_RETRIES attempts of up to 600 s each)."""
    import asyncio

    from anthropic import AsyncAnthropic
    from daimon.core import ma
    from daimon.core.constants import MA_MAX_RETRIES
    from daimon.core.turn import orphan_card

    monkeypatch.setattr(ma, "ORPHAN_INTERRUPT_TIMEOUT_S", 0.05, raising=False)
    monkeypatch.setattr(orphan_card, "ORPHAN_RESULT_READ_TIMEOUT_S", 0.05)
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(
        db_session_factory, fernet_key, team_id="T_RUNNING", ma_session_id="sesn_hung"
    )
    calls: list[str] = []

    async def _never_answers(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        await asyncio.Event().wait()
        raise AssertionError("unreachable")  # pragma: no cover

    anthropic = AsyncAnthropic(
        api_key="test",
        max_retries=MA_MAX_RETRIES,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(_never_answers), base_url="https://api.anthropic.com"
        ),
    )
    runtime = build_slack_runtime(fernet_key, db_session_factory, anthropic=anthropic)

    async with asyncio.timeout(5):
        await retire_orphaned_turns(runtime, now=_NOW)

    assert "/v1/sessions/sesn_hung/events" in calls, "the interrupt must have been attempted"
    assert await list_orphaned_turns(db_session, platform="slack") == [], (
        "the sweep must finish, marker cleared, even though MA never answered"
    )


def _answered_session(
    router_sid: str, *, answer: str | None, idle: bool | None = None
) -> httpx.MockTransport | Any:
    """A provider that holds a finished answer (or a still running turn) and records interrupts.

    `idle=True` without an answer is a session that stopped without one."""
    from daimon.testing.turn_router import turn_events
    from mux.testing.drivers.anthropic.ma import MARouter, list_response
    from mux.testing.drivers.anthropic.ma_models import ma_session

    router = MARouter()
    router.add_session(ma_session(id=router_sid, status="idle" if answer or idle else "running"))
    events: list[dict[str, Any]] = [
        {
            "id": "evt_user",
            "type": "user.message",
            "processed_at": _NOW.isoformat(),
            "content": [{"type": "text", "text": "question"}],
        }
    ]
    if answer:
        events.extend(turn_events(agent_text=answer, now=_NOW))
    router.add("GET", rf"/v1/sessions/{router_sid}/events", lambda _r, _m: list_response(events))
    interrupts = _InterruptRecorder()

    def provider(request: httpx.Request) -> httpx.Response:
        return interrupts(request) if request.method == "POST" else router.dispatch(request)

    return provider, interrupts


async def test_a_delivered_answer_is_not_overwritten_by_the_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The answer reached the card, but the marker was not cleared before the process died."""
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_DELIVERED", message_id="1111.1")
    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "1111.1", working=False)
    provider, interrupts = _answered_session("sesn_test", answer="The answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert not fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), []), (
        "a card that already shows its answer must not be edited"
    )
    assert interrupts.sent == [], "a finished turn has nothing to interrupt"
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_delivered_answer_stays_when_the_provider_does_not_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Only a provider that says the turn still runs lets the notice go out without a read."""
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_NO_WORD", message_id="1111.9")
    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "1111.9", working=False)

    def refused(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": {"type": "api_error", "message": "no"}})

    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(refused)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert not fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert await list_orphaned_turns(db_session, platform="slack") == []


@pytest.mark.parametrize("thread_id", ["1000.1", "dm:1b4e"], ids=["thread", "private-chat"])
async def test_a_finished_answer_takes_the_place_of_a_working_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    thread_id: str,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(
        db_session_factory,
        fernet_key,
        team_id="T_FINISHED",
        thread_id=thread_id,
        message_id="2222.2",
    )
    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "2222.2", working=True)
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True
    )
    provider, interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(updates) == 1
    body = updates[0].kwargs["json"]
    assert body["ts"] == "2222.2"
    assert body["blocks"] == [{"type": "markdown", "text": "Recovered answer"}]
    assert "restarted" not in json.dumps(body), "an answer and a cut-off notice never share a card"
    assert not fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    assert interrupts.sent == [], "the session is idle: no second run, no interrupt"
    assert await list_orphaned_turns(db_session, platform="slack") == []


@pytest.mark.parametrize(
    ("state", "new_post"),
    [
        ("archived", False),
        ("archived_listed", False),
        ("retired_only", False),
        ("live_unlisted", True),
    ],
)
async def test_recovered_overflow_follows_workspace_liveness(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    state: str,
    new_post: bool,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    team_id = "T0ABC"
    await _seed_orphan(db_session_factory, fernet_key, team_id=team_id, message_id="2222.3")
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    if state.startswith("archived"):
        await set_provision_status(db_session_factory, tenant_id=tenant_id, archive=True)
    if state == "retired_only":
        async with db_session_factory.begin() as session:
            await session.execute(
                text("UPDATE tenants SET archived_at = NULL, retired_at = now() WHERE id = :id"),
                {"id": tenant_id},
            )
    _with_card(fake_slack_web_client.mock, "2222.3", working=True)
    provider, _ = _answered_session("sesn_test", answer="Recovered answer " * 2000)
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )
    if state == "archived_listed":
        runtime.settings.allowed_workspaces = AllowedWorkspacesSettings(slack=(team_id,))
    if state == "live_unlisted":
        runtime.settings.allowed_workspaces = AllowedWorkspacesSettings(slack=("T0XYZ",))

    with structlog.testing.capture_logs() as logs:
        await retire_orphaned_turns(runtime, now=_NOW)

    posts = fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    assert bool(posts) is new_post
    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(updates) == 1
    body = updates[0].kwargs["json"]
    if new_post:
        assert not body.get("attachments")
        assert "slack.turn.orphan_resumed" in [entry["event"] for entry in logs]
    else:
        assert body["attachments"][0]["color"] == ERROR_COLOR
        assert (
            "could not be fully delivered.\nAsk an admin or an owner."
            in body["attachments"][0]["fallback"]
        )
        events = [entry["event"] for entry in logs]
        assert "slack.turn.orphan_answer_withheld" in events
        assert "slack.turn.orphan_resumed" not in events
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_an_unreadable_workspace_liveness_withholds_recovered_overflow(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    from daimon.adapters.slack.boot_sweep import (
        _put_answer_on_card,  # pyright: ignore[reportPrivateUsage]
        _Sweep,  # pyright: ignore[reportPrivateUsage]
    )

    class UnreadableFactory:
        def __call__(self) -> None:
            raise SQLAlchemyError("workspace read failed")

    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T0UNREAD", message_id="2222.6")
    (row,) = await list_orphaned_turns(db_session, platform="slack")
    _with_card(fake_slack_web_client.mock, "2222.6", working=True)
    runtime = replace(
        build_slack_runtime(fernet_key, db_session_factory),
        sessionmaker=UnreadableFactory(),  # pyright: ignore[reportArgumentType]
    )
    sweep = _Sweep(asyncio.get_running_loop().time() + 20, asyncio.sleep)

    with structlog.testing.capture_logs() as logs:
        shown = await _put_answer_on_card(
            runtime,
            row,
            fake_slack_web_client.client,
            "C_TEST",
            row.thread_id,
            "2222.6",
            "Recovered answer " * 2000,
            sweep,
        )

    assert shown is True
    assert not fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(updates) == 1
    assert updates[0].kwargs["json"]["attachments"][0]["color"] == ERROR_COLOR
    assert row.id in sweep.withheld
    assert "slack.turn.orphan_tenant_unreadable" in [entry["event"] for entry in logs]


async def test_archiving_during_recovered_overflow_keeps_the_first_answer_chunk(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    team_id = "T0MID"
    await _seed_orphan(db_session_factory, fernet_key, team_id=team_id, message_id="2222.4")
    _with_card(fake_slack_web_client.mock, "2222.4", working=True)
    provider, _ = _answered_session("sesn_test", answer="Recovered answer " * 2000)
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )
    original_post = AsyncWebClient.chat_postMessage
    posted = 0

    async def archive_after_first_post(self: AsyncWebClient, **kwargs: Any) -> Any:
        nonlocal posted
        result = await original_post(self, **kwargs)
        posted += 1
        if posted == 1:
            await set_provision_status(
                db_session_factory,
                tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
                archive=True,
            )
        return result

    monkeypatch.setattr(AsyncWebClient, "chat_postMessage", archive_after_first_post)

    await retire_orphaned_turns(runtime, now=_NOW)

    assert posted == 1
    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(updates) == 1, "the first answer chunk must stay on the original card"
    assert "Recovered answer" in updates[0].kwargs["json"]["text"]
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_an_unavailable_card_edit_after_archiving_is_logged_as_overflow_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    team_id = "T0EDIT"
    await _seed_orphan(db_session_factory, fernet_key, team_id=team_id, message_id="2222.5")
    _with_card(fake_slack_web_client.mock, "2222.5", working=True)
    provider, _ = _answered_session("sesn_test", answer="Recovered answer " * 2000)
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )
    original_update = AsyncWebClient.chat_update
    updated = 0

    async def archive_then_refuse(self: AsyncWebClient, **kwargs: Any) -> Any:
        nonlocal updated
        updated += 1
        if updated > 1:
            raise SlackRequestError("the card is unavailable")
        result = await original_update(self, **kwargs)
        await set_provision_status(
            db_session_factory,
            tenant_id=derive_tenant_uuid(platform="slack", workspace_id=team_id),
            archive=True,
        )
        return result

    monkeypatch.setattr(AsyncWebClient, "chat_update", archive_then_refuse)

    with structlog.testing.capture_logs() as logs:
        await retire_orphaned_turns(runtime, now=_NOW)

    assert updated > 1
    events = [entry["event"] for entry in logs]
    assert "slack.turn.orphan_overflow_failed" in events
    assert "slack.turn.orphan_answer_withheld" in events
    assert "slack.turn.orphan_resumed" not in events
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_working_card_without_a_finished_answer_says_it_was_cut_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_CUT", message_id="3333.4")
    fake_slack_web_client.mock.clear()
    _show_card(fake_slack_web_client.mock, "3333.4", working=True)
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True
    )
    provider, interrupts = _answered_session("sesn_test", answer=None)
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert len(updates) == 1
    assert "restarted" in json.dumps(updates[0].kwargs["json"])
    assert interrupts.sent == [("sesn_test", "user.interrupt")]
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_where_slack_allows_one_card_read_the_running_turns_still_get_their_notice(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Three cards in one workspace, one read allowed, the rest rate limited for a minute."""
    from aioresponses import CallbackResult

    fernet_key = Fernet.generate_key().decode()
    for n in range(3):
        await _seed_orphan(
            committing_sessionmaker,
            fernet_key,
            team_id="T_ONEREAD",
            thread_id=f"{5000 + n}.1",
            message_id=f"{5000 + n}.5",
            ma_session_id=f"sesn_{n}",
        )
    mock = fake_slack_web_client.mock
    mock.clear()
    reads: list[str] = []

    def one_a_minute(url: Any, **_kwargs: Any) -> CallbackResult:
        query = dict(url.query)
        reads.append(query["ts"])
        if len(reads) > 1:
            return CallbackResult(
                status=429,
                headers={"Retry-After": "60"},
                payload={"ok": False, "error": "ratelimited"},
            )
        working = [
            {"type": "actions", "elements": [{"type": "button", "action_id": "cancel_turn"}]}
        ]
        return CallbackResult(
            payload={
                "ok": True,
                "messages": [
                    {"ts": query["ts"]},
                    {"ts": query["oldest"], "blocks": working},
                ],
            }
        )

    mock.get(_REPLIES, callback=one_a_minute, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    mock.post(str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    # sesn_0 finished with an answer; sesn_1 and sesn_2 are still running at the provider.
    finished, interrupts = _answered_session("sesn_0", answer="Recovered answer")
    running, _ = _answered_session("sesn_1", answer=None)
    running_too, _ = _answered_session("sesn_2", answer=None)

    def provider(request: httpx.Request) -> httpx.Response:
        for sid, handler in (("sesn_0", finished), ("sesn_1", running), ("sesn_2", running_too)):
            if f"/{sid}" in request.url.path:
                return handler(request)
        raise AssertionError(request.url.path)  # pragma: no cover

    runtime = build_slack_runtime(
        fernet_key, committing_sessionmaker, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert reads == ["5000.1"], "only the finished turn's card is read"
    updates = fake_slack_web_client.mock.requests[("POST", _UPDATE_URL)]
    assert sorted(u.kwargs["json"]["ts"] for u in updates) == ["5000.5", "5001.5", "5002.5"]
    assert "restarted" in json.dumps(
        [u.kwargs["json"] for u in updates if u.kwargs["json"]["ts"] != "5000.5"]
    )
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_the_card_of_a_finished_turn_that_slack_will_not_let_us_read_is_left_alone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_LIMITED", message_id="6.1")
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        _REPLIES,
        status=429,
        headers={"Retry-After": "90"},
        payload={"ok": False, "error": "ratelimited"},
        repeat=True,
    )
    provider, interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    async with asyncio.timeout(5):  # the SDK's own wait on a 429 would be 90 seconds
        await retire_orphaned_turns(runtime, now=_NOW)

    assert not fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert interrupts.sent == []
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def _hung_card_among_working_ones(
    mock: Any,
    db: async_sessionmaker[AsyncSession],
    fernet_key: str,
    *,
    hung: int,
    ok: int,
    hung_card_started: asyncio.Event | None = None,
    hung_card_cancelled: asyncio.Event | None = None,
) -> list[str]:
    """One workspace with `hung` orphans whose card read never comes back and `ok` working cards."""
    from aioresponses import CallbackResult

    for n in range(hung + ok):
        await _seed_orphan(
            db, fernet_key, team_id="T_BIG", thread_id=f"{3000 + n}.1", message_id=f"{3000 + n}.5"
        )
    mock.clear()

    async def card(url: Any, **_kwargs: Any) -> CallbackResult:
        query = dict(url.query)
        if int(float(query["ts"])) < 3000 + hung:
            if hung_card_started is not None:
                hung_card_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                if hung_card_cancelled is not None:
                    hung_card_cancelled.set()
        working = [
            {"type": "actions", "elements": [{"type": "button", "action_id": "cancel_turn"}]}
        ]
        thread = {"ts": query["ts"], "text": "question"}
        reply = {"ts": query["oldest"], "blocks": working}
        return CallbackResult(payload={"ok": True, "messages": [thread, reply]})

    mock.get(_REPLIES, callback=card, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    mock.post(str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    return [f"{3000 + n}.5" for n in range(hung, hung + ok)]


async def test_one_hung_card_does_not_cost_its_finished_siblings_their_sessions(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    from daimon.adapters.slack import boot_sweep, card_recovery
    from sqlalchemy import text

    fernet_key = Fernet.generate_key().decode()
    hung_card_started = asyncio.Event()
    hung_card_cancelled = asyncio.Event()
    siblings = await _hung_card_among_working_ones(
        fake_slack_web_client.mock,
        committing_sessionmaker,
        fernet_key,
        hung=1,
        ok=9,
        hung_card_started=hung_card_started,
        hung_card_cancelled=hung_card_cancelled,
    )
    provider, interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, committing_sessionmaker, anthropic=build_fake_anthropic(provider)
    )

    async def siblings_settled() -> None:
        while True:
            if sweep.done():
                await sweep
                raise AssertionError("the sweep ended before the hung read and siblings settled")
            if (
                hung_card_started.is_set()
                and len(await list_orphaned_turns(db_session, platform="slack")) == 1
            ):
                return
            await asyncio.sleep(0)

    budget = (
        boot_sweep._FINISH_RESERVE_SECONDS  # pyright: ignore[reportPrivateUsage]
        + card_recovery._CARD_READ_TIMEOUT_SECONDS  # pyright: ignore[reportPrivateUsage]
    ) / 2
    advance_to = (
        budget + card_recovery._CARD_READ_TIMEOUT_SECONDS  # pyright: ignore[reportPrivateUsage]
    ) / 2
    before_budget = budget - (advance_to - budget)
    with stopped_clock() as clock:
        sweep = asyncio.create_task(retire_orphaned_turns(runtime, now=_NOW, budget_seconds=budget))
        try:
            await clock.finish(siblings_settled())
            await clock.advance(before_budget)
            assert not sweep.done(), "the sweep must not end before its budget"
            assert not hung_card_cancelled.is_set(), (
                "the hung read must keep running until the budget"
            )
            await clock.advance(advance_to - before_budget)
            unstopped = await clock.finish(sweep)
        finally:
            if not sweep.done():
                sweep.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await sweep

    updates = fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert sorted(u.kwargs["json"]["ts"] for u in updates) == sorted(siblings)
    assert {json.dumps(u.kwargs["json"]["blocks"]) for u in updates} == {
        json.dumps([{"type": "markdown", "text": "Recovered answer"}])
    }
    assert await list_orphaned_turns(db_session, platform="slack") == []
    not_live = await db_session.execute(
        text("SELECT count(*) FROM thread_sessions WHERE status <> 'live'")
    )
    assert not_live.scalar_one() == 0, "the provider said all ten had finished"
    assert unstopped == [] and interrupts.sent == []


async def test_turns_still_running_when_time_is_up_have_their_sessions_replaced_and_stopped_later(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    from sqlalchemy import text

    fernet_key = Fernet.generate_key().decode()
    await _hung_card_among_working_ones(
        fake_slack_web_client.mock, committing_sessionmaker, fernet_key, hung=3, ok=0
    )
    from aioresponses import CallbackResult

    writes_started = asyncio.Event()
    write_cancelled = asyncio.Event()
    writes = 0

    async def never(url: Any, **_kwargs: Any) -> CallbackResult:
        nonlocal writes
        writes += 1
        if writes == 3:
            writes_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            write_cancelled.set()
        return CallbackResult(payload={"ok": True})  # pragma: no cover

    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(str(_UPDATE_URL), callback=never, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    provider, interrupts = _answered_session("sesn_test", answer=None)
    runtime = build_slack_runtime(
        fernet_key, committing_sessionmaker, anthropic=build_fake_anthropic(provider)
    )

    async def all_writes_started() -> None:
        while not writes_started.is_set():
            if sweep.done():
                await sweep
                raise AssertionError("the sweep ended before all card writes started")
            await asyncio.sleep(0)

    with stopped_clock() as clock:
        budget = 10
        sweep = asyncio.create_task(retire_orphaned_turns(runtime, now=_NOW, budget_seconds=budget))
        try:
            await clock.finish(all_writes_started())
            await clock.advance(budget - 1)
            assert not sweep.done(), "the sweep must not end before its budget"
            assert not write_cancelled.is_set(), "card writes must keep running until the budget"
            await clock.advance(2)
            unstopped = await clock.finish(sweep)
        finally:
            if not sweep.done():
                sweep.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await sweep
    assert await list_orphaned_turns(db_session, platform="slack") == []
    dead = await db_session.execute(
        text("SELECT count(*) FROM thread_sessions WHERE status <> 'live'")
    )
    assert dead.scalar_one() == 3, "the next turn must not send into a session that may still run"
    assert interrupts.sent == []
    await stop_orphan_sessions(runtime, unstopped)
    assert len(interrupts.sent) == 3


async def test_a_database_error_in_one_row_cancels_the_others_and_is_raised_as_itself(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The caller retries the whole sweep: no row of the failed one may go on working."""
    import dataclasses

    from aioresponses import CallbackResult
    from sqlalchemy.exc import OperationalError

    writing = asyncio.Event()

    class FailsOnceToBegin:
        """The real sessionmaker, except that the first transaction cannot start, and only
        once the other two rows are writing."""

        def __init__(self) -> None:
            self.failed = False

        def __call__(self) -> AsyncSession:
            return committing_sessionmaker()

        @contextlib.asynccontextmanager
        async def begin(self) -> Any:
            if not self.failed:
                self.failed = True
                await writing.wait()
                raise OperationalError("begin", None, Exception("database is down"))
            async with committing_sessionmaker.begin() as session:
                yield session

    fernet_key = Fernet.generate_key().decode()
    for n, ts in enumerate(("1000.1", "2000.1", "3000.1")):
        await _seed_orphan(
            committing_sessionmaker,
            fernet_key,
            team_id="T_DBDOWN",
            thread_id=ts,
            message_id=f"{n}.5",
            ma_session_id=f"sesn_{n}",
        )
    mock = fake_slack_web_client.mock
    mock.clear()
    _show_card(mock, "0.5", working=False, thread_ts="1000.1")
    cancelled: list[str] = []

    async def hangs(url: Any, **_kwargs: Any) -> CallbackResult:
        if len(mock.requests.get(("POST", _UPDATE_URL), [])) >= 2:
            writing.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.append("cancelled")
            raise
        return CallbackResult(payload={"ok": True})  # pragma: no cover

    mock.post(str(_UPDATE_URL), callback=hangs, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    finished, _ = _answered_session("sesn_0", answer="Recovered answer")
    running, _ = _answered_session("sesn_1", answer=None)
    running_too, _ = _answered_session("sesn_2", answer=None)

    def provider(request: httpx.Request) -> httpx.Response:
        for sid, handler in (("sesn_0", finished), ("sesn_1", running), ("sesn_2", running_too)):
            if f"/{sid}" in request.url.path:
                return handler(request)
        raise AssertionError(request.url.path)  # pragma: no cover

    runtime = dataclasses.replace(
        build_slack_runtime(
            fernet_key, committing_sessionmaker, anthropic=build_fake_anthropic(provider)
        ),
        sessionmaker=FailsOnceToBegin(),  # pyright: ignore[reportArgumentType]
    )

    async with asyncio.timeout(5):
        with pytest.raises(OperationalError):
            await retire_orphaned_turns(runtime, now=_NOW)

    assert cancelled == ["cancelled", "cancelled"], "the rows still writing were stopped"


async def test_a_finished_answer_that_cannot_be_put_on_the_card_is_not_interrupted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_NOPUT", message_id="14.1")
    mock = fake_slack_web_client.mock
    mock.clear()
    _show_card(mock, "14.1", working=True)
    mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL), payload={"ok": False, "error": "message_not_found"}, repeat=True
    )
    provider, interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert interrupts.sent == [], "the turn had finished; a failed edit does not change that"
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_card_the_sweep_finished_is_not_marked_cut_off_by_the_card_recovery(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The recovery finds a card by its Cancel button; the answer on the card has none."""
    import uuid as _uuid

    from daimon.adapters.slack.boot_sweep import recover_slack_card_intents
    from daimon.core.stores.turn_card_intents import (
        create_turn_card_intent,
        list_recoverable_turn_card_intents,
        record_turn_card_message,
    )

    fernet_key = Fernet.generate_key().decode()
    ts = f"{datetime.now(UTC).timestamp():.6f}"
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_BOTH", message_id=ts)
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id="T_BOTH")
    async with db_session_factory() as session:
        intent = await create_turn_card_intent(
            session,
            tenant_id=tenant_id,
            platform="slack",
            thread_id="1000.1",
            turn_token=_uuid.uuid4(),
            channel_id="C_TEST",
        )
        assert await record_turn_card_message(session, id=intent.id, message_id=ts)
        await session.commit()
    _with_card(fake_slack_web_client.mock, ts, working=True)
    provider, _interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )
    await retire_orphaned_turns(runtime, now=_NOW)
    [update] = fake_slack_web_client.mock.requests[("POST", _UPDATE_URL)]
    # Slack now shows what the sweep put on the card.
    fake_slack_web_client.mock.clear()
    register_thread(
        fake_slack_web_client.mock,
        parent={"ts": "1000.1", "text": "question"},
        replies=[{"ts": ts, "blocks": update.kwargs["json"]["blocks"]}],
    )
    fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True
    )
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")

    async def no_wait(_seconds: float) -> None:
        return None

    await recover_slack_card_intents(
        runtime,
        intents,
        sleep=no_wait,
        now=lambda: intent.created_at + timedelta(seconds=1),
    )

    assert fake_slack_web_client.mock.requests[("POST", _UPDATE_URL)] == [update], (
        "the recovery edited a card that already shows its answer"
    )
    async with db_session_factory() as session:
        assert await list_recoverable_turn_card_intents(session, platform="slack") == []


@pytest.mark.parametrize("why", ["missing_scope", "not_in_channel", "gone"])
async def test_a_card_that_is_gone_or_cannot_be_read_is_never_written_to(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    why: str,
) -> None:
    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_NOEDIT", message_id="8.1")
    _with_card(fake_slack_web_client.mock, "8.1", working=True, present=why != "gone")
    if why != "gone":
        fake_slack_web_client.mock.clear()
        fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
            _REPLIES, payload={"ok": False, "error": why}, repeat=True
        )
        fake_slack_web_client.mock.post(  # pyright: ignore[reportUnknownMemberType]
            str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True
        )
    provider, interrupts = _answered_session("sesn_test", answer="Recovered answer")
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert not fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])
    assert not fake_slack_web_client.mock.requests.get(("POST", _POST_URL), [])
    assert interrupts.sent == [], (
        "the turn had finished; whatever Slack says, it is not interrupted"
    )
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_a_later_part_of_an_answer_that_cannot_be_posted_does_not_undo_the_first(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    from daimon.core.slack_mrkdwn import SLACK_LIMIT

    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(db_session_factory, fernet_key, team_id="T_LONGANS", message_id="9.1")
    mock = fake_slack_web_client.mock
    mock.clear()
    _show_card(mock, "9.1", working=True)
    mock.post(str(_UPDATE_URL), payload=CHAT_OK_PAYLOAD, repeat=True)  # pyright: ignore[reportUnknownMemberType]
    mock.post(  # pyright: ignore[reportUnknownMemberType]
        str(_POST_URL), payload={"ok": False, "error": "channel_not_found"}, repeat=True
    )
    answer = "\n\n".join(["word " * (SLACK_LIMIT // 8)] * 3)
    provider, interrupts = _answered_session("sesn_test", answer=answer)
    runtime = build_slack_runtime(
        fernet_key, db_session_factory, anthropic=build_fake_anthropic(provider)
    )

    await retire_orphaned_turns(runtime, now=_NOW)

    assert len(mock.requests[("POST", _UPDATE_URL)]) == 1
    assert len(mock.requests[("POST", _POST_URL)]) == 1, "the first failed part ends the rest"
    assert interrupts.sent == [], "the answer is on the card: nothing is cut off"
    assert await list_orphaned_turns(db_session, platform="slack") == []


async def test_an_answer_with_nothing_to_show_sends_nothing_and_does_not_raise(
    fake_slack_web_client: Any,
) -> None:
    from daimon.adapters.slack.boot_sweep import (
        _put_answer_on_card,  # pyright: ignore[reportPrivateUsage]
        _Sweep,  # pyright: ignore[reportPrivateUsage]
    )

    budget = _Sweep(asyncio.get_running_loop().time() + 5, asyncio.sleep)
    shown = await _put_answer_on_card(
        None,  # pyright: ignore[reportArgumentType]  # empty text returns before liveness lookup
        None,  # pyright: ignore[reportArgumentType]
        fake_slack_web_client.client,
        "C_TEST",
        "1.1",
        "1.2",
        "",
        budget,
    )

    assert shown is False
    assert not fake_slack_web_client.mock.requests.get(("POST", _UPDATE_URL), [])


async def test_the_sweep_leaves_the_connection_every_slack_call_uses_open(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Every client of the process shares it: closed, the bot answers nobody until a restart."""
    import dataclasses

    import aiohttp

    fernet_key = Fernet.generate_key().decode()
    await _seed_orphan(committing_sessionmaker, fernet_key, team_id="T_SHARED", message_id="10.1")
    await _seed_orphan(
        committing_sessionmaker,
        fernet_key,
        team_id="T_SHARED_2",
        thread_id="2000.1",
        message_id="11.1",
    )
    _with_card(fake_slack_web_client.mock, "10.1", working=False)
    async with aiohttp.ClientSession() as shared:
        runtime = dataclasses.replace(
            build_slack_runtime(fernet_key, committing_sessionmaker), slack_http=shared
        )
        await retire_orphaned_turns(runtime, now=_NOW)
        assert not shared.closed
