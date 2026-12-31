"""Teams personal chats route by DM grants, rules and picks, and fail closed on unread rosters."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from time import time
from types import SimpleNamespace
from typing import Any

import anthropic
import httpx
import pytest
from daimon.adapters.teams import personal_chat
from daimon.adapters.teams.admissions import admission_channel
from daimon.adapters.teams.app import TeamsApp
from daimon.adapters.teams.card_actions import Actor
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.personal_chat import (
    UNCHECKED,
    VERB,
    TeamsDmPick,
    route_personal_chat,
)
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.core import dm_debounce
from daimon.core.authz import AgentRef
from daimon.core.direct_messages import DM_AGENT_REFUSED, dm_permission_text
from daimon.core.dm_access import DmAgent
from daimon.core.dm_debounce import PICK_EXPIRED, BurstPhase, DmBurst, DmBursts
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import dm_access as dm_store
from daimon.core.stores.direct_messages import set_dm_agent_name, set_dm_enabled
from daimon.core.stores.teams_message_admissions import list_unhandled_teams_messages
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.testing.hang_limit import hang_limit
from daimon.testing.stopped_clock import stopped_clock
from microsoft_teams.api import MessageActivityInput
from sqlalchemy import event as sql_event
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    AAD_OBJECT_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    FakeSender,
    bot_token,
    build_teams_runtime,
    make_inbound,
)

pytestmark = pytest.mark.usefixtures("provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
_NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def routed_personal_chat() -> None:
    """Keep the app's personal-chat routing enabled in this file."""


@pytest.fixture
async def routed(
    db_session_factory: async_sessionmaker[AsyncSession], provisioned_tenant: None
) -> None:
    """A rule, so DMs route; an unrouted workspace answers with the chat's own agent."""
    async with db_session_factory() as session, session.begin():
        await dm_store.add_rule(
            session,
            tenant_id=TENANT,
            subject="everyone",
            subject_id=None,
            agent_name=None,
            locked=False,
            set_by=None,
            now=_NOW,
        )


def _agents(monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    async def listed(*_: object, **__: object) -> list[DmAgent]:
        return [DmAgent(n, f"ag_{n}", AgentRef.of(n)) for n in names]

    monkeypatch.setattr(personal_chat, "list_routable_dm_agents", listed)


async def _route(
    db: async_sessionmaker[AsyncSession],
    inbound: TeamsInbound | None = None,
    *,
    runtime: TeamsRuntime | None = None,
    burst: DmBurst[TeamsInbound] | None = None,
    bursts: DmBursts[str, TeamsInbound] | None = None,
    marks: list[tuple[str, bool]] | None = None,
    posted: list[MessageActivityInput] | None = None,
) -> tuple[bool, list[MessageActivityInput]]:
    posted = posted if posted is not None else []

    async def post(card: MessageActivityInput) -> None:
        posted.append(card)

    async def mark(item: TeamsInbound, on: bool) -> None:
        (marks if marks is not None else []).append((item.text, on))

    inbound = inbound or make_inbound()
    bursts = bursts or DmBursts(lambda item: item.text)
    burst = burst or bursts.open(inbound.conversation_id, inbound)
    answered = await route_personal_chat(
        runtime or build_teams_runtime(db),
        inbound,
        tenant_id=TENANT,
        post=post,
        burst=burst,
        bursts=bursts,
        mark=mark,
    )
    return answered, posted


async def _bound(db: async_sessionmaker[AsyncSession]) -> str | None:
    async with db() as session:
        row = await get_binding(
            session,
            tenant_id=TENANT,
            platform="teams",
            parent_channel_id=CONVERSATION_ID,
            thread_id=CONVERSATION_ID,
        )
    return None if row is None else row.responder_name


def _card(posted: list[MessageActivityInput]) -> dict[str, Any]:
    assert len(posted) == 1, "exactly one card"
    attachments = posted[0].attachments or []
    content: Any = attachments[0].content
    return content.model_dump(by_alias=True, exclude_none=True)


def _pick_id(posted: list[MessageActivityInput]) -> str:
    body = _card(posted[:1]).get("body", [])
    actions = [a for block in body if block["type"] == "ActionSet" for a in block["actions"]]
    return str(actions[0]["data"]["pick_id"])


@pytest.mark.usefixtures("routed")
async def test_route_personal_chat_when_one_agent_then_pins_it_and_answers(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "helper")
    answered, posted = await _route(db_session_factory)
    assert answered and not posted, "one agent answers at once"
    assert await _bound(db_session_factory) == "helper", "the chat is pinned to it"


async def test_route_personal_chat_when_unrouted_then_the_chats_own_agent_answers(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """No rule or narrower grant: no card, no pin, as before DM routing; a default answers."""
    _agents(monkeypatch, "alpha", "beta")
    answered, posted = await _route(db_session_factory)
    assert answered and not posted, "the chat's own agent answers"
    assert await _bound(db_session_factory) is None, "nothing pinned"
    async with db_session_factory() as session, session.begin():
        await set_dm_agent_name(session, tenant_id=TENANT, agent_name="beta")
    assert (await _route(db_session_factory))[0], "the default answers"
    assert await _bound(db_session_factory) == "beta", "and the chat is pinned to it"


@pytest.mark.usefixtures("routed")
async def test_route_personal_chat_when_agents_cannot_be_listed_then_the_chats_own_agent_answers(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A listing error falls back to the chat's own agent, not a silent or failed chat."""

    async def failing(*_: object, **__: object) -> list[DmAgent]:
        raise anthropic.APIConnectionError(request=httpx.Request("GET", "https://x"))

    monkeypatch.setattr(personal_chat, "list_routable_dm_agents", failing)
    answered, posted = await _route(db_session_factory)
    assert answered and not posted, "the chat's own agent answers, with no card"
    assert await _bound(db_session_factory) is None, "nothing pinned"


@pytest.mark.usefixtures("routed")
async def test_route_personal_chat_when_bound_or_setup_then_answers_unrouted(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "helper")
    await _route(db_session_factory)

    async def never(*_: object, **__: object) -> list[DmAgent]:
        raise AssertionError("a pinned chat lists no agents")

    monkeypatch.setattr(personal_chat, "list_routable_dm_agents", never)
    assert (await _route(db_session_factory))[0], "a pinned chat answers, rechecked on admission"
    setup = make_inbound(setup_thread_id="setup-1")
    assert (await _route(db_session_factory, setup))[0], "a setup chat is not routed"


@pytest.mark.usefixtures("routed")
async def test_route_personal_chat_when_several_agents_then_holds_under_a_button_each(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The card is up and the burst waits for the pick; nothing answers until then."""
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, _, marks, _ = await _held(db_session_factory, runtime, make_inbound("hello"))
    await asyncio.sleep(0.05)
    assert not routing.done() and marks == [("hello", True)], "the message waits, marked"
    burst.stop()
    answered, posted = await asyncio.wait_for(routing, 5)
    assert not answered, "unpicked, nothing answers"
    body = _card(posted).get("body", [])
    actions = [a for block in body if block["type"] == "ActionSet" for a in block["actions"]]
    assert [(a["title"], a["verb"], a["data"]["agent"]) for a in actions] == [
        ("alpha", VERB, "alpha"),
        ("beta", VERB, "beta"),
    ], "one button per agent"
    assert all(a["data"]["until"] > time() for a in actions), "each button carries its expiry"
    assert await _bound(db_session_factory) is None, "no agent pinned before the pick"


async def test_route_personal_chat_when_dms_off_then_refuses_with_who_can_help(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "helper")
    async with db_session_factory() as session, session.begin():
        await set_dm_enabled(session, tenant_id=TENANT, enabled=False)
    answered, posted = await _route(db_session_factory)
    assert not answered, "DMs off answers nobody"
    first = dm_permission_text("teams").split("\n", 1)[0]
    assert first in str(_card(posted)), "the refusal names who can help"


async def test_route_personal_chat_when_team_roster_unreadable_then_fails_closed(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "helper")
    async with db_session_factory() as session, session.begin():
        await dm_store.set_grant(
            session,
            tenant_id=TENANT,
            agent_name="helper",
            who="listed",
            user_ids=[],
            group_ids=["team-1"],
            set_by=None,
            now=_NOW,
        )
    answered, posted = await _route(db_session_factory)  # No Graph is wired in tests.
    assert not answered, "an unread roster admits nobody"
    assert UNCHECKED.split("\n", 1)[0] in str(_card(posted)), "it says access could not be checked"
    assert await _bound(db_session_factory) is None, "nothing pinned"


def _click(agent: str, until: int, pick_id: str = "") -> Any:
    activity = SimpleNamespace(
        value=SimpleNamespace(
            action=SimpleNamespace(data={"agent": agent, "until": until, "pick_id": pick_id})
        ),
        conversation=SimpleNamespace(id=CONVERSATION_ID, conversation_type="personal"),
        reply_to_id="1700000000000",
        id="click-1",
        service_url="https://smba.example.com",
        recipient=SimpleNamespace(name="Daimon"),
        from_=SimpleNamespace(name="Pat", id=f"29:{AAD_OBJECT_ID}"),
    )
    return SimpleNamespace(activity=activity)


async def _pick(
    runtime: TeamsRuntime,
    monkeypatch: pytest.MonkeyPatch,
    agent: str,
    *,
    pick_id: str = "",
    bursts: DmBursts[str, TeamsInbound] | None = None,
    until: int = 9_999_999_999,
    sender: FakeSender | None = None,
) -> Any:
    async def actor(*_: object, **__: object) -> Actor:
        return Actor(AAD_OBJECT_ID, TENANT, False, CONVERSATION_ID)

    monkeypatch.setattr(personal_chat, "card_actor", actor)

    app = object.__new__(TeamsApp)
    app._dm_bursts = bursts if bursts is not None else DmBursts(lambda item: item.text)
    picker = TeamsDmPick(
        runtime, held=app.held_dm_pick, begin=app.begin_dm_pick, finish=app.finish_dm_pick
    )
    ctx = _click(agent, until, pick_id)
    if sender is not None:

        async def send(activity: MessageActivityInput):
            return await sender.send(
                CONVERSATION_ID, activity, service_url=ctx.activity.service_url
            )

        ctx.send = send
    return await picker._on_action(ctx)  # pyright: ignore[reportPrivateUsage]


async def _held(
    db: async_sessionmaker[AsyncSession], runtime: TeamsRuntime, first: TeamsInbound
) -> tuple[
    asyncio.Task[tuple[bool, list[MessageActivityInput]]],
    DmBurst[TeamsInbound],
    DmBursts[str, TeamsInbound],
    list[Any],
    list[MessageActivityInput],
]:
    """Route `first` with a burst, until the card is up and the burst holds."""
    bursts = DmBursts[str, TeamsInbound](lambda item: item.text)
    burst, marks = bursts.open(first.conversation_id, first), list[tuple[str, bool]]()
    posted: list[MessageActivityInput] = []
    routing = asyncio.create_task(
        _route(db, first, runtime=runtime, burst=burst, bursts=bursts, marks=marks, posted=posted)
    )
    while not marks:
        await asyncio.sleep(0.01)
    return routing, burst, bursts, marks, posted


@pytest.mark.usefixtures("routed")
@pytest.mark.parametrize("here", [True, False], ids=["this process", "another process"])
async def test_dm_pick_when_allowed_then_pins_and_answers_every_held_message(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    here: bool,
) -> None:
    """As on Discord and Slack: one card, 👀 while held, one answer for the burst."""
    _agents(monkeypatch, "alpha", "beta")
    monkeypatch.setattr(dm_debounce, "RECHECK_S", 0.05)
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, bursts, marks, posted_card = await _held(
        db_session_factory, runtime, make_inbound("hello")
    )
    burst.add(make_inbound("and this"))

    reply = await _pick(
        runtime, monkeypatch, "beta", pick_id=_pick_id(posted_card), bursts=bursts if here else None
    )
    if here:
        assert burst.pick_outcome is dm_debounce.PickOutcome.SELECTED
    answered, posted = await asyncio.wait_for(routing, 5)

    assert answered and len(posted) == 1, "the held burst answers once picked"
    assert await _bound(db_session_factory) == "beta", "the chat is pinned to the pick"
    assert [i.text for i in burst.unanswered] == ["hello", "and this"], "both wait for one turn"
    assert marks == [("hello", True)], "the held message shows 👀"
    assert burst.refused is False, "the click does not refuse its held burst"
    assert "You chose beta." in str(reply.value), "the card says what was chosen"


@pytest.mark.usefixtures("routed")
async def test_dm_pick_when_not_made_in_time_then_told_and_a_late_click_refused(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "alpha", "beta")
    monkeypatch.setattr(personal_chat, "PICK_SECONDS", 0.05)
    runtime = build_teams_runtime(db_session_factory)
    routing, _, _, _, posted_card = await _held(db_session_factory, runtime, make_inbound("hello"))
    answered, posted = await asyncio.wait_for(routing, 5)
    assert not answered, "nothing answers an unpicked burst"
    assert PICK_EXPIRED.split("\n", 1)[0] in str(_card(posted[1:])), "the person is told"

    reply = await _pick(
        runtime, monkeypatch, "alpha", pick_id=_pick_id(posted_card), until=int(time()) - 1
    )
    assert PICK_EXPIRED.split("\n", 1)[0] in str(reply.value)
    assert await _bound(db_session_factory) is None, "nothing pinned"


@pytest.mark.usefixtures("routed")
async def test_dm_pick_when_the_process_stops_meanwhile_then_holds_nothing_unsaid(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The app keeps a stopped burst for the next boot, so no expiry is said."""
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, _, _, _ = await _held(db_session_factory, runtime, make_inbound("hello"))
    burst.stop()
    answered, posted = await asyncio.wait_for(routing, 5)
    assert (answered, len(posted)) == (False, 1), "only the card was posted"


@pytest.mark.usefixtures("routed")
async def test_dm_pick_when_a_lock_names_another_agent_then_refused_and_the_hold_ends(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refusal on the card speaks for the burst, so it ends at once with no expiry."""
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, bursts, _, posted_card = await _held(
        db_session_factory, runtime, make_inbound("hello")
    )
    async with db_session_factory() as session, session.begin():
        await dm_store.add_rule(
            session,
            tenant_id=TENANT,
            subject="everyone",
            subject_id=None,
            agent_name="alpha",
            locked=True,
            set_by=None,
            now=_NOW,
            position=0,
        )
    reply = await _pick(runtime, monkeypatch, "beta", pick_id=_pick_id(posted_card), bursts=bursts)
    answered, posted = await asyncio.wait_for(routing, 5)

    assert DM_AGENT_REFUSED.split("\n", 1)[0] in str(reply.value), "the lock refuses another"
    assert burst.refused, "the click ends the card's held burst"
    assert (answered, len(posted)) == (False, 1), "only the card was posted: no expiry"
    assert await _bound(db_session_factory) is None, "nothing pinned"

    newer = bursts.open(CONVERSATION_ID, make_inbound("new request"))
    late_reply = await _pick(
        runtime, monkeypatch, "beta", pick_id=_pick_id(posted_card), bursts=bursts
    )
    assert late_reply.value == "Sorry, something went wrong. Please try again."
    assert not newer.refused and not newer.closed, "an old card cannot refuse a newer request"


@pytest.mark.usefixtures("routed")
async def test_second_card_click_cannot_refuse_an_answer_being_posted(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, bursts, _, posted_card = await _held(
        db_session_factory, runtime, make_inbound("hello")
    )
    card_id = _pick_id(posted_card)
    await _pick(runtime, monkeypatch, "beta", pick_id=card_id, bursts=bursts)
    assert (await routing)[0]
    posting, release = asyncio.Event(), asyncio.Event()

    async def answer(_group: list[TeamsInbound]) -> None:
        posting.set()
        await release.wait()

    async def mark(_item: TeamsInbound, _on: bool) -> None:
        pass

    draining = asyncio.create_task(burst.answer(0, mark, answer))
    await posting.wait()
    async with db_session_factory() as session, session.begin():
        await dm_store.add_rule(
            session,
            tenant_id=TENANT,
            subject="everyone",
            subject_id=None,
            agent_name="alpha",
            locked=True,
            set_by=None,
            now=_NOW,
            position=0,
        )
    await _pick(runtime, monkeypatch, "beta", pick_id=card_id, bursts=bursts)
    assert burst.phase is BurstPhase.ANSWERING and not burst.refused
    release.set()
    await draining
    assert burst.unanswered == [], "the posted group is recorded once"


@pytest.mark.usefixtures("routed")
@pytest.mark.parametrize(
    ("first", "second", "shown"),
    [("alpha", "beta", "You chose alpha."), ("beta", "alpha", "You chose beta.")],
)
async def test_only_the_first_teams_click_writes_its_binding(
    db_session_factory, monkeypatch, first, second, shown
):
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, bursts, _, posted = await _held(
        db_session_factory, runtime, make_inbound("hello")
    )
    card = _pick_id(posted)
    writing = asyncio.Event()
    engine = db_session_factory.kw["bind"].sync_engine

    def before_write(_conn, _cursor, statement, _params, _context, _many):
        if "INSERT INTO thread_agent_bindings" in statement:
            writing.set()

    with stopped_clock() as clock:
        async with asyncio.TaskGroup() as tasks:
            sql_event.listen(engine, "before_cursor_execute", before_write)
            try:
                async with db_session_factory.begin() as blocker:
                    await blocker.execute(text("LOCK TABLE thread_agent_bindings IN SHARE MODE"))
                    first_click = tasks.create_task(
                        _pick(runtime, monkeypatch, first, pick_id=card, bursts=bursts)
                    )
                    await clock.finish(writing.wait())
                    assert burst.picking and not routing.done()
                    other = await clock.finish(
                        _pick(runtime, monkeypatch, second, pick_id=card, bursts=bursts)
                    )
                    assert other.value == "Sorry, something went wrong. Please try again."
            finally:
                sql_event.remove(engine, "before_cursor_execute", before_write)
            response = await clock.finish(first_click)
            assert shown in str(response.value)
            assert (await clock.finish(routing))[0] is True
    assert await _bound(db_session_factory) == first


@pytest.mark.usefixtures("routed")
async def test_teams_refusal_during_drain_finishes_the_real_admission(
    db_session_factory, monkeypatch
):
    expected = "You can't have a private conversation with this agent here."
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    offered, reading = asyncio.Event(), asyncio.Event()

    class Sender(FakeSender):
        async def send(self, conversation_id, activity, *, service_url):
            result = await super().send(conversation_id, activity, service_url=service_url)
            offered.set()
            return result

    sender = Sender()
    app = TeamsApp(runtime=runtime, sender=sender, commands={}, bot_token=bot_token)
    inbound = make_inbound("held message")
    assert await app._admissions.claim(inbound, now=datetime.now(UTC))

    def before_read(_conn, _cursor, statement, _params, _context, _many):
        if "FROM dm_rules" in statement:
            reading.set()

    engine = db_session_factory.kw["bind"].sync_engine
    async with hang_limit("Teams refusal finishes held admission"), asyncio.TaskGroup() as tasks:
        holder = tasks.create_task(app._answer_burst(CONVERSATION_ID, TENANT, [inbound]))
        await offered.wait()
        card = _pick_id(sender.activities)
        async with db_session_factory() as session, session.begin():
            await dm_store.add_rule(
                session,
                tenant_id=TENANT,
                subject="everyone",
                subject_id=None,
                agent_name="alpha",
                locked=True,
                set_by=None,
                now=_NOW,
                position=0,
            )
        sql_event.listen(engine, "before_cursor_execute", before_read)
        try:
            async with db_session_factory.begin() as blocker:
                await blocker.execute(text("LOCK TABLE dm_rules IN ACCESS EXCLUSIVE MODE"))
                click = tasks.create_task(
                    _pick(runtime, monkeypatch, "beta", pick_id=card, bursts=app._dm_bursts)
                )
                await reading.wait()
                assert app.held_dm_pick(CONVERSATION_ID, card).picking
                app._dm_bursts.stop()
        finally:
            sql_event.remove(engine, "before_cursor_execute", before_read)
        response = await click
        assert expected in str(response.value)
        await holder
    assert not app._pending
    async with db_session_factory() as session:
        assert (
            await list_unhandled_teams_messages(
                session,
                tenant_id=TENANT,
                channel_id=admission_channel(inbound.conversation_id),
                message_ids=[inbound.activity_id],
                owner_key=app._admissions.owner_key,
            )
            == set()
        )
    reclaimed = await app._admissions.reclaim(now=datetime.now(UTC))
    assert reclaimed.replay == [] and reclaimed.stale == []
    assert len(sender.activities) == 1


@pytest.mark.usefixtures("routed")
async def test_late_teams_click_retires_still_held_picker_once(db_session_factory, monkeypatch):
    expected = "This choice expired."
    _agents(monkeypatch, "alpha", "beta")
    runtime = build_teams_runtime(db_session_factory)
    routing, burst, bursts, _, posted = await _held(
        db_session_factory, runtime, make_inbound("held")
    )
    response = await _pick(
        runtime, monkeypatch, "alpha", pick_id=_pick_id(posted), bursts=bursts, until=0
    )
    async with hang_limit("late press releases the held messages"):
        answered, posted = await routing
    assert expected in str(response.value)
    assert answered is False and len(posted) == 1
    assert burst.pick_outcome is dm_debounce.PickOutcome.EXPIRED
    assert await _bound(db_session_factory) is None


@pytest.mark.usefixtures("routed")
@pytest.mark.parametrize(
    ("holder_wakes_first", "cancelled"),
    [(False, False), (True, False), (True, True)],
    ids=["click-first", "holder-wakes-first", "cancelled-invoke"],
)
async def test_teams_claim_stays_owned_after_the_binding_commits(
    db_session_factory,
    monkeypatch,
    holder_wakes_first,
    cancelled,
):
    expected = "You chose beta."
    _agents(monkeypatch, "alpha", "beta")
    committed, release = asyncio.Event(), asyncio.Event()
    writer = None
    sender = FakeSender(fail_on={0})
    engine = db_session_factory.kw["bind"]

    def before_insert(_conn, _cursor, statement, _params, _context, _many):
        nonlocal writer
        if "INSERT INTO thread_agent_bindings" in statement:
            writer = asyncio.current_task()

    class HoldAfterCommit(AsyncSession):
        async def __aexit__(self, *exc):
            await super().__aexit__(*exc)
            if asyncio.current_task() is writer:
                committed.set()
                await release.wait()

    runtime = replace(
        build_teams_runtime(db_session_factory),
        sessionmaker=async_sessionmaker(engine, class_=HoldAfterCommit, expire_on_commit=False),
    )
    routing, burst, bursts, _, posted = await _held(
        db_session_factory, runtime, make_inbound("held")
    )
    sql_event.listen(engine.sync_engine, "before_cursor_execute", before_insert)
    try:
        with stopped_clock() as clock:
            async with asyncio.TaskGroup() as tasks:
                click = tasks.create_task(
                    _pick(
                        runtime,
                        monkeypatch,
                        "beta",
                        pick_id=_pick_id(posted),
                        bursts=bursts,
                        sender=sender,
                    )
                )
                try:
                    await clock.finish(committed.wait())
                    assert await _bound(db_session_factory) == "beta"
                    if holder_wakes_first:
                        burst.wake()
                        await clock.advance(dm_debounce.RECHECK_S)
                    assert burst.picking and not routing.done()
                    if cancelled:
                        click.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await clock.finish(click)
                finally:
                    release.set()
                if not cancelled:
                    response = await clock.finish(click)
                    assert expected in str(response.value)
                    assert sender.activities == []
                assert (await clock.finish(routing))[0] is True
                if cancelled:
                    edit, post = sender.activities
                    assert edit.id == "1700000000000"
                    assert post.id is None
                    assert expected in str(edit.attachments)
                    assert expected in str(post.attachments)
    finally:
        sql_event.remove(engine.sync_engine, "before_cursor_execute", before_insert)
