"""Who an agent's connection tools take as asking, for every kind of run (claims 1 and 2)."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.adapters.mcp.tools._live_asker import live_asker
from daimon.core.agent_chat_turns import agent_chat_scope
from daimon.core.artifact_pages.access import PageChange
from daimon.core.config import ArtifactPagesSettings
from daimon.core.connections.model import Person
from daimon.core.connections.requests import go_on
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_approval import revision_now
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import artifact_pages, web_chat
from daimon.core.stores.credential_requests import create_credential_request
from daimon.core.stores.domain import AccountRow, TurnOriginRow
from daimon.core.stores.lead_intake import routine_execution
from daimon.core.stores.routines import get_routine
from daimon.core.stores.session_settle_state import SessionProvenance, record_agent_chat_driver
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.turn_origins import delete_origin
from daimon.core.turn_hold import TurnHold
from daimon.testing.builders import revision_of
from daimon.testing.factories import make_platform_principal, make_routine, make_web_person
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_turns import AGENT, Turns, agent_turns


@pytest.fixture
async def turns(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Turns:
    return await agent_turns(committing_sessionmaker)


def _person(turns: Turns, who: AccountRow, user: str) -> Person:
    return Person(turns.tenant.id, who.id, "discord", user, turns.tenant.external_id)


@pytest.mark.parametrize("where", ["room", "private", "web", "after_approval"])
async def test_the_person_whose_turn_runs_is_the_asker(turns: Turns, where: str) -> None:
    """Claim 1. A turn that continues after a press is attended, with no message of its own."""
    more: dict[str, Any] = {
        "room": {"dm": False, "platform_message_id": "m1"},
        "private": {"platform_message_id": "m1"},
        "web": {"platform": "web", "parent_channel_id": "web", "thread_id": "w1"},
        "after_approval": {"dm": False},
    }[where]
    origin = await turns.turn(**more)

    asking = await live_asker(turns.runtime, turns.auth(confirmed_call_id=uuid.uuid4()))

    assert asking is not None and asking.origin == origin, where
    assert asking.turn.person == _person(turns, turns.ana, "u-ana"), "their chat account, always"
    assert asking.turn.asks, "and there to answer a card"
    assert (asking.turn.agent_id, asking.turn.conversation) == (AGENT, origin.thread_id), where


async def test_a_task_another_agent_hands_over_is_for_the_person_but_not_their_own(
    turns: Turns,
) -> None:
    await turns.turn(platform_message_id=None)
    asking = await live_asker(turns.runtime, turns.auth())
    assert asking is not None and asking.turn.person == _person(turns, turns.ana, "u-ana")
    assert not asking.turn.own, "so On does not count in it"


async def test_in_a_shared_hosted_session_each_turn_has_its_own_asker(turns: Turns) -> None:
    """Claim 1. The credential's account is the thread's, which nobody is; one asker's turn
    never leaves its access to the next one's."""
    thread = uuid.uuid4()

    async def asker(who: AccountRow) -> Person | None:
        auth = turns.auth(thread, requester_account_id=who.id, platform_user_id=None)
        asking = await live_asker(turns.runtime, auth)
        assert asking is not None, "the agent is still at work"
        assert asking.turn.common is (asking.origin is not None), (
            "nobody's own sign-in is used in a shared thread"
        )
        assert not asking.turn.asks, "nor can anybody say yes for the next person"
        return asking.turn.person

    first = await turns.turn(turns.ana, dm=False)
    assert await asker(turns.ana) == _person(turns, turns.ana, "u-ana"), "Ana asks"
    async with turns.runtime.session_factory.begin() as session:
        await delete_origin(session, origin_id=first.id)
    await turns.turn(turns.ben, dm=False)
    assert await asker(turns.ben) == _person(turns, turns.ben, "u-ben"), "now Ben asks"
    assert await asker(turns.ana) is None, "an earlier asker has no turn left"


@pytest.mark.parametrize(
    ("page", "room"),
    [
        ("workspace", "open"),
        ("public", "outsiders"),
        ("unreadable", "outsiders"),
        ("gone", None),
    ],
)
async def test_a_page_s_question_runs_for_its_viewer_in_the_page_s_own_room(
    turns: Turns, page: str, room: str | None
) -> None:
    """Claim 9. Its text is the page's, so nobody there can say yes, and what it answers with
    everyone who can open the page may read. Without its page it is an ordinary chat. A public
    page whose link's key was lost still has readers from outside."""
    async with turns.runtime.session_factory.begin() as session:
        ids = {"tenant_id": turns.tenant.id, "agent_id": AGENT}
        artifact = await artifact_pages.publish(
            session, account_id=turns.ben.id, is_admin=False, slug="report", title="Report",
            html="<p>r</p>", change=PageChange(access="workspace" if room == "open" else "public"),
            origin=None, new_link=False, now=datetime.now(UTC), limits=ArtifactPagesSettings(),
            **ids,
        )  # fmt: skip
        thread = await web_chat.create_thread(
            session, person_id=(await make_web_person(session, account=turns.ana)).id,
            agent_name="Analyst", title="Ask", **ids,
            artifact_id=None if page == "gone" else artifact.id,
        )  # fmt: skip
        if page == "unreadable":
            await session.execute(text("UPDATE artifacts SET link_secret = 'lost'"))
    await turns.turn(
        platform="web", parent_channel_id="web", thread_id=f"web:{thread.id}",
        platform_channel_id=None, human_invocation=page == "gone",
    )  # fmt: skip

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None and asking.turn.person == _person(turns, turns.ana, "u-ana")
    turn = asking.turn
    assert (turn.page, turn.common, turn.asked) == (room, room is not None, True)
    assert turn.asks is turn.own is (room is None), "the viewer did not write it"


async def test_a_person_with_two_logins_of_one_app_is_nobody(turns: Turns) -> None:
    """Which of them asks cannot be told, so nothing of either is used, and the turn goes on."""
    async with turns.runtime.session_factory.begin() as session:
        await make_platform_principal(
            session, platform="discord", external_id="u-ana-2", tenant=turns.tenant,
            account=turns.ana,
        )  # fmt: skip
    await turns.turn()
    asking = await live_asker(turns.runtime, turns.auth())
    assert asking is not None and asking.turn.person is None


@pytest.mark.parametrize("what", ["replaced", "two_turns"])
async def test_a_session_with_no_one_turn_has_no_asker(turns: Turns, what: str) -> None:
    """Claim 1. A replaced session's turn is another session's; two live turns are a guess."""
    await turns.turn(chat_session_id="grant-2" if what == "replaced" else "grant-1")
    if what == "two_turns":
        await turns.turn()

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None and asking.turn.person is None, "nobody can be named"
    assert asking.turn.agent_id == AGENT, "the agent is still known"


@pytest.mark.parametrize(
    ("fields", "known", "asked"),
    [
        ({"attended": False}, True, False),
        ({"helper_of": uuid.uuid4(), "helper_key": "helper-1"}, True, True),
        ({"sender_foreign": True}, False, True),
    ],
    ids=["nobody_attends", "helper", "outsider"],
)
async def test_a_turn_in_which_nobody_can_say_yes(
    turns: Turns, fields: dict[str, Any], known: bool, asked: bool
) -> None:
    """Claim 2. A helper works for its person, who is not in its conversation. Somebody from
    outside is nobody here, but asks."""
    if "helper_of" in fields:
        fields = fields | {"helper_of": (await turns.turn(chat_session_id="grant-0")).id}
    await turns.turn(**fields)

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None
    turn = asking.turn
    assert turn.person == (_person(turns, turns.ana, "u-ana") if known else None)
    assert (turn.asked, turn.asks, turn.own, turn.conversation) == (asked, False, False, "")
    assert turn.agent_id == AGENT, "the agent is still known"


@pytest.mark.parametrize(
    "fields",
    [
        {"routine_id": uuid.uuid4(), "execution_id": uuid.uuid4()},
        {"chat_session_id": None},
        {"chat_session_id": "chat-1", "is_chat_execution": True, "token_kind": "agent"},
        {"eval_item_id": uuid.uuid4()},
        {"hold": TurnHold(platform="discord", channel_id="D1", client=False)},
    ],
    ids=["routine", "watch_or_timer", "agent_chat", "eval", "held"],
)
async def test_a_run_of_the_agent_alone_has_no_asker(turns: Turns, fields: dict[str, Any]) -> None:
    """Claim 2, also where its owner's own turn runs in the same account at that moment. A
    member who asks before outsiders is known; a routine that is gone has no owner."""
    await turns.turn()

    asking = await live_asker(turns.runtime, turns.auth(**fields))

    assert asking is not None and not asking.turn.asks, "nobody asks here"
    known = _person(turns, turns.ana, "u-ana") if "hold" in fields else None
    assert asking.turn.person == known
    assert asking.turn.agent_id == AGENT, "the agent is still known"


async def test_a_workflow_step_that_does_not_run_is_no_agent_at_work(turns: Turns) -> None:
    """Claim 2. A running step is covered in `test_step_connections.py`."""
    await turns.turn()
    ended = turns.auth(workflow_run_id=uuid.uuid4(), execution_id=uuid.uuid4())

    assert await live_asker(turns.runtime, ended) is None, "so it reaches no connection"


async def test_a_routine_runs_for_its_owner(turns: Turns) -> None:
    sessions, tenant = turns.runtime.session_factory, turns.tenant
    async with sessions.begin() as session:
        made = await make_routine(session, tenant=tenant, created_by_user_id="u-ben")
        await session.execute(
            text("UPDATE routines SET destination_kind = 'channel', destination_id = 'C1'")
        )
    async with sessions() as session:
        row = await get_routine(session, made.id, tenant_id=tenant.id)
        assert row is not None
        began = await revision_now(session, row)

    async with routine_execution(
        sessions, tenant.id, made.id, lifetime_s=60, revision=revision_of(began)
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        auth = turns.auth(routine_id=made.id, execution_id=grant[1])
        asking = await live_asker(turns.runtime, auth)

    assert asking is not None and not asking.turn.asked, "nobody asks"
    assert asking.turn.person == _person(turns, turns.ben, "u-ben"), "not the credential's account"
    assert asking.turn.task == ("routine", str(made.id)), "whose standing yes counts"


@pytest.mark.parametrize("signed_in", [True, False], ids=["signed_in", "agent_key"])
@pytest.mark.parametrize("room", [None, "C1"], ids=["own", "channel_key"])
@pytest.mark.parametrize("provider", ["claude", "hosted"])
async def test_an_agent_chat_runs_for_whose_coding_tool_began_it(
    turns: Turns, provider: str, room: str | None, signed_in: bool
) -> None:
    chat = uuid.uuid4()
    async with turns.runtime.session_factory.begin() as session:
        if provider == "claude":
            await record_agent_chat_driver(
                session, managed_session_id="sesn_1", signed_in=signed_in, send=True,
                new_session=True, provenance=SessionProvenance("chat-1", room, turns.ana.id),
            )  # fmt: skip
        else:
            await conversations.create(
                session, conversation_id=chat, tenant_id=turns.tenant.id,
                account_id=turns.ana.id, external_user_id="u-ana", agent_id=AGENT,
                agent_name="Analyst", platform="discord", channel_id=room or f"ch:{chat}",
                surface="hub", personal_memory=False, billing_exempt=None, agent_revision="1",
                title=None, now=datetime.now(UTC),
            )  # fmt: skip
            sender = conversations.Sender(
                platform="discord", external_user_id="u-ana", surface="hub",
                signed_in_person=signed_in,
            )  # fmt: skip
            await session.execute(
                text("UPDATE agent_chat_conversation SET sender = CAST(:sender AS jsonb)"),
                {"sender": sender.model_dump_json()},
            )
    if provider == "hosted":
        await turns.turn(thread_id=agent_chat_scope(chat), attended=False, chat_session_id="chat-1")

    auth = turns.auth(chat_session_id="chat-1", is_chat_execution=True, token_kind="agent")
    asking = await live_asker(turns.runtime, auth)

    assert asking is not None and not asking.turn.asked, "no card can reach them there"
    assert asking.turn.person == _person(turns, turns.ana, "u-ana")
    assert (asking.turn.place.room_id, asking.turn.channel) == (room, None), "no channel yes"
    bens = await live_asker(turns.runtime, replace(auth, account_id=turns.ben.id))
    assert bens is not None and bens.turn.person is None, "a chat is of one person"


async def _begin(session: AsyncSession, origin: TurnOriginRow) -> None:
    """The one continuation is what `origin` runs."""
    await session.execute(
        text(
            "UPDATE task_continuations SET status = 'claimed', lease_owner = :owner,"
            " started_at = now(), lease_expires_at = now() + interval '1 hour'"
        ),
        {"owner": origin.id.hex},
    )


@pytest.mark.parametrize(
    ("presser", "agent", "own", "asks"),
    [
        ("ana", AGENT, True, True),
        ("ana", AGENT, False, False),
        ("ben", AGENT, True, False),
        ("ana", "agent_other", True, False),
    ],
    ids=["her_message", "handed_over", "someone_else_s_press", "another_agent_s_card"],
)
async def test_the_turn_after_a_request_card_is_the_presser_s_own(
    turns: Turns, presser: str, agent: str, own: bool, asks: bool
) -> None:
    """Her press on a card that her own message brought about counts as her message does."""
    origin = await turns.turn(dm=False, human_invocation=False, platform_message_id=None)
    who, now = getattr(turns, presser), datetime.now(UTC)
    async with turns.runtime.session_factory.begin() as session:
        form = await create_credential_request(
            session, token="t", kind="connect", tenant_id=turns.tenant.id,
            agent_id=turns.agent_id, account_id=who.id, target="Tracker", mcp_server_url=None,
            requester_platform_user_id=f"u-{presser}", channel_id="C1",
            expires_at=now + timedelta(minutes=10), idempotency_key=uuid.uuid4(),
            target_ma_agent_id=agent, target_name="Analyst", requested_work="file the bug",
            platform="discord", parent_channel_id="C1", origin_thread_id="T1", own_turn=own,
        )  # fmt: skip
        await go_on(session, form, now)
        await _begin(session, origin)

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None and asking.turn.own is asks
    assert asking.turn.person == _person(turns, turns.ana, "u-ana")


@pytest.mark.parametrize(
    ("key", "who", "agent", "own", "keeps"),
    [
        (uuid.uuid4(), "ben", AGENT, True, True),
        (uuid.uuid5(uuid.uuid4(), "expires"), "ben", AGENT, True, False),
        (uuid.uuid4(), "ana", AGENT, True, False),
        (uuid.uuid4(), "ben", "agent_other", True, False),
        (uuid.uuid4(), "ben", AGENT, False, False),
    ],
    ids=["theirs", "a_machine_s_notice", "someone_else_s", "another_agent_s", "handed_over"],
)
async def test_a_timer_keeps_the_yes_of_the_turn_it_was_set_in(
    turns: Turns, key: uuid.UUID, who: str, agent: str, own: bool, keeps: bool
) -> None:
    """The timer runs in a thread of its own; its turn has the id of the claim that began it."""
    origin = await turns.turn(turns.ben, dm=False, attended=False)
    async with turns.runtime.session_factory.begin() as session:
        await record_continuation(
            session, tenant_id=turns.tenant.id, platform="discord", parent_channel_id="C1",
            thread_id="ch:1", requester_account_id=getattr(turns, who).id,
            requester_external_user_id="u-ben", target_ma_agent_id=agent, target_name="Analyst",
            reason="timer", idempotency_key=key, requested_work="look at the inbox", own_turn=own,
        )  # fmt: skip
        await _begin(session, origin)

    asking = await live_asker(turns.runtime, turns.auth(turns.ben.id))

    assert asking is not None and not asking.turn.asks, "nobody asks"
    assert asking.turn.person == _person(turns, turns.ben, "u-ben")
    assert bool(asking.turn.conversation) is keeps, "only where they set it themselves"


@pytest.mark.parametrize(
    "fields",
    [
        {"agent_id": uuid.uuid4()},
        {"token_kind": "operator"},
        {"chat_agent_id": None},
        {"chat_agent_id": uuid.uuid4()},
    ],
    ids=["coding_key", "operator", "no_agent", "another_workspace_s_agent"],
)
async def test_a_caller_that_is_no_agent_at_work_is_nobody(
    turns: Turns, fields: dict[str, Any]
) -> None:
    """Claim 2. A shared Claude thread's sessions carry no credential of ours at all."""
    await turns.turn()

    assert await live_asker(turns.runtime, turns.auth(**fields)) is None, "not an agent's turn"
