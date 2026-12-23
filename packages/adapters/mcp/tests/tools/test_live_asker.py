"""Who an agent's connection tools take as asking, for every kind of run (claims 1 and 2)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from daimon.adapters.mcp.tools._live_asker import live_asker
from daimon.core.connections.model import Person
from daimon.core.stores.domain import AccountRow
from daimon.core.stores.turn_origins import delete_origin
from daimon.core.turn_hold import TurnHold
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
    assert (asking.turn.agent_id, asking.turn.conversation) == (AGENT, origin.thread_id), where


async def test_in_a_shared_hosted_session_each_turn_has_its_own_asker(turns: Turns) -> None:
    """Claim 1. The credential's account is the thread's, which nobody is; one asker's turn
    never leaves its access to the next one's."""
    thread = uuid.uuid4()

    async def asker(who: AccountRow) -> Person | None:
        auth = turns.auth(thread, requester_account_id=who.id, platform_user_id=None)
        asking = await live_asker(turns.runtime, auth)
        assert asking is not None, "the agent is still at work"
        return asking.turn.person

    first = await turns.turn(turns.ana, dm=False)
    assert await asker(turns.ana) == _person(turns, turns.ana, "u-ana"), "Ana asks"
    async with turns.runtime.session_factory.begin() as session:
        await delete_origin(session, origin_id=first.id)
    await turns.turn(turns.ben, dm=False)
    assert await asker(turns.ben) == _person(turns, turns.ben, "u-ben"), "now Ben asks"
    assert await asker(turns.ana) is None, "an earlier asker has no turn left"


@pytest.mark.parametrize("what", ["replaced", "two_turns"])
async def test_a_session_with_no_one_turn_has_no_asker(turns: Turns, what: str) -> None:
    """Claim 1. A replaced session's turn is another session's; two live turns are a guess."""
    await turns.turn(chat_session_id="grant-2" if what == "replaced" else "grant-1")
    if what == "two_turns":
        await turns.turn()

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None and asking.turn.person is None, "nobody can be named"
    assert asking.turn.agent_id == AGENT, "the agent keeps what was given to it"


@pytest.mark.parametrize(
    "fields",
    [
        {"attended": False},
        {"helper_of": uuid.uuid4(), "helper_key": "helper-1"},
        {"sender_foreign": True},
    ],
    ids=["nobody_attends", "helper", "outsider"],
)
async def test_a_turn_nobody_asks_in_has_no_asker(turns: Turns, fields: dict[str, Any]) -> None:
    """Claim 2. A helper's turn carries its person's account and still names nobody."""
    if "helper_of" in fields:
        fields = fields | {"helper_of": (await turns.turn(chat_session_id="grant-0")).id}
    await turns.turn(**fields)

    asking = await live_asker(turns.runtime, turns.auth())

    assert asking is not None and asking.turn.person is None, "nobody asks here"
    assert asking.turn.agent_id == AGENT, "the agent is still known"


@pytest.mark.parametrize(
    "fields",
    [
        {"routine_id": uuid.uuid4(), "execution_id": uuid.uuid4()},
        {"chat_session_id": None},
        {"chat_session_id": "chat-1", "is_chat_execution": True, "token_kind": "agent"},
        {"workflow_run_id": uuid.uuid4(), "execution_id": uuid.uuid4()},
        {"eval_item_id": uuid.uuid4()},
        {"hold": TurnHold(platform="discord", channel_id="D1", client=False)},
    ],
    ids=["routine", "watch_or_timer", "agent_chat", "workflow", "eval", "held"],
)
async def test_a_run_of_the_agent_alone_has_no_asker(turns: Turns, fields: dict[str, Any]) -> None:
    """Claim 2, also where its owner's own turn runs in the same account at that moment."""
    await turns.turn()

    asking = await live_asker(turns.runtime, turns.auth(**fields))

    assert asking is not None and asking.turn.person is None, "nobody asks here"
    assert asking.turn.agent_id == AGENT, "the agent is still known"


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
