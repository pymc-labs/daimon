"""A routine that posts in a Discord room reads company data on OpenAI and Gemini as it does on
Claude: the same decision, told by the fire's own live turn."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from typing import Any, cast
from uuid import uuid4

import pytest
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    REFUSE_WRITE_NEEDS_PERSON,
)
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.mcp_auth import NO_CONFIRMATION_LABEL, OPENAI_TEMPLATE_MCP_LABEL
from daimon.core.provider_routine import routine_scope_thread, run_provider_routine
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import update_routine
from daimon_door import UnattendedCaller
from sqlalchemy import text as sql

from packages.core.tests.test_door_room import MEMBER, NONVIEWER, VR, Overwrite, _channel

from .test_room_routine_reads import _PERSONAL, _ROOM_SPACE, _finished, _routine, _start, _tick
from .test_signed_read import ASKER, GENERAL, World, _set_spaces, relay
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world
from .test_workflow_step_data import _OK, Flow
from .test_workflow_step_data_providers import (
    each_provider,
    provider_runs,
    provider_turn,
    set_backend,
)

Calls = Callable[[Flow, RoutineRow], Awaitable[None]]


async def _fire(
    world: World, on: str, calls: Calls, *, kind: str = "channel", **turn: Any
) -> str | None:
    """The result of one fire on the scheduler's own path. `calls` runs inside its turn."""
    routine = await _routine(world, kind=kind)
    flow = Flow(world, routine.id, cast(Any, None))
    provider_runs(world, on, lambda: calls(flow, routine), **turn)
    await set_backend(world, on)
    await _tick(world, hosted_run=run_provider_routine)
    return (await _finished(world, routine)).delivery_payload


async def _listed(world: World) -> list[str]:
    _, body = await world.at_relay(relay.LIST, token=world.shared_auth["token"])
    return [tool["name"] for tool in json.loads(body)["result"]["tools"]]


@each_provider
@pytest.mark.parametrize("room", ["channel", "thread", "narrow"])
async def test_a_room_routine_reads_and_changes_nothing(world: World, on: str, room: str) -> None:
    got: dict[str, Any] = {}

    async def calls(flow: Flow, _routine: RoutineRow) -> None:
        world.wire.replies.append(relay._json_reply(world.catalogue))
        got["listed"] = await _listed(world)
        for tool in ("read", "move_item", _PERSONAL):
            got[tool] = await flow.call(tool)
        got["sent"] = flow.sent

    await _start(world, writes=("move_item",))
    narrow = room == "narrow"
    if narrow:
        await _set_spaces(world.room, _ROOM_SPACE, channel_rules={GENERAL: {"readers": "inside"}})
    mint = {"mint": {"seal_ids": {GENERAL}}} if narrow else {}
    result = await _fire(world, on, calls, kind="thread" if room == "thread" else "channel", **mint)

    assert result == "Done."
    assert got == {
        "listed": ["read"],
        "read": _OK,
        "move_item": (False, REFUSE_WRITE_NEEDS_PERSON),
        _PERSONAL: (False, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE),
        "sent": [("read", UnattendedCaller("routine", None))],
    }
    assert not world.wire.failures, "the data server accepts the signature"


async def _edited(world: World, routine: RoutineRow) -> None:
    async with world.sessions.begin() as db:
        assert await update_routine(
            db,
            routine.id,
            tenant_id=routine.tenant_id,
            edited_by=ASKER,
            trigger_message="New question",
        )


async def _ended(world: World, _routine: RoutineRow) -> None:
    async with world.sessions.begin() as db:
        await db.execute(sql("DELETE FROM lead_intake_executions"))


async def _a_guest_reads_the_room(world: World, _routine: RoutineRow) -> None:
    general = next(channel for channel in world.room.raw.channels if channel.id == GENERAL)
    overwrites = (*general.overwrites, Overwrite(MEMBER, NONVIEWER, VR, 0))
    world.discord.load(_channel(world.room.raw, GENERAL, overwrites=overwrites))


async def _moved(world: World, _routine: RoutineRow) -> None:
    await set_backend(world, "openai")


@pytest.mark.parametrize(
    ("change", "says"),
    [
        (_edited, REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        (_ended, REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        (_moved, REFUSE_UNVERIFIED_ROUTINE_DESTINATION),
        (_a_guest_reads_the_room, REFUSE_NO_ELIGIBLE_SPACE),
    ],
)
async def test_a_running_routine_stops_reading_when_it_no_longer_may(
    world: World, change: Callable[[World, RoutineRow], Awaitable[None]], says: str
) -> None:
    got: list[tuple[bool, str]] = []

    async def calls(flow: Flow, routine: RoutineRow) -> None:
        await change(world, routine)
        got.append(await flow.call())

    await _start(world)
    await _fire(world, "gemini", calls)

    assert got == [(False, says)]


async def test_nothing_but_the_fires_own_turn_is_the_routine(world: World) -> None:
    got: dict[str, bool] = {}
    others: dict[str, dict[str, Any]] = {
        "itself": {},
        "a chat": {"attended": True, "mint": {"routine_fire": None}},
        "a person's turn": {"attended": True},
        "a step": {
            "mint": {
                "routine_fire": None,
                "workflow_execution": WorkflowExecution(uuid4(), uuid4()),
            }
        },
        "another routine": {"mint": {"routine_fire": (uuid4(), uuid4())}},
        "another scope": {"thread_id": routine_scope_thread(uuid4())},
        "a helper": {"helper_of": uuid4()},
        "writable memory": {"read_only": False},
        "another provider": {"label": OPENAI_TEMPLATE_MCP_LABEL},
    }

    async def calls(flow: Flow, routine: RoutineRow) -> None:
        own = {"thread_id": routine_scope_thread(routine.id), "label": NO_CONFIRMATION_LABEL}
        others["another fire"] = {"mint": {"routine_fire": (routine.id, uuid4())}}
        for name, other in others.items():
            async with provider_turn(world, **(own | other)):
                got[name], _ = await flow.call()

    await _start(world)
    await _fire(world, "gemini", calls)

    assert got == dict.fromkeys(others, False) | {"itself": True}


async def test_a_routine_that_posts_to_a_dm_is_offered_nothing(world: World) -> None:
    got: list[Any] = []

    async def calls(flow: Flow, _routine: RoutineRow) -> None:
        async with provider_turn(world, thread_id="dm:owner", label=NO_CONFIRMATION_LABEL):
            got.extend([await _listed(world), await flow.call()])

    await _start(world)
    await _fire(world, "gemini", calls)

    assert got == [[], (False, REFUSE_NO_ELIGIBLE_SPACE)]


async def test_a_turn_an_older_fire_left_is_not_the_new_fire(world: World) -> None:
    got: list[tuple[bool, str]] = []
    turns: list[dict[str, str]] = []

    async def calls(flow: Flow, routine: RoutineRow) -> None:
        turns.append(world.shared_auth)
        if len(turns) > 1:
            for world.shared_auth in turns:
                got.append(await flow.call())
            return
        # The worker is lost, but its turn goes on: another one takes the next fire.
        async with world.sessions.begin() as db:
            await db.execute(sql("UPDATE routines SET next_fire_at = now()"))
        await _tick(world, hosted_run=run_provider_routine)

    await _start(world)
    await _fire(world, "gemini", calls)

    assert got == [(False, REFUSE_NO_ELIGIBLE_SPACE), _OK]
