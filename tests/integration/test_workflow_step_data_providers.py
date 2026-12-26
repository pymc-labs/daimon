"""A workflow's agent step on OpenAI or Gemini uses the company data server as one on Claude
does: the same decision, told by the step's own live turn."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.adapters.mcp.server import create_mcp_app
from daimon.adapters.scheduler.workflows import ProviderLaneTurn, WorkflowEngine, run_once
from daimon.core import provider_routine
from daimon.core.caller_proof import (
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_STEP_AUTHOR,
    REFUSE_STEP_GUESTS,
    REFUSE_STEP_REPEAT,
    REFUSE_UNVERIFIED_STEP_PLACE,
)
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import McpIdentitySettings
from daimon.core.lead_intake_execution import current_routine_fire
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    GEMINI_PINNED_MCP_LABEL,
    NO_CONFIRMATION_LABEL,
    OPENAI_TEMPLATE_MCP_LABEL,
    TEMPLATE_TURN_LABELS,
    bind_execution_session,
    internal_token_label,
    mint_agent_mcp_token,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores.domain import Role
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.turn.template_mcp import current_workflow_step
from daimon.core.turn_origin import current_execution_origin_id, turn_origin
from mux.contracts.config import BackendConfig
from mux.profiles.gemini import INLINE_REUSE
from mux.profiles.openai import PERSISTENT_WORKSPACE
from sqlalchemy import text as sql

from .test_signed_read import AGENT, GENERAL, World, relay
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world
from .test_workflow_step_data import (
    _ARGS,
    _MAY_BE_MADE,
    _NO_WRITE,
    _OK,
    _RUN,
    _SCOPE,
    Flow,
    _a_space_guest_reads_room,
    _cannot_read_room,
    _change_room,
    _drop,
    _flow,
    _step_ends,
)

HOSTED = {
    "openai": (PERSISTENT_WORKSPACE, "gpt-6-luna", OPENAI_TEMPLATE_MCP_LABEL),
    "gemini": (INLINE_REUSE, "gemini-3.8-flash", NO_CONFIRMATION_LABEL),
}
_NOT_IT = (False, REFUSE_UNVERIFIED_STEP_PLACE)
each_provider = pytest.mark.parametrize("on", list(HOSTED))


async def set_backend(world: World, on: str) -> None:
    profile, model, _ = HOSTED[on]
    async with world.sessions.begin() as db:
        await set_channel_backend(
            db,
            channel_ref(world.room.tenant_id, "discord", GENERAL),
            BackendConfig(backend=profile.provider, profile=profile.profile_id, model=model),
        )


@asynccontextmanager
async def provider_turn(
    world: World,
    thread_id: str,
    *,
    label: str,
    read_only: bool = True,
    mint: dict[str, Any] | None = None,
    **origin: Any,
) -> AsyncIterator[None]:
    """One provider turn as the turn runner opens it: its origin, and its own credential."""
    tenant_id, account_id = world.room.tenant_id, world.admission.account_id
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT)
    secret = world.deps.settings.mcp.jwt_secret.get_secret_value().encode()
    place = {
        "tenant_id": tenant_id,
        "account_id": account_id,
        "platform": "discord",
        "parent_channel_id": GENERAL,
        "thread_id": thread_id,
        "responder_ma_agent_id": AGENT,
        "responder_name": "reader",
        "role": Role.USER,
        "sender_foreign": False,
        "shared_channel": False,
        "attended": False,
    }
    before = world.shared_auth
    async with turn_origin(world.sessions, **(place | origin)) as row:
        running = current_execution_origin_id.set(row.id)
        now = datetime.now(UTC)
        async with world.sessions.begin() as db:
            token = await mint_agent_mcp_token(
                db,
                **{
                    "account_id": account_id,
                    "tenant_id": tenant_id,
                    "agent_id": agent_id,
                    "label": label,
                    "secret": secret,
                    "now": now,
                    "ttl_days": 600 / 86400,
                    "chat_execution": True,
                    "surface": "provider_turn",
                    "workflow_execution": current_workflow_step(),
                    "routine_fire": current_routine_fire(),
                    "template_turn": label in TEMPLATE_TURN_LABELS,
                }
                | (mint or {}),
            )
        token = await bind_execution_session(
            world.sessions,
            token=token,
            secret=secret,
            scope=resource_scope(tenant_id=str(tenant_id), account_id=str(account_id)),
            agent_id=agent_id,
            now=now,
            memory_read_only=read_only,
        )
        current_execution_origin_id.reset(running)
        world.shared_auth = {"token": token}
        try:
            yield
        finally:
            world.shared_auth = before


def provider_runs(
    world: World,
    on: str,
    calls: Callable[[], Awaitable[None]],
    *,
    mounted: bool = True,
    **turn: Any,
) -> AsyncMock:
    """`calls` runs inside each turn, which the provider's own session and stream would drive."""

    async def run(*_: Any, thread_id: str, **__: Any) -> Any:
        async with provider_turn(world, thread_id, label=HOSTED[on][2], **turn):
            await calls()
        return SimpleNamespace(state=TurnState(content=[TextBlock("text", "Done.")]), outputs=None)

    session = SimpleNamespace(
        session_ref=None, ma_session_id="provider_session", hosted_receiver_mounted=mounted
    )
    sent = AsyncMock(side_effect=run)
    world.monkeypatch.setattr(provider_routine, "bind_session", AsyncMock(return_value=session))
    world.monkeypatch.setattr(provider_routine, "run_prepared_turn", sent)
    world.monkeypatch.setattr(provider_routine, "turn_output_runtime", lambda *_, **__: None)
    world.monkeypatch.setenv(DEFAULT_KEY_ENV[HOSTED[on][0].provider], "test")
    return sent


async def _hosted_flow(
    world: World, on: str, calls: Callable[[Flow], Awaitable[None]], **step: Any
) -> Flow:
    async def admit(*_: Any, **__: Any) -> Any:
        return replace(world.admission, memory_read_only=True)

    provider_runs(world, on, lambda: calls(flow))
    lane = ProviderLaneTurn(SimpleNamespace(sessionmaker=world.sessions), admit=admit)
    if on == "openai":  # Its shell is always there, so a step needs its built-ins approved.
        step = {"builtins": "all"} | step
    flow = await _flow(world, provider=lane, **step)
    await set_backend(world, on)
    return flow


@each_provider
@pytest.mark.parametrize("mode", ["live", "test"])
async def test_a_step_reads_and_makes_only_its_scoped_write(
    world: World, on: str, mode: Literal["live", "test"]
) -> None:
    got: dict[str, Any] = {}

    async def calls(flow: Flow) -> None:
        world.wire.replies.append(relay._json_reply(world.catalogue))
        _, body = await world.at_relay(relay.LIST, token=world.shared_auth["token"])
        got["listed"] = [t["name"] for t in json.loads(body)["result"]["tools"]]
        got["read"] = await flow.call()
        got["scoped"] = await flow.call("move_item", _ARGS)
        got["outside"] = await flow.call("move_item", _ARGS | {"board": "other"})

    flow = await _hosted_flow(world, on, calls, writes_to=[_SCOPE])
    await flow.start(mode=mode)

    live = mode == "live"
    assert got["read"] == _OK, f"it reads: {got}"
    assert got["listed"] == (["read", "move_item"] if live else ["read"])
    assert got["scoped"] == (_OK if live else _NO_WRITE), f"only a live run changes: {got}"
    assert got["outside"] == _NO_WRITE, f"arguments outside the scope: {got}"
    if live:
        assert flow.sent == [("read", _RUN), ("move_item", _RUN)], "both are signed as the run"
    assert not world.wire.failures, "the data server accepts the signatures"
    assert await flow.step_status() == "succeeded"


async def _moved(flow: Flow) -> None:
    await set_backend(flow.world, "openai")


async def _agent_not_listed(flow: Flow) -> None:
    """An operator takes the agent off the server's list, and the app starts again."""
    world, identity = flow.world, flow.world.settings.mcp_identity
    doors = [door.model_copy(update={"agents": ("other",)}) for door in identity.doors]
    changed = McpIdentitySettings(servers=doors, signing_key=identity.signing_key)
    world.app = create_mcp_app(
        settings=world.settings.model_copy(update={"mcp_identity": changed}),
        sessionmaker=world.sessions,
        anthropic=world.deps.anthropic,
    )


@pytest.mark.parametrize(
    ("change", "read", "write"),
    [
        (_a_space_guest_reads_room, _OK, (False, REFUSE_STEP_GUESTS)),
        (_step_ends, _NOT_IT, _NOT_IT),
        (_moved, _NOT_IT, _NOT_IT),
        (_agent_not_listed, *[(False, REFUSE_NO_ELIGIBLE_SPACE)] * 2),
    ],
)
async def test_a_running_step_loses_what_it_may_no_longer_do(
    world: World,
    change: Callable[[Flow], Awaitable[None]],
    read: tuple[bool, str],
    write: tuple[bool, str],
) -> None:
    got: list[tuple[bool, str]] = []

    async def calls(flow: Flow) -> None:
        await change(flow)
        got.extend([await flow.call(), await flow.call("move_item", _ARGS)])

    flow = await _hosted_flow(world, "gemini", calls, writes_to=[_SCOPE])
    await flow.start()

    assert got == [read, write]


async def test_a_step_reads_only_what_its_author_may_read_too(world: World) -> None:
    got: list[tuple[bool, str]] = []

    async def calls(flow: Flow) -> None:
        got.append(await flow.call())

    flow = await _hosted_flow(world, "gemini", calls, author="")  # who is no member here
    await flow.start()

    assert got == [(False, REFUSE_STEP_AUTHOR)] and flow.sent == []


#: What each other turn differs in from the step's own, all else being its own.
_OTHERS: dict[str, dict[str, Any]] = {
    "a chat": {"attended": True, "mint": {"workflow_execution": None}},
    "a person's turn": {"attended": True},
    "a routine": {"mint": {"workflow_execution": None, "routine_fire": (uuid4(), uuid4())}},
    "a helper": {"helper_of": uuid4()},
    "another lane": {"thread_id": "channel:workflow:other"},
    "writable memory": {"read_only": False},
    "another provider": {"label": OPENAI_TEMPLATE_MCP_LABEL},
    "a pinned deployment": {"label": GEMINI_PINNED_MCP_LABEL},
    "an action step": {"label": internal_token_label(uuid4()), "mint": {"action_step": True}},
}


async def test_nothing_but_the_steps_own_turn_is_the_step(world: World) -> None:
    got: dict[str, list[bool]] = {}

    async def calls(flow: Flow) -> None:
        async with world.sessions() as db:
            lane = await db.scalar(sql("SELECT thread_id FROM turn_origins"))
        own = {"thread_id": lane, "label": NO_CONFIRMATION_LABEL}
        for name, other in {"itself": {}, **_OTHERS}.items():
            async with provider_turn(world, **(own | other)):
                sent = [await flow.call(), await flow.call("move_item", _ARGS | {"title": name})]
            got[name] = [went for went, _ in sent]

    flow = await _hosted_flow(world, "gemini", calls, writes_to=[_SCOPE])
    await flow.start()

    assert got == {"itself": [True, True]} | dict.fromkeys(_OTHERS, [False, False])


async def test_a_change_the_provider_sends_again_leaves_once(world: World) -> None:
    """A provider may repeat a call by itself when the connection drops."""
    got: list[tuple[bool, str]] = []

    async def calls(flow: Flow) -> None:
        got.append(await flow.call("move_item", _ARGS, reply=_drop, rpc_id=1))
        for rpc_id in (1, 2):
            got.append(await flow.call("move_item", _ARGS, rpc_id=rpc_id))

    flow = await _hosted_flow(world, "gemini", calls, writes_to=[_SCOPE])
    await flow.start()

    assert got == [(True, _MAY_BE_MADE), *[(False, REFUSE_STEP_REPEAT)] * 2]


async def test_an_answer_is_withheld_when_access_ends_while_it_is_on_its_way(
    world: World,
) -> None:
    got: list[tuple[bool, str]] = []

    async def calls(flow: Flow) -> None:
        raw = world.room.raw

        async def answer_late(_request: Any) -> Any:
            await _cannot_read_room(flow)
            return relay._json_reply(relay.RESULT)

        got.append(await flow.call("move_item", _ARGS, reply=answer_late))
        await _change_room(flow, raw)
        got.append(await flow.call(reply=answer_late))

    flow = await _hosted_flow(world, "gemini", calls, writes_to=[_SCOPE])
    await flow.start()

    assert got[0] == (True, _MAY_BE_MADE), "a change that left is never called undone"
    assert got[1][0] and "28" not in got[1][1], f"a read's answer is withheld: {got}"


@pytest.mark.parametrize("changed", [True, False], ids=["changed", "changed nothing"])
async def test_a_step_whose_worker_is_lost_runs_again_only_if_it_changed_nothing(
    world: World, changed: bool
) -> None:
    """The lost worker's turn goes on for a while. It is never the next attempt."""
    got: list[tuple[bool, str]] = []
    turns: list[dict[str, str]] = []

    async def calls(flow: Flow) -> None:
        turns.append(world.shared_auth)
        if len(turns) > 1:
            for world.shared_auth in turns:
                got.append(await flow.call("move_item", _ARGS))
            return
        if changed:
            assert await flow.call("move_item", _ARGS) == _OK
        other = WorkflowEngine(
            world.sessions, flow.engine.settings, flow.engine.executors, owner="w2"
        )
        for _ in range(3):
            async with world.sessions.begin() as db:
                await db.execute(
                    sql(
                        "UPDATE workflow_steps SET ready_at = now() - interval '1 second',"
                        " lease_expires_at = now() - interval '1 second'"
                        " WHERE status IN ('ready', 'running')"
                    )
                )
            await run_once(other)

    flow = await _hosted_flow(world, "gemini", calls, writes_to=[_SCOPE])
    await flow.start()

    assert len(turns) == (1 if changed else 2)
    assert got == ([] if changed else [_NOT_IT, _OK]), "only the second attempt's own turn"
    assert await flow.step_status() == ("unknown" if changed else "succeeded")


async def test_a_step_that_names_company_data_does_not_start_without_it(world: World) -> None:
    flow = await _hosted_flow(world, "gemini", AsyncMock(), tools=["tools/read"])
    sent = provider_runs(world, "gemini", AsyncMock(), mounted=False)
    await flow.start()

    assert await flow.step_status() == "ready", "it is tried again later"
    sent.assert_not_awaited()
