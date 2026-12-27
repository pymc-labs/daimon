"""`daimon sessions create` and `daimon run` for an agent that is not on Claude."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from daimon.adapters.cli.agent_chat import get_conversation
from daimon.adapters.cli.commands.sessions import sessions_create, sessions_get
from daimon.adapters.cli.run import chat
from daimon.adapters.cli.run.command import (
    _run_with_defaults,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_chat_turns import conversation_of
from daimon.core.errors import UserFacingError
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import make_account, make_tenant
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.adapters.cli.tests.chat_world import AGENT_ID, World, build_world
from packages.adapters.cli.tests.run.conftest import RuntimeFactory


@pytest.fixture
async def world(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    make_rt: RuntimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[World, CliRuntime, uuid.UUID, uuid.UUID]:
    return await build_world(db_session, db_session_factory, make_rt, monkeypatch)


async def _create(rt: Any, capsys: pytest.CaptureFixture[str], **flags: Any) -> dict[str, str]:
    await sessions_create(
        rt=rt,
        console=Console(),
        agent_flag=flags.get("agent"),
        environment_flag=flags.get("environment"),
        as_json=True,
    )
    return json.loads(capsys.readouterr().out)


async def test_a_conversation_is_created_and_run_unpaid_with_the_claude_run_output(
    world: Any, capsys: pytest.CaptureFixture[str], db_session_factory: Any
) -> None:
    state, rt, tenant_id, account_id = world
    created = await _create(rt, capsys)
    handle = created["session_id"]
    assert (created["agent"], created["environment"]) == ("helper", "default")
    conversation_id = conversation_of(handle)
    assert conversation_id is not None, "a chat handle, not a Managed Agents session"
    async with db_session_factory() as db:
        row = await conversations.get(db, tenant_id=tenant_id, conversation_id=conversation_id)
    assert row is not None
    assert (row.billing_exempt, row.platform, row.external_user_id, row.account_id) == (
        "cli-operator-run",
        "cli",
        "operator",
        account_id,
    ), "nobody pays, and the operator's own account runs it"
    assert row.personal_memory is False, "docs/isolation.md: the shared store alone"
    assert (state.admitted[0]["personless_account_id"], state.admitted[0]["billing_exempt"]) == (
        account_id,
        "cli-operator-run",
    )
    await sessions_get(rt=rt, console=Console(), session_id=handle, as_json=True)
    assert json.loads(capsys.readouterr().out)[0]["id"] == handle

    code = await chat.run_conversation(rt, conversation_id=conversation_id, user_message="hi")
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert code == 0
    assert [(ln["kind"], ln["status"], ln["session_id"]) for ln in lines] == [
        ("terminal", "end_turn", handle)
    ]
    assert state.admitted[-1]["billing_exempt"] == "cli-operator-run", "every turn is unpaid"


@pytest.mark.parametrize("outcome", ["error", "raise"])
async def test_a_failed_turn_exits_1_with_a_failed_terminal_line(
    world: Any, capsys: pytest.CaptureFixture[str], outcome: str
) -> None:
    state, rt, _, _ = world
    handle = (await _create(rt, capsys))["session_id"]
    state.outcome = outcome
    code = await chat.run_conversation(rt, conversation_id=conversation_of(handle) or uuid.uuid4(), user_message="hi")  # fmt: skip
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert code == 1
    assert [(ln["kind"], ln["status"]) for ln in lines] == [("terminal", "failed")], (
        "one failed terminal, whether the driver or the engine ended the turn"
    )


async def test_the_environment_flag_must_be_the_configured_one(
    world: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    _, rt, _, _ = world
    with pytest.raises(UserFacingError, match="Leave out --environment"):
        await _create(rt, capsys, environment="other")
    assert (await _create(rt, capsys, environment="default"))["environment"] == "default"


async def test_a_refused_agent_says_why_and_starts_nothing(
    world: Any, capsys: pytest.CaptureFixture[str], db_session_factory: Any
) -> None:
    state, rt, tenant_id, account_id = world
    state.deny = AdmissionDenied(reason="backend_unsupported", detail="its shell needs a person.")
    with pytest.raises(UserFacingError, match="cannot run here: its shell needs a person"):
        await _create(rt, capsys)
    state.deny = AdmissionDenied(reason="backend_unsupported", cause="certificate_unverified")
    with pytest.raises(UserFacingError, match="can't verify the certificate.*fix that certificate"):
        await _create(rt, capsys)
    async with db_session_factory() as db:
        assert (
            await conversations.list_owned(
                db, tenant_id=tenant_id, account_id=account_id, agent_id=AGENT_ID
            )
            == []
        )


async def test_a_conversation_of_another_tenant_or_account_is_refused(
    world: Any, db_session: AsyncSession, db_session_factory: Any
) -> None:
    _, rt, tenant_id, _ = world
    here = await get_tenant(db_session, tenant_id)
    assert here is not None
    foreign = await make_account(db_session, tenant=await make_tenant(db_session))
    colleague = await make_account(db_session, tenant=here)
    await db_session.commit()
    for owner in (foreign, colleague):  # another tenant's, and another account's here
        conversation_id = uuid.uuid4()
        async with db_session_factory.begin() as db:
            await conversations.create(
                db,
                conversation_id=conversation_id,
                tenant_id=owner.tenant_id,
                account_id=owner.id,
                external_user_id="ann",
                agent_id=AGENT_ID,
                agent_name="helper",
                platform="slack",
                channel_id="c",
                surface="agent_chat",
                personal_memory=False,
                billing_exempt=None,
                agent_revision="r",
                title=None,
                now=datetime.now(UTC),
            )
        with pytest.raises(UserFacingError, match="was not found"):
            await chat.run_conversation(rt, conversation_id=conversation_id, user_message="x")
        with pytest.raises(UserFacingError, match="was not found"):
            await get_conversation(rt, conversation_id)


async def test_ctrl_c_ends_the_turn_instead_of_leaving_it_running(
    world: Any, capsys: pytest.CaptureFixture[str], db_session_factory: Any
) -> None:
    state, rt, tenant_id, _ = world
    handle = (await _create(rt, capsys))["session_id"]
    conversation_id = conversation_of(handle) or uuid.uuid4()
    state.hold = True
    run = asyncio.create_task(
        chat.run_conversation(rt, conversation_id=conversation_id, user_message="hi")
    )
    while not state.requests:
        await asyncio.sleep(0.01)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert state.stopped.is_set(), "the turn was told to stop"
    async with db_session_factory() as db:
        row = await conversations.get(db, tenant_id=tenant_id, conversation_id=conversation_id)
    assert row is not None and (row.status, row.error) == ("idle", None)


async def test_run_dispatches_a_chat_handle_before_any_session_read(
    world: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.adapters.cli.run import command

    _, rt, _, _ = world
    handle = (await _create(rt, capsys))["session_id"]

    class Runtime:
        async def __aenter__(self) -> Any:
            return rt

        async def __aexit__(self, *_: object) -> None:
            return None

    monkeypatch.setattr(command, "build_runtime", lambda _settings: Runtime())
    assert await _run_with_defaults(cast(Any, rt.settings), handle, "hi") == 0
