"""Daimon's own tools for a self-hosted reply, end to end: the credential the harness gets
admits what a provider turn's does, through the real MCP server."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from daimon.core.authz import Surface
from daimon.core.provider_routine import run_provider_routine
from daimon.core.stores import selfhosted_catalog, workflow_runs
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon.core.stores.execution_grants import routine_execution, workflow_execution
from daimon.core.stores.routines import create_routine
from daimon.core.turn.admission import admit
from daimon.core.turn_hold import RequesterOrg
from daimon.core.turn_origin import turn_origin
from daimon.core.workflows import runs
from daimon.testing.workflows import _publish, make_settings  # pyright: ignore[reportPrivateUsage]
from mux.testing.fake_model_server import say
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .selfhosted_e2e import ASK, CHANNEL, E2E, PERSON, PLATFORM, PROMPT, THREAD, replying
from .selfhosted_e2e import selfhosted_e2e as start_kit
from .test_selfhosted_e2e_paths import fire_due_routines


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with start_kit(sm, tmp_path, monkeypatch) as kit:
        yield kit


@pytest.fixture
def fetched(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The pages Daimon opened, each read as `text of <url>`."""
    opened: list[str] = []

    async def page(url: str, **_: object) -> str:
        opened.append(url)
        return f"text of {url}"

    monkeypatch.setattr("daimon.adapters.mcp.tools.host_web_fetch.fetch_page", page)
    return opened


@asynccontextmanager
async def origin(e2e: E2E, *, attended: bool) -> AsyncIterator[TurnOriginRow]:
    """The turn's origin, as the chat adapter or the scheduler opens it around a turn."""
    async with e2e.sessionmaker() as db:
        setup = await selfhosted_catalog.get_setup(db, tenant_id=e2e.tenant_id)
    assert setup is not None
    async with turn_origin(
        e2e.sessionmaker, tenant_id=e2e.tenant_id, account_id=e2e.account_id,
        platform=PLATFORM, parent_channel_id=CHANNEL, thread_id=THREAD,
        responder_ma_agent_id=setup.agent_id, responder_name="e2e", role=Role.USER,
        sender_foreign=False, shared_channel=False, attended=attended,
    ) as row:  # fmt: skip
        yield row


def calling(e2e: E2E, row: TurnOriginRow | None, *calls: tuple[str, dict[str, Any]]) -> None:
    """pi calls Daimon's `calls` in turn, naming this origin, then answers."""
    tools = [
        {
            "tool": {
                "call_id": f"c{n}",
                "name": f"daimon-mcp__{name}",
                "arguments": {**arguments, **({"origin_context_id": str(row.id)} if row else {})},
            }
        }
        for n, (name, arguments) in enumerate(calls, 1)
    ]
    e2e.pi.script([PROMPT, ASK, *tools, *replying("Done")[2:]])
    e2e.gateway.script([say("Working")])


def results(e2e: E2E) -> list[tuple[bool, str]]:
    """Each Daimon call's answer as pi got it: whether it failed, and its text."""
    sent = [c for c in e2e.pi.records("command") if str(c.get("id", "")).startswith("dialog")]
    answers = [json.loads(command["value"]) for command in sent]
    return [(answer["is_error"], json.dumps(answer)) for answer in answers]


async def due_routine(e2e: E2E) -> uuid.UUID:
    async with e2e.sessionmaker.begin() as db:
        row = await create_routine(
            db, tenant_id=e2e.tenant_id, created_by_user_id=PERSON, agent_id=e2e.agent_id,
            agent_name="e2e", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="Digest",
            next_fire_at=datetime.now(UTC) - timedelta(minutes=1),
            destination_kind="channel", destination_id=CHANNEL,
        )  # fmt: skip
    return row.id


async def unattended(e2e: E2E, *, builtins: bool) -> None:
    """A routine's fire on the team's agent with nobody in the conversation; `builtins` is
    what its sandbox opt-in decided (`with_routine_sandbox`)."""
    admission = await admit(
        e2e.deps, event_role_ids=None,
                  origin="routine", attended=False, surface=Surface.ROUTINE,
        tenant_id=e2e.tenant_id, requester_org=RequesterOrg.HOST, platform=PLATFORM,
        external_user_id=PERSON, channel_id=CHANNEL, now=datetime.now(UTC),
    )  # fmt: skip
    routine_id = await due_routine(e2e)
    async with routine_execution(
        e2e.sessionmaker, e2e.tenant_id, routine_id, lifetime_s=60, started_private=False
    ):
        await run_provider_routine(
            e2e.deps, replace(admission, routine_sandbox_tools=builtins), routine_id=routine_id,
            tenant_id=e2e.tenant_id, platform=PLATFORM, owner=PERSON, prompt="Note it",
        )  # fmt: skip


async def test_a_selfhosted_reply_opens_a_page_through_daimon(e2e: E2E, fetched: list[str]) -> None:
    async with origin(e2e, attended=True) as row:
        calling(e2e, row, ("web_fetch", {"url": "https://example.com/a"}))
        reply = await e2e.reply("Read the page")

    assert reply.outcome.state.error is None
    [(failed, text)] = results(e2e)
    assert not failed and "text of https://example.com/a" in text, text
    assert fetched == ["https://example.com/a"]


@pytest.mark.parametrize("builtins", [True, False])
async def test_an_unattended_selfhosted_reply_reads_memory_as_its_builtins_rule_says(
    e2e: E2E, builtins: bool
) -> None:
    """A routine fire's memory is read-only on every provider (`at_fire_place`): it reads."""
    async with origin(e2e, attended=False) as row:
        calling(e2e, row, ("memory_view", {"path": "/"}))
        await unattended(e2e, builtins=builtins)

    [(failed, text)] = results(e2e)
    if builtins:
        assert not failed and "No memories" in text, text
    else:
        assert failed and "off when nobody is in the conversation" in text, text


async def test_a_selfhosted_routine_run_reports_its_own_problem(
    e2e: E2E, instant_routine_file_settle: None
) -> None:
    """Its credential names the fire, so tools only a run has work, as on every provider."""
    await due_routine(e2e)
    problem = {"category": "source_unavailable", "note": "x"}
    calling(e2e, None, ("call_tool", {"name": "report_routine_problem", "arguments": problem}))
    await fire_due_routines(e2e)

    [(failed, text)] = results(e2e)
    assert not failed and "routine_id" in text, text


async def test_a_persons_selfhosted_reply_writes_memory_as_a_claude_reply_does(e2e: E2E) -> None:
    """An attended reply may write the agent's memory on every provider."""
    async with origin(e2e, attended=True) as row:
        calling(e2e, row, ("memory_create", {"path": "/n.md", "content": "noted"}))
        await e2e.reply("Note it")

    [(failed, text)] = results(e2e)
    assert not failed, text


async def claim_first(sm: async_sessionmaker[AsyncSession], run_id: uuid.UUID) -> runs.Claimed:
    async with sm() as db:
        [step] = await workflow_runs.list_steps(db, run_id)
    claimed = await runs.claim(
        sm, step_id=step.id, owner="w1", lease=timedelta(minutes=5), now=datetime.now(UTC)
    )
    assert claimed is not None and claimed.step.lane
    return claimed


async def in_step(e2e: E2E, *calls: tuple[str, dict[str, Any]], **step: Any) -> None:
    """A workflow step listing no tools, with `step`'s fields, makes Daimon's `calls`."""
    sm = e2e.sessionmaker
    node: dict[str, Any] = {
        "kind": "agent",
        "agent": "e2e",
        "instructions": "Read",
        "tools": [],
        "next": "f",
    }
    spec: dict[str, Any] = {"schema": "daimon.workflow/v1", "name": "T", "start": "r"}
    spec["nodes"] = {"r": node | step, "f": {"kind": "finish"}}
    async with sm.begin() as db:
        flow = await _publish(db, e2e.tenant_id, e2e.account_id, spec, None)
    start = runs.Start(flow, run_as_account_id=e2e.account_id, triggered_by={"kind": "person"})
    run = await runs.start_run(
        sm, make_settings(), tenant_id=e2e.tenant_id, start=start, now=datetime.now(UTC)
    )
    assert isinstance(run, workflow_runs.RunRow), run
    claimed = await claim_first(sm, run.id)
    lane = claimed.step.lane
    assert lane is not None

    async with (
        workflow_execution(sm, e2e.tenant_id, run.id, lane=lane, lifetime_s=300),
        origin(e2e, attended=False) as row,
    ):
        calling(e2e, row, *calls)
        await e2e.reply("Read")


async def test_a_selfhosted_workflow_step_is_refused_a_tool_its_step_forbids(
    e2e: E2E, fetched: list[str]
) -> None:
    """The step lists no tools, so Daimon's server refuses it a page, as a provider step's."""
    await in_step(e2e, ("web_fetch", {"url": "https://example.com/a"}))

    [(failed, text)] = results(e2e)
    assert failed and "may only use its listed tools" in text, text
    assert fetched == []


@pytest.mark.parametrize("memory", ["personal", None])
async def test_a_selfhosted_workflow_step_reads_memory_as_a_claude_step_does(
    e2e: E2E, memory: str | None
) -> None:
    """A Claude step reads its memory, never writes it, with read built-ins or `memory:
    personal` (`agent_step.tools_of`); this step has no built-ins."""
    write = ("memory_create", {"path": "/n.md", "content": "noted"})
    await in_step(e2e, ("memory_view", {"path": "/"}), write, memory=memory)

    [(viewed, view), (wrote, _)] = results(e2e)
    assert wrote
    if memory:
        assert not viewed and "No memories" in view, view
    else:
        assert viewed and "may only use its listed tools" in view, view
