"""Self-hosted replies end to end: Daimon's host, the harness on pi, and the gateway."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing, suppress
from pathlib import Path
from typing import Any

import pytest
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.stores.access_policy import set_selfhosted_models
from daimon.core.turn import steering
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.steering import Attached
from daimon_harness import relay
from mux.testing.fake_model_server import Usage, say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .selfhosted_e2e import ASK, E2E, MARKUP, PERSON, PROMPT, cost, replying, selfhosted_e2e


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as kit:
        yield kit


async def test_a_reply_reaches_the_conversation(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello there"))
    e2e.gateway.script([say("Hello there", usage=Usage(input_tokens=100, output_tokens=20))])

    reply = await e2e.reply("Say hello")

    assert reply.outcome.state.error is None
    assert "Hello there" in reply.text
    prompts = [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "prompt"]
    assert len(prompts) == 1 and prompts[0].endswith("Say hello")
    assert len(e2e.gateway.requests) == 1


async def test_usage_is_settled_once_at_the_listed_price_with_the_markup(e2e: E2E) -> None:
    e2e.pi.script(replying("Done"))
    e2e.gateway.script([say("Done", usage=Usage(input_tokens=1000, output_tokens=200))])

    await e2e.reply("Work")

    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(1000, 200) * MARKUP


async def test_a_stopped_request_without_a_gateway_record_is_charged_its_estimate(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])

    await e2e.reply("Work")
    await e2e.late_usage()

    [debit] = await e2e.ledger()
    assert debit.reason == "turn_debit" and debit.delta_usd < 0
    assert await e2e.estimated()


async def test_the_gateway_record_of_a_stopped_request_is_billed_exactly_once(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(relay, "LOOKUP_DELAYS_S", (0.0,))
    e2e.pi.script(replying("Partly", stream=True))
    cut = Usage(input_tokens=1000, output_tokens=200, id="gen-cut")
    e2e.gateway.script([say("Partly", usage=cut, shape="cut_short")])
    e2e.gateway.generations["gen-cut"] = {
        "native_tokens_prompt": 1000,
        "native_tokens_completion": 200,
        "total_cost": 0.004,
    }

    await e2e.reply("Work")
    await e2e.late_usage()

    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(1000, 200) * MARKUP
    assert not await e2e.estimated()


@pytest.mark.parametrize("answer", ["approved", "denied"])
async def test_a_call_that_needs_approval_waits_for_the_person(
    e2e: E2E, answer: ConfirmationAnswer
) -> None:
    call = {"call_id": "c1", "name": "write", "arguments": {"path": "a.txt", "content": "x"}}
    e2e.pi.script([PROMPT, ASK, {"tool": call}, *replying("Done")[2:]])
    e2e.gateway.script([say("Writing")])
    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return answer

    reply = await e2e.reply("Write a file", confirm=confirm)

    assert len(asked) == 1, "the call waited for one decision"
    assert bool(list(e2e.home.rglob("work/a.txt"))) is (answer == "approved")
    assert reply.outcome.state.error is None


def steered(e2e: E2E) -> list[str]:
    return [sent["message"] for sent in e2e.pi.records("command") if sent["type"] == "steer"]


@pytest.mark.parametrize("with_file", [False, True])
async def test_a_message_sent_while_a_reply_runs_reaches_the_loop_once(
    e2e: E2E, with_file: bool
) -> None:
    e2e.pi.script([PROMPT, ASK, {"expect": "steer"}, *replying("Both")[2:]])
    e2e.gateway.script([say("Working")])
    notes = WorkspaceFile("notes.txt", 5, kept(b"notes"), "text/plain")

    async def load() -> Attached:
        return Attached("Also this", files=(notes,))

    running = asyncio.create_task(e2e.reply("Start"))
    await e2e.gateway.wait_for_requests(1, timeout_s=60)
    files = load if with_file else None
    assert await steering.offer(e2e.steering, PERSON, "Also this", "m2", files)
    assert not await steering.offer(e2e.steering, PERSON, "Also this", "m2")
    reply = await running

    assert reply.outcome.state.error is None
    [message] = steered(e2e)
    assert "Also this" in message
    assert bool(list(e2e.home.rglob("notes.txt"))) is with_file


async def test_a_file_goes_in_and_an_output_file_comes_back(e2e: E2E) -> None:
    report = {"path": "outputs/report.txt", "content": "totals"}
    e2e.pi.script(
        [PROMPT, ASK, {"tool": {"call_id": "c1", "name": "write", "arguments": report}}]
        + replying("Saved")[2:]
    )
    e2e.gateway.script([say("Writing")])
    data = WorkspaceFile("data.csv", 4, kept(b"a,b\n"), "text/csv")

    async def approve(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        return "approved"

    reply = await e2e.reply("Total this", confirm=approve, files=(data,))

    assert [path.read_bytes() for path in e2e.home.rglob("data.csv")] == [b"a,b\n"]
    assert reply.outcome.outputs is not None
    [output] = await reply.outcome.outputs.list_outputs()
    assert await reply.outcome.outputs.read_output(output.id) == b"totals"


async def test_a_model_outside_the_allowlist_is_refused_before_any_request(e2e: E2E) -> None:
    e2e.pi.script(replying("Never"))
    async with e2e.sessionmaker.begin() as db:
        await set_selfhosted_models(db, tenant_id=e2e.tenant_id, patterns=("openrouter/other",))

    with pytest.raises(AdmissionDenied) as refused:
        await e2e.reply("Work")

    assert refused.value.cause == "model_unavailable"
    assert e2e.gateway.requests == [] and e2e.pi.records("command") == []
    assert await e2e.ledger() == []


def journaled(e2e: E2E, kind: str) -> list[dict[str, Any]]:
    """The events of `kind` the harness has journaled in its sessions."""
    bodies: list[str] = []
    for path in e2e.home.rglob("sessions/*/journal.sqlite3"):
        with (
            closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db,
            suppress(
                sqlite3.OperationalError  # its tables are not made yet
            ),
        ):
            bodies += [body for (body,) in db.execute("SELECT body FROM events")]
    return [event for body in bodies if (event := json.loads(body))["type"] == kind]


async def test_a_harness_restart_mid_reply_resumes_from_the_journal_billing_once(e2e: E2E) -> None:
    e2e.pi.script([PROMPT, ASK, {"expect": "steer"}])
    e2e.gateway.script([say("Working", usage=Usage(input_tokens=1000, output_tokens=200))])

    running = asyncio.create_task(e2e.reply("Work"))
    async with asyncio.timeout(60):
        while not journaled(e2e, "usage"):
            await asyncio.sleep(0.2)
    await e2e.start_harness()
    reply = await running

    assert reply.outcome.state.error is None
    assert len(e2e.gateway.requests) == 1
    assert [c["type"] for c in e2e.pi.records("command")].count("prompt") == 1
    [debit] = await e2e.ledger()
    assert -debit.delta_usd == cost(1000, 200) * MARKUP
