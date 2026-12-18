"""Self-hosted replies end to end: Daimon's host, the harness on pi, and the gateway."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon_harness import relay
from mux.testing.fake_model_server import Usage, say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .selfhosted_e2e import ASK, E2E, MARKUP, PROMPT, cost, replying, selfhosted_e2e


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
