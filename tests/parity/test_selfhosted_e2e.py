"""Self-hosted replies end to end: Daimon's host, the harness on pi, and the gateway."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from mux.testing.fake_model_server import Usage, say
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .selfhosted_e2e import E2E, MARKUP, cost, replying, selfhosted_e2e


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
