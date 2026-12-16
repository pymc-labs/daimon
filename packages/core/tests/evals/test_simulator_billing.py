"""The simulator's spend is recorded under the item's channel, at the deployment's markup."""

from __future__ import annotations

import uuid
from decimal import Decimal

import pytest
from daimon.core.auxiliary_calls import AuxiliaryCompletion
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID, item_channel, item_of_channel
from daimon.core.evals.world import simulator
from daimon.core.evals.world.simulator import ModelSimulator
from daimon.core.stores import tenant_ledger, usage_events
from mux.contracts.completions import CompletionUsage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def test_item_channel_when_read_back_then_it_names_the_item_and_stays_short() -> None:
    item = uuid.uuid4()
    channel = item_channel(item)
    assert item_of_channel(channel) == item, "the channel round-trips to its item"
    assert len(channel) == 37, "inside the 64 characters channel ids and environment names allow"
    assert item_of_channel("C123") is None, "another channel names no item"


async def test_simulator_when_it_answers_then_the_item_channel_pays_at_markup(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def reply(*args: object, **kwargs: object) -> AuxiliaryCompletion:
        usage = CompletionUsage(input_tokens=1000, output_tokens=100, cache_read_input_tokens=0)
        return AuxiliaryCompletion("{}", usage, False, "anthropic", "claude-haiku-4-5")

    monkeypatch.setattr(simulator, "auxiliary_complete", reply)
    spent: dict[str, Decimal] = {}
    for markup in ("1", "2"):
        item = uuid.uuid4()
        sim = ModelSimulator(
            object(),  # type: ignore[arg-type]
            db_session_factory,
            None,
            "none",
            Decimal(markup),
        )
        await sim._complete(item, "system", "prompt", 100, "none")  # pyright: ignore[reportPrivateUsage]
        rows = await usage_events.list_for_tenant(db_session, tenant_id=EVAL_TENANT_ID)
        assert item_channel(item) in {r.channel_id for r in rows}, "the usage row has the channel"
        spent[markup] = await tenant_ledger.get_channel_spend(
            db_session, tenant_id=EVAL_TENANT_ID, channel_id=item_channel(item), since=None,
            until=None,
        )  # fmt: skip
    assert spent["1"] > 0, "the item channel is debited"
    assert spent["2"] == spent["1"] * 2, "a markup of 2 doubles the debit"
