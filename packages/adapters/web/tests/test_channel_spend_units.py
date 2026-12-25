"""Channels and Credits show the same billed dollars for one channel and window."""

from __future__ import annotations

from pathlib import Path

from daimon.core.stores import tenant_ledger
from daimon.core.tenant_balance import debit_amount
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import WebClientFactory
from .test_credits_routes import Rig, _settings, _spend  # pyright: ignore[reportPrivateUsage]


async def test_channels_and_credits_agree_on_billed_spend_for_one_channel(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A $5 call at markup 2 is $10 everywhere, and the budget bar counts the same $10."""
    rig = Rig(db_session_factory, tmp_path, web_client)
    async with rig.open(settings=_settings("2")) as (client, ws, _):
        await _spend(db_session_factory, ws.tenant_id, user="u1", n=1, channel="c1")
        async with db_session_factory.begin() as db:
            await tenant_ledger.insert_entry(
                db,
                tenant_id=ws.tenant_id,
                delta_usd=-debit_amount(5.0, markup=_settings("2").billing.markup),
                reason="turn_debit",
                idempotency_key="t:1",
                channel_id="c1",
            )
        credits = (await client.get("/api/credits/spend?by=channel&period=30d")).json()
        listed = (await client.get("/api/channels")).json()["channels"]
        settings = (await client.get("/api/channels/c1/settings")).json()["spend"]

    billed = next(c["usd"] for c in credits if c["id"] == "discord:c1")
    row = next(c for c in listed if c["id"] == "c1")["spend"]
    assert billed == 10.0, "Credits bills cost times markup"
    assert (row["month_usd"], row["last_30_days_usd"]) == (billed, billed), "the directory row"
    for rows in (settings["by_day"], settings["by_agent"], settings["by_person"]):
        assert sum(r["usd"] for r in rows) == billed, "each breakdown of the channel page"


async def test_channel_spend_marks_what_holds_an_estimate(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    rig = Rig(db_session_factory, tmp_path, web_client)
    async with rig.open(settings=_settings("2")) as (client, ws, _):
        await _spend(db_session_factory, ws.tenant_id, user="u1", n=1, channel="c1")
        await _spend(db_session_factory, ws.tenant_id, user="u2", agent="ag_b", n=2, channel="c2")
        async with db_session_factory.begin() as db:
            await db.execute(
                text("update usage_events set estimated = true where event_id = 'evt-1'")
            )
        listed = (await client.get("/api/channels")).json()["channels"]
        marked = (await client.get("/api/channels/c1/settings")).json()["spend"]
        exact = (await client.get("/api/channels/c2/settings")).json()["spend"]

    row = next(c for c in listed if c["id"] == "c1")["spend"]
    other = next(c for c in listed if c["id"] == "c2")["spend"]
    assert (row["month_estimated"], row["last_30_days_estimated"]) == (True, True)
    assert (other["month_estimated"], other["last_30_days_estimated"]) == (False, False)
    for key in ("by_day", "by_agent", "by_person"):
        assert all(r["estimated"] for r in marked[key]), key
        assert not any(r["estimated"] for r in exact[key]), key
