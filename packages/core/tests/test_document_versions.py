"""Which delivered file is a new version of which, and the record that keeps them."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.delivery_records import SweepDeliveries
from daimon.core.document_versions import (
    FOLD_MAX_BYTES,
    DeliveredCopy,
    delivered_document_key,
    document_key,
    fold_target,
)
from daimon.core.output_delivery import DeliverableFile
from daimon.core.stores import delivered_files as store
from daimon.core.stores.delivered_files import NewDelivery
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

NOW = datetime(2026, 11, 30, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("acme-sow.pdf", "acme-sow-v2.pdf"),
        ("acme_sow_v1.pdf", "Acme SOW v1.3.pdf"),
        ("acme-sow.pdf", "acme-sow version 4.pdf"),
        ("acme-sow.pdf", "acme-sow-rev3.pdf"),
        ("acme-sow.pdf", "acme-sow_r2.pdf"),
        ("acme-sow.pdf", "acme-sow-draft.pdf"),
        ("acme-sow.pdf", "acme-sow-draft2.pdf"),
        ("acme-sow.pdf", "acme-sow-final.pdf"),
        ("acme-sow.pdf", "acme-sow-updated.pdf"),
        ("acme-sow.pdf", "acme-sow-revised.pdf"),
        ("acme-sow.pdf", "acme-sow (1).pdf"),
        ("acme-sow.pdf", "acme-sow-draft-v2-final.pdf"),
        ("acme.sow.pdf", "ACME  SOW__v2.PDF"),
    ],
)
def test_a_version_mark_at_the_end_names_the_same_document(first: str, second: str) -> None:
    assert document_key(first) == document_key(second) == "acme-sow.pdf"


@pytest.mark.parametrize(
    ("first", "second", "why"),
    [
        ("board-pack-2026-11-16.pdf", "board-pack-2026-11-30.pdf", "a date is never dropped"),
        ("acme-new-proposal.pdf", "acme-proposal.pdf", "a word inside the name is kept"),
        ("acme-draft-terms.pdf", "acme-terms.pdf", "a mark inside the name is kept"),
        ("acme-sow.pdf", "acme-sow.docx", "the extension is part of the document"),
        ("acme-sow-clean.pdf", "acme-sow-redline.pdf", "clean is not a version mark"),
        ("acme-sow-copy.pdf", "acme-sow.pdf", "copy is not a version mark"),
        ("acme-sow-latest.pdf", "acme-sow.pdf", "latest is not a version mark"),
        ("acme-sow-fixed.pdf", "acme-sow.pdf", "fixed is not a version mark"),
    ],
)
def test_names_that_differ_beyond_a_mark_stay_two_documents(
    first: str, second: str, why: str
) -> None:
    assert document_key(first) != document_key(second), why


@pytest.mark.parametrize(
    "name",
    ["report.pdf", "report-v2.pdf", "summary-final.pdf", "chart.png", "data-results.csv",
     "slides-deck-v3.pptx", "budget.xlsx", "v2.pdf", "untitled (1).docx"],
)  # fmt: skip
def test_a_generic_name_is_no_document(name: str) -> None:
    assert document_key(name) is None, f"{name} is shared by unrelated files"


def test_the_given_name_keeps_a_mark_the_shown_name_hides() -> None:
    assert delivered_document_key("acme sow (1).pdf", "acme_sow_1_.pdf") == "acme-sow.pdf"
    assert delivered_document_key("acme-sow-v2", "acme-sow-v2.pdf") == "acme-sow.pdf", (
        "a name without an extension takes the one people see"
    )


def _copy(
    *,
    batch: uuid.UUID | None = None,
    key: str | None = "acme-sow.pdf",
    message_id: str | None = "100",
    size: int = 1000,
    age: timedelta = timedelta(hours=1),
    superseded: bool = False,
) -> DeliveredCopy:
    return DeliveredCopy(
        id=uuid.uuid4(),
        delivery_batch=batch or uuid.uuid4(),
        document_key=key,
        message_id=message_id,
        attachment_id="9" if message_id else None,
        size_bytes=size,
        delivered_at=NOW - age,
        superseded_at=NOW if superseded else None,
    )


def test_the_one_current_copy_from_an_earlier_delivery_is_replaced() -> None:
    old = _copy()
    new = _copy(message_id="200", age=timedelta(0))
    assert fold_target(new, [old, new], now=NOW) == old


@pytest.mark.parametrize(
    ("old", "why"),
    [
        (_copy(age=timedelta(days=15)), "a copy older than 14 days is a new issue"),
        (_copy(size=FOLD_MAX_BYTES + 1), "the button could not hand a larger file back"),
        (_copy(message_id="200"), "the copy on the same message stays"),
        (_copy(message_id=None), "a copy with no message cannot be found"),
        (_copy(superseded=True), "a replaced copy is not current"),
    ],
)
def test_a_copy_the_rules_exclude_is_never_replaced(old: DeliveredCopy, why: str) -> None:
    new = _copy(message_id="200", age=timedelta(0))
    assert fold_target(new, [old], now=NOW) is None, why


def test_two_copies_from_one_turn_stay_and_a_later_one_replaces_neither() -> None:
    batch = uuid.uuid4()
    first = _copy(batch=batch)
    second = _copy(batch=batch, message_id="101")
    assert fold_target(second, [first], now=NOW) is None, "one turn's two copies both stay"
    later = _copy(message_id="200", age=timedelta(0))
    assert fold_target(later, [first, second], now=NOW) is None, "two candidates: neither"


def test_a_generic_name_replaces_nothing() -> None:
    old = _copy(key=None)
    assert fold_target(_copy(key=None, message_id="200"), [old], now=NOW) is None


def _new(
    tenant_id: uuid.UUID,
    *,
    filename: str = "acme-sow-v2.pdf",
    key: str | None = "acme-sow.pdf",
    channel_id: str = "123",
    batch: uuid.UUID | None = None,
    at: datetime = NOW,
    requester_id: str | None = "7",
) -> NewDelivery:
    return NewDelivery(
        tenant_id=tenant_id,
        platform="discord",
        channel_id=channel_id,
        session_id="sesn_1",
        delivery_batch=batch or uuid.uuid4(),
        filename=filename,
        document_key=key,
        content_type="application/pdf",
        size_bytes=2048,
        delivered_at=at,
        message_id="100",
        attachment_id="9",
        requester_id=requester_id,
    )


async def test_versions_count_per_document_and_conversation(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    first = await store.record_delivery(db_session, _new(tenant.id))
    second = await store.record_delivery(db_session, _new(tenant.id))
    elsewhere = await store.record_delivery(db_session, _new(tenant.id, channel_id="456"))
    generic = await store.record_delivery(db_session, _new(tenant.id, key=None))
    assert [first.version_no, second.version_no] == [1, 2]
    assert elsewhere.version_no == 1, "another conversation counts its own versions"
    assert generic.version_no == 1, "a file with no document is its own first version"

    current = await store.current_copies(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="123",
        document_key="acme-sow.pdf",
        since=NOW - timedelta(days=14),
    )
    assert {row.id for row in current} == {first.id, second.id}
    await store.keep_content(db_session, tenant_id=tenant.id, row_id=first.id, content=b"pdf")
    await store.mark_superseded(
        db_session, tenant_id=tenant.id, row_id=first.id, by=second.id, at=NOW
    )
    current = await store.current_copies(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        channel_id="123",
        document_key="acme-sow.pdf",
        since=NOW - timedelta(days=14),
    )
    assert [row.id for row in current] == [second.id], "a replaced copy is not current"
    kept = await store.stored_version(db_session, tenant_id=tenant.id, row_id=first.id)
    assert kept is not None and kept.content == b"pdf" and kept.version_no == 1

    counts = await store.delivery_counts(db_session, tenant_id=tenant.id, platform="discord")
    by_channel = {count.channel_id: count for count in counts}
    assert (by_channel["123"].files, by_channel["123"].bytes, by_channel["123"].folded) == (
        3,
        3 * 2048,
        1,
    )
    assert by_channel["123"].requester_id == "7"


async def test_pruning_keeps_every_copy_that_holds_bytes(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    old = NOW - timedelta(days=200)
    plain = await store.record_delivery(db_session, _new(tenant.id, at=old))
    held = await store.record_delivery(db_session, _new(tenant.id, at=old))
    recent = await store.record_delivery(db_session, _new(tenant.id))
    await store.keep_content(db_session, tenant_id=tenant.id, row_id=held.id, content=b"pdf")

    removed = await store.prune_deliveries(
        db_session, tenant_id=tenant.id, older_than=NOW - timedelta(days=90), limit=500
    )

    assert removed == 1
    assert await store.get_delivery(db_session, tenant_id=tenant.id, row_id=plain.id) is None
    for row in (held, recent):
        assert await store.get_delivery(db_session, tenant_id=tenant.id, row_id=row.id)


async def test_one_conversation_lock_holds_the_next_writer_until_released(
    db_committing_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_id = uuid.uuid4()
    held, released, other_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
    order: list[str] = []

    async def first() -> None:
        async with store.conversation_lock(
            sessions, tenant_id=tenant_id, platform="discord", channel_id="123"
        ):
            held.set()
            await released.wait()
            order.append("first")

    async def second() -> None:
        await held.wait()
        async with store.conversation_lock(
            sessions, tenant_id=tenant_id, platform="discord", channel_id="123"
        ):
            order.append("second")

    async def other_conversation() -> None:
        await held.wait()
        async with store.conversation_lock(
            sessions, tenant_id=tenant_id, platform="discord", channel_id="456"
        ):
            order.append("other")
        other_done.set()

    async def waiting_writers() -> int:
        async with sessions() as session:
            found = await session.scalar(
                text("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
            )
        return int(found or 0)

    tasks = [asyncio.create_task(job()) for job in (first, second, other_conversation)]
    await asyncio.wait_for(other_done.wait(), 5)
    for _ in range(500):  # the second writer reaches the lock and waits on it
        if await waiting_writers():
            break
        await asyncio.sleep(0.01)
    assert await waiting_writers() == 1, "the same conversation's writer waits"
    released.set()
    await asyncio.gather(*tasks)
    assert order == ["other", "first", "second"], "only the same conversation waits"


async def test_slack_and_teams_record_a_sweep_once_it_is_over(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session, platform="slack")
    deliveries = SweepDeliveries(
        sessions, tenant_id=tenant.id, platform="slack", channel_id="C1:1.0", session_id="s"
    )
    pdf = DeliverableFile("file_1", "acme-sow-v2.pdf", "application/pdf", 3, b"pdf")
    deliveries.landed(pdf, "acme-sow-v2.pdf", attachment_id="F1")
    async with sessions() as session:
        assert not await store.delivery_counts(session, tenant_id=tenant.id, platform="slack")

    await deliveries.record()

    async with sessions() as session:
        [count] = await store.delivery_counts(session, tenant_id=tenant.id, platform="slack")
    assert (count.channel_id, count.files, count.bytes, count.folded) == ("C1:1.0", 1, 3, 0)

    broken = SweepDeliveries(
        sessions, tenant_id=uuid.uuid4(), platform="slack", channel_id="C1:1.0", session_id="s"
    )
    broken.landed(pdf, "acme-sow-v2.pdf")
    await broken.record()  # an unknown tenant fails the write; the delivery stands
