"""One permission for one file: who it serves, how long, how many edits, and how it ends."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from daimon.core._models import FileGrant, FileGrantAttempt
from daimon.core.privacy import collect_purge_preview, held_lines
from daimon.core.purge import purge_account
from daimon.core.stores import file_grants as grants
from daimon.core.stores.company_data_changes import set_switch
from daimon.core.stores.file_grants import Attempt, Conversation, Permission
from daimon.core.stores.mux_state import database_clock
from daimon.testing.factories import make_account
from daimon_door import FileFacts
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

FACTS = FileFacts("1AbC", "document", "Q4 plan", True)
EDIT = {"tool": "doc_edit", "file": "1AbC"}
APP = {"setup": "setup-1", "generation": 3}


async def _place(db: AsyncSession, origin: grants.Origin) -> Conversation:
    account = await make_account(db)
    return Conversation(
        account.tenant_id, account.id, "900", "dm:77", uuid.UUID(int=7), "records", origin
    )


async def _ask(db: AsyncSession, where: Conversation, **change: Any) -> uuid.UUID | None:
    given = {
        "tool": "doc_edit",
        "workspace_id": "19",
        "channel_id": "77",
        "asked_by": "bot-1",
        "wait": timedelta(minutes=10),
    }
    return await grants.ask(db, where, FACTS, **(given | change))


async def _pressed(db: AsyncSession, where: Conversation) -> Permission:
    asked = await _ask(db, where)
    assert asked is not None
    allowed = await grants.allow(
        db, asked, account_id=where.account_id, asked_by="bot-1", opened_by="900"
    )
    assert allowed is not None
    return allowed


async def _late(db: AsyncSession, column: str, by: timedelta) -> None:
    """Move one time of every row back; nothing here waits."""
    model = FileGrantAttempt if column == "started_at" else FileGrant
    moved = getattr(model, column) - by
    await db.execute(update(model).values({column: moved}))


async def test_a_press_allows_one_tool_on_one_file_for_thirty_minutes(
    db_session: AsyncSession,
) -> None:
    where = await _place(db_session, "chat")
    asked = await _ask(db_session, where)
    assert await grants.usable(db_session, where, **EDIT) == "none", "a question allows nothing"
    assert await _ask(db_session, where) is None, "one question at a time"
    assert asked is not None
    who = {"account_id": where.account_id, "opened_by": "900"}
    assert await grants.allow(db_session, asked, asked_by="bot-2", **who) is None
    assert (
        await grants.allow(
            db_session, asked, account_id=where.account_id, asked_by="bot-1", opened_by="901"
        )
        is None
    )
    allowed = await grants.allow(db_session, asked, asked_by="bot-1", **who)
    now = await database_clock(db_session)
    assert allowed is not None and timedelta(minutes=29) < allowed.until - now <= grants.LASTS
    assert await grants.usable(db_session, where, **EDIT) == allowed
    for change in (
        {"tool": "sheet_edit"},
        {"file": "2XyZ"},
    ):
        assert await grants.usable(db_session, where, **(EDIT | change)) == "none"
    await _late(db_session, "expires_at", timedelta(minutes=31))
    assert await grants.usable(db_session, where, **EDIT) == "over"


@pytest.mark.parametrize("origin", ["chat", "app"])
async def test_two_logins_can_open_separate_permissions_for_the_same_file(
    db_session: AsyncSession, origin: grants.Origin
) -> None:
    first = await _place(db_session, origin)
    second = replace(first, platform_user_id="901")
    if origin == "chat":
        ids = [await _ask(db_session, where) for where in (first, second)]
    else:
        ids = [
            (await grants.open_from_app(db_session, where, FACTS, **APP)).id
            for where in (first, second)
        ]
    assert None not in ids
    assert len(set(ids)) == 2


@pytest.mark.parametrize("asked_too_late", [True, False])
async def test_a_question_ends_unanswered(db_session: AsyncSession, asked_too_late: bool) -> None:
    where = await _place(db_session, "chat")
    asked = await _ask(db_session, where)
    assert asked is not None
    if asked_too_late:
        await _late(db_session, "ask_until", timedelta(minutes=11))
    else:
        assert await grants.end(db_session, asked, "cancelled", account_id=where.account_id)
    late = await grants.allow(
        db_session, asked, account_id=where.account_id, asked_by="bot-1", opened_by="900"
    )
    assert late is None, "a press after that allows nothing"
    assert await _ask(db_session, where) is not None, "and the person can be asked again"


@pytest.mark.parametrize(
    "change",
    [
        {"tenant_id": uuid.UUID(int=1)},
        {"account_id": uuid.UUID(int=1)},
        {"platform_user_id": "901"},
        {"id": "dm:78"},
        {"agent_id": uuid.UUID(int=8)},
        {"server": "other"},
        {"origin": "chat"},
    ],
)
async def test_a_permission_serves_only_its_own_key(
    db_session: AsyncSession, change: dict[str, Any]
) -> None:
    where = await _place(db_session, "app")
    opened = await grants.open_from_app(db_session, where, FACTS, **APP)
    assert await grants.usable(db_session, where, **EDIT, **APP) == opened
    assert await grants.usable(db_session, where, tool="sheet_edit", file="1AbC", **APP) == opened
    other = replace(where, **change)
    assert await grants.usable(db_session, other, **EDIT, **APP) == "none"


async def test_an_app_permission_ends_with_the_switch_and_the_agents_setup(
    db_session: AsyncSession,
) -> None:
    where = await _place(db_session, "app")
    switch = await set_switch(db_session, enabled=True)
    app = APP | {"generation": switch.generation}
    first = await grants.open_from_app(db_session, where, FACTS, **app)
    for now, answer in (
        ({"generation": None}, "off"),
        ({"generation": switch.generation + 1}, "off"),
        ({"setup": "setup-2"}, "changed"),
    ):
        assert await grants.usable(db_session, where, **EDIT, **(app | now)) == answer
    second = await grants.open_from_app(db_session, where, FACTS, **app)
    assert await grants.usable(db_session, where, **EDIT, **app) == second, "the newest counts"
    stale = await grants.begin_attempt(db_session, where, **EDIT, **app, expected=first.id)
    assert stale == "over", "an edit checked under the first one isn't made under the second"
    stopped = await grants.stop_app(db_session, accounts=[where.account_id], user="900")
    assert stopped == ["Q4 plan"]
    assert await grants.usable(db_session, where, **EDIT, **app) == "over"


async def test_the_hundredth_edit_still_runs_and_ends_the_permission(
    db_session: AsyncSession,
) -> None:
    where = await _place(db_session, "chat")
    allowed = await _pressed(db_session, where)
    now = await database_clock(db_session)
    db_session.add_all(
        FileGrantAttempt(
            id=uuid.uuid4(), grant_id=allowed.id, state="failed", started_at=now, settled_at=now
        )
        for _ in range(grants.MAX_ATTEMPTS - 1)
    )
    await db_session.flush()
    last = await grants.begin_attempt(db_session, where, **EDIT)
    assert isinstance(last, Attempt) and last.grant_id == allowed.id
    assert await grants.begin_attempt(db_session, where, **EDIT) == "over"
    reason = await db_session.scalar(select(FileGrant.end_reason))
    assert reason == "limit"
    version = select(FileGrant.version).where(FileGrant.id == allowed.id)
    before = await db_session.scalar(version)
    assert before is not None
    assert await grants.settle(db_session, last, "failed"), "it settles after the end"
    assert not await grants.settle(db_session, last, "confirmed"), "and only once"
    assert await db_session.scalar(version) == before + 1


async def test_twenty_concurrent_edits_record_the_five_remaining_attempts(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        where = await _place(db, "chat")
        allowed = await _pressed(db, where)
        now = await database_clock(db)
        db.add_all(
            FileGrantAttempt(
                id=uuid.uuid4(),
                grant_id=allowed.id,
                state="confirmed",
                started_at=now,
                settled_at=now,
            )
            for _ in range(95)
        )

    ready = asyncio.Barrier(20)

    async def begin() -> Attempt | grants.Closed:
        async with sessions.begin() as db:
            await db.connection()
            await ready.wait()
            return await grants.begin_attempt(db, where, **EDIT)

    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        calls = [group.create_task(begin()) for _ in range(20)]

    results = [call.result() for call in calls]
    recorded = {result.id for result in results if isinstance(result, Attempt)}
    assert len(recorded) == 5
    assert results.count("over") == 15
    async with sessions() as db:
        persisted = await db.scalars(
            select(FileGrantAttempt.id).where(
                FileGrantAttempt.grant_id == allowed.id, FileGrantAttempt.state == "open"
            )
        )
        assert set(persisted) == recorded
        assert (
            await db.scalar(select(FileGrant.end_reason).where(FileGrant.id == allowed.id))
            == "limit"
        )


async def test_the_sweep_settles_ends_and_deletes(db_session: AsyncSession) -> None:
    where = await _place(db_session, "chat")
    allowed = await _pressed(db_session, where)
    for _ in range(2):
        assert isinstance(await grants.begin_attempt(db_session, where, **EDIT), Attempt)
    version = select(FileGrant.version).where(FileGrant.id == allowed.id)
    before = await db_session.scalar(version)
    assert before is not None
    await grants.sweep(db_session)
    state = select(FileGrantAttempt.state)
    assert list(await db_session.scalars(state)) == ["open", "open"]
    assert await db_session.scalar(version) == before
    await _late(db_session, "started_at", grants.OPEN_FOR)
    await grants.sweep(db_session)
    assert list(await db_session.scalars(state)) == ["uncertain", "uncertain"]
    assert await db_session.scalar(version) == before + 2
    await _late(db_session, "expires_at", grants.LASTS)
    await grants.sweep(db_session)
    assert await db_session.scalar(version) == before + 3
    assert await db_session.scalar(select(FileGrant.end_reason)) == "expired"
    await _late(db_session, "ended_at", grants.KEPT)
    await grants.sweep(db_session)
    left = [
        await db_session.scalar(select(func.count()).select_from(model))
        for model in (FileGrant, FileGrantAttempt)
    ]
    assert left == [0, 0], "after a day both are gone"


async def test_sweep_skips_the_permission_an_erasure_locked_first(
    db_nullpool_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        where = await _place(db, "app")
        first = await grants.open_from_app(db, where, FACTS, **APP)
        other_file = replace(FACTS, id="2XyZ")
        second = await grants.open_from_app(db, where, other_file, **APP)
        lower, higher = sorted((first.id, second.id))
        now = await database_clock(db)
        await db.execute(
            update(FileGrant).where(FileGrant.id == lower).values(expires_at=now - grants.LASTS)
        )
        db.add(
            FileGrantAttempt(
                id=uuid.uuid4(), grant_id=higher, state="open", started_at=now - grants.OPEN_FOR
            )
        )

    async with sessions.begin() as eraser, sessions.begin() as sweeper:
        # Erasure starts at the lower id. The sweep's attempt phase locks the higher one first.
        await eraser.execute(select(FileGrant.id).where(FileGrant.id == lower).with_for_update())
        sweep_pid = await sweeper.scalar(select(func.pg_backend_pid()))
        sweep = asyncio.create_task(grants.sweep(sweeper))
        try:
            async with asyncio.timeout(5):
                while not sweep.done():
                    blockers = await eraser.scalar(select(func.pg_blocking_pids(sweep_pid)))
                    assert not blockers, "the sweep waited for a permission held by erasure"
                await sweep
        finally:
            if not sweep.done():
                sweep.cancel()
                await asyncio.gather(sweep, return_exceptions=True)
        assert await sweeper.scalar(select(FileGrantAttempt.state)) == "uncertain"
        assert await sweeper.scalar(select(FileGrant.status).where(FileGrant.id == lower)) == "live"
        await sweeper.commit()
        assert await grants.delete_for_account(eraser, account_id=where.account_id) == 2

    async with sessions() as db:
        assert await grants.count_for_account(db, account_id=where.account_id) == 0
        assert await db.scalar(select(func.count()).select_from(FileGrantAttempt)) == 0


async def _ask_once(
    db: AsyncSession, where: Conversation, *, file: str = "1AbC", waiting: Any = (), **change: Any
) -> Any:
    now = await database_clock(db)
    given = {"message_id": "m1", "sent_at": now, "asked_by": "bot-1", "wait": timedelta(minutes=10)}
    asking = grants.Asking("19", "77", **(given | change))
    return await grants.ask_once(db, where, asking, tool="doc_edit", file=file, waiting=waiting)


async def test_one_question_per_file_and_five_per_message(db_session: AsyncSession) -> None:
    where = await _place(db_session, "chat")
    assert await _ask_once(db_session, where) == "unread"
    now = await database_clock(db_session)
    for number in range(6):
        await grants.save_offer(db_session, where, replace(FACTS, id=f"file{number}"), now)
    await grants.save_offer(db_session, where, replace(FACTS, id="theirs", can_edit=False), now)
    assert await _ask_once(db_session, where, file="theirs") == "view_only"
    first = await _ask_once(db_session, where, file="file0")
    assert isinstance(first, uuid.UUID)
    assert await _ask_once(db_session, where, file="file0", waiting={first}) == first
    # Nobody waits on it any more, so the person is asked afresh.
    second = await _ask_once(db_session, where, file="file0")
    assert isinstance(second, uuid.UUID) and second != first
    for number in (1, 2, 3):
        assert isinstance(await _ask_once(db_session, where, file=f"file{number}"), uuid.UUID)
    assert await _ask_once(db_session, where, file="file4") == "too_many"
    asked = await _ask_once(db_session, where, file="file4", message_id="m2")
    assert isinstance(asked, uuid.UUID)
    allowed = await grants.allow(
        db_session, second, account_id=where.account_id, asked_by="bot-1", opened_by="900"
    )
    assert allowed is not None
    assert await _ask_once(db_session, where, file="file0") == allowed
    assert not await grants.close_question(
        db_session, second, "unanswered", account_id=where.account_id
    ), "a press that came first keeps its answer"


@pytest.mark.parametrize("reason", ["cancelled", "stopped", "expired"])
async def test_a_no_holds_until_a_later_message(db_session: AsyncSession, reason: Any) -> None:
    where = await _place(db_session, "chat")
    before = await database_clock(db_session)
    await grants.save_offer(db_session, where, FACTS, before)
    question = await _ask_once(db_session, where)
    assert await grants.end(db_session, question, reason, account_id=where.account_id)
    again = await _ask_once(db_session, where, sent_at=before)
    assert again == reason if reason != "expired" else isinstance(again, uuid.UUID)
    assert isinstance(await _ask_once(db_session, where, message_id="m2"), uuid.UUID)


async def test_what_a_card_needs_next(db_session: AsyncSession) -> None:
    where = await _place(db_session, "chat")
    allowed = await _pressed(db_session, where)
    offered = [("records", "doc_edit")]

    async def due(process: str = "bot-1", tools: Any = offered) -> list[grants.End | None]:
        return [
            d.reason for d in await grants.cards_due(db_session, process=process, offered=tools)
        ]

    assert await due() == [], "no message yet, so nothing to draw"
    await db_session.execute(update(FileGrant).values(message_id="44"))
    assert await due() == [None] and await due(tools=[]) == ["switched_off"]
    card = await grants.read_card(db_session, allowed.id)
    assert card is not None and card.edits == {}
    await grants.card_not_drawn(db_session, allowed.id)
    assert await due() == [], "it waits before the next try"
    await _late(db_session, "next_refresh_at", timedelta(seconds=3))
    assert await due() == [None]
    await grants.card_drawn(db_session, allowed.id, card.version)
    await grants.card_drawn(db_session, allowed.id, 1)
    assert await due() == []
    attempt = await grants.begin_attempt(db_session, where, **EDIT)
    assert isinstance(attempt, Attempt)
    await grants.settle(db_session, attempt, "uncertain")
    assert await due() == [None], "every settled edit is drawn"
    await _late(db_session, "expires_at", grants.LASTS)
    assert await due() == ["expired"]
    await grants.card_lost(db_session, allowed.id, account_id=where.account_id)
    assert await due() == [], "nothing is drawn on a card that is gone"
    asked = await _ask(db_session, where)
    assert await due("bot-2") == ["unanswered"] and await due() == []
    assert asked is not None and not await grants.end(
        db_session, allowed.id, "stopped", account_id=where.account_id
    )

    second = await _ask(db_session, replace(where, id="dm:78"))
    elsewhere = await _ask(db_session, replace(where, id="dm:79"), workspace_id="20")
    assert second is not None and elsewhere is not None
    local = {"process": "bot-2", "offered": offered, "workspace_ids": {"19"}, "limit": 1}
    (first,) = await grants.cards_due(db_session, **local)
    (last,) = await grants.cards_due(db_session, **local, after=first.id)
    assert [first.id, last.id] == sorted((asked, second))
    assert not await grants.cards_due(db_session, **local, after=last.id)
    (other,) = await grants.cards_due(db_session, **(local | {"workspace_ids": {"20"}}))
    assert other.id == elsewhere


async def test_the_offer_for_a_file_is_kept_and_forgotten(db_session: AsyncSession) -> None:
    where = await _place(db_session, "chat")
    asked = await database_clock(db_session)
    assert await grants.save_offer(db_session, where, FACTS, asked)
    assert await grants.fresh_offer(db_session, where, "1AbC") == FACTS
    assert await grants.fresh_offer(db_session, replace(where, id="dm:78"), "1AbC") is None
    assert await grants.forget_offer(db_session, where, "1AbC")
    assert await grants.fresh_offer(db_session, where, "1AbC") is None


@pytest.mark.parametrize(
    "wrong",
    [
        {"status": "asking", "expires_at": None},
        {"channel_id": "77"},
        {"tool": "doc_edit"},
        {"setup": None},
        {"end_reason": "stopped"},
    ],
)
async def test_the_database_refuses_an_app_row_with_a_chats_parts(
    db_session: AsyncSession, wrong: dict[str, Any]
) -> None:
    where = await _place(db_session, "app")
    await grants.open_from_app(db_session, where, FACTS, **APP)
    with pytest.raises(IntegrityError):
        await db_session.execute(update(FileGrant).values(**wrong))


async def test_losing_workspace_access_closes_only_that_members_permissions(
    db_session: AsyncSession,
) -> None:
    mine = await _place(db_session, "chat")
    other_workspace = await _place(db_session, "chat")
    other_member = replace(mine, platform_user_id="901")
    live = await _pressed(db_session, mine)
    asking = await _ask(db_session, replace(mine, id="dm:78"))
    app = await grants.open_from_app(db_session, replace(mine, origin="app"), FACTS, **APP)
    other_question = await _ask(db_session, other_member)
    other_live = await _pressed(db_session, other_workspace)

    await grants.end_for_member(
        db_session, tenant_id=mine.tenant_id, platform_user_id=mine.platform_user_id
    )
    rows = (await db_session.execute(select(FileGrant.id, FileGrant.end_reason))).all()
    assert dict(rows) == {
        live.id: "access_lost",
        asking: "access_lost",
        app.id: "access_lost",
        other_question: None,
        other_live.id: None,
    }


async def test_erasing_a_person_removes_their_permissions_and_no_one_elses(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    mine, other = await _place(db_session, "chat"), await _place(db_session, "chat")
    for where in (mine, other):
        await _pressed(db_session, where)
        await grants.begin_attempt(db_session, where, **EDIT)
    await db_session.commit()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=mine.account_id)
    assert preview.file_grants.count == 1
    assert "1 permission to edit a file" in held_lines(preview)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=mine.account_id
    )
    assert report.db.file_grants == 1
    left = list(await db_session.scalars(select(FileGrant.account_id)))
    assert left == [other.account_id]
    assert await db_session.scalar(select(func.count()).select_from(FileGrantAttempt)) == 1
