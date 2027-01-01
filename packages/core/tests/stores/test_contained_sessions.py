"""A contained run's sessions, and the one request a run may be held to."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from daimon.core._models import Account, ContainedSession, Tenant
from daimon.core.contained_run import RunIdentity
from daimon.core.stores import contained_sessions
from daimon.core.stores.accounts import delete_account
from daimon.core.stores.contained_sessions import (
    get,
    hold,
    is_current,
    note_request,
    of_run,
    register,
)
from daimon.core.stores.mux_state import get_binding, put_binding
from daimon.testing.factories import make_account, make_tenant
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Slot
from mux.state.store import released_successor
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_pg_blocker

RUN = UUID("00000000-0000-0000-0000-000000000001")
OTHER_RUN = UUID("00000000-0000-0000-0000-000000000002")
FIRST = datetime(2026, 1, 1, tzinfo=UTC)
LATER = datetime(2026, 1, 2, tzinfo=UTC)


async def _run(session: AsyncSession) -> RunIdentity:
    tenant = await make_tenant(session)
    account = await make_account(session, tenant=tenant)
    return RunIdentity("private_job", RUN, tenant.id, account.id, "agent_one")


async def _two_sessions(session: AsyncSession) -> RunIdentity:
    run = await _run(session)
    assert await register(session, run, session_id="a")
    assert await register(session, run, session_id="b", replaces="a")
    return run


async def _others(session: AsyncSession, run: RunIdentity) -> dict[str, RunIdentity]:
    """The same run but for one part of its identity (an account has one workspace)."""
    colleague = await make_account(session, tenant=await session.get_one(Tenant, run.tenant_id))
    return {
        "account": replace(run, account_id=colleague.id),
        "workspace": await _run(session),
        "kind": replace(run, kind="watch_report"),
        "run": replace(run, id=OTHER_RUN),
    }


def test_every_function_takes_the_whole_run() -> None:
    """One value, so no caller can leave a part of the run's identity out."""
    signatures = {
        name: [
            (parameter.name, parameter.annotation)
            for parameter in inspect.signature(function).parameters.values()
        ]
        for name, function in inspect.getmembers(contained_sessions, inspect.isfunction)
        if function.__module__ == contained_sessions.__name__ and not name.startswith("_")
    }
    assert set(signatures) == {
        "register",
        "get",
        "hold",
        "of_run",
        "note_request",
        "is_current",
    }
    parts = {"tenant_id", "account_id", "run_id", "kind"}
    for name, parameters in signatures.items():
        assert parameters[:2] == [("session", "AsyncSession"), ("run", "RunIdentity")], name
        assert not parts & {parameter for parameter, _ in parameters}, name


async def test_a_session_is_registered_once_for_one_run(db_session: AsyncSession) -> None:
    run = await _run(db_session)
    assert await register(db_session, run, session_id="a") is True
    assert await register(db_session, run, session_id="a") is True
    assert await register(db_session, run, session_id="a", replaces="b") is False
    assert [row.session_id for row in await of_run(db_session, run)] == ["a"]


@pytest.mark.parametrize("part", ["account", "workspace", "kind", "run"])
async def test_a_run_that_differs_in_one_part_has_none_of_the_sessions(
    db_session: AsyncSession, part: str
) -> None:
    run = await _two_sessions(db_session)
    other = (await _others(db_session, run))[part]
    assert await of_run(db_session, other) == []
    assert [await get(db_session, other, session_id=name) for name in ("a", "b")] == [None, None]
    assert not await note_request(
        db_session, other, session_id="a", surface=[], at=FIRST, once=False
    )
    # Its replay, and its replacement of a session that is not its own.
    if part != "workspace":  # A session id is one conversation in one workspace.
        assert await register(db_session, other, session_id="a") is False
    assert await register(db_session, other, session_id="b", replaces="a") is False
    assert await register(db_session, other, session_id="c", replaces="b") is False
    # Another account or kind cannot start a second chain under the same run id either.
    assert await register(db_session, other, session_id="c") is (part in ("workspace", "run"))
    assert [
        (row.session_id, row.replaces, row.account_id, row.request_posted_at)
        for row in await of_run(db_session, run)
    ] == [("a", None, run.account_id, None), ("b", "a", run.account_id, None)]


async def test_a_runs_sessions_are_one_chain(db_session: AsyncSession) -> None:
    """`b` was made to replace `a` and may never have been used: `a` can be replaced again."""
    run = await _two_sessions(db_session)
    assert await register(db_session, run, session_id="c") is False
    assert await register(db_session, run, session_id="c", replaces="unknown") is False
    assert await register(db_session, run, session_id="a", replaces="a") is False
    assert await register(db_session, run, session_id="c", replaces="a") is True
    assert await register(db_session, run, session_id="c", replaces="a") is True
    assert await register(db_session, run, session_id="d", replaces="c") is True
    # Announced again: true only of a session that came before it, however far.
    assert await register(db_session, run, session_id="d", replaces="a") is True
    assert await register(db_session, run, session_id="a", replaces="b") is False
    assert await register(db_session, run, session_id="b", replaces="d") is False
    assert {row.session_id: row.replaces for row in await of_run(db_session, run)} == {
        "a": None,
        "b": "a",
        "c": "b",
        "d": "c",
    }


async def test_sessions_of_a_run_are_ordered_by_time_then_id(db_session: AsyncSession) -> None:
    run = await _run(db_session)
    for name, at, replaces in (("a", LATER, "c"), ("c", FIRST, "b"), ("b", FIRST, None)):
        db_session.add(
            ContainedSession(
                tenant_id=run.tenant_id,
                account_id=run.account_id,
                session_id=name,
                kind=run.kind,
                run_id=run.id,
                replaces=replaces,
                created_at=at,
            )
        )
    assert [row.session_id for row in await of_run(db_session, run)] == ["b", "c", "a"]


async def test_a_run_held_to_one_request_refuses_the_second(db_session: AsyncSession) -> None:
    run = await _two_sessions(db_session)

    async def note(session_id: str) -> bool:
        return await note_request(
            db_session,
            run,
            session_id=session_id,
            surface=[("docs", ["read"])],
            at=FIRST,
            once=True,
        )

    assert await note("unknown") is False
    assert await note("b") is True
    assert await note("b") is False
    assert await note("a") is False
    first = await get(db_session, run, session_id="a")
    assert first is not None and first.request_posted_at is None


async def test_a_session_registered_while_a_request_waited_counts(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """Two workers: one replaces the session and sends for it while the other, which began
    before that was committed, waits to send for the old one."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _run(db)
        assert await register(db, run, session_id="a")

    async def note(db: AsyncSession, session_id: str) -> bool:
        return await note_request(db, run, session_id=session_id, surface=[], at=FIRST, once=True)

    async with sessions() as first, sessions() as second:
        blocker = (await first.scalars(text("SELECT pg_backend_pid()"))).one()
        waiter = (await second.scalars(text("SELECT pg_backend_pid()"))).one()
        assert await register(first, run, session_id="b", replaces="a")
        assert await note(first, "b") is True
        waiting = asyncio.create_task(note(second, "a"))
        await wait_for_pg_blocker(
            sessions,
            blocker=blocker,
            waiter=waiter,
            work=waiting,
            boundary="the second request waits for the first",
        )
        await first.commit()
        assert await waiting is False
        await second.commit()
    async with sessions() as db:
        posted = {row.session_id: row.request_posted_at for row in await of_run(db, run)}
    assert posted == {"a": None, "b": FIRST}


async def _pid(session: AsyncSession) -> int:
    return (await session.scalars(text("SELECT pg_backend_pid()"))).one()


async def _locked(sessions: async_sessionmaker[AsyncSession]) -> list[str]:
    """Those of `a` and `b` that another connection has locked."""
    locked: list[str] = []
    for name in ("a", "b"):
        async with sessions() as db:
            row = select(ContainedSession).where(ContainedSession.session_id == name)
            try:
                await db.execute(row.with_for_update(nowait=True))
            except DBAPIError as error:
                assert "could not obtain lock" in str(error)
                locked.append(name)
    return locked


async def test_a_run_is_held_with_a_session_added_while_it_waited(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _run(db)
        assert await register(db, run, session_id="a")
    async with sessions() as adding, sessions() as holder:
        blocker, waiter = await _pid(adding), await _pid(holder)
        assert await hold(adding, run) is True
        assert await register(adding, run, session_id="b", replaces="a") is True
        waiting = asyncio.create_task(hold(holder, run))
        await wait_for_pg_blocker(
            sessions, blocker=blocker, waiter=waiter, work=waiting, boundary="the run is held"
        )
        await adding.commit()
        assert await waiting is True
        assert await _locked(sessions) == ["a", "b"]
    assert await _locked(sessions) == []


async def test_a_first_session_registered_again_holds_the_run(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _two_sessions(db)
    async with sessions.begin() as db:
        assert await register(db, run, session_id="a") is True
        assert await _locked(sessions) == ["a", "b"]


async def test_two_workers_register_the_same_first_session_at_once(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _run(db)
    async with sessions() as one, sessions() as other:
        blocker, waiter = await _pid(one), await _pid(other)
        assert await register(one, run, session_id="a") is True
        waiting = asyncio.create_task(register(other, run, session_id="a"))
        await wait_for_pg_blocker(
            sessions, blocker=blocker, waiter=waiter, work=waiting, boundary="the same session"
        )
        await one.commit()
        assert await waiting is True
        assert await _locked(sessions) == ["a"]
        await other.commit()
    async with sessions() as db:
        assert [row.session_id for row in await of_run(db, run)] == ["a"]


async def test_a_transaction_that_reads_an_old_snapshot_holds_no_run(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _two_sessions(db)
    fresh = replace(run, id=OTHER_RUN)
    async with sessions.begin() as db:
        await db.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        assert await hold(db, run) is False
        assert await register(db, fresh, session_id="c") is False
        assert await register(db, run, session_id="a") is False
        assert await register(db, run, session_id="c", replaces="b") is False
        assert await note_request(db, run, session_id="b", surface=[], at=FIRST, once=True) is False
    async with sessions() as db:
        rows = (await db.scalars(select(ContainedSession))).all()
    assert sorted((row.session_id, row.request_posted_at) for row in rows) == [
        ("a", None),
        ("b", None),
    ]


class _Interrupted(AsyncSession):
    """A real session; `meanwhile` runs once, right after it has locked the rows there are."""

    meanwhile: Callable[[], Awaitable[None]] | None = None

    async def scalars(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        found = await super().scalars(statement, *args, **kwargs)
        if "FOR UPDATE" in str(statement) and self.meanwhile is not None:
            meanwhile, self.meanwhile = self.meanwhile, None
            await meanwhile()
        return found


async def test_a_first_session_that_was_not_held_is_not_noted(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    """The run's first session is committed by another worker just after there was none to
    hold: a request noted then would be noted without the lock."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _run(db)

    async def first_session() -> None:
        async with sessions.begin() as db:
            assert await register(db, run, session_id="a")

    async with _Interrupted(db_committing_engine) as db:
        db.meanwhile = first_session
        assert not await note_request(db, run, session_id="a", surface=[], at=FIRST, once=True)
        await db.commit()
    async with sessions.begin() as db:
        (row,) = await of_run(db, run)
        assert (row.session_id, row.request_posted_at) == ("a", None)
        assert await note_request(db, run, session_id="a", surface=[], at=FIRST, once=True)


async def test_a_repeated_request_keeps_the_first_values(db_session: AsyncSession) -> None:
    run = await _two_sessions(db_session)
    for at, tool in ((FIRST, "read"), (LATER, "search")):
        assert await note_request(
            db_session, run, session_id="b", surface=[("docs", [tool])], at=at, once=False
        )
    row = await get(db_session, run, session_id="b")
    assert row is not None
    assert (row.request_posted_at, row.surface) == (FIRST, [("docs", ["read"])])


async def test_the_rows_go_with_the_account(db_session: AsyncSession) -> None:
    run = await _two_sessions(db_session)
    assert len(await of_run(db_session, run)) == 2
    await delete_account(db_session, account_id=run.account_id)
    assert await of_run(db_session, run) == []


async def test_an_account_of_another_workspace_gets_no_session(db_session: AsyncSession) -> None:
    run, other = await _run(db_session), await _run(db_session)
    mixed = replace(run, account_id=other.account_id)
    assert await register(db_session, mixed, session_id="a") is False
    assert await hold(db_session, mixed) is False
    assert await of_run(db_session, mixed) == []


@pytest.mark.parametrize("step", ["replace", "note"])
@pytest.mark.parametrize("parent", ["account", "workspace"])
async def test_a_deletion_and_a_run_never_wait_for_each_other(
    db_committing_engine: AsyncEngine, db_clean: None, parent: str, step: str
) -> None:
    """The deletion holds the parent, as it does before it reaches the run's rows."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _run(db)
        assert await register(db, run, session_id="a")
    row = (Tenant, run.tenant_id) if parent == "workspace" else (Account, run.account_id)
    model, id_ = row

    async def go_on(db: AsyncSession) -> bool:
        if step == "replace":
            return await register(db, run, session_id="b", replaces="a")
        return await note_request(db, run, session_id="a", surface=[], at=FIRST, once=False)

    async with sessions() as deletion, sessions() as worker:
        blocker, waiter = await _pid(deletion), await _pid(worker)
        await deletion.execute(select(model.id).where(model.id == id_).with_for_update())
        waiting = asyncio.create_task(go_on(worker))
        await wait_for_pg_blocker(
            sessions,
            blocker=blocker,
            waiter=waiter,
            work=waiting,
            boundary="the run waits for the deletion",
        )
        await deletion.execute(delete(model).where(model.id == id_))
        await deletion.commit()
        assert await waiting is False
        await worker.commit()
    async with sessions() as db:
        assert await of_run(db, run) == []


def _slot(run: RunIdentity) -> Slot:
    channel = ChannelRef(tenant_id=str(run.tenant_id), platform="discord", channel_id="dm:private")
    return Slot(
        thread=ThreadRef(channel=channel, thread_id="thread"), account_id=str(run.account_id)
    )


async def _bind(session: AsyncSession, slot: Slot, session_id: str) -> None:
    prior = await get_binding(session, slot)
    generation = 0 if prior is None else prior.generation
    bound = ProviderBinding(
        id=f"binding:{slot.thread.channel.tenant_id}:{slot.account_id}",
        thread=slot.thread,
        provider="gemini",
        profile="gemini.interactions",
        native_refs={"session": session_id},
        generation=generation + 1,
        config_revision=1,
        legacy_account_id=slot.account_id,
    )
    await put_binding(session, bound, expected_generation=generation)


async def test_the_current_session_is_the_one_the_conversation_is_bound_to(
    db_session: AsyncSession,
) -> None:
    run = await _two_sessions(db_session)
    slot = _slot(run)

    async def current() -> list[str]:
        return [
            name
            for name in ("a", "b", "foreign")
            if await is_current(db_session, run, slot, session_id=name)
        ]

    assert await current() == []
    await _bind(db_session, slot, "a")
    assert await current() == ["a"]
    await _bind(db_session, slot, "b")
    assert await current() == ["b"]
    await _bind(db_session, slot, "foreign")
    assert await current() == []
    await _bind(db_session, slot, "b")
    bound = await get_binding(db_session, slot)
    assert bound is not None
    await put_binding(db_session, released_successor(bound), expected_generation=bound.generation)
    assert await current() == []


@pytest.mark.parametrize(
    ("differs", "current"),
    [("nothing", True), ("account", False), ("workspace", False), ("no account", False)],
)
async def test_a_slot_of_another_account_or_workspace_is_not_the_runs(
    db_session: AsyncSession, differs: str, current: bool
) -> None:
    """The session is the run's and bound in the slot; one part of the slot is not the run's."""
    run = await _two_sessions(db_session)
    others = await _others(db_session, run)
    slot = {
        "nothing": _slot(run),
        "account": _slot(replace(run, account_id=others["account"].account_id)),
        "workspace": _slot(replace(run, tenant_id=others["workspace"].tenant_id)),
        "no account": Slot(thread=_slot(run).thread, account_id=None),
    }[differs]
    await _bind(db_session, slot, "a")
    bound = await get_binding(db_session, slot)
    assert bound is not None
    assert bound.native_refs == {"session": "a"}
    assert await is_current(db_session, run, slot, session_id="a") is current


@pytest.mark.parametrize(("bound", "left"), [("a", False), ("b", True)], ids=["left", "taken"])
async def test_a_conversation_that_moves_while_the_answer_waits_decides_it(
    db_committing_engine: AsyncEngine, db_clean: None, bound: str, left: bool
) -> None:
    """Another worker has written the slot and not committed: the answer waits for it."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as db:
        run = await _two_sessions(db)
        slot = _slot(run)
        await _bind(db, slot, bound)
    async with sessions() as mover, sessions() as asker:
        blocker, waiter = await _pid(mover), await _pid(asker)
        await _bind(mover, slot, "a" if bound == "b" else "b")
        waiting = asyncio.create_task(is_current(asker, run, slot, session_id="a"))
        await wait_for_pg_blocker(
            sessions,
            blocker=blocker,
            waiter=waiter,
            work=waiting,
            boundary="the answer waits for the slot",
        )
        await mover.commit()
        assert await waiting is left
        await asker.commit()
