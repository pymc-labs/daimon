"""A routine's approval of a confirmed write (`daimon.core.routine_approval`).

The contract: an approval is looked up through the port at the routine's revision, covers
only a confirmed write named in `tool_safety.ROUTINE_APPROVABLE_TOOLS` on Daimon's own
server, and never past a deny or an ask. With no approval or a failed read, every decision
is exactly what it was. The matrix fakes the store; the last test runs through it. No tool
is approvable in Daimon today, so the tests register one.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import tool_safety
from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.erasure import ERASABLE, subject_of
from daimon.core.fire.run import Dispatch, fire
from daimon.core.fire.subject import routine_subject
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_approval import approval_for, revision_now
from daimon.core.scheduler import RoutineFireStore
from daimon.core.stores import routine_approvals
from daimon.core.stores.lead_intake import fire_revision, routine_execution
from daimon.core.stores.tenants import delete_tenant
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ROUTINE_APPROVABLE_TOOLS,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
)
from daimon.core.turn.approvals import unattended_decider
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.testing.builders import revision_of
from daimon.testing.factories import make_account, make_routine, make_tenant
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

WRITE = "crm_update"
TRUSTED = frozenset({DAIMON_SERVER_NAME})


@pytest.fixture(autouse=True)
def approvable_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """One approvable write that asks, as a registered one would be."""
    monkeypatch.setitem(cast(dict[str, str], tool_safety.ROUTINE_APPROVABLE_TOOLS), WRITE, "action")
    monkeypatch.setitem(cast(dict[str, str], tool_safety.CONFIRMED_DAIMON_TOOLS), WRITE, "action")


def _call(tool: str = WRITE, field: str = "action") -> ToolCall:
    return ToolCall(
        tool_use_id="tu_1", server_name=DAIMON_SERVER_NAME, tool_name=tool, input={field: "x"}
    )


def _rule(rule: str | None) -> ResolvedAgentToolRule | None:
    return None if rule is None else ResolvedAgentToolRule(rule=rule)  # type: ignore[arg-type]


@pytest.mark.parametrize("enabled", [True, False], ids=["safety-on", "safety-off"])
@pytest.mark.parametrize(
    ("rule", "approved"),
    [
        (None, ("allow", "routine_approved")),
        ("deny", ("deny", "agent_rule_deny")),
        ("ask", ("deny", "agent_rule_ask")),
    ],
)
def test_an_approval_runs_only_an_unattended_approvable_write(
    enabled: bool, rule: str | None, approved: tuple[str, str]
) -> None:
    policy = ToolSafetyPolicy(enabled=enabled)

    def verdict(call: ToolCall, *, attended: bool, **more: Any) -> tuple[str, str]:
        found = decide_tool_call(
            policy,
            call,
            attended=attended,
            trusted_servers=TRUSTED,
            # The session's set, as each unattended path builds it.
            confirmed_tools=protected_tools(policy) | {WRITE},
            agent_rule=_rule(rule),
            **more,
        )
        return found.outcome, found.reason

    # Unapproved, the call decides exactly as it did before the approval existed.
    before = verdict(_call(), attended=False)
    assert verdict(_call(), attended=False, routine_approved=False) == before
    assert before[0] == "deny"
    assert verdict(_call(), attended=False, routine_approved=True) == approved
    # A person present still gets the card; another confirmed tool is never covered.
    for call, attended in ((_call(), True), (_call("delete_post", "message"), False)):
        assert verdict(call, attended=attended, routine_approved=True) == verdict(
            call, attended=attended
        )


async def test_the_unattended_decider_asks_the_routine_s_approval() -> None:
    asked: list[str] = []

    async def approval(call: ToolCall) -> bool:
        asked.append(call.tool_name)
        return True

    decide = unattended_decider(
        ToolSafetyPolicy(enabled=True),
        trusted_servers=TRUSTED,
        confirmed_tools=protected_tools(ToolSafetyPolicy(enabled=True)),
        routine_approval=approval,
    )

    assert (await decide(_call())).allow
    assert asked == [WRITE]
    assert not (
        await unattended_decider(ToolSafetyPolicy(enabled=True), trusted_servers=TRUSTED)(_call())
    ).allow


def test_every_session_asks_on_the_approvable_writes() -> None:
    """Chat turns, unattended runs and the host call gate (`protected_tools`) hold the
    approvable writes on always-ask, so the card or the approval decides."""
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        microsoft_send=False,
        tool_safety=ToolSafetyPolicy(enabled=False),
    )

    approvable = frozenset(ROUTINE_APPROVABLE_TOOLS)
    assert approvable == {WRITE}
    assert protected_tools(ToolSafetyPolicy()) >= approvable
    assert confirmed_tools_for_turn(cast(Any, deps)) >= approvable


@pytest.mark.parametrize(
    ("approval", "enabled", "tool", "fire", "approved"),
    [
        (None, True, WRITE, "live", False),  # the store holds no approval
        ("fails", True, WRITE, "live", False),  # a failed read approves nothing
        ("other", True, WRITE, "live", False),  # given for another revision
        ("given", True, WRITE, "live", True),
        ("given", False, WRITE, "live", False),  # a paused routine
        ("given", True, "delete_post", "live", False),  # not an approvable write
        # The approval was given for the routine as the fire began, which is no longer it.
        ("given", True, WRITE, "edited", False),
        ("given", True, WRITE, "unrecorded", False),  # a grant from an older release
        ("given", True, WRITE, "over", False),
    ],
    ids=[
        "no-approval",
        "read-fails",
        "other-revision",
        "on",
        "paused",
        "other-tool",
        "edited-during-fire",
        "no-revision-on-grant",
        "fire-over",
    ],
)
async def test_an_approval_is_read_at_the_revision_the_fire_began_under(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    approval: str | None,
    enabled: bool,
    tool: str,
    fire: str,
    approved: bool,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="ws-1")
    admin = await make_account(db_session, tenant=tenant)
    routine = await make_routine(
        db_session, tenant=tenant, created_by_user_id="u1", enabled=enabled
    )
    began = await revision_now(db_session, routine)
    if approval is not None:
        await routine_approvals.approve(
            db_session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            tool=WRITE,
            routine_revision="an earlier revision" if approval == "other" else began,
            approved_by_account_id=admin.id,
        )
    if approval == "fails":

        async def fails(*_: Any, **__: Any) -> None:
            raise RuntimeError("the read failed")

        monkeypatch.setattr(routine_approvals, "fire_approval", fails)
    await db_session.commit()

    async with routine_execution(
        db_session_factory,
        tenant.id,
        routine.id,
        lifetime_s=60,
        revision=None if fire == "unrecorded" else revision_of(began),
    ):
        grant = current_intake_execution.get()
        assert grant is not None
        if fire == "edited":
            await _edit(db_session, routine.id)
            await db_session.commit()
        ask = approval_for(
            db_session_factory, tenant_id=tenant.id, routine_id=routine.id, execution_id=grant[1]
        )
        if fire != "over":
            assert await ask(_call(tool)) is approved
    if fire == "over":
        assert await ask(_call(tool)) is approved


async def test_with_no_approvable_write_registered_no_session_opens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(cast(dict[str, str], tool_safety.ROUTINE_APPROVABLE_TOOLS), WRITE)
    opened: list[object] = []

    def sessions() -> Any:
        opened.append(object())
        raise AssertionError("no session opens")

    ask = approval_for(
        cast(Any, sessions),
        tenant_id=uuid.uuid4(),
        routine_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
    )

    assert await ask(_call()) is False
    assert opened == []


async def test_an_edit_in_flight_when_the_lookup_starts_is_waited_for_and_counts(
    db_committing_engine: AsyncEngine,
) -> None:
    """The decision locks the routine's row: an edit that holds it makes the lookup wait,
    and the lookup then reads the edited routine (not approved). While the lookup holds it,
    no edit can land between its reads."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant = await make_tenant(s)
        admin = await make_account(s, tenant=tenant)
        routine = await make_routine(s, tenant=tenant, created_by_user_id="u1")
        began = await revision_now(s, routine)
        await routine_approvals.approve(
            s,
            tenant_id=tenant.id,
            routine_id=routine.id,
            tool=WRITE,
            routine_revision=began,
            approved_by_account_id=admin.id,
        )
    try:
        async with routine_execution(
            sessions, tenant.id, routine.id, lifetime_s=60, revision=revision_of(began)
        ):
            grant = current_intake_execution.get()
            assert grant is not None
            ask = approval_for(
                sessions, tenant_id=tenant.id, routine_id=routine.id, execution_id=grant[1]
            )
            assert await _while_the_lookup_holds_the_routine(sessions, routine.id, ask) is True

            async with sessions() as editor:
                await _edit(editor, routine.id)
                editor_pid = await editor.scalar(text("SELECT pg_backend_pid()"))
                asking = asyncio.ensure_future(ask(_call()))
                await _until_waiting_on(sessions, editor_pid, asking)
                await editor.commit()
            assert await asking is False
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant.id, doors=())


async def _while_the_lookup_holds_the_routine(
    sessions: async_sessionmaker[AsyncSession], routine_id: uuid.UUID, ask: Any
) -> bool:
    """Ask, and at the approval read (after the revision check) try to take the edit's lock."""
    read = routine_approvals.live_approval
    tried: list[bool] = []

    async def at_the_approval_read(session: AsyncSession, **asked: Any) -> object:
        async with sessions() as other:
            with pytest.raises(DBAPIError, match="could not obtain lock"):
                await other.execute(
                    text("SELECT id FROM routines WHERE id = :r FOR NO KEY UPDATE NOWAIT"),
                    {"r": routine_id},
                )
        tried.append(True)
        return await read(session, **asked)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(routine_approvals, "live_approval", at_the_approval_read)
        found = await ask(_call())
    assert tried == [True]
    return found


async def _until_waiting_on(
    sessions: async_sessionmaker[AsyncSession], pid: object, asking: asyncio.Future[bool]
) -> None:
    """Return once another backend waits for `pid`'s lock. Each look is a transaction of its
    own: Postgres keeps one picture of `pg_stat_activity` for a whole transaction, so a
    lookup whose connection opened after the first look would never show in it. No count of
    tries: it looks until the lookup ends, and a lookup that ends first did not wait."""
    while not asking.done():
        async with sessions() as watcher:
            waiting = await watcher.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
                ),
                {"pid": pid},
            )
        if waiting:
            return
        await asyncio.sleep(0.005)
    raise AssertionError(f"the lookup ended without waiting for the edit: {asking.result()!r}")


async def test_a_fire_keeps_the_claimed_routine_s_revision_on_its_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
    claimed_revision = await revision_now(db_session, routine)
    await db_session.commit()
    kept: list[str | None] = []

    async def turn() -> None:
        grant = current_intake_execution.get()
        assert grant is not None
        async with db_session_factory() as s:
            kept.append(await fire_revision(s, tenant.id, routine.id, grant[1]))

    status = await fire(
        routine_subject(routine),
        RoutineFireStore(db_session_factory, routine),
        turn,
        Dispatch(db_session_factory, asyncio.Semaphore(1), 10, capture=lambda _: None),
        intake_bound=False,
    )

    assert (status, kept) == ("ok", [claimed_revision])


async def test_a_fire_waits_for_a_slow_revision_read_and_keeps_the_revision_it_claimed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The fire starts only once its revision is read, on the one connection that writes its
    grant, and the revision is the one of the routine as claimed, though the routine is edited
    while the read waits."""
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
    await db_session.commit()
    claimed = await revision_now(db_session, routine)
    waiting, answer = asyncio.Event(), asyncio.Event()
    opened: list[AsyncSession] = []

    class Slow(AsyncSession):
        """The first statement of a session waits for `answer`: a busy database."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            opened.append(self)

        async def execute(self, *args: Any, **kwargs: Any) -> Any:
            if not waiting.is_set():
                waiting.set()
                await answer.wait()
            return await super().execute(*args, **kwargs)

    slow = async_sessionmaker(class_=Slow, **db_session_factory.kw)

    async def fire() -> str | None:
        async with RoutineFireStore(slow, routine).execution(60):
            grant = current_intake_execution.get()
            assert grant is not None
            assert len(opened) == 1, "a second session could wait for a connection of its own"
            async with db_session_factory() as s:
                return await s.scalar(
                    text("SELECT routine_revision FROM lead_intake_executions WHERE id = :g"),
                    {"g": grant[1]},
                )

    running = asyncio.ensure_future(fire())
    await waiting.wait()
    assert not running.done(), "the fire waits for its revision"
    await _edit(db_session, routine.id)
    await db_session.commit()
    answer.set()

    assert await running == claimed


async def test_a_fire_whose_revision_cannot_be_read_does_not_start(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A failed read fails the grant, as a database fault does: no fire runs without a revision."""
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
    await db_session.commit()

    class Broken(AsyncSession):
        async def execute(self, *args: Any, **kwargs: Any) -> Any:
            raise DBAPIError("SELECT 1", None, RuntimeError("the read failed"))

    started: list[str] = []
    with pytest.raises(DBAPIError):
        async with RoutineFireStore(
            async_sessionmaker(class_=Broken, **db_session_factory.kw), routine
        ).execution(60):
            started.append("ran")

    assert started == []
    assert await db_session.scalar(text("SELECT count(*) FROM lead_intake_executions")) == 0


async def test_the_store_s_approval_runs_the_write_until_an_edit_a_withdrawal_or_an_erasure(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="ws-1")
    admin = await make_account(db_session, tenant=tenant)
    policy = ToolSafetyPolicy(enabled=True)
    unchanged = decide_tool_call(
        policy,
        _call(),
        attended=False,
        trusted_servers=TRUSTED,
        confirmed_tools=protected_tools(policy) | {WRITE},
    )
    assert unchanged.outcome == "deny"

    async def fire_decides(change: Callable[[Any], Awaitable[object]] | None = None) -> Any:
        """A fresh routine approved at its revision; `change` runs during its fire."""
        routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
        began = await revision_now(db_session, routine)
        await routine_approvals.approve(
            db_session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            tool=WRITE,
            routine_revision=began,
            approved_by_account_id=admin.id,
        )
        await db_session.commit()
        async with routine_execution(
            db_session_factory, tenant.id, routine.id, lifetime_s=60, revision=revision_of(began)
        ):
            grant = current_intake_execution.get()
            assert grant is not None
            if change is not None:
                await change(routine)
                await db_session.commit()
            ask = approval_for(
                db_session_factory,
                tenant_id=tenant.id,
                routine_id=routine.id,
                execution_id=grant[1],
            )
            return decide_tool_call(
                policy,
                _call(),
                attended=False,
                trusted_servers=TRUSTED,
                confirmed_tools=protected_tools(policy) | {WRITE},
                routine_approved=await ask(_call()),
            )

    async def edit(routine: Any) -> None:
        await _edit(db_session, routine.id)

    async def withdraw(routine: Any) -> None:
        await routine_approvals.remove(
            db_session,
            tenant_id=tenant.id,
            routine_id=routine.id,
            tool=WRITE,
            removed_by_account_id=admin.id,
        )

    async def erase_approver(_routine: Any) -> None:
        # The passes the preview and purge run for this table, on the subject both read.
        (entry,) = [e for e in ERASABLE if e.key == "routine_tool_approvals"]
        assert entry.count is not None and entry.account is not None
        subject = await subject_of(db_session, admin.id)
        previewed = await entry.count(db_session, subject)
        assert await entry.account(db_session, subject) == previewed > 0

    approved = await fire_decides()
    assert (approved.outcome, approved.reason) == ("allow", "routine_approved")
    for change in (edit, withdraw, erase_approver):
        assert await fire_decides(change) == unchanged, change.__name__


async def _edit(session: AsyncSession, routine_id: uuid.UUID) -> None:
    """A change to the routine's prompt, which gives it a new revision."""
    await session.execute(
        text("UPDATE routines SET trigger_message = 'edited' WHERE id = :r"), {"r": routine_id}
    )
