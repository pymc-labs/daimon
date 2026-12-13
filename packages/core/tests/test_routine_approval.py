"""A routine's approval of a built-in integration's confirmed write (`daimon.core.routine_approval`).

The contract: an approval is looked up through the port at the routine's revision, counts
only while the `builtin_integrations` switch is On, covers only an integration's confirmed
write on Daimon's own server, and never past a deny or an ask. With no approval, a failed
read or the switch not On, every decision is exactly what it was. The matrix fakes the store;
the last test runs through it.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import integration_registry, routine_approval, scheduler, tool_safety
from daimon.core.confirmation import confirmed_tools_for_turn
from daimon.core.erasure import ERASABLE, subject_of
from daimon.core.fire.run import Dispatch, fire
from daimon.core.fire.subject import routine_subject
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.routine_approval import approval_for, revision_now
from daimon.core.scheduler import RoutineFireStore
from daimon.core.stores import routine_approvals
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.lead_intake import fire_revision, routine_execution
from daimon.core.stores.tenants import delete_tenant
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    INTEGRATION_CONFIRMED_TOOLS,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
)
from daimon.core.turn.approvals import unattended_decider
from daimon.core.turn.unattended_capabilities import protected_tools
from daimon.testing.factories import make_account, make_routine, make_tenant
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

WRITE = "crm_update"
TRUSTED = frozenset({DAIMON_SERVER_NAME})


@pytest.fixture(autouse=True)
def integration_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """One built-in integration write that asks, as a registered row would add it."""
    monkeypatch.setattr(tool_safety, "CONFIRMED_INTEGRATION_TOOLS", {WRITE: "action"})
    monkeypatch.setitem(cast(dict[str, str], tool_safety.CONFIRMED_DAIMON_TOOLS), WRITE, "action")
    monkeypatch.setattr(routine_approval, "CONFIRMED", {WRITE: "action"})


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
def test_an_approval_runs_only_an_unattended_integration_write(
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


def test_every_session_asks_on_the_integrations_writes() -> None:
    """Chat turns, unattended runs and the host call gate (`protected_tools`) hold the
    integrations' confirmed writes on always-ask, so the card or the approval decides."""
    deps = SimpleNamespace(
        backend_selection_enabled=False,
        microsoft_send=False,
        tool_safety=ToolSafetyPolicy(enabled=False),
    )

    assert frozenset(integration_registry.CONFIRMED) == INTEGRATION_CONFIRMED_TOOLS
    assert protected_tools(ToolSafetyPolicy()) >= INTEGRATION_CONFIRMED_TOOLS
    assert confirmed_tools_for_turn(cast(Any, deps)) >= INTEGRATION_CONFIRMED_TOOLS


@pytest.mark.parametrize(
    ("approval", "switch", "enabled", "tool", "fire", "approved"),
    [
        (None, "on", True, WRITE, "live", False),  # the store holds no approval
        ("fails", "on", True, WRITE, "live", False),  # a failed read approves nothing
        ("other", "on", True, WRITE, "live", False),  # given for another revision
        ("given", "off", True, WRITE, "live", False),
        ("given", "shadow", True, WRITE, "live", False),
        ("given", "on", True, WRITE, "live", True),
        ("given", "on", False, WRITE, "live", False),  # a paused routine
        ("given", "on", True, "delete_post", "live", False),  # not an integration's write
        # The approval was given for the routine as the fire began, which is no longer it.
        ("given", "on", True, WRITE, "edited", False),
        ("given", "on", True, WRITE, "unrecorded", False),  # a grant from an older release
        ("given", "on", True, WRITE, "over", False),
    ],
    ids=[
        "no-approval",
        "read-fails",
        "other-revision",
        "switch-off",
        "switch-shadow",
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
    switch: str,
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
    await _switch(db_session, tenant.id, switch)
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
        revision=None if fire == "unrecorded" else began,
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


async def test_with_no_integration_write_registered_no_session_opens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(routine_approval, "CONFIRMED", {})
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


@pytest.mark.parametrize("switch", ["off", "shadow"], ids=["off", "report-only"])
async def test_off_or_report_only_reads_no_grant_routine_or_workspace(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    switch: str,
) -> None:
    tenant = await make_tenant(db_session)
    await _switch(db_session, tenant.id, switch)
    await db_session.commit()
    read: list[str] = []

    def never(name: str) -> Callable[..., Awaitable[None]]:
        async def reads(*_: Any, **__: Any) -> None:
            read.append(name)

        return reads

    monkeypatch.setattr(routine_approval, "get_tenant", never("workspace"))
    monkeypatch.setattr(routine_approvals, "fire_approval", never("grant and routine"))
    ask = approval_for(
        db_session_factory, tenant_id=tenant.id, routine_id=uuid.uuid4(), execution_id=uuid.uuid4()
    )

    assert await ask(_call()) is False
    assert read == []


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
        await _switch(s, tenant.id, "on")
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
            sessions, tenant.id, routine.id, lifetime_s=60, revision=began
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
                await _until_waiting_on(sessions, editor_pid)
                await editor.commit()
            assert await asking is False
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant.id)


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


async def _until_waiting_on(sessions: async_sessionmaker[AsyncSession], pid: object) -> None:
    """Return once another backend waits for `pid`'s lock (no fixed wait: it polls)."""
    async with sessions() as watcher:
        for _ in range(500):
            waiting = await watcher.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
                ),
                {"pid": pid},
            )
            if waiting:
                return
            await asyncio.sleep(0.005)
    raise AssertionError("the lookup never waited for the edit")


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


@pytest.mark.parametrize("trouble", ["fails", "slow"])
async def test_a_fire_whose_revision_cannot_be_read_runs_with_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    trouble: str,
) -> None:
    """The revision only adds what the fire's calls may do: a failed or slow read fires as
    before, with no revision, so the fire is placed nowhere and uses no approval."""
    tenant = await make_tenant(db_session)
    routine = await make_routine(db_session, tenant=tenant, created_by_user_id="u1")
    await db_session.commit()

    async def unreadable(*_: Any) -> str:
        if trouble == "slow":
            await asyncio.Event().wait()
        raise RuntimeError("the read failed")

    monkeypatch.setattr(routine_approval, "revision_now", unreadable)
    monkeypatch.setattr(scheduler, "REVISION_READ_S", 0.01)
    ran: list[str | None] = []

    async with RoutineFireStore(db_session_factory, routine).execution(60):
        grant = current_intake_execution.get()
        assert grant is not None
        async with db_session_factory() as s:
            kept = await s.execute(
                text("SELECT routine_revision FROM lead_intake_executions WHERE id = :g"),
                {"g": grant[1]},
            )
            ran.extend(kept.scalars())

    assert ran == [None], "the fire ran, on a grant with no revision"


async def test_the_store_s_approval_runs_the_write_until_an_edit_a_withdrawal_or_an_erasure(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, workspace_id="ws-1")
    admin = await make_account(db_session, tenant=tenant)
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("workspace"),
        key="builtin_integrations",
        value="on",
        set_by=None,
        surface="cli",
    )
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
            db_session_factory, tenant.id, routine.id, lifetime_s=60, revision=began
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


async def _switch(session: AsyncSession, tenant_id: uuid.UUID, value: str) -> None:
    await set_feature_value(
        session,
        tenant_id=tenant_id,
        target=FeatureTarget("workspace"),
        key="builtin_integrations",
        value=value,
        set_by=None,
        surface="cli",
    )


async def _edit(session: AsyncSession, routine_id: uuid.UUID) -> None:
    """A change to the routine's prompt, which gives it a new revision."""
    await session.execute(
        text("UPDATE routines SET trigger_message = 'edited' WHERE id = :r"), {"r": routine_id}
    )
