"""A decision about a GitHub request rests on one clock reading, and applies whole or not at all.

The reading is taken after the last lock the decision waits for. The lock-wait cases hold one
lock in a second session, let the request's expiry pass while the real function waits on it, and state
the rows that function commits.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import asyncpg
import pytest
from daimon.core._models import (
    Account,
    AccountGitHubLink,
    AgentGitHubGrant,
    AgentGitHubGrantDraft,
    GitHubAccessRequest,
    GitHubUserLink,
    SecurityAuditEvent,
    TaskContinuation,
)
from daimon.core.github_request_decisions import (
    RequesterUpdate,
    requester_update,
)
from daimon.core.stores import (
    github_access,
    github_access_requests,
    github_app_installations,
    github_linked_request_outcomes,
    github_request_actions,
)
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    RequestTransitionRefused,
    request_access,
)
from daimon.core.stores.github_linked_request_outcomes import commit_linked_request
from daimon.core.stores.github_links import account_link_status
from daimon.core.stores.github_lock_order import acquire_github_locks
from daimon.core.stores.github_request_actions import (
    approve_connected_request,
    approve_connection_request,
    decline_admin_request,
    finish_confirmed_requests,
    go_on_with_granted_dms,
)
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from daimon.testing.hang_limit import hang_limit
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

Sessions = async_sessionmaker[AsyncSession]


@dataclass
class Clock:
    at: datetime
    #: Where the clock stands after its next reading.
    after_reading: datetime | None = None


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    """Replace `datetime` in the three modules that compare or stamp a request's times."""
    held = Clock(datetime.now(UTC))

    class Fixed(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            assert tz is UTC
            reading = held.at
            if held.after_reading is not None:
                held.at, held.after_reading = held.after_reading, None
            return reading

    monkeypatch.setattr(github_request_actions, "datetime", Fixed)
    monkeypatch.setattr(github_access_requests, "datetime", Fixed)
    monkeypatch.setattr(github_linked_request_outcomes, "datetime", Fixed)
    return held


# ---- waiting on a named lock ----------------------------------------------


def dsn(engine: AsyncEngine) -> str:
    return engine.url.set(drivername="postgresql").render_as_string(hide_password=False)


async def blocked_query(engine: AsyncEngine, pid: int, task: asyncio.Task[Any]) -> str | None:
    """The statement that waits on `pid`, or None when the task ended without waiting."""
    watcher = await asyncpg.connect(dsn=dsn(engine))
    try:
        async with hang_limit("a statement to wait on the holder"):
            while True:
                # The view reads a backend's words before its wait, so one look can pair the words
                # of the statement before with the new wait: find who waits, then read its words.
                # The holder still has its lock, so whoever waits on it runs the same statement.
                blocked = await watcher.fetchval(
                    "SELECT pid FROM pg_stat_activity WHERE $1::integer = ANY(pg_blocking_pids(pid))"
                    " LIMIT 1",
                    pid,
                )
                if blocked is not None:
                    query = await watcher.fetchval(
                        "SELECT query FROM pg_stat_activity WHERE pid = $2::integer "
                        "AND $1::integer = ANY(pg_blocking_pids(pid))",
                        pid,
                        blocked,
                    )
                    if query is not None:
                        return " ".join(str(query).split())
                if task.done():
                    return None
    finally:
        await watcher.close()


async def pid_of(session: AsyncSession) -> int:
    return int(await session.scalar(text("SELECT pg_backend_pid()")))


async def after_wait[T](
    sessions: Sessions,
    engine: AsyncEngine,
    *,
    hold: Callable[[AsyncSession], Awaitable[object]],
    waiter: Callable[[], Awaitable[T]],
    during: Callable[[], object],
    expect: str,
) -> T:
    """B takes a lock, A waits on it, `during` happens, B commits, A goes on."""
    async with sessions.begin() as holder:
        await hold(holder)
        task: asyncio.Task[T] = asyncio.ensure_future(waiter())  # type: ignore[assignment]
        try:
            query = await blocked_query(engine, await pid_of(holder), task)
            assert query is not None and expect in query, f"A waited elsewhere: {query}"
            during()
        except BaseException:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
    async with hang_limit("the waiter to finish"):
        return await task


def hold_account(account_id: uuid.UUID) -> Callable[[AsyncSession], Awaitable[object]]:
    return lambda s: s.execute(
        text("SELECT id FROM accounts WHERE id = :id FOR UPDATE"), {"id": account_id}
    )


# ---- a request, and what a transaction left -------------------------------


@dataclass
class Scene:
    sessions: Sessions
    tenant_id: uuid.UUID
    admin_id: uuid.UUID
    second_admin_id: uuid.UUID
    request: AccessRequest

    def who(self, account_id: uuid.UUID | None) -> str | None:
        """Names a saved approver. Any account but the two admins is an error."""
        return {None: None, self.admin_id: "admin", self.second_admin_id: "second admin"}[
            account_id
        ]

    async def left(self) -> dict[str, object]:
        async with self.sessions() as session:
            grants = (await session.scalars(select(AgentGitHubGrant))).all()
            drafts = (await session.scalars(select(AgentGitHubGrantDraft))).all()
            row = await session.get_one(GitHubAccessRequest, self.request.id)
            work = (await session.scalars(select(TaskContinuation))).all()
            audit = (
                await session.scalars(
                    select(SecurityAuditEvent.reason).where(
                        SecurityAuditEvent.tool_name.in_(("github_access_request", "github_grants"))
                    )
                )
            ).all()
        return {
            "grants": len(grants),
            "drafts": len(drafts),
            "status": row.status,
            "approver": self.who(row.approved_by_account_id),
            "continuations": len(work),
            "audit": sorted(audit),
        }


async def scene(
    sessions: Sessions,
    clock: Clock,
    *,
    mode: str = "on",
    thread_id: str = "thread",
    waits_for: Literal["person"] | None = None,
) -> Scene:
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord")
        asker = await make_account(session, tenant=tenant)
        admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        second_admin = Account(id=uuid.uuid4(), tenant_id=tenant.id, role="admin")
        session.add_all([admin, second_admin])
        await session.flush()
        if mode == "on":
            await set_feature_value(
                session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key="github_user_access",
                value="on",
                set_by=None,
                surface="cli",
            )
        if mode == "off_linked":
            session.add(
                GitHubUserLink(
                    github_user_id=42,
                    login="person",
                    encrypted_access_token=b"x",
                    encrypted_refresh_token=b"x",
                    access_expires_at=clock.at + timedelta(days=30),
                    refresh_expires_at=clock.at + timedelta(days=30),
                )
            )
            await session.flush()
            session.add(
                AccountGitHubLink(
                    account_id=asker.id,
                    github_user_id=42,
                    platform="discord",
                    platform_user_id="person",
                    verified_via="discord_oauth",
                )
            )
            await session.flush()
        assert bool(await account_link_status(session, account_id=asker.id)) is (
            mode == "off_linked"
        )
        await github_app_installations.upsert(
            session, installation_id=7100, account_login="sample", repo_full_names=["sample/repo"]
        )
        await make_tenant_github_repo(
            session,
            tenant_id=tenant.id,
            repo_id=7100,
            full_name="sample/repo",
            installation_id=7100,
        )
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=asker.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="room",
            thread_id=thread_id,
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
            required_ability="write",
            waits_for=waits_for,
        )
    clock.at = request.expires_at - timedelta(seconds=1)
    return Scene(sessions, tenant.id, admin.id, second_admin.id, request)


def expire(clock: Clock, made: Scene) -> Callable[[], None]:
    def passes() -> None:
        clock.at = made.request.expires_at + timedelta(seconds=1)

    return passes


def approving(made: Scene, approve: Callable[..., Awaitable[bool]]) -> Callable[[], Any]:
    async def run() -> bool:
        async with made.sessions.begin() as session:
            return await approve(
                session,
                tenant_id=made.tenant_id,
                request_id=made.request.id,
                account_id=made.admin_id,
            )

    return run


UNTOUCHED = {
    "grants": 0,
    "drafts": 0,
    "status": "open",
    "approver": None,
    "continuations": 0,
    "audit": [],
}
APPROVED = {
    "grants": 1,
    "drafts": 0,
    "status": "ready",
    "approver": "admin",
    "continuations": 1,
    "audit": ["admin approved waiting GitHub request", "grant staged", "grant updated"],
}
WAITING = {
    **UNTOUCHED,
    "status": "waiting_github",
    "approver": "admin",
    "audit": ["admin approved waiting GitHub connection"],
}


def finishing(made: Scene) -> Callable[[], Awaitable[int]]:
    async def run() -> int:
        async with made.sessions.begin() as session:
            return await finish_confirmed_requests(
                session, tenant_id=made.tenant_id, approved_by_account_id=made.admin_id
            )

    return run


# ---- the approvals --------------------------------------------------------


@pytest.mark.parametrize("mode", ["on", "off_linked", "off_unlinked"])
async def test_a_request_that_expires_before_the_decision_is_not_approved(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock, mode: str
) -> None:
    made = await scene(committing_sessionmaker, clock, mode=mode)
    approved = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=hold_account(made.admin_id),
        waiter=approving(made, approve_connected_request),
        during=expire(clock, made),
        expect="FROM accounts",
    )
    assert approved is False
    assert await made.left() == UNTOUCHED


@pytest.mark.parametrize("mode", ["on", "off_linked", "off_unlinked"])
async def test_an_approval_holds_when_the_request_expires_after_the_decision(
    committing_sessionmaker: Sessions,
    db_committing_engine: AsyncEngine,
    clock: Clock,
    mode: str,
) -> None:
    """The approval closes the request and queues its work, whether or not its asker signed in."""
    made = await scene(committing_sessionmaker, clock, mode=mode)
    approved = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=lambda s: github_access.lock_agent_grants(
            s, tenant_id=made.tenant_id, agent_id=made.request.agent_id
        ),
        waiter=approving(made, approve_connected_request),
        during=expire(clock, made),
        expect="pg_advisory_xact_lock",
    )
    assert approved is True
    assert await made.left() == APPROVED


async def test_a_request_that_expires_before_the_decision_does_not_wait_for_github(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock
) -> None:
    made = await scene(committing_sessionmaker, clock)
    approved = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=hold_account(made.admin_id),
        waiter=approving(made, approve_connection_request),
        during=expire(clock, made),
        expect="FROM accounts",
    )
    assert approved is False
    assert await made.left() == UNTOUCHED


@pytest.mark.parametrize(
    ("approve", "in_time"),
    [(approve_connected_request, APPROVED), (approve_connection_request, WAITING)],
)
@pytest.mark.parametrize("late", [False, True])
async def test_an_approval_decides_on_the_time_its_caller_gives(
    committing_sessionmaker: Sessions,
    clock: Clock,
    approve: Callable[..., Awaitable[bool]],
    in_time: dict[str, object],
    late: bool,
) -> None:
    """The clock says the opposite of `now`, so only `now` can give this answer."""
    made = await scene(committing_sessionmaker, clock)
    before = made.request.expires_at - timedelta(seconds=1)
    after = made.request.expires_at + timedelta(seconds=1)
    clock.at = before if late else after
    async with committing_sessionmaker.begin() as session:
        approved = await approve(
            session,
            tenant_id=made.tenant_id,
            request_id=made.request.id,
            account_id=made.admin_id,
            now=after if late else before,
        )
    assert approved is not late
    assert await made.left() == (UNTOUCHED if late else in_time)


@pytest.mark.parametrize("decision", ["approve", "connect", "decline"])
async def test_a_decision_reads_the_clock_once_and_the_queue_once(
    committing_sessionmaker: Sessions, clock: Clock, decision: str
) -> None:
    """A second reading would find the request past its deadline."""
    made = await scene(committing_sessionmaker, clock)
    clock.after_reading = made.request.expires_at + timedelta(seconds=1)
    queue_reads: list[str] = []

    def record(_c: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        if "FROM task_continuations" in statement:
            queue_reads.append(statement)

    async with committing_sessionmaker.begin() as session:
        connection = (await session.connection()).sync_connection
        event.listen(connection, "before_cursor_execute", record)
        asked = {"tenant_id": made.tenant_id, "request_id": made.request.id}
        if decision == "decline":
            assert await decline_admin_request(session, **asked)
        else:
            approve = {"approve": approve_connected_request, "connect": approve_connection_request}
            assert await approve[decision](session, **asked, account_id=made.admin_id)
    expected = {"approve": APPROVED, "connect": WAITING}
    assert await made.left() == expected.get(decision, {**UNTOUCHED, "status": "declined"})
    if decision != "approve":  # An approval also queues the work.
        assert len(queue_reads) == 1


async def test_a_request_that_the_release_before_finished_is_closed_at_the_decision(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock
) -> None:
    """The time saved is the one read after the last lock, not one from before the wait."""
    made = await scene(committing_sessionmaker, clock)
    async with made.sessions.begin() as session:
        row = await session.get_one(GitHubAccessRequest, made.request.id)
        row.approved_by_account_id = made.second_admin_id
    decided = clock.at + timedelta(milliseconds=500)

    def passes() -> None:
        clock.at = decided

    approved = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=hold_account(made.admin_id),
        waiter=approving(made, approve_connected_request),
        during=passes,
        expect="FROM accounts",
    )
    assert approved is False
    async with made.sessions() as session:
        row = await session.get_one(GitHubAccessRequest, made.request.id)
    assert (row.status, row.updated_at) == ("ready", decided)


@pytest.mark.parametrize("approve", [approve_connected_request, approve_connection_request])
@pytest.mark.parametrize(
    ("change", "answers", "saved"),
    [
        (
            "UPDATE github_access_requests SET status = 'cancelled'",
            (False, False),
            (("cancelled", None), ("cancelled", None)),
        ),
        (
            "UPDATE github_access_requests SET approved_by_account_id = '{second_admin}'",
            (False, False),
            (("ready", "second admin"), ("ready", "second admin")),
        ),
        (
            "UPDATE github_app_installations SET suspended_at = now()",
            ("Connect the repo first.", True),
            (("open", None), ("waiting_github", "admin")),
        ),
    ],
    ids=["cancelled", "approved", "disconnected"],
)
async def test_an_approval_decides_on_what_changed_while_it_waited(
    committing_sessionmaker: Sessions,
    db_committing_engine: AsyncEngine,
    clock: Clock,
    approve: Callable[..., Awaitable[bool]],
    change: str,
    answers: tuple[bool | str, bool | str],
    saved: tuple[tuple[str, str | None], tuple[str, str | None]],
) -> None:
    made = await scene(committing_sessionmaker, clock)

    async def hold(session: AsyncSession) -> None:
        await session.execute(text("SELECT id FROM github_access_requests FOR UPDATE"))
        await session.execute(text(change.format(second_admin=made.second_admin_id)))

    async def waiter() -> bool | str:
        try:
            return await approving(made, approve)()
        except ValueError as error:
            return str(error)

    answer = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=hold,
        waiter=waiter,
        during=lambda: None,
        expect="FROM github_access_requests",
    )
    connecting = approve is approve_connection_request
    assert answer == answers[connecting]
    left = await made.left()
    assert (left["grants"], left["continuations"]) == (0, 0)
    assert (left["status"], left["approver"]) == saved[connecting]
    expected = answers[connecting]
    assert left["audit"] == (
        ["admin approved waiting GitHub connection"] if expected is True else []
    )


@pytest.mark.parametrize("approve", [approve_connected_request, approve_connection_request])
async def test_of_two_admins_who_decide_at_once_the_first_is_the_approver(
    committing_sessionmaker: Sessions,
    db_committing_engine: AsyncEngine,
    clock: Clock,
    approve: Callable[..., Awaitable[bool]],
) -> None:
    made = await scene(committing_sessionmaker, clock)

    async def second_admin_approves(session: AsyncSession) -> None:
        assert await approve_connected_request(
            session,
            tenant_id=made.tenant_id,
            request_id=made.request.id,
            account_id=made.second_admin_id,
        )

    approved = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=second_admin_approves,
        waiter=approving(made, approve),
        during=lambda: None,
        expect="pg_advisory_xact_lock",
    )
    assert approved is False
    assert await made.left() == {**APPROVED, "approver": "second admin"}
    async with made.sessions() as session:
        saved = await session.scalar(select(GitHubAccessRequest.approved_by_account_id))
    assert saved == made.second_admin_id != made.admin_id


# ---- the requester's card --------------------------------------------------


@pytest.mark.parametrize(
    ("change", "said", "can_cancel"),
    [
        ({"status": "waiting_github"}, "Waiting for GitHub confirmation.", True),
        ({"status": "declined"}, "An admin declined GitHub access for this request.", True),
        (
            {"status": "ready", "approved_by_account_id": uuid.uuid4()},
            "\u2713 Added. Helper is continuing.",
            False,
        ),
        ({"status": "ready"}, "\u2713 Helper is continuing.", False),
        ({"status": "cancelled"}, "Request cancelled.", False),
        ({"status": "expired"}, "Stopped waiting for GitHub access. Ask again any time.", False),
        ({"late": True}, "Stopped waiting for GitHub access. Ask again any time.", False),
    ],
    ids=["waiting", "declined", "ready", "signed in", "cancelled", "expired", "late"],
)
async def test_the_requesters_card_says_how_the_request_stands(
    committing_sessionmaker: Sessions,
    clock: Clock,
    change: dict[str, object],
    said: str,
    can_cancel: bool,
) -> None:
    made = await scene(committing_sessionmaker, clock)
    now = made.request.expires_at + timedelta(seconds=1 if "late" in change else -1)
    update = requester_update(made.request.model_copy(update=change), now=now)
    assert update == RequesterUpdate(said, can_cancel)


async def test_an_open_request_has_nothing_to_say_on_its_card(
    committing_sessionmaker: Sessions, clock: Clock
) -> None:
    request = (await scene(committing_sessionmaker, clock)).request
    asked = request.model_copy(update={"admin_notified_at": datetime(2027, 1, 1, tzinfo=UTC)})
    now = request.expires_at - timedelta(seconds=1)
    for row in (request, asked):
        assert requester_update(row, now=now) == RequesterUpdate("", True, is_open=True)


# ---- a direct message whose repo an admin added ---------------------------


@pytest.mark.parametrize("mode", ["on", "off_linked", "off_unlinked"])
async def test_a_direct_message_request_that_expires_during_the_wait_does_not_go_on(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock, mode: str
) -> None:
    made = await scene(committing_sessionmaker, clock, mode=mode, thread_id="dm:late")
    async with committing_sessionmaker.begin() as session:
        await github_access.stage_grant(
            session,
            tenant_id=made.tenant_id,
            agent_id=made.request.agent_id,
            repo_id=7100,
            baseline_access="write",
            ceiling_access="write",
            granted_by_account_id=made.admin_id,
        )

    async def run() -> int:
        async with committing_sessionmaker.begin() as session:
            return await go_on_with_granted_dms(session, tenant_id=made.tenant_id)

    count = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=lambda s: acquire_github_locks(s, tenant_id=made.tenant_id, grants=True),
        waiter=run,
        during=expire(clock, made),
        expect="pg_advisory_xact_lock",
    )
    assert count == 0
    # The one grant is the admin's own, made before the wait.
    assert await made.left() == {**UNTOUCHED, "grants": 1, "audit": ["grant updated"]}


# ---- requests that GitHub's confirmation finishes -------------------------


async def test_a_confirmed_request_is_finished_when_it_expires_after_it_was_claimed(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock
) -> None:
    made = await scene(committing_sessionmaker, clock)
    assert await approving(made, approve_connection_request)()
    count = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=hold_account(made.admin_id),
        waiter=finishing(made),
        during=expire(clock, made),
        expect="FROM accounts",
    )
    assert count == 1
    assert await made.left() == {
        **APPROVED,
        "audit": [
            "admin approved waiting GitHub connection",
            "admin approved waiting GitHub request",
            "grant staged",
            "grant updated",
        ],
    }


async def test_a_confirmed_request_that_expires_before_it_is_claimed_is_left_alone(
    committing_sessionmaker: Sessions, db_committing_engine: AsyncEngine, clock: Clock
) -> None:
    made = await scene(committing_sessionmaker, clock)
    assert await approving(made, approve_connection_request)()
    count = await after_wait(
        committing_sessionmaker,
        db_committing_engine,
        hold=lambda s: acquire_github_locks(s, tenant_id=made.tenant_id, grants=True),
        waiter=finishing(made),
        during=expire(clock, made),
        expect="pg_advisory_xact_lock",
    )
    assert count == 0
    assert await made.left() == WAITING


# ---- a sign-in ------------------------------------------------------------


async def test_a_sign_in_resumes_a_request_that_expires_after_the_decision(
    committing_sessionmaker: Sessions, clock: Clock
) -> None:
    made = await scene(committing_sessionmaker, clock, mode="off_unlinked", waits_for="person")
    clock.after_reading = made.request.expires_at + timedelta(seconds=1)
    outcome = await commit_linked_request(
        made.sessions,
        tenant_id=made.tenant_id,
        account_id=made.request.requester_account_id,
        request=made.request,
        linked_identity=None,
    )
    assert outcome == "resumed"
    assert await made.left() == {**UNTOUCHED, "status": "ready", "continuations": 1}


# ---- a request that cannot move on after its grant was written ------------


class _CancelsAfterStaging(AsyncSession):
    """Cancel the request on the same connection once the grant's agent lock is held."""

    async def execute(self, statement: Any, params: Any = None, **kwargs: Any) -> Any:  # type: ignore[override]
        result = await super().execute(statement, params, **kwargs)
        key = params.get("key") if isinstance(params, dict) else None
        if isinstance(key, str) and key.startswith("github-agent-grants:"):
            await super().execute(
                text("UPDATE github_access_requests SET status = 'cancelled' WHERE status = 'open'")
            )
        return result


@pytest.mark.parametrize("mode", ["on", "off_linked"])
@pytest.mark.parametrize("entry", ["approve", "finish"])
async def test_a_request_that_cannot_move_on_rolls_its_grant_back(
    committing_sessionmaker: Sessions,
    db_committing_engine: AsyncEngine,
    clock: Clock,
    entry: str,
    mode: str,
) -> None:
    made = await scene(committing_sessionmaker, clock, mode=mode)
    if entry == "finish":
        assert await approving(made, approve_connection_request)()
    cancelling = async_sessionmaker(
        db_committing_engine, class_=_CancelsAfterStaging, expire_on_commit=False
    )
    broken = replace(made, sessions=cancelling)
    with pytest.raises(RequestTransitionRefused):
        if entry == "finish":
            await finishing(broken)()
        else:
            await approving(broken, approve_connected_request)()
    assert await made.left() == (WAITING if entry == "finish" else UNTOUCHED)
