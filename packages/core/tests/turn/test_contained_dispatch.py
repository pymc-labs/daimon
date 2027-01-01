"""The check on a contained run's provider calls: real rows, the SDK, and the HTTP stand-in."""

from __future__ import annotations

import asyncio
import json
import traceback
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from daimon.core._models import Account, GeminiRecord, PlatformPrincipal, Tenant
from daimon.core.contained_run import ContainedGrant, RunIdentity, authority
from daimon.core.routine_approval import revision_now
from daimon.core.stores import contained_sessions
from daimon.core.stores.gemini_runtime_state import delete_records_for_account
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.routines import get_routine
from daimon.core.turn.contained_check import ContainedHold
from daimon.core.turn.contained_dispatch import ContainedDispatch, contained_environment
from daimon.core.turn.gemini_state import PostgresGeminiStorage
from daimon.core.turn.mutation_gate import unattended_gate
from daimon.testing.builders import new_routine, new_routine_execution, set_routine_private
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.hang_limit import hang_limit
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ChannelRef, ModelRef, ResourceRef, Scope, SkillRef, ThreadRef
from mux.contracts.resources import AgentSpec, SessionSpec
from mux.drivers.gemini import DispatchFacts, GeminiManagedAgents, SDKTransport
from mux.drivers.gemini.flash import FLASH_PRIMARY
from mux.drivers.gemini.transport import dispatching
from mux.errors import ContainmentRefused
from mux.profiles.gemini import CONTAINED_TOOLS, SESSION_NAMESPACE
from mux.testing.drivers.gemini.edge import Edge
from mux.testing.isolated_sdk import build_gemini_client
from pydantic import JsonValue
from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from ..conftest import wait_for_pg_blocker
from ..test_contained_run import WATCH_SESSION, watch_run

FACTS = DispatchFacts("first", "env-1", None)
OFFLINE: dict[str, JsonValue] = {"sources": [], "network": "disabled"}


@dataclass
class Rig:
    sessions: async_sessionmaker[AsyncSession]
    run: RunIdentity
    routine: uuid.UUID
    transport: Callable[[ContainedDispatch], SDKTransport]
    edge: Edge

    @property
    def posts(self) -> list[tuple[str, dict[str, Any]]]:
        """What reached the provider: each kind of call, in the order it came."""
        edge = self.edge
        calls = (("environments", edge.environments), ("interactions", edge.posts))
        assert edge.uploads == []
        return [(kind, json.loads(body)) for kind, bodies in calls for body in bodies]

    def check(self, made: type[ContainedDispatch] = ContainedDispatch) -> ContainedDispatch:
        """A new check object, as another worker would build for this run."""
        return made(self.sessions, None, hold=ContainedHold(self.run))

    async def withdraw(self) -> None:
        async with self.sessions.begin() as db:
            await set_routine_private(db, self.routine, private=False)


@asynccontextmanager
async def _rig(sessions: async_sessionmaker[AsyncSession]) -> AsyncIterator[Rig]:
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform=tenant.platform, external_id="42", tenant=tenant, account=account
        )
        routine = await new_routine(
            db, tenant, agent_id="agent_one", created_by_user_id="42", destination_kind="dm"
        )
        await set_routine_private(db, routine.id)
        live = await get_routine(db, routine.id, tenant_id=tenant.id)
        assert live is not None
        execution = await new_routine_execution(
            db,
            tenant_id=tenant.id,
            routine_id=routine.id,
            revision=await revision_now(db, live),
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
        run = RunIdentity(
            "private_job",
            execution,
            tenant.id,
            account.id,
            "agent_one",
            "dm:private",
            tenant.platform,
        )

    edge = Edge()
    edge.environment = {"id": "e-1", "environment_key": "key-1"}
    with build_gemini_client(
        transport=httpx.MockTransport(edge.handle), api_key="offline"
    ) as client:
        async with client.aio:
            yield Rig(
                sessions,
                run,
                routine.id,
                lambda check: SDKTransport(client, dispatch_check=check),
                edge,
            )


@pytest.fixture
async def rig(db_session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[Rig]:
    async with _rig(db_session_factory) as made:
        yield made


@pytest.fixture
async def workers(db_committing_engine: AsyncEngine, db_clean: None) -> AsyncIterator[Rig]:
    """The rig on real connections of its own, as several workers have."""
    async with _rig(async_sessionmaker(db_committing_engine, expire_on_commit=False)) as made:
        yield made


async def test_no_request_is_sent_before_it_can_be_compared(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    with dispatching(FACTS), pytest.raises(ContainmentRefused, match="private_job: request"):
        await rig.transport(check).create({"agent": "antigravity", "input": "words"})
    assert rig.posts == []


async def test_only_an_empty_offline_environment_is_made(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    facts = replace(FACTS, environment_id=None)
    for config in (
        {"sources": []},
        {"sources": [], "network": {"allowlist": [{"domain": "example.test"}]}},
        {
            "sources": [{"type": "inline", "target": "a", "content": "private"}],
            "network": "disabled",
        },
        {**OFFLINE, "setup": "private"},
    ):
        with (
            dispatching(facts),
            pytest.raises(ContainmentRefused, match="private_job: environment"),
        ):
            await rig.transport(check).create_environment(config)
    assert rig.posts == []
    with dispatching(facts):
        await rig.transport(check).create_environment(OFFLINE)
    assert rig.posts == [("environments", OFFLINE)]


def _driver(rig: Rig, check: ContainedDispatch) -> tuple[GeminiManagedAgents, Scope]:
    """The driver as the host builds it for the run, with its stored records and journal."""
    scope = Scope(
        tenant_id=str(rig.run.tenant_id),
        account_id=str(rig.run.account_id),
        principal_id="p",
        authorization_id="z",
    )
    driver = GeminiManagedAgents(
        rig.transport(check),
        storage=PostgresGeminiStorage(rig.sessions, scope=scope, project="project"),
        state_store=PostgresStateStore(rig.sessions),
        account_scope_id="project",
    )
    return driver, scope


async def _create(driver: GeminiManagedAgents, scope: Scope, key: str = "session") -> ResourceRef:
    """Make the run's session, held to a grant without tools."""
    agent = await driver.agents.create(
        scope,
        AgentSpec(name="a", model=ModelRef(provider="gemini", id=FLASH_PRIMARY)),
        key="agent",
    )
    environment = await driver.environments.create(
        scope, contained_environment("run"), key="environment"
    )
    channel = ChannelRef(tenant_id=scope.tenant_id, platform="discord", channel_id="dm:private")
    thread = ThreadRef(channel=channel, thread_id="thread")
    settings = {
        "thread": thread.model_dump(mode="json"),
        "binding_id": "binding",
        CONTAINED_TOOLS: {},
    }
    extension = ExtensionConfig(namespace=SESSION_NAMESPACE, version=1, value=settings)
    spec = SessionSpec(
        agent=agent.ref,
        agent_revision=agent.revision,
        environment=environment.ref,
        config_revision=1,
        extensions={SESSION_NAMESPACE: extension},
    )
    return (await driver.sessions.create(scope, spec, key=key)).ref


async def test_the_driver_makes_the_environment_the_check_allows(workers: Rig) -> None:
    created = await _create(*_driver(workers, workers.check()))
    async with workers.sessions() as db:
        rows = await contained_sessions.of_run(db, workers.run)
    assert [row.session_id for row in rows] == [created.id]
    assert workers.posts == [("environments", OFFLINE)]


@pytest.mark.parametrize("parent", ["account", "workspace"])
async def test_a_deletion_that_waits_for_the_drivers_record_goes_on(
    workers: Rig, parent: str
) -> None:
    """The driver asks for a session while it holds its account's record. The deletion holds
    the account or the workspace by then, and waits for that record."""
    run = workers.run
    model, id_ = (Account, run.account_id) if parent == "account" else (Tenant, run.tenant_id)
    deleting: list[asyncio.Task[None]] = []
    async with workers.sessions() as deletion:
        waiter = (await deletion.scalars(text("SELECT pg_backend_pid()"))).one()

        async def delete_the_rest() -> None:
            if parent == "account":
                await delete_records_for_account(deletion, account_id=run.account_id)
                person = PlatformPrincipal.account_id == run.account_id
                await deletion.execute(delete(PlatformPrincipal).where(person))
            await deletion.execute(delete(model).where(model.id == id_))
            await deletion.commit()

        class Interrupted(ContainedDispatch):
            async def session(self, session_id: str) -> None:
                await deletion.execute(select(model.id).where(model.id == id_).with_for_update())
                async with workers.sessions() as db:
                    holder = await db.scalars(
                        text(
                            "SELECT DISTINCT pid FROM pg_locks WHERE mode = 'RowShareLock' "
                            "AND relation = 'gemini_records'::regclass"
                        )
                    )
                    blocker = holder.one()
                deleting.append(asyncio.create_task(delete_the_rest()))
                await wait_for_pg_blocker(
                    workers.sessions,
                    blocker=blocker,
                    waiter=waiter,
                    work=deleting[0],
                    boundary="the deletion waits for the driver's record",
                )
                await super().session(session_id)

        with pytest.raises(ContainmentRefused) as refused:
            async with hang_limit("the run's session to be refused"):
                await _create(*_driver(workers, workers.check(made=Interrupted)))
        async with hang_limit("the deletion"):
            await deleting[0]
    assert refused.value.reason == "private_job: check failed (DBAPIError)"
    async with workers.sessions() as db:
        assert await contained_sessions.of_run(db, run) == []
        assert await db.scalar(select(func.count()).select_from(GeminiRecord)) == 0
        assert await db.get(model, id_) is None
    assert workers.posts == []


async def test_an_environment_made_outside_any_session_is_not_an_error(rig: Rig) -> None:
    """A self-hosted environment is created before a session exists: no dispatch facts. This
    check refuses it; one already made is no error to be told of."""
    check = rig.check()
    with pytest.raises(ContainmentRefused, match="private_job: no session"):
        await rig.transport(check).create_self_hosted_environment()
    assert rig.posts == []
    await check.made("environment", "e-1", "digest")


async def test_no_file_is_uploaded(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    for facts in (FACTS, replace(FACTS, pin=SkillRef(id="guide", version="1"))):
        with dispatching(facts), pytest.raises(ContainmentRefused, match="private_job: upload"):
            await rig.transport(check).upload_archive("env-1", "x", b"bytes", overwrite=True)
    assert rig.posts == []


async def test_no_environment_is_made_after_the_run_lost_its_authority(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    await rig.withdraw()
    with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
        await rig.transport(check).create_environment(OFFLINE)
    assert refused.value.reason == "private_job: the run's authority ended"
    assert rig.posts == []


@pytest.mark.parametrize("delivery", ["new_thread", "thread"])
async def test_a_watch_report_is_refused_until_its_chat_session_is_given(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, delivery: str
) -> None:
    """A live report with its authority. The watch's own change turns this round."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    async with rig.sessions.begin() as db:
        run = await watch_run(db, delivery)
        assert await authority(db, None, run, session_id=WATCH_SESSION)
    watch = replace(rig, run=run)
    check = watch.check()
    await check.session("first")
    with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
        await watch.transport(check).create_environment(OFFLINE)
    assert refused.value.reason == "watch_report: the run's authority ended"
    assert watch.posts == []


async def test_a_refusing_gate_is_a_refusal_before_the_post(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")

    async def gate() -> None:
        raise RuntimeError("private words")

    token = unattended_gate.set(gate)
    try:
        with dispatching(FACTS), pytest.raises(ContainmentRefused) as refused:
            await rig.transport(check).create_environment(OFFLINE)
    finally:
        unattended_gate.reset(token)
    assert refused.value.reason == "private_job: check failed (RuntimeError)"
    assert "private words" not in "".join(traceback.format_exception(refused.value))
    assert rig.posts == []


async def test_a_second_session_needs_its_announcement(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    with pytest.raises(ContainmentRefused) as refused:
        await check.session("second")
    assert refused.value.resource_id == "second"
    with (
        dispatching(replace(FACTS, session_id="second")),
        pytest.raises(ContainmentRefused, match="not a session of the run"),
    ):
        await rig.transport(check).create_environment(OFFLINE)
    with check.replacing("unknown"), pytest.raises(ContainmentRefused):
        await check.session("second")
    with check.replacing("first"):
        await check.session("second")
    with pytest.raises(ContainmentRefused):
        await check.session("third")
    async with rig.sessions() as db:
        rows = await contained_sessions.of_run(db, rig.run)
    assert [(row.session_id, row.replaces) for row in rows] == [
        ("first", None),
        ("second", "first"),
    ]


async def test_an_announcement_serves_one_session_and_ends_with_its_block(rig: Rig) -> None:
    check = rig.check()
    await check.session("first")
    with pytest.raises(OSError, match="lost"), check.replacing("first"):
        raise OSError("lost")
    with pytest.raises(ContainmentRefused, match="the run has another session"):
        await check.session("second")
    with check.replacing("first"):
        with pytest.raises(RuntimeError, match="already announced"), check.replacing("first"):
            pass
        await check.session("second")
        with pytest.raises(ContainmentRefused, match="the run has another session"):
            await check.session("third")


async def test_an_announcement_is_over_when_its_create_was_already_made(workers: Rig) -> None:
    """A worker made the run's second session and was lost. Another repeats that create, so the
    driver registers no session; its next create is not announced."""
    driver, scope = _driver(workers, lost := workers.check())
    first = await _create(driver, scope, "k1")
    with lost.replacing(first.id):
        second = await _create(driver, scope, "k2")
    check = workers.check()
    driver, scope = _driver(workers, check)
    with check.replacing(first.id):
        assert (await _create(driver, scope, "k2")).id == second.id
    with pytest.raises(ContainmentRefused) as refused:
        await _create(driver, scope, "k3")
    assert refused.value.reason == "private_job: the run has another session"
    async with workers.sessions() as db:
        rows = await contained_sessions.of_run(db, workers.run)
    assert [(row.session_id, row.replaces) for row in rows] == [
        (first.id, None),
        (second.id, first.id),
    ]


async def test_a_grant_is_there_from_its_verification_until_it_is_cleared(rig: Rig) -> None:
    check = rig.check()
    check.hold = ContainedHold(rig.run)
    grant = ContainedGrant(
        "private_job", frozenset({"now"}), frozenset(), (), (), (), "agent_one", "https://a.invalid"
    )
    with pytest.raises(ContainmentRefused) as refused:
        check.granted()
    assert refused.value.reason == "private_job: no verified grant"
    check.verified(grant, "agents/one")
    assert check.granted() is grant
    assert check.hold.current().agent == "agents/one"
    check.hold.clear()
    with pytest.raises(ContainmentRefused, match="private_job: no verified grant"):
        check.granted()


async def test_another_accounts_run_has_none_of_the_sessions(rig: Rig) -> None:
    """The same workspace, kind, run id and session id: only the account differs."""
    await rig.check().session("first")
    async with rig.sessions.begin() as db:
        tenant = await db.get_one(Tenant, rig.run.tenant_id)
        account = await make_account(db, tenant=tenant)
    other = replace(rig, run=replace(rig.run, account_id=account.id)).check()
    assert await other.owns("first") is False
    with pytest.raises(ContainmentRefused, match="the run has another session"):
        await other.session("first")
    with (
        other.replacing("first"),
        pytest.raises(ContainmentRefused, match="the run has another session"),
    ):
        await other.session("second")
    assert await rig.check().owns("first") is True


async def test_another_workers_check_reads_the_same_rows(workers: Rig) -> None:
    await workers.check().session("first")
    recovered = workers.check()
    assert await recovered.owns("first") is True
    assert await recovered.owns("second") is False
    with pytest.raises(ContainmentRefused):
        await recovered.session("second")
    with dispatching(FACTS):
        await workers.transport(recovered).create_environment(OFFLINE)
    assert workers.posts == [("environments", OFFLINE)]
