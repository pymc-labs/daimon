"""Existing recovery handlers exercised with real failed PostgreSQL check-ins."""

import asyncio
import json
import uuid
from contextlib import ExitStack
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core import github_app_session, mcp_vault, memory_resource, sessions
from daimon.core._models import FeatureValue
from daimon.core.call_place import CallPlace
from daimon.core.config import GithubAppSettings
from daimon.core.errors import DaimonError
from daimon.core.features.snapshot import FeaturePlace, place_guardrail
from daimon.core.github_app_session import AppSessionAccess, AppToken
from daimon.core.github_requester_access import PermissionCache
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mux_backend import resource_scope
from daimon.core.place_decision import Operation, decide_operation
from daimon.core.scope import ResolvedConfig
from daimon.core.session_exit import (
    ReleaseFailed,
    creation_sessions,
    finish_door_recovery,
    on_engine,
    ordinary_factory,
    protect,
)
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.core.session_preparation import SessionOps, _run_replacement, prepare_session_for_turn
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.admission import Admission
from daimon.testing.builders import plain_turn_deps
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.shared_helpers import vault_obj
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker

from ..github_app_setup import seed_app_permission_groups
from .evidence import (
    assert_permanent,
    baseline,
    observe,
    retire_stranded_record,
    select_fresh,
    wait,
)

pytestmark = pytest.mark.asyncio(loop_scope="session")


class ExitFault(Exception):
    pass


class BodyFault(Exception):
    pass


class HTTPExitFault(Exception):
    pass


def patch_public_transaction(monkeypatch, fault, armed, faulted, *, enabled):
    if not enabled:
        return
    original = AsyncSessionTransaction.__aexit__

    async def fail(transaction, *triple):
        await original(transaction, *triple)
        if not faulted and armed():
            faulted.append(triple[1])
            raise fault

    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", fail)


def masked_operation(boundary, operation, mask):
    class Mask(httpx.AsyncClient):
        async def __aexit__(self, *triple):
            await super().__aexit__(*triple)
            if triple[0] is not None:
                raise HTTPExitFault("HTTP exit mask") from None

    async def run():
        with boundary:
            if mask:
                async with Mask(transport=httpx.MockTransport(lambda _: httpx.Response(204))):
                    await operation()
            else:
                await operation()

    return run


def app_access():
    tokens = tuple(
        AppToken(
            uuid.UUID(int=index), f"test-token-{index}", index, (index,), "read", f"TOKEN_{index}"
        )
        for index in (1, 2)
    )
    return AppSessionAccess((), tokens, None)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize(
    "helper",
    [
        "placement_switch",
        "placement_snapshot",
        "guardrail",
        "open_router",
        "close_router",
        "skill_name",
        "revoke_app",
    ],
)
async def test_failed_release_escapes_all_six_helpers(
    bounded_engine, helper, monkeypatch, record_property
):
    await exercise_helper(bounded_engine, helper, monkeypatch, record_property)


async def exercise_helper(
    engine, helper, monkeypatch, record_property, *, public_exit=False, mask=False
):
    source = async_sessionmaker(engine)
    async with asyncio.timeout(2), source.begin() as setup:
        tenant = (await make_tenant(setup)).id
        if helper == "placement_snapshot":
            setup.add(
                FeatureValue(
                    tenant_id=tenant, tier="workspace", key="spaces", value="on", surface="cli"
                )
            )

    target = {"placement_snapshot": 2, "revoke_app_later": 2}.get(helper, 1)
    checkins, acquisitions, events, returns, orphaned = [], [], [], [], []
    fault = ExitFault(f"{helper} exit")
    scope = resource_scope(tenant_id=str(tenant), account_id="service")

    active = False

    def checkout(*args):
        if active:
            acquisitions.append("checkout")

    def checkin(_dbapi_connection, entry):
        if not active:
            return
        checkins.append(entry.in_use)
        if not public_exit and len(checkins) == target:
            orphaned.append(entry)
            raise fault

    def http(request):
        events.append((request.method, request.url.path))
        return httpx.Response(204)

    async def write_router(*args, **kwargs):
        events.append("router bearer written")

    async def operation():
        if helper.startswith("placement"):
            caller = CallPlace(tenant, "turn", "discord", "channel", None, None, "test-room")
            operation = Operation("agent-1", "tools", "https://tools.example.test", "search")
            result = await decide_operation(
                guarded, caller, operation, clock=lambda: datetime.now(UTC)
            )
        elif helper == "guardrail":
            result = await place_guardrail(guarded, None, FeaturePlace(tenant, "discord"), "spaces")
        elif helper == "open_router":
            result = await sessions._open_github_router(
                None,
                session_factory=guarded,
                tenant_id=tenant,
                agent_id=uuid.UUID(int=42),
                account_id=None,
                vault_id="vlt-1",
                public_url="https://example.test/mcp",
                scope=scope,
            )
        elif helper == "close_router":
            result = await sessions._close_github_router_session(guarded, uuid.UUID(int=1))
        elif helper == "skill_name":
            result = await sessions._channel_skill_name(
                guarded, tenant_id=tenant, skill_id="skill-1"
            )
        else:
            async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
                result = await github_app_session.revoke_app_access(guarded, client, app_access())
        returns.append(type(result).__name__)

    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(source)) if public_exit else protect(source)
    if public_exit:
        exit_class = (
            AsyncSession
            if helper in {"placement_snapshot", "guardrail", "skill_name"}
            else AsyncSessionTransaction
        )
        original_exit = exit_class.__aexit__

        async def fail_exit(receiver, *triple):
            await original_exit(receiver, *triple)
            if len(acquisitions) == target:
                fault_hits.append(triple[1])
                raise fault

        fault_hits = []
        monkeypatch.setattr(exit_class, "__aexit__", fail_exit)

    class MaskingClient(httpx.AsyncClient):
        async def __aexit__(self, *triple):
            await super().__aexit__(*triple)
            if triple[0] is not None:
                events.append("HTTP exit masked stop")
                raise HTTPExitFault("HTTP exit")

    async def run():
        nonlocal active
        active = True
        try:
            with boundary:
                if mask:
                    async with MaskingClient(transport=httpx.MockTransport(http)):
                        await operation()
                else:
                    await operation()
        finally:
            active = False

    monkeypatch.setattr(sessions, "add_github_router_credential", write_router)
    event.listen(engine.pool, "checkout", checkout)
    event.listen(engine.pool, "checkin", checkin)
    result = await observe(engine, guarded, run)
    if result.status == "STOPPED":
        assert_permanent(guarded)
    event.remove(engine.pool, "checkin", checkin)
    event.remove(engine.pool, "checkout", checkout)
    fresh = await select_fresh(engine)
    stranded = engine.pool.checkedout()
    if orphaned:
        record_property("reclaim", await retire_stranded_record(engine, orphaned[0]))
    result.record(
        record_property,
        f"helper returned={returns}, checkouts={len(acquisitions)}, "
        f"check-in callbacks={checkins}, HTTP actions={events}, "
        f"fixture pool count={stranded}, fresh after fault removal={fresh}",
    )
    if baseline():
        return
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    assert not returns
    assert len(acquisitions) == target
    assert len(events) == (target if helper.startswith("revoke_app") else 0) + int(mask)
    if public_exit:
        assert len(fault_hits) == 1
        assert result.error is (fault_hits[0] or fault)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_masked_release_failure_stops_recovery(bounded_engine, record_property):
    engine = bounded_engine
    guarded = protect(async_sessionmaker(engine))
    actions, orphaned = [], []
    fault = ExitFault("revocation checkin")
    mask = HTTPExitFault("HTTP exit replaced the exception")

    def checkin(_dbapi_connection, entry):
        orphaned.append(entry)
        raise fault

    def http(request):
        actions.append((request.method, request.url.path))
        return httpx.Response(204)

    class Client(httpx.AsyncClient):
        async def __aexit__(self, *triple):
            await super().__aexit__(*triple)
            if triple[0] is not None:
                raise mask from None

    async def run():
        async with Client(transport=httpx.MockTransport(http)) as client:
            await github_app_session.revoke_app_access(guarded, client, app_access())

    event.listen(engine.pool, "checkin", checkin, once=True)
    try:
        result = await observe(engine, guarded, run)
        assert_permanent(guarded)
    finally:
        event.remove(engine.pool, "checkin", checkin)
    if orphaned:
        record_property("reclaim", await retire_stranded_record(engine, orphaned[0]))
    result.record(
        record_property, f"HTTP actions={actions}, mask propagated={result.error is mask}"
    )
    if baseline():
        return
    assert result.status == "STOPPED" and result.error is mask
    assert len(actions) == 1


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("mode", ["app_vault", "relay_vault"])
async def test_vault_recovery_does_not_archive_after_failed_release(
    bounded_engine, mode, monkeypatch, record_property
):
    engine = bounded_engine
    guarded = protect(async_sessionmaker(engine))
    component = github_app_session if mode == "app_vault" else mcp_vault
    calls = []
    connection = None
    fault = ExitFault("transaction exit")
    original_close = AsyncSession.close

    async def vault(*args, **kwargs):
        return type("Vault", (), {"id": "vlt-1"})()

    async def archive(*args, **kwargs):
        calls.append(("vault archive", engine.pool.checkedout()))

    async def credential(session, **kwargs):
        nonlocal connection
        await session.scalar(text("SELECT 1"))
        connection = await session.connection()
        patch.setattr(connection.sync_connection, "invalidate", lambda: None)
        return {"auth": {}}

    async def fail_transaction(*args):
        raise fault

    async def fail_close(session):
        if connection is not None and not connection.closed:
            raise fault
        return await original_close(session)

    async def run():
        if mode == "app_vault":
            await github_app_session.create_session_vault(
                None,
                tenant_id=uuid.UUID(int=1),
                agent_id=uuid.UUID(int=2),
                account_id=uuid.UUID(int=3),
                public_url="https://example.test/mcp",
                jwt_secret=b"offline-test",
                sessionmaker=guarded,
            )
        else:
            await mcp_vault.create_relay_vault(
                None,
                session_factory=guarded,
                agent_id=uuid.UUID(int=2),
                account_id=uuid.UUID(int=3),
                jwt_secret=b"offline-test",
                relay_urls=["https://example.test/mcp"],
                relay=RelayBinding("example"),
                now=datetime.now(UTC),
                scope=resource_scope(tenant_id="test", account_id="test"),
            )

    try:
        with monkeypatch.context() as patch:
            patch.setattr(component, "create_vault", vault)
            patch.setattr(component, "archive_vault", archive)
            patch.setattr(component, "chat_mcp_credential", credential)
            if mode == "app_vault":

                async def store(*args, **kwargs):
                    return None

                patch.setattr(component, "store_credential", store)
            patch.setattr(AsyncSessionTransaction, "__aexit__", fail_transaction)
            patch.setattr(AsyncSession, "close", fail_close)
            result = await observe(engine, guarded, run)
    finally:
        if connection is not None:
            async with asyncio.timeout(2):
                await connection.close()
    if not baseline() and calls:
        result.status = "UNSAFE"
    result.record(
        record_property,
        f"direct handler archive at checkout counts={calls}, fixture close count={engine.pool.checkedout()}",
    )
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("mode", ["transaction", "session", "both"])
async def test_original_body_and_exit_errors(bounded_engine, mode, monkeypatch, record_property):
    engine = bounded_engine
    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(async_sessionmaker(engine)))
    body = BodyFault("original body")
    original_traceback = None
    observed = []
    original_calls = []
    db = None

    async def run():
        nonlocal original_traceback, db
        with boundary:
            async with guarded.begin() as db:
                await db.scalar(text("SELECT 1"))
                try:
                    raise body
                except BodyFault as error:
                    original_traceback = error.__traceback__
                    raise

    def fail_after(original, name):
        async def exit_after(receiver, *triple):
            session = receiver if name == "session" else receiver.session
            if session is db:
                original_calls.append(name)
            await original(receiver, *triple)
            if session is db and mode in {name, "both"}:
                trace = triple[2]
                while trace is not None and trace is not original_traceback:
                    trace = trace.tb_next
                observed.append((name, triple[1] is body, trace is original_traceback))
                raise ExitFault(name)

        return exit_after

    monkeypatch.setattr(AsyncSession, "__aexit__", fail_after(AsyncSession.__aexit__, "session"))
    monkeypatch.setattr(
        AsyncSessionTransaction,
        "__aexit__",
        fail_after(AsyncSessionTransaction.__aexit__, "transaction"),
    )
    result = await observe(engine, guarded, run)
    result.record(
        record_property,
        f"exit name and body/traceback identities={observed}, original body surfaced={result.error is body}",
    )
    assert observed and all(has_body and has_traceback for _, has_body, has_traceback in observed)
    if not baseline():
        assert result.status == "STOPPED"
        assert result.error is body
        assert isinstance(body.__cause__, ReleaseFailed)
        assert observed == [
            (name, True, True) for name in ("transaction", "session") if mode in {name, "both"}
        ]
        assert original_calls == ["transaction", "session"]
        assert_permanent(guarded)


@pytest.mark.parametrize("bounded_engine", [2], indirect=True)
async def test_independent_attempts_share_pool_without_sharing_state(
    bounded_engine, monkeypatch, record_property
):
    engine = bounded_engine
    source = async_sessionmaker(engine)
    installed = []
    listen = event.listen

    def watch(target, name, callback, *args, **kwargs):
        if (
            target is engine.pool
            and name == "checkout"
            and callback.__module__ != observe.__module__
        ):
            installed.append(callback)
        return listen(target, name, callback, *args, **kwargs)

    monkeypatch.setattr(event, "listen", watch)
    first, second = protect(source), protect(source)
    assert protect(first) is first and protect(second) is second
    ordinary = source()
    connected, finish = asyncio.Event(), asyncio.Event()
    pids, orphaned, steps = [], [], []
    fault = ExitFault("stop first while second already holds the other slot")

    async def ordinary_pid(session):
        return await session.scalar(text("SELECT pg_backend_pid()"))

    async def other():
        try:
            async with second.begin() as session:
                pids.append(await ordinary_pid(session))
                steps.append("healthy acquired")
                connected.set()
                await wait(finish)
                assert await ordinary_pid(session) == pids[0]
                steps.append("healthy reused same backend")
        finally:
            connected.set()

    async def one():
        async with first.begin() as session:
            pids.append(await ordinary_pid(session))
            steps.append("faulted acquired")

            def checkin_once(_dbapi_connection, entry):
                orphaned.append(entry)
                steps.append("faulted checkin raised")
                raise fault

            event.listen(engine.pool, "checkin", checkin_once, once=True)

    try:
        task = asyncio.create_task(other())
        try:
            await wait(connected)
            if not pids:
                await task
            async with asyncio.timeout(2):
                ordinary_backend = await ordinary_pid(ordinary)
                assert ordinary_backend != pids[0]
                await ordinary.close()
                steps.append("ordinary released")
            result = await observe(engine, first, one, reserved=1, fresh_limit=0.075)
            steps.append(result.detail)
            assert_permanent(first)
        finally:
            finish.set()
            async with asyncio.timeout(2):
                await task
    finally:
        await ordinary.close()
        record_property("steps", repr(steps))
    assert ordinary_factory(second) is source
    strand = engine.pool.checkedout()
    if orphaned:
        record_property("reclaim", await retire_stranded_record(engine, orphaned[0]))
    result.record(
        record_property,
        f"ordinary checkout overlapped the healthy attempt on another backend, two concurrent attempts used distinct backend PIDs={len(set(pids)) == 2}, "
        f"observer registrations={len(installed)}, healthy attempt released, remaining count={strand}",
    )
    assert len(set(pids)) == 2 and not installed
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_provider_session_archive_after_failed_registration_exit(
    bounded_engine, monkeypatch, record_property
):
    await exercise_registration(bounded_engine, monkeypatch, record_property)


async def exercise_registration(
    engine, monkeypatch, record_property, *, public_exit=False, mask=False
):
    """Run the actual creator, App registration store and archive HTTP port."""
    source = async_sessionmaker(engine)
    async with asyncio.timeout(2), source.begin() as setup:
        tenant = (await make_tenant(setup)).id
    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(source)) if public_exit else protect(source)
    fault = ExitFault("App registration checkin")
    register = sessions.register_app_session_vault
    sent = []
    orphaned = []
    registered = []

    async def registration(session, **kwargs):
        await register(session, **kwargs)
        registered.append(kwargs["session_id"])

        def checkin(_dbapi_connection, entry):
            orphaned.append(entry)
            raise fault

        if not public_exit:
            event.listen(engine.pool, "checkin", checkin, once=True)

    def returns(value):
        async def answer(*args, **kwargs):
            return value

        return answer

    metadata = {"daimon_tenant": str(tenant)}
    session_id = f"sess_public_{int(mask)}" if public_exit else "sess_1"
    native = ma_session(id=session_id, metadata=metadata).model_dump(mode="json")

    def http(request):
        sent.append((request.method, request.url.path, engine.pool.checkedout()))
        if request.method == "POST" and request.url.path in {
            "/v1/sessions",
            f"/v1/sessions/{session_id}/archive",
        }:
            return httpx.Response(200, json=native)
        pytest.fail(f"unexpected provider request {request.method} {request.url.path}")

    archive_app = AsyncMock(return_value=None)
    callbacks = {
        "_session_app_mode": returns(True),
        "effective_app_grant_view": returns((("example-grant",), None, None, ())),
        "create_session_vault": returns("vlt_1"),
        "mirror_stored_credentials": returns(None),
        "upload_env_and_mount": returns(None),
        "ensure_memory_store_and_mount": returns(
            {"type": "memory_store", "memory_store_id": "memstore_test"}
        ),
        "prepare_app_access": returns(AppSessionAccess((), (), None)),
        "add_app_credentials": returns(None),
        "register_app_session_vault": registration,
        "finish_app_delivery": returns(None),
        "archive_app_vault": archive_app,
    }
    for name, callback in callbacks.items():
        monkeypatch.setattr(sessions, name, callback)

    faulted = []
    patch_public_transaction(monkeypatch, fault, lambda: registered, faulted, enabled=public_exit)

    async def operation():
        async with build_fake_anthropic(http) as client:
            await sessions.create_session(
                client,
                agent=ma_agent(),
                environment=ma_environment(),
                tenant_id=tenant,
                agent_uuid=uuid.UUID(int=42),
                session_factory=guarded,
                tool_safety=OPEN_TOOL_SAFETY,
            )

    result = await observe(engine, guarded, masked_operation(boundary, operation, mask))
    if (
        not baseline()
        and (orphaned or faulted)
        and any(path.endswith("/archive") for _, path, _ in sent)
    ):
        result.status = "UNSAFE"
    if orphaned:
        record_property("reclaim", await retire_stranded_record(engine, orphaned[0]))
    result.record(
        record_property,
        f"real App registration={registered}, provider HTTP and checkout count={sent}",
    )
    assert registered == [session_id]
    if baseline():
        return
    archive_app.assert_not_called()
    if public_exit:
        assert faulted == [None] and result.error is fault
    assert result.status == ("ORDINARY" if baseline() else "STOPPED")
    assert sent == [("POST", "/v1/sessions", 0)]


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize("mode", ["app_vault", "relay_vault"])
async def test_unreturnable_vault_exit_blocks_real_archive(
    bounded_engine, mode, monkeypatch, record_property
):
    await exercise_vault(bounded_engine, mode, monkeypatch, record_property)


async def exercise_vault(
    engine, mode, monkeypatch, record_property, *, public_exit=False, mask=False
):
    source = async_sessionmaker(engine)
    async with source.begin() as setup:
        tenant = await make_tenant(setup)
        account = await make_account(setup, tenant=tenant)
    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(source)) if public_exit else protect(source)
    clone = on_engine(guarded, engine)
    actions, stranded, sql, sql_at_fault = [], [], [], []
    fault = ExitFault("credential check-in")

    def checkin(_dbapi, entry):
        stranded.append(entry)
        sql_at_fault.append(len(sql))
        raise fault

    active = False

    def before_sql(*_):
        if active:
            sql.append("statement")

    def http(request):
        actions.append((request.method, request.url.path))
        if request.url.path == "/v1/vaults" and request.method == "POST":
            if not public_exit:
                event.listen(engine.pool, "checkin", checkin, once=True)
            return httpx.Response(
                200,
                json=vault_obj(
                    "vlt_test", json.loads(request.content)["display_name"], "2026-04-24T00:00:00Z"
                ),
            )
        if request.url.path == "/v1/vaults/vlt_test/credentials" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_test",
                    "type": "credential",
                    "vault_id": "vlt_test",
                    "auth": {"type": "static_bearer", "mcp_server_url": "https://example.test/mcp"},
                    "created_at": "2026-04-24T00:00:00Z",
                    "archived_at": None,
                    "metadata": {},
                },
            )
        if baseline() and request.url.path == "/v1/vaults/vlt_test/archive":
            return httpx.Response(200, json=vault_obj("vlt_test", "test", "2026-04-24T00:00:00Z"))
        pytest.fail(f"unexpected provider request {request.method} {request.url.path}")

    faulted = []

    def armed():
        if not actions:
            return False
        sql_at_fault.append(len(sql))
        return True

    patch_public_transaction(monkeypatch, fault, armed, faulted, enabled=public_exit)

    async def operation():
        async with build_fake_anthropic(http) as client:
            if mode == "app_vault":
                await github_app_session.create_session_vault(
                    client,
                    tenant_id=tenant.id,
                    agent_id=uuid.UUID(int=42),
                    account_id=account.id,
                    public_url="https://example.test/mcp",
                    jwt_secret=b"credential-test-key-for-local-fixtures",
                    sessionmaker=guarded,
                )
            else:
                await mcp_vault.create_relay_vault(
                    client,
                    session_factory=guarded,
                    agent_id=uuid.UUID(int=42),
                    account_id=account.id,
                    jwt_secret=b"credential-test-key-for-local-fixtures",
                    relay_urls=["https://example.test/mcp"],
                    relay=RelayBinding("example"),
                    now=datetime.now(UTC),
                    scope=resource_scope(tenant_id=str(tenant.id), account_id=str(account.id)),
                )

    async def watched_operation():
        nonlocal active
        active = True
        try:
            await operation()
        finally:
            active = False

    event.listen(engine.sync_engine, "before_cursor_execute", before_sql)
    try:
        result = await observe(engine, guarded, masked_operation(boundary, watched_operation, mask))
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", before_sql)
        if stranded:
            event.remove(engine.pool, "checkin", checkin)
            await retire_stranded_record(engine, stranded[0])
    result.record(
        record_property, f"HTTP actions={actions}, SQL at fault/end={sql_at_fault}/{len(sql)}"
    )
    if baseline():
        return
    if public_exit:
        assert faulted == [None] and result.error is fault
    assert result.status == "STOPPED" and sql_at_fault == [len(sql)] and sql
    expected = [("POST", "/v1/vaults")]
    if mode == "app_vault":
        expected.append(("POST", "/v1/vaults/vlt_test/credentials"))
    assert actions == expected
    assert_permanent(guarded, clone)


@pytest.mark.parametrize("bounded_engine", [2], indirect=True)
async def test_primary_survives_permanent_stop(bounded_engine, monkeypatch, record_property):
    await exercise_primary(bounded_engine, monkeypatch, record_property, mask=True)


async def exercise_primary(engine, monkeypatch, record_property, *, public_exit=False, mask=False):
    source = async_sessionmaker(engine)
    async with source.begin() as setup:
        tenant = await make_tenant(setup)
        account = await make_account(setup, tenant=tenant)
        row = await make_thread_session(
            setup, tenant=tenant, account=account, thread_id="predecessor", ma_session_id="sess_old"
        )
    deps = plain_turn_deps(None, source)
    admission = Admission(
        account_id=account.id,
        agent=ma_agent(),
        environment=ma_environment(),
        config=ResolvedConfig(agent_name="example", environment_name="example"),
    )
    desired = SessionSnapshot(
        ma_agent_id=admission.agent.id,
        model_id=admission.agent.model.id,
        environment_id=admission.environment.id,
        agent_version=admission.agent.version,
        agent_name=admission.agent.name,
        system_sha256=None,
        skills_sha256="",
        tools_sha256="",
        mcp_servers_sha256="",
        env_sha256=None,
        repo_url=None,
        repo_branch=None,
        memory_store_id=None,
        vault_id=None,
    )
    observations = []

    async def probe(mode):
        original = DaimonError(f"{mode} original")
        mask_error = HTTPExitFault("HTTP exit mask")
        failing = ExitFault("checkout could not return")
        stranded, actions, attempted, masking = [], [], [], []
        boundary = ExitStack()
        guarded = boundary.enter_context(creation_sessions(source))

        def checkin(_dbapi, entry):
            stranded.append(entry)
            actions.append("check-in failed")
            raise failing

        def checkout(*_):
            attempted.append("checkout")

        class Client(httpx.AsyncClient):
            async def __aexit__(self, *triple):
                await super().__aexit__(*triple)
                if mask and triple[0] is not None:
                    masking.append(type(triple[1]).__name__)
                    raise mask_error from None

        subject = None

        async def create(*_args, **_kwargs):
            nonlocal subject
            event.listen(engine.pool, "checkout", checkout)
            with boundary:
                async with Client(transport=httpx.MockTransport(lambda _: httpx.Response(204))):
                    async with guarded() as session:
                        subject = session
                        await session.scalar(text("SELECT 1"))
                        if not public_exit:
                            event.listen(engine.pool, "checkin", checkin, once=True)
                        raise original

        async def run():
            ops = SessionOps(get_live_thread_session, create, bind_record=lambda *_a, **_kw: None)
            inputs = dict(
                ops=ops,
                tenant_id=tenant.id,
                platform="discord",
                thread_id=mode,
                session_account_id=account.id,
            )
            try:
                if mode == "fresh":
                    await prepare_session_for_turn(
                        deps, admission, **inputs, external_user_id="user-1", reuse_existing=False
                    )
                else:
                    await _run_replacement(
                        deps,
                        admission,
                        **inputs,
                        row=row,
                        recorded=None,
                        desired=desired,
                        reasons=(),
                        fresh_start=True,
                        transfer=None,
                        deadline=datetime.now(UTC),
                        now=datetime.now(UTC),
                    )
            finally:
                if event.contains(engine.pool, "checkout", checkout):
                    event.remove(engine.pool, "checkout", checkout)

        original_exit = AsyncSession.__aexit__

        async def fail(session, *triple):
            await original_exit(session, *triple)
            if session is subject and triple[1] is original:
                actions.append("session exit failed")
                raise failing

        try:
            with monkeypatch.context() as patch:
                if public_exit:
                    patch.setattr(AsyncSession, "__aexit__", fail)
                result = await observe(engine, guarded, run)
        finally:
            if stranded:
                event.remove(engine.pool, "checkin", checkin)
                await retire_stranded_record(engine, stranded[0])
        observations.append(
            f"{mode}: {result.detail}; same primary={result.error is original}; "
            f"HTTP exit saw={masking}; checkouts from creation={attempted}; {actions}"
        )
        record_property(mode, observations[-1])
        if baseline():
            return
        assert result.status == "STOPPED" and result.error is original
        assert isinstance(original.__cause__, ReleaseFailed)
        assert attempted == ["checkout"] and masking == (["ReleaseFailed"] if mask else [])
        assert actions == (["session exit failed"] if public_exit else ["check-in failed"])
        assert_permanent(guarded)

    for mode in ("fresh", "replacement"):
        await probe(mode)
    record_property("detail", " | ".join(observations))


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_guard_remains_closed_inside_recovery(bounded_engine, record_property):
    engine = bounded_engine
    observations = []

    async def probe(phase):
        guarded = protect(async_sessionmaker(engine))
        actions, stranded, checkouts = [], [], []
        fault = ExitFault(f"{phase} check-in")
        phases = ("router", "receiver_revocation", "app_revocation")

        def checkin(_dbapi, entry):
            stranded.append(entry)
            raise fault

        def checkout(*_):
            checkouts.append("checkout")

        def http(request):
            actions.append((request.method, request.url.path))
            return httpx.Response(204)

        async def recovery():
            for current in phases[phases.index(phase) :]:
                actions.append(current)
                if current == "router":
                    await sessions._close_github_router_session(guarded, uuid.UUID(int=1))
                elif current == "receiver_revocation":
                    async with guarded() as session, session.begin():
                        await revoke_mcp_token(session, jti=uuid.UUID(int=2), now=datetime.now(UTC))
                else:
                    async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
                        await github_app_session.revoke_app_access(guarded, client, app_access())
            actions.append("later action")

        async def run():
            try:
                await finish_door_recovery(guarded, recovery)
                actions.append("fallback")
            finally:
                event.remove(engine.pool, "checkout", checkout)

        event.listen(engine.pool, "checkout", checkout)
        event.listen(engine.pool, "checkin", checkin, once=True)
        try:
            result = await observe(engine, guarded, run)
        finally:
            event.remove(engine.pool, "checkin", checkin)
            if stranded:
                await retire_stranded_record(engine, stranded[0])
        observations.append(f"{phase}: {result.detail}; actions={actions}; checkouts={checkouts}")
        expected = [phase]
        if phase == "app_revocation":
            expected.append(("DELETE", "/installation/token"))
        if baseline():
            return
        assert result.status == "STOPPED" and actions == expected and checkouts == ["checkout"]
        assert_permanent(guarded)

    for phase in ("router", "receiver_revocation", "app_revocation"):
        await probe(phase)
    record_property("detail", " | ".join(observations))


@pytest.mark.parametrize("mask", [False, True])
@pytest.mark.parametrize(
    ("owner", "bounded_engine"),
    [
        pytest.param("placement_switch", 1, id="placement_switch"),
        pytest.param("placement_snapshot", 1, id="placement_snapshot"),
        pytest.param("guardrail", 1, id="guardrail"),
        pytest.param("open_router", 1, id="open_router"),
        pytest.param("close_router", 1, id="close_router"),
        pytest.param("skill_name", 1, id="skill_name"),
        pytest.param("revoke_app", 1, id="revoke_app"),
        pytest.param("revoke_app_later", 1, id="revoke_app_later"),
        pytest.param("registration", 1, id="registration"),
        pytest.param("app_vault", 1, id="app_vault"),
        pytest.param("relay_vault", 1, id="relay_vault"),
        pytest.param("memory", 1, id="memory"),
        pytest.param("partial_mint", 1, id="partial_mint"),
        pytest.param("replacement", 2, id="replacement"),
        pytest.param("fence_retry", 1, id="fence_retry"),
    ],
    indirect=["bounded_engine"],
)
async def test_real_exit_failure_stops_every_cleanup_owner(
    bounded_engine,
    owner,
    mask,
    monkeypatch,
    record_property,
):
    engine = bounded_engine
    options = dict(public_exit=True, mask=mask)
    if owner == "registration":
        await exercise_registration(engine, monkeypatch, record_property, **options)
        return
    if owner in {"app_vault", "relay_vault"}:
        await exercise_vault(engine, owner, monkeypatch, record_property, **options)
        return
    if owner == "replacement":
        await exercise_primary(engine, monkeypatch, record_property, **options)
        return
    if owner not in {"memory", "partial_mint", "fence_retry"}:
        await exercise_helper(engine, owner, monkeypatch, record_property, **options)
        return

    source = async_sessionmaker(engine)
    boundary = ExitStack()
    factory = boundary.enter_context(creation_sessions(source))
    fault = ExitFault(owner)
    events = []
    faulted = []
    if owner == "memory":
        async with source.begin() as setup:
            tenant_id = (await make_tenant(setup)).id
        agent_id = uuid.uuid4()

        async def create(*args, **kwargs):
            events.append("create memory")
            return SimpleNamespace(id="memstore_test")

        async def delete(*args, **kwargs):
            events.append("delete memory")

        monkeypatch.setattr(memory_resource, "create_memory_store", create)
        monkeypatch.setattr(memory_resource, "delete_memory_store", delete)

        async def operation():
            await memory_resource.ensure_memory_store_and_mount(
                None,
                factory,
                tenant_id=tenant_id,
                agent_id=agent_id,
                agent_name="example",
            )

        expected_events = ["create memory"]
    elif owner == "partial_mint":
        tenant_id, agent_id = await seed_app_permission_groups(source)
        monkeypatch.setattr(github_app_session, "build_app_jwt", lambda *_a, **_kw: "fixture")
        fernet = make_fernet()

        def respond(request):
            events.append(request.method)
            if events == ["POST"]:
                return httpx.Response(201, json={"token": "token-1"})
            if events == ["POST", "POST"]:
                return httpx.Response(503)
            return httpx.Response(204)

        async def operation():
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                await github_app_session.prepare_app_access(
                    factory,
                    client,
                    tenant_id=tenant_id,
                    agent_id=agent_id,
                    account_id=None,
                    provisional_session_id="test-session",
                    config=GithubAppSettings(app_id="123", private_key=SecretStr("fixture")),
                    fernet=fernet,
                    cache=PermissionCache(),
                )

        expected_events = ["POST", "POST"]
    else:
        primary = FenceUnavailable(asyncio.get_running_loop().time() + 1)

        async def fail_fence():
            async with factory.begin() as db:
                await db.scalar(text("SELECT 1"))
                events.append("fence acquisition")
                raise primary

        async def operation():
            await retry_fences(masked_operation(boundary, fail_fence, mask))

        expected_events = ["fence acquisition"]

    patch_public_transaction(
        monkeypatch,
        fault,
        lambda: events == expected_events,
        faulted,
        enabled=True,
    )
    operation_to_observe = (
        operation if owner == "fence_retry" else masked_operation(boundary, operation, mask)
    )
    result = await observe(engine, factory, operation_to_observe)
    result.record(record_property, f"owner={owner}; events={events}; fault hits={len(faulted)}")
    if baseline():
        assert len(faulted) == 1
        return
    assert result.status == "STOPPED" and events == expected_events and len(faulted) == 1
    if owner == "fence_retry":
        assert result.error is primary and isinstance(primary.__cause__, ReleaseFailed)
    elif owner == "partial_mint":
        assert isinstance(result.error, github_app_session.GitHubTokenMintUnavailable)
    else:
        assert result.error is fault
