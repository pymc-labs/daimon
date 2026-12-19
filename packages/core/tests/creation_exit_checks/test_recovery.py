"""Existing recovery handlers exercised with real failed PostgreSQL check-ins."""

import asyncio
import json
import sys
import uuid
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core import github_app_session, mcp_vault, memory_resource, sessions
from daimon.core._models import FeatureValue
from daimon.core.call_place import CallPlace
from daimon.core.config import GithubAppSettings, McpSettings
from daimon.core.errors import DaimonError
from daimon.core.features.snapshot import FeaturePlace, place_guardrail
from daimon.core.github_app_session import AppSessionAccess, AppToken
from daimon.core.github_requester_access import PermissionCache
from daimon.core.mcp_identity import RelayBinding
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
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
from daimon.core.stores import github_issued_tokens, github_router_sessions
from daimon.core.stores.agent_memory_stores import get_memory_store_id
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.tool_safety import OPEN_TOOL_SAFETY
from daimon.core.turn.admission import Admission
from daimon.testing.builders import plain_turn_deps
from daimon.testing.crypto import make_fernet
from daimon.testing.db import sibling_nullpool_engine
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.shared_helpers import vault_obj
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session
from pydantic import HttpUrl, SecretStr
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker

from ..github_app_setup import seed_app_permission_groups
from .evidence import (
    assert_permanent,
    baseline,
    join,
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


def masked_operation(boundary, operation, mask, http_masks):
    class Mask(httpx.AsyncClient):
        async def __aexit__(self, *triple):
            await super().__aexit__(*triple)
            if triple[0] is not None:
                http_masks.append("HTTP exit masked error")
                raise HTTPExitFault("HTTP exit mask") from None

    async def run():
        with boundary:
            if mask:
                async with Mask(transport=httpx.MockTransport(lambda _: httpx.Response(204))):
                    await operation()
            else:
                await operation()

    return run


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_creation_boundary_rejects_swallowed_exit(bounded_engine, monkeypatch):
    source = async_sessionmaker(bounded_engine)
    fault = ExitFault("creation transaction exit")
    faulted = []
    patch_public_transaction(monkeypatch, fault, lambda: True, faulted, enabled=True)

    async def operation(guarded):
        try:
            async with guarded.begin() as db:
                await db.scalar(text("SELECT 1"))
        except ReleaseFailed:
            return
        pytest.fail("the transaction exit did not raise ReleaseFailed")

    with pytest.raises(ExitFault) as caught, creation_sessions(source) as guarded:
        await operation(guarded)
    assert caught.value is fault, "the creation boundary must surface the original exit fault"
    assert faulted == [None], "the transaction must finish before the injected exit fault"
    assert_permanent(guarded)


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

    target = 2 if helper == "placement_snapshot" else 1
    checkins, acquisitions, events, http_masks, orphaned = [], [], [], [], []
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
            await decide_operation(guarded, caller, operation, clock=lambda: datetime.now(UTC))
        elif helper == "guardrail":
            await place_guardrail(guarded, None, FeaturePlace(tenant, "discord"), "spaces")
        elif helper == "open_router":
            await sessions._open_github_router(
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
            await sessions._close_github_router_session(guarded, uuid.UUID(int=1))
        elif helper == "skill_name":
            await sessions._channel_skill_name(guarded, tenant_id=tenant, skill_id="skill-1")
        else:
            async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
                await github_app_session.revoke_app_access(guarded, client, app_access())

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

    run_operation = masked_operation(boundary, operation, mask, http_masks)

    async def run():
        nonlocal active
        active = True
        try:
            await run_operation()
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
        f"checkouts={len(acquisitions)}, check-in callbacks={checkins}, provider actions={events}, "
        f"HTTP masks={len(http_masks)}, "
        f"fixture pool count={stranded}, fresh after fault removal={fresh}",
    )
    if baseline():
        return
    assert result.status == "STOPPED", result.detail
    assert len(acquisitions) == target, "no new checkout may follow the failed exit"
    expected_actions = [("DELETE", "/installation/token")] if helper == "revoke_app" else []
    assert events == expected_actions, f"unexpected provider actions: {events}"
    assert len(http_masks) == int(mask), "the HTTP mask must run only when requested"
    if public_exit:
        assert len(fault_hits) == 1, "the intended exit must fail once"
        assert result.error is (fault_hits[0] or fault), "the original error must survive"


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


async def app_creator_args(source):
    tenant, agent_id = await seed_app_permission_groups(source)
    async with source.begin() as setup:
        tenant_row = await get_tenant(setup, tenant)
        assert tenant_row is not None
        account_id = (await make_account(setup, tenant=tenant_row)).id
    return {
        "tenant_id": tenant,
        "agent_uuid": agent_id,
        "account_id": account_id,
        "fernet": make_fernet(),
        "mcp_settings": McpSettings(
            public_url=HttpUrl("https://example.test/mcp"), jwt_secret=SecretStr("x" * 32)
        ),
        "github_mcp_router": True,
    }


@pytest.fixture
def app_creation_script(bounded_engine, monkeypatch):
    from mux.testing.isolated_sdk import build_async_anthropic

    source = async_sessionmaker(bounded_engine)
    requests, archives, accepted, chat_jtis = [], [], [], []
    public_url = "https://example.test/mcp"
    router_url = github_router_url(public_url)
    vault = vault_obj("vlt_test", "example", "2026-04-24T00:00:00Z")

    async def run(args, at_request, *, stale=False, reject=False):
        async def http(request):
            method, path = request.method, request.url.path
            requests.append((method, path))
            if (method, path) == ("POST", "/v1/vaults"):
                return httpx.Response(200, json=vault)
            if path == "/v1/vaults/vlt_test/archive" and method == "POST":
                await at_request("archive")
                archives.append(path)
                return httpx.Response(200, json=vault)
            credential = {
                "id": "vcrd_test",
                "type": "credential",
                "vault_id": "vlt_test",
                "auth": {"type": "static_bearer", "mcp_server_url": router_url},
                "created_at": "2026-04-24T00:00:00Z",
                "archived_at": None,
                "metadata": {},
            }
            if path == "/v1/vaults/vlt_test/credentials":
                if method == "GET":
                    await at_request("listing")
                    return httpx.Response(
                        200, json={"data": [credential] if stale else [], "next_page": None}
                    )
                assert method == "POST"
                payload = json.loads(request.content)
                url = payload["auth"]["mcp_server_url"]
                if url == router_url:
                    if reject:
                        return httpx.Response(400, json={"error": {"message": "refused"}})
                    accepted.append(path)
                    await at_request("accepted_post")
                else:
                    assert url == public_url
                    chat_jtis.append(uuid.UUID(payload["metadata"]["daimon_chat_jti"]))
                    await at_request("chat_post")
                credential["auth"]["mcp_server_url"] = url
                return httpx.Response(200, json=credential)
            if (method, path) == ("DELETE", "/v1/vaults/vlt_test/credentials/vcrd_test"):
                await at_request("stale_delete")
                return httpx.Response(200, json={"id": "vcrd_test", "type": "credential_deleted"})
            pytest.fail(f"unexpected provider request {method} {path}")

        async def app_mode(*args, **kwargs):
            return True

        monkeypatch.setattr(sessions, "_session_app_mode", app_mode)
        agent = ma_agent(
            mcp_servers=[{"name": "github", "type": "url", "url": GITHUB_COPILOT_MCP_URL}]
        )
        with creation_sessions(source) as guarded:
            async with build_async_anthropic(
                transport=httpx.MockTransport(http),
                api_key="test",
                base_url="https://example.test",
                headers={},
                max_retries=0,
            ) as client:
                await sessions.create_session(
                    client,
                    agent=agent,
                    environment=ma_environment(),
                    session_factory=guarded,
                    tool_safety=OPEN_TOOL_SAFETY,
                    **args,
                )

    return source, run, requests, archives, accepted, chat_jtis


class HeldOperation:
    def __init__(self):
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.interruption = None

    async def hold(self):
        self.entered.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError as error:
            self.interruption = error
            self.cancelled.set()
            raise


async def wait_for_event_or_caller(event, caller):
    waiter = asyncio.create_task(event.wait())
    try:
        async with asyncio.timeout(2):
            await asyncio.wait((waiter, caller), return_when=asyncio.FIRST_COMPLETED)
        return event.is_set()
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize(
    ("point", "interrupt"),
    [
        pytest.param(point, interrupt, id=f"{point}-{interrupt.__name__}")
        for point in ("before_commit", "after_commit", "session_close")
        for interrupt in (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    ]
    + [
        ("listing", asyncio.CancelledError),
        ("stale_delete", asyncio.CancelledError),
        ("accepted_post", asyncio.CancelledError),
        ("rejected_post", asyncio.CancelledError),
        ("failed_exit", None),
    ],
)
async def test_protected_router_open_cancellation_closes_committed_record(
    bounded_engine, monkeypatch, app_creation_script, point, interrupt
):
    source, create_session, requests, archives, accepted, _ = app_creation_script
    args = await app_creator_args(source)
    original_create = github_router_sessions.create
    async with source.begin() as db:
        unrelated, _ = await original_create(
            db,
            tenant_id=args["tenant_id"],
            agent_id=args["agent_uuid"],
            account_id=args["account_id"],
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
    routers, closes = [], []
    router_db = None
    router_transaction_finished = False
    original_exit = AsyncSessionTransaction.__aexit__
    original_close = AsyncSession.close
    close_local = github_router_sessions.close_local
    first, cleanup = HeldOperation(), HeldOperation()
    fault = ExitFault("router transaction exit")
    injected = interrupt("first") if interrupt is not None else None
    deferred = asyncio.Event()
    delivered = []
    shield = asyncio.shield
    caller = None

    async def capture(db, **kwargs):
        nonlocal router_db
        result = await original_create(db, **kwargs)
        router_db = db
        routers.append(result)
        return result

    async def transaction_exit(transaction, *triple):
        nonlocal router_transaction_finished
        matches = transaction.session is router_db
        if matches and point == "before_commit":
            await first.hold()
        await original_exit(transaction, *triple)
        if matches and point == "after_commit":
            await first.hold()
        if matches:
            router_transaction_finished = True
        if matches and point == "failed_exit":
            raise fault

    async def session_close(db):
        await original_close(db)
        if db is router_db and point == "session_close":
            await first.hold()

    async def close_router(db, *, router_session_id):
        closes.append(router_session_id)
        await close_local(db, router_session_id=router_session_id)
        if point != "rejected_post":
            await cleanup.hold()
        else:
            await first.hold()

    async def at_request(name):
        if name == point:
            await first.hold()

    async def intercept(awaitable):
        try:
            if (
                asyncio.current_task() is caller
                and point in {"before_commit", "after_commit", "session_close"}
                and router_db is not None
                and (point != "session_close" or router_transaction_finished)
                and not first.release.is_set()
                and not deferred.is_set()
                and interrupt is not asyncio.CancelledError
            ):
                await first.entered.wait()
                deferred.set()
                raise injected
            return await shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is caller:
                delivered.append(error)
                deferred.set()
            raise

    monkeypatch.setattr(github_router_sessions, "create", capture)
    monkeypatch.setattr(github_router_sessions, "close_local", close_router)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", transaction_exit)
    monkeypatch.setattr(AsyncSession, "close", session_close)
    monkeypatch.setattr(asyncio, "shield", intercept)

    async def invoke():
        try:
            await create_session(
                args, at_request, stale=point == "stale_delete", reject=point == "rejected_post"
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit, ExitFault) as error:
            return error
        pytest.fail("creation returned")

    caller = asyncio.create_task(invoke())
    if point == "failed_exit":
        assert await join(caller) is fault
    else:
        try:
            assert await wait_for_event_or_caller(first.entered, caller)
            if interrupt is asyncio.CancelledError:
                assert caller.cancel("first")
            if point in {"before_commit", "after_commit", "session_close", "rejected_post"}:
                deferred_or_cancelled = await wait_for_event_or_caller(deferred, caller)
                assert deferred_or_cancelled, "the held database operation received cancellation"
                assert not first.cancelled.is_set()
            first.release.set()
            if point != "rejected_post" and await wait_for_event_or_caller(cleanup.entered, caller):
                deferred.clear()
                assert caller.cancel("second")
                assert await wait_for_event_or_caller(deferred, caller), (
                    "the compensating SQL received cancellation"
                )
                assert not cleanup.cancelled.is_set()
                assert not caller.done()
                assert archives == []
        finally:
            first.release.set()
            cleanup.release.set()
            error = await join(caller)
        assert isinstance(error, interrupt)
        if injected is not None and interrupt is not asyncio.CancelledError:
            assert error is injected
        elif first.interruption is not None:
            assert error is first.interruption
        else:
            assert error is delivered[0]

    ((created, bearer),) = routers
    observer = sibling_nullpool_engine(bounded_engine)
    try:
        async with async_sessionmaker(observer)() as db:
            row = await github_router_sessions.get(db, router_session_id=created.id)
            assert row is not None
            if point == "accepted_post":
                assert await github_router_sessions.verify(db, bearer=bearer) is None
            assert (row.closed_at is None) is (point == "failed_exit"), (
                "the committed router's close state differs from the exit outcome"
            )
            other = await github_router_sessions.get(db, router_session_id=unrelated.id)
            assert other == unrelated
    finally:
        await observer.dispose()
    assert ("POST", "/v1/sessions") not in requests
    if point == "failed_exit":
        assert closes == [] and archives == [] and accepted == []
        assert ("GET", "/v1/vaults/vlt_test/credentials") not in requests
    else:
        assert closes == [created.id]
        assert archives == ["/v1/vaults/vlt_test/archive"]
    assert len(accepted) == int(point == "accepted_post")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize(
    "point",
    [
        "chat_post",
        "chat_commit",
        "caller_vault",
        "ordinary_failure",
        "failed_close",
        "archive_error",
    ],
)
async def test_protected_early_cancellation_finishes_cleanup(
    bounded_engine, monkeypatch, app_creation_script, point
):
    from daimon.core import door_creation
    from daimon.core.stores.mcp_tokens import get_mcp_token
    from structlog.testing import capture_logs

    source, create_session, requests, archives, _, chat_jtis = app_creation_script
    args = await app_creator_args(source)
    early = HeldOperation()
    retry = HeldOperation()
    later = HeldOperation()
    deferred = asyncio.Event()
    shield = asyncio.shield
    caller = None
    delivered = []
    closes, revocations = [], []
    chat_db = close_db = None
    original_chat = github_app_session.chat_mcp_credential
    transaction_exit = AsyncSessionTransaction.__aexit__
    close_local = github_router_sessions.close_local
    revoke = door_creation.revoke_mcp_token
    body_fault = BodyFault("caller vault preparation")
    exit_fault = ExitFault("router close exit")

    async def issue_chat(db, **kwargs):
        nonlocal chat_db
        chat_db = db
        return await original_chat(db, **kwargs)

    async def exit_transaction(transaction, *triple):
        await transaction_exit(transaction, *triple)
        if point == "chat_commit" and transaction.session is chat_db:
            await early.hold()
        if point == "failed_close" and transaction.session is close_db:
            raise exit_fault

    async def prepare_caller(*args, **kwargs):
        if point in {"ordinary_failure", "archive_error"}:
            raise body_fault
        assert point in {"caller_vault", "failed_close"}
        await early.hold()

    async def close_router(db, *, router_session_id):
        nonlocal close_db
        close_db = db
        closes.append(router_session_id)
        await close_local(db, router_session_id=router_session_id)
        if point in {"caller_vault", "ordinary_failure"}:
            await retry.hold()

    async def revoke_chat(db, *, jti, now):
        revocations.append(jti)
        await revoke(db, jti=jti, now=now)
        if point == "chat_commit":
            await later.hold()
        elif point == "archive_error":
            await retry.hold()

    async def at_request(name):
        if point == name == "chat_post":
            await early.hold()
        if name == "archive":
            if point in {"chat_post", "chat_commit"}:
                await retry.hold()
            if point == "archive_error":
                raise BodyFault("provider archive failed")

    async def intercept(awaitable):
        try:
            return await shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is caller:
                delivered.append(error)
                deferred.set()
            raise

    monkeypatch.setattr(sessions, "ensure_agent_mcp_vault", prepare_caller)
    monkeypatch.setattr(github_router_sessions, "close_local", close_router)
    monkeypatch.setattr(github_app_session, "chat_mcp_credential", issue_chat)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
    monkeypatch.setattr(door_creation, "revoke_mcp_token", revoke_chat)
    monkeypatch.setattr(asyncio, "shield", intercept)

    async def invoke():
        try:
            await create_session(args, at_request)
        except (BodyFault, asyncio.CancelledError) as error:
            return error
        pytest.fail("creation returned")

    async def interrupt_cleanup(action, message):
        assert await wait_for_event_or_caller(action.entered, caller), "cleanup never started"
        deferred.clear()
        assert caller.cancel(message)
        assert await wait_for_event_or_caller(deferred, caller), (
            "the caller interrupted an eligible cleanup action"
        )
        assert not action.cancelled.is_set() and not caller.done()
        action.release.set()

    with capture_logs() as logs:
        caller = asyncio.create_task(invoke())
        try:
            if point not in {"ordinary_failure", "archive_error"}:
                assert await wait_for_event_or_caller(early.entered, caller)
                assert caller.cancel("first")
                if point == "chat_commit":
                    assert await wait_for_event_or_caller(deferred, caller)
                early.release.set()
            if point in {"caller_vault", "chat_post", "chat_commit", "ordinary_failure"}:
                await interrupt_cleanup(retry, "during cleanup")
            if point == "chat_commit":
                await interrupt_cleanup(later, "during chat revocation")
            if point == "archive_error":
                assert await wait_for_event_or_caller(retry.entered, caller)
                retry.release.set()
        finally:
            early.release.set()
            retry.release.set()
            later.release.set()
            error = await join(caller)
    if point == "archive_error":
        assert error is body_fault
    elif point in {"chat_commit", "ordinary_failure"}:
        assert error is delivered[0]
    else:
        assert error is early.interruption

    assert ("POST", "/v1/sessions") not in requests
    archive_requests = [path for method, path in requests if path.endswith("/archive")]
    assert len(archive_requests) == int(point != "failed_close")
    assert len(archives) == int(point not in {"archive_error", "failed_close"})
    warnings = [entry for entry in logs if entry["event"] == "session.door_cleanup_failed"]
    assert warnings == (
        [
            {
                "stage": "app_vault",
                "error_type": "APIConnectionError",
                "event": "session.door_cleanup_failed",
                "log_level": "warning",
            }
        ]
        if point == "archive_error"
        else []
    )
    stop_warnings = [entry for entry in logs if entry["event"] == "session.door_db_release_failed"]
    assert len(stop_warnings) == int(point == "failed_close")
    (jti,) = chat_jtis
    assert revocations == ([] if point in {"chat_post", "failed_close"} else [jti])
    observer = sibling_nullpool_engine(bounded_engine)
    try:
        async with async_sessionmaker(observer)() as db:
            if point in {"chat_post", "chat_commit"}:
                assert closes == []
                assert ("GET", "/v1/vaults/vlt_test/credentials") not in requests
            else:
                (router_id,) = closes
                router = await github_router_sessions.get(db, router_session_id=router_id)
                assert router is not None and router.closed_at is not None
            chat = await get_mcp_token(db, jti=jti)
            if point == "chat_post":
                assert chat is None
            else:
                assert chat is not None
                assert (chat.revoked_at is not None) is (point != "failed_close")
    finally:
        await observer.dispose()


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
        return {"auth": {}, "metadata": {"daimon_chat_jti": str(uuid.UUID(int=1))}}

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
    engine, monkeypatch, record_property, *, public_exit=False, mask=False, preparation_error=None
):
    """Run the creator and fail the router close or App registration exit."""
    source = async_sessionmaker(engine)
    creator_args = {}
    if preparation_error is None:
        async with asyncio.timeout(2), source.begin() as setup:
            tenant = (await make_tenant(setup)).id
        agent_id = uuid.UUID(int=42)
    else:
        creator_args = await app_creator_args(source)
        tenant = creator_args.pop("tenant_id")
        agent_id = creator_args.pop("agent_uuid")
    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(source)) if public_exit else protect(source)
    fault = ExitFault("App registration exit" if preparation_error is None else "router close exit")
    register = sessions.register_app_session_vault
    sent, later_requests, http_masks, orphaned, registered, closed_routers = [], [], [], [], [], []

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
    vault = vault_obj("vlt_test", "example", "2026-04-24T00:00:00Z")
    public_url = "https://example.test/mcp"

    def http(request):
        method, path = request.method, request.url.path
        if closed_routers:
            later_requests.append((method, path))
        sent.append((method, path, engine.pool.checkedout()))
        if preparation_error is not None:
            if (method, path) in {("POST", "/v1/vaults"), ("POST", "/v1/vaults/vlt_test/archive")}:
                return httpx.Response(200, json=vault)
            if (method, path) == ("GET", "/v1/vaults/vlt_test/credentials"):
                return httpx.Response(200, json={"data": [], "next_page": None})
            if (method, path) == ("POST", "/v1/vaults/vlt_test/credentials"):
                url = json.loads(request.content)["auth"]["mcp_server_url"]
                assert url in {public_url, github_router_url(public_url)}, (
                    "unexpected credential URL"
                )
                return httpx.Response(
                    200,
                    json={
                        "id": "vcrd_test",
                        "type": "credential",
                        "vault_id": "vlt_test",
                        "auth": {"type": "static_bearer", "mcp_server_url": url},
                        "created_at": "2026-04-24T00:00:00Z",
                        "archived_at": None,
                        "metadata": {},
                    },
                )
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
    if preparation_error is not None:
        close = github_router_sessions.close_local

        async def close_router(db, *, router_session_id):
            await close(db, router_session_id=router_session_id)
            closed_routers.append(router_session_id)

        async def fail_preparation(*args, **kwargs):
            raise preparation_error

        archive_app = AsyncMock(wraps=sessions.archive_app_vault)
        del callbacks["effective_app_grant_view"], callbacks["create_session_vault"]
        callbacks["ensure_agent_mcp_vault"] = fail_preparation
        callbacks["archive_app_vault"] = archive_app
        monkeypatch.setattr(github_router_sessions, "close_local", close_router)
    for name, callback in callbacks.items():
        monkeypatch.setattr(sessions, name, callback)

    faulted = []
    patch_public_transaction(
        monkeypatch, fault, lambda: registered or closed_routers, faulted, enabled=public_exit
    )

    async def operation():
        server = {"name": "github", "type": "url", "url": GITHUB_COPILOT_MCP_URL}
        agent = ma_agent(mcp_servers=[server]) if preparation_error is not None else ma_agent()
        async with build_fake_anthropic(http) as client:
            await sessions.create_session(
                client,
                agent=agent,
                environment=ma_environment(),
                tenant_id=tenant,
                agent_uuid=agent_id,
                session_factory=guarded,
                tool_safety=OPEN_TOOL_SAFETY,
                **creator_args,
            )

    result = await observe(engine, guarded, masked_operation(boundary, operation, mask, http_masks))
    record_property("http_masks", len(http_masks))
    if preparation_error is not None:
        cleanup = (archive_app.await_count, later_requests)
        record_property("app_vault_archives", archive_app.await_count)
        record_property("later_provider_requests", repr(later_requests))
        record_property("provider_requests", repr(sent))
        if baseline():
            return
        assert cleanup == (0, []), f"App vault archives and later provider requests: {cleanup}"
        assert [(method, path) for method, path, _ in sent] == [
            ("POST", "/v1/vaults"),
            ("POST", "/v1/vaults/vlt_test/credentials"),
            ("GET", "/v1/vaults/vlt_test/credentials"),
            ("POST", "/v1/vaults/vlt_test/credentials"),
        ], "the App vault and router credential must be created before caller-vault preparation"
        assert faulted == [None], "the router close transaction must exit before the fault"
        (router_id,) = closed_routers
        async with source() as db:
            record = await github_router_sessions.get(db, router_session_id=router_id)
        assert record is not None and record.closed_at is not None, "the router close must commit"
        assert result.status == "STOPPED", result.detail
        assert result.error is preparation_error, "the original preparation error must survive"
        assert len(http_masks) == int(mask), "the HTTP mask must run only when requested"
        return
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
    http_masks = []
    try:
        result = await observe(
            engine, guarded, masked_operation(boundary, watched_operation, mask, http_masks)
        )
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


async def exercise_app_revocation(engine, failed_on, monkeypatch, record_property, mask):
    source = async_sessionmaker(engine)
    agent_id = uuid.uuid4()
    fernet = make_fernet()
    tokens = []
    async with source.begin() as setup:
        tenant = await make_tenant(setup)
        for index in (1, 2, 3):
            row = await github_issued_tokens.create_pending(
                setup,
                tenant_id=tenant.id,
                agent_id=agent_id,
                session_id="test-session",
                installation_id=index,
                repo_ids=[index],
                permissions={"contents": "read"},
                grant_versions={f"grant:{index}": 1, f"authorization:{index}": 1},
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            token = f"test-token-{index}"
            await github_issued_tokens.store_token(
                setup, token_id=row.token_id, token=token, fernet=fernet
            )
            tokens.append(AppToken(row.token_id, token, index, (index,), "read", f"TOKEN_{index}"))

    boundary = ExitStack()
    guarded = boundary.enter_context(creation_sessions(source))
    requests, bookkeeping, faulted, http_masks = [], [], [], []
    fault = ExitFault("App token revocation exit")
    original_begin = guarded.begin

    def begin():
        bookkeeping.append("revocation transaction")
        return original_begin()

    def respond(request):
        requests.append((request.method, request.url.path))
        return httpx.Response(204)

    patch_public_transaction(
        monkeypatch, fault, lambda: len(bookkeeping) == failed_on, faulted, enabled=True
    )

    async def operation():
        with monkeypatch.context() as patch:
            patch.setattr(guarded, "begin", begin)
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                await github_app_session.revoke_app_access(
                    guarded, client, AppSessionAccess((), tuple(tokens), None)
                )

    result = await observe(engine, guarded, masked_operation(boundary, operation, mask, http_masks))
    record_property("provider_requests", repr(requests))
    record_property("bookkeeping_transactions", len(bookkeeping))
    record_property("http_masks", len(http_masks))
    if baseline():
        return
    delete = ("DELETE", "/installation/token")
    expected_requests = [delete] if failed_on == 1 else [delete, delete]
    assert (requests, len(bookkeeping)) == (expected_requests, failed_on), (
        f"provider requests: {requests}, bookkeeping transaction attempts: {len(bookkeeping)}"
    )
    assert faulted == [None], "bookkeeping must complete before the injected exit fault"
    assert result.status == "STOPPED", result.detail
    assert result.error is fault, "the original revocation exit fault must survive"
    assert len(http_masks) == int(mask), "the HTTP mask must run only when requested"


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
@pytest.mark.parametrize(
    "point", ["insert", "winner_exit", "loser_exit", "orphan_delete", "loser_delete"]
)
async def test_protected_memory_cancellation_preserves_only_the_winner(
    bounded_engine, monkeypatch, point
):
    from mux.testing.isolated_sdk import build_async_anthropic

    source = async_sessionmaker(bounded_engine)
    observer = sibling_nullpool_engine(bounded_engine)
    sibling = async_sessionmaker(observer)
    async with source.begin() as setup:
        tenant_id = (await make_tenant(setup)).id
    agent_id, unrelated_agent = uuid.uuid4(), uuid.uuid4()
    insert = memory_resource.insert_memory_store
    original_exit = AsyncSessionTransaction.__aexit__
    held_insert, held_delete = HeldOperation(), HeldOperation()
    started, completed, delivered = [], [], []
    insert_db = None
    deferred = asyncio.Event()
    shield = asyncio.shield
    caller = None

    async with sibling.begin() as db:
        await insert(
            db, tenant_id=tenant_id, agent_id=unrelated_agent, memory_store_id="memstore_other"
        )

    async def http(request):
        action = (request.method, request.url.path)
        if action == ("POST", "/v1/memory_stores"):
            started.append("create")
            if point.startswith("loser"):
                async with sibling.begin() as db:
                    await insert(
                        db, tenant_id=tenant_id, agent_id=agent_id, memory_store_id="memstore_rival"
                    )
            completed.append("create")
            return httpx.Response(
                200,
                json={
                    "id": "memstore_test",
                    "type": "memory_store",
                    "name": "example",
                    "description": None,
                    "metadata": {"daimon_tenant": str(tenant_id), "daimon_agent": str(agent_id)},
                    "created_at": "2026-04-24T00:00:00Z",
                    "updated_at": "2026-04-24T00:00:00Z",
                    "archived_at": None,
                },
            )
        assert action == ("DELETE", "/v1/memory_stores/memstore_test")
        started.append("delete")
        await held_delete.hold()
        completed.append("delete")
        return httpx.Response(200, json={"id": "memstore_test", "type": "memory_store_deleted"})

    async def bind(db, **kwargs):
        nonlocal insert_db
        insert_db = db
        winner = await insert(db, **kwargs)
        if point == "insert":
            await held_insert.hold()
        if point == "orphan_delete":
            raise BodyFault("memory binding failed")
        return winner

    async def exit_transaction(transaction, *triple):
        await original_exit(transaction, *triple)
        if transaction.session is insert_db and point in {"winner_exit", "loser_exit"}:
            await held_insert.hold()

    async def intercept(awaitable):
        try:
            return await shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is caller:
                delivered.append(error)
                deferred.set()
            raise

    monkeypatch.setattr(memory_resource, "insert_memory_store", bind)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
    monkeypatch.setattr(asyncio, "shield", intercept)

    async def invoke():
        try:
            with creation_sessions(source) as guarded:
                async with build_async_anthropic(
                    transport=httpx.MockTransport(http),
                    api_key="test",
                    base_url="https://example.test",
                    headers={},
                    max_retries=0,
                ) as client:
                    await memory_resource.ensure_memory_store_and_mount(
                        client,
                        guarded,
                        tenant_id=tenant_id,
                        agent_id=agent_id,
                        agent_name="example",
                    )
        except asyncio.CancelledError as error:
            return error
        pytest.fail("memory creation returned")

    async def cancel(message):
        deferred.clear()
        assert caller.cancel(message)
        assert await wait_for_event_or_caller(deferred, caller), "the caller interrupted deletion"
        assert not held_delete.cancelled.is_set() and not caller.done()

    try:
        caller = asyncio.create_task(invoke())
        try:
            if point in {"insert", "winner_exit", "loser_exit"}:
                assert await wait_for_event_or_caller(held_insert.entered, caller)
                assert caller.cancel("first")
                if point != "insert":
                    assert await wait_for_event_or_caller(deferred, caller)
                held_insert.release.set()
            if point != "winner_exit" or await wait_for_event_or_caller(
                held_delete.entered, caller
            ):
                assert await wait_for_event_or_caller(held_delete.entered, caller)
                await cancel("during delete")
                await cancel("again during delete")
        finally:
            held_insert.release.set()
            held_delete.release.set()
            error = await join(caller)
        expected = ["create"] if point == "winner_exit" else ["create", "delete"]
        assert started == completed == expected, "the winning store must never be deleted"
        assert error is (held_insert.interruption if point == "insert" else delivered[0])
        async with sibling() as db:
            assert (
                await get_memory_store_id(db, tenant_id=tenant_id, agent_id=agent_id)
                == {
                    "insert": None,
                    "winner_exit": "memstore_test",
                    "loser_exit": "memstore_rival",
                    "orphan_delete": None,
                    "loser_delete": "memstore_rival",
                }[point]
            )
            assert (
                await get_memory_store_id(db, tenant_id=tenant_id, agent_id=unrelated_agent)
                == "memstore_other"
            )
    finally:
        await observer.dispose()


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
    if owner == "close_router":
        await exercise_registration(
            engine,
            monkeypatch,
            record_property,
            preparation_error=BodyFault("caller vault preparation"),
            **options,
        )
        return
    if owner in {"revoke_app", "revoke_app_later"}:
        await exercise_app_revocation(
            engine, 1 if owner == "revoke_app" else 2, monkeypatch, record_property, mask
        )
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
    http_masks = []
    if owner == "memory":
        async with source.begin() as setup:
            tenant_id = (await make_tenant(setup)).id
        agent_id = uuid.uuid4()

        def respond(request):
            action = (request.method, request.url.path)
            if action == ("POST", "/v1/memory_stores"):
                events.append("create memory")
                return httpx.Response(
                    200,
                    json={
                        "id": "memstore_test",
                        "type": "memory_store",
                        "name": "example",
                        "description": None,
                        "metadata": {
                            "daimon_tenant": str(tenant_id),
                            "daimon_agent": str(agent_id),
                        },
                        "created_at": "2026-04-24T00:00:00Z",
                        "updated_at": "2026-04-24T00:00:00Z",
                        "archived_at": None,
                    },
                )
            if action == ("DELETE", "/v1/memory_stores/memstore_test"):
                events.append("delete memory")
                return httpx.Response(
                    200, json={"id": "memstore_test", "type": "memory_store_deleted"}
                )
            pytest.fail(f"unexpected memory request: {action}")

        async def operation():
            async with build_fake_anthropic(respond) as client:
                await memory_resource.ensure_memory_store_and_mount(
                    client, factory, tenant_id=tenant_id, agent_id=agent_id, agent_name="example"
                )

        def armed():
            return events == ["create memory"]

        expected_events = ["create memory"]
    elif owner == "partial_mint":
        tenant_id, agent_id = await seed_app_permission_groups(source)
        monkeypatch.setattr(github_app_session, "build_app_jwt", lambda *_a, **_kw: "fixture")
        fernet = make_fernet()
        original_error = None
        mark_revoked = github_app_session.mark_revoked

        async def close_pending(db, *, token_id):
            nonlocal original_error
            row = await mark_revoked(db, token_id=token_id)
            if row.encrypted_token is None:
                original_error = sys.exception()
            return row

        monkeypatch.setattr(github_app_session, "mark_revoked", close_pending)

        def armed():
            return original_error is not None

        def respond(request):
            events.append(request.method)
            if events == ["POST"]:
                return httpx.Response(201, json={"token": "token-1"})
            if events == ["POST", "POST"]:
                return httpx.Response(503)
            if (request.method, request.url.path) == ("DELETE", "/installation/token"):
                return httpx.Response(204)
            pytest.fail(f"unexpected App request: {request.method} {request.url.path}")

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
            await retry_fences(masked_operation(boundary, fail_fence, mask, http_masks))

        expected_events = ["fence acquisition"]

        def armed():
            return events == ["fence acquisition"]

    patch_public_transaction(monkeypatch, fault, armed, faulted, enabled=True)
    operation_to_observe = (
        operation
        if owner == "fence_retry"
        else masked_operation(boundary, operation, mask, http_masks)
    )
    result = await observe(engine, factory, operation_to_observe)
    record_property(
        "fence_actions" if owner == "fence_retry" else "provider_requests", repr(events)
    )
    record_property("http_masks", len(http_masks))
    if baseline():
        result.record(record_property)
        assert len(faulted) == 1, "the intended exit must fail once"
        return
    if owner == "memory":
        async with source() as db:
            binding = await get_memory_store_id(db, tenant_id=tenant_id, agent_id=agent_id)
        record_property("committed_memory_binding", binding)
        assert binding == "memstore_test", "an independent read must find the committed binding"
    assert events == expected_events, f"unexpected actions after database exit: {events}"
    result.record(record_property)
    assert result.status == "STOPPED", result.detail
    assert len(faulted) == 1, "the intended exit must fail once"
    assert len(http_masks) == int(mask), "the HTTP mask must run only when requested"
    if owner == "fence_retry":
        assert result.error is primary and isinstance(primary.__cause__, ReleaseFailed), (
            "the original fence error must carry the permanent stop"
        )
    elif owner == "partial_mint":
        assert isinstance(original_error, github_app_session.GitHubTokenMintUnavailable), (
            "the pending row must be closed while handling the original mint error"
        )
        assert result.error is original_error, "the original mint error must survive"
    else:
        assert result.error is fault, "the original memory binding exit fault must survive"
