"""Integration tests for the GDPR purge orchestrator (`daimon.core.purge`).

Run against the schema-per-test Postgres fixture; every test exercises real
SQL through the store helpers. The orchestrator opens its own transactions
via `db_session_factory` (sm); `db_session` is used for setup + DB-level
assertions on the same per-test schema.

Importing `daimon.core._models` directly here is the documented test-only
escape hatch — tests live outside the `daimon.*` package and are exempt from
the import-linter ORM contract.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.core import purge as purge_module
from daimon.core._models import (
    Account,
    ChannelConfig,
    CliPrincipal,
    ErasedAccount,
    ErasureWork,
    MessageFeedback,
    PlatformPrincipal,
    PrincipalLink,
    PrivacySessionDelete,
    Routine,
    SecurityAuditEvent,
    Tenant,
    TenantConfig,
    ThreadModelConsent,
    ThreadModelSetting,
    UserConfig,
    Watch,
    WriteProof,
)
from daimon.core.config import Settings, valid_door_workspace
from daimon.core.credential_requests import mint_request_token
from daimon.core.erasure_queue import sweep_erasure
from daimon.core.errors import StoreError
from daimon.core.ma import SessionDeletionReport
from daimon.core.privacy import collect_purge_preview, held_lines
from daimon.core.purge import (
    AccountPurgeResult,
    AccountPurgeUncertain,
    ChatConfirmation,
    ErasureRecordingFailed,
    PrincipalPurgeResult,
    PurgeReport,
    StalePurgeConfirmation,
    purge_account,
    purge_principal,
    sweep_privacy_session_deletes,
)
from daimon.core.stores import credential_requests as credential_requests_store
from daimon.core.stores import erasure_capture, erasure_work
from daimon.core.stores import external_ids as external_ids_store
from daimon.core.stores import host_call_cards as host_call_cards_store
from daimon.core.stores import identity as identity_store
from daimon.core.stores import message_feedback as message_feedback_store
from daimon.core.stores import mux_erasure as mux_erasure_store
from daimon.core.stores import routines as routines_store
from daimon.core.stores import security_audit as audit_store
from daimon.core.stores import slack_turn_contexts as slack_turn_contexts_store
from daimon.core.stores import slack_user_tokens as slack_user_tokens_store
from daimon.core.stores import user_skills as user_skills_store
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.testing.factories import (
    link_principals,
    make_account,
    make_cli_principal,
    make_erasure_receiver,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import event, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .factories.write_proofs import proof_values


@pytest.mark.parametrize(
    ("platform", "identifier", "valid"),
    [
        ("discord", "", False),
        ("discord", " item", False),
        ("discord", "item ", False),
        ("discord", "item part", False),
        ("discord", "item\tpart", False),
        ("discord", "item\npart", False),
        ("discord", "item\x00part", False),
        ("discord", "item\x7fpart", False),
        ("discord", "item\x85part", False),
        ("unknown", "item", False),
        (None, "item", False),
        ("discord", "item-._!", True),
        ("slack", "item:part", True),
        ("teams", "équipe", True),
    ],
)
async def test_capture_validates_persisted_workspace_identifiers(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    platform: str | None,
    identifier: str,
    valid: bool,
) -> None:
    if "\x00" in identifier:
        assert valid_door_workspace(f"{platform}:{identifier}") is False
        return

    tenant_id = uuid.uuid4()
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        if platform is not None:
            session.add(Tenant(id=tenant_id, platform=platform, external_id=identifier))
    async with sm() as session:
        if valid:
            assert await erasure_capture.routes_for_tenants(
                session, tenant_ids=[tenant_id], doors=()
            ) == {tenant_id: ()}
        else:
            with pytest.raises(
                StoreError, match=r"^Invalid tenant identity for connected-server deletion\.$"
            ):
                await erasure_capture.routes_for_tenants(session, tenant_ids=[tenant_id], doors=())


async def test_account_erasure_preserves_home_without_principals(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
    result = await purge_account(
        sm=sm, account_id=account.id, doors=(make_erasure_receiver(),), confirmation=None
    )
    async with sm() as session:
        assert await session.get(Account, account.id) is None
        work = await erasure_work.for_account(session, account_id=account.id)
        assert work == (
            erasure_work.ErasureWorkRow(
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                account.id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "preview",
            ),
        )
        assert await session.get(ErasedAccount, account.id) is not None
    assert result.receiver_cleanup_queued is True


@pytest.mark.parametrize("kind", ["platform", "cli"])
async def test_principal_removal_preserves_foreign_workspace_until_account_delete(
    db_clean: None, db_committing_engine: AsyncEngine, kind: Literal["cli", "platform"]
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        home = await make_tenant(session, workspace_id="home")
        foreign = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        principal = (
            await make_platform_principal(
                session, tenant=foreign, account=account, platform="discord", external_id="user-1"
            )
            if kind == "platform"
            else await make_cli_principal(session, tenant=foreign, account=account)
        )

    await purge_principal(
        sm=sm, principal_id=principal.id, kind=kind, doors=(make_erasure_receiver(),)
    )
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm() as session:
        assert await session.get(Account, account.id) is not None
        (work,) = await erasure_work.for_account(session, account_id=account.id)
        assert work.request_id == request_id
        assert await erasure_work.pending_ids(session) == ()
        assert await erasure_work.get_pending(session, request_id=request_id) == "live"
        assert await erasure_work.acknowledge(session, work=work, local_user="example") == "live"

    result = await purge_account(sm=sm, account_id=account.id, doors=(), confirmation=None)
    assert result.receiver_cleanup_queued is True
    async with sm() as session:
        assert isinstance(
            await erasure_work.get_pending(session, request_id=request_id),
            erasure_work.ErasureWorkRow,
        )


@pytest.mark.parametrize("membership_retry", [False, True])
async def test_confirmation_is_checked_again_after_relink(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    membership_retry: bool,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        target = await make_account(session, tenant=tenant)
        other = await make_account(session, tenant=tenant)
        principal = await make_platform_principal(
            session, tenant=tenant, account=target, platform="discord", external_id="user-1"
        )

    original = mux_erasure_store.lock_for_erasure

    attempts = 0

    async def move_before_lock(session, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            async with sm.begin() as writer:
                await writer.execute(
                    update(PlatformPrincipal)
                    .where(PlatformPrincipal.id == principal.id)
                    .values(account_id=other.id)
                )
                if membership_retry:
                    await make_cli_principal(writer, tenant=tenant, account=target)
        await original(session, **kwargs)

    monkeypatch.setattr(mux_erasure_store, "lock_for_erasure", move_before_lock)
    with pytest.raises(
        StalePurgeConfirmation,
        match="Nothing was deleted by this request",
    ):
        await purge_account(
            sm=sm,
            account_id=target.id,
            doors=(make_erasure_receiver(),),
            confirmation=ChatConfirmation(tenant.id, "discord", "user-1"),
        )
    async with sm() as session:
        assert await session.get(Account, target.id) is not None
        assert await session.get(Account, other.id) is not None
        assert await erasure_work.for_account(session, account_id=target.id) == ()

    assert attempts == (2 if membership_retry else 1)


@pytest.mark.parametrize("promoted", [False, True])
async def test_account_erasure_includes_preserved_receiver_without_registration(
    db_clean: None, db_committing_engine: AsyncEngine, promoted: bool
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        home = await make_tenant(session, workspace_id="home")
        foreign = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        principal = await make_cli_principal(session, tenant=foreign, account=account)
        work = await erasure_work.ensure_work(
            session,
            account_id=account.id,
            workspace="discord:1",
            server="records",
            issuer="daimon",
            origin="https://records.example:443",
        )
        if promoted:
            await session.execute(
                update(ErasureWork)
                .where(ErasureWork.request_id == work.request_id)
                .values(op="erase")
            )
        await identity_store.delete_for_principal(session, principal_id=principal.id, kind="cli")
    result = await purge_account(sm=sm, account_id=account.id, doors=(), confirmation=None)
    assert result.receiver_cleanup_queued is True
    async with sm() as session:
        assert await erasure_work.for_account(session, account_id=account.id) == (
            erasure_work.ErasureWorkRow(
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                account.id,
                "discord:1",
                "records",
                "daimon",
                "https://records.example:443",
                "erase" if promoted else "preview",
            ),
        )


@pytest.mark.parametrize("state", ["confirmed", "acknowledged", "outstanding"])
async def test_repeated_absent_purge_never_reopens_receiver_work(
    db_clean: None, db_committing_engine: AsyncEngine, state: str
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
    await purge_account(
        sm=sm, account_id=account.id, doors=(make_erasure_receiver(),), confirmation=None
    )
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    async with sm.begin() as session:
        work = await erasure_work.get_pending(session, request_id=request_id)
        assert isinstance(work, erasure_work.ErasureWorkRow)
        if state == "confirmed":
            assert await erasure_work.apply_answer(
                session,
                work=work,
                body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
            )
            work = await erasure_work.get_pending(session, request_id=request_id)
            assert isinstance(work, erasure_work.ErasureWorkRow)
            assert await erasure_work.apply_answer(
                session,
                work=work,
                body=b'{"v":1,"op":"erase","erased":true,"counts":{"records":2}}',
            )
        elif state == "acknowledged":
            assert (
                await erasure_work.acknowledge(session, work=work, local_user="example")
                == "recorded"
            )

    result = await purge_account(
        sm=sm,
        account_id=account.id,
        doors=(make_erasure_receiver(), make_erasure_receiver(name="records-new")),
        confirmation=None,
    )
    assert result.receiver_cleanup_queued is False
    async with sm() as session:
        assert tuple(await session.scalars(select(ErasureWork.request_id))) == (
            () if state == "confirmed" else (request_id,)
        )
        assert (
            await erasure_work.get_pending(session, request_id=request_id)
            == {
                "confirmed": "missing",
                "acknowledged": "acknowledged",
                "outstanding": work,
            }[state]
        )


@pytest.mark.parametrize("failure", ["route", "query", "preserved", "conflict", "second-insert"])
async def test_recording_failure_keeps_account_and_every_local_row(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
        principal = await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="user-1"
        )
        audit = await audit_store.append_event(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            agent_id=None,
            platform="discord",
            platform_user_id=principal.external_id,
            tool_name="example",
            operation="change",
            outcome="allowed",
            reason="example",
        )
        assert audit is not None
        watch = Watch(
            id=uuid.uuid4(),
            tenant_id=tenant.id,
            owner_account_id=account.id,
            owner_external_id=principal.external_id,
            platform="discord",
            parent_channel_id="channel-1",
            thread_id="thread-1",
            agent_id="agent-1",
            agent_name="example",
            delivery="new_thread",
            instructions="Report changes.",
            producer="example",
            page_id=uuid.uuid4(),
        )
        session.add(watch)
        await purge_module.privacy_deletes_store.ensure_work(
            session,
            account_id=account.id,
            tenant_ids={tenant.id},
        )
        if failure in ("preserved", "conflict"):
            session.add(
                ErasureWork(
                    request_id=uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
                    account_id=account.id,
                    workspace="discord:1",
                    server="records",
                    issuer="daimon",
                    origin="https://other.example:443",
                    op="preview",
                )
            )

    scope = Scope(
        tenant_id=str(tenant.id),
        account_id=str(account.id),
        principal_id=str(principal.id),
        authorization_id="example",
    )
    mux = PostgresStateStore(sm)
    await mux.begin_operation(
        scope,
        key="operation-1",
        request_digest="request-1",
        operation_id="operation-1",
        now=datetime(2026, 1, 1, tzinfo=UTC),
    )
    doors = (make_erasure_receiver(), make_erasure_receiver(name="records-two"))
    if failure == "route":
        doors = (doors[0].model_copy(update={"issuer": " invalid"}),)
    elif failure == "query":

        async def query_fails(session, **_kwargs):
            await session.execute(text("SELECT missing_routing_column FROM tenants"))

        monkeypatch.setattr(erasure_capture, "routes_for_tenants", query_fails)
    elif failure == "preserved":
        doors = ()
    elif failure == "second-insert":
        ensure = erasure_work.ensure_work

        async def insertion_fails(session, **kwargs):
            if kwargs["server"] == "records-two":
                await session.execute(text("SELECT 1 / 0"))
            return await ensure(session, **kwargs)

        monkeypatch.setattr(erasure_work, "ensure_work", insertion_fails)

    with pytest.raises(ErasureRecordingFailed) as error:
        await purge_account(sm=sm, account_id=account.id, doors=doors, confirmation=None)
    assert (
        str(error.value)
        == "I couldn't save the deletion requests, so nothing was deleted. Please try again."
    )
    async with sm() as session:
        assert await session.get(Account, account.id) is not None
        assert await session.get(PlatformPrincipal, principal.id) is not None
        assert await session.get(Watch, watch.id) is not None
        kept_audit = await session.get(SecurityAuditEvent, audit.id)
        assert kept_audit is not None
        assert (kept_audit.account_id, kept_audit.platform_user_id) == (
            account.id,
            principal.external_id,
        )
        provider = await purge_module.privacy_deletes_store.get_work(session, account_id=account.id)
        assert provider is not None and provider.tenant_ids == (tenant.id,)
        assert await session.get(ErasedAccount, account.id) is None
        assert tuple(await session.scalars(select(ErasureWork.origin))) == (
            ("https://other.example:443",) if failure in ("preserved", "conflict") else ()
        )

    assert await mux.get_operation(scope, "operation-1") is not None


@pytest.mark.parametrize(
    "phase",
    [
        "pre-commit",
        "before-response",
        "lost-response",
        "close",
        "pre-commit-close",
        "before-response-close",
        "lost-response-close",
        "pre-commit-rollback-close",
        "known-40P01",
        "known-55P03",
        "invalidated-40P01",
        "invalidated-55P03",
    ],
)
@pytest.mark.parametrize("entry", ["account", "cli", "platform"])
async def test_purge_commit_failure_reports_the_correct_outcome(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
    entry: str,
) -> None:
    from daimon.core.db_transient import sqlstate
    from structlog.testing import capture_logs

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        home = tenant if entry == "account" else await make_tenant(session, workspace_id="2")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        if entry == "platform":
            principal = await make_platform_principal(
                session,
                tenant=tenant,
                account=account,
                platform=tenant.platform,
                external_id="user-1",
            )
        elif entry == "cli":
            principal = await make_cli_principal(session, tenant=tenant, account=account)
    entry_model = {"account": Account, "cli": CliPrincipal, "platform": PlatformPrincipal}[entry]
    removed_id = account.id if entry == "account" else principal.id
    primary = []
    commits = 0
    pause = AsyncMock()
    monkeypatch.setattr(purge_module, "pause_before_purge_retry", pause)
    close = phase.endswith("close")
    rollback = "rollback" in phase
    failure_phase = phase.removesuffix("-close").removesuffix("-rollback")

    class InterruptedSession(AsyncSession):
        async def commit(self):
            nonlocal commits
            commits += 1
            if failure_phase == "before-response":
                primary.append(ConnectionResetError("connection lost before commit"))
                raise primary[0]
            if commits == 1 and failure_phase.startswith(("known-", "invalidated-")):
                state = failure_phase.split("-", 1)[1]
                try:
                    await self.execute(
                        text(
                            f"DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='{state}'; END $$"
                        )
                    )
                except DBAPIError as error:
                    error.connection_invalidated = failure_phase.startswith("invalidated-")
                    primary.append(error)
                    raise
            await super().commit()
            if failure_phase == "lost-response":
                primary.append(ConnectionResetError("connection lost after commit"))
                raise primary[0]

        async def flush(self, objects=None):
            if failure_phase == "pre-commit":
                deleted = await self.scalar(
                    text(
                        f"SELECT NOT EXISTS (SELECT 1 FROM {entry_model.__tablename__} WHERE id = :id)"
                    ),
                    {"id": removed_id},
                )
                if deleted:
                    try:
                        await self.execute(text("SELECT 1 / 0"))
                    except DBAPIError as error:
                        primary.append(error)
                        raise
            await super().flush(objects)

        async def rollback(self):
            await super().rollback()
            if rollback:
                raise OSError("transaction rollback failed")

        async def close(self):
            await super().close()
            if close:
                raise OSError("connection close failed")

    interrupted = async_sessionmaker(
        db_committing_engine, class_=InterruptedSession, expire_on_commit=False
    )
    doors = (make_erasure_receiver(),)
    operation = (
        purge_account(
            sm=interrupted,
            account_id=account.id,
            doors=doors,
            confirmation=None,
        )
        if entry == "account"
        else purge_principal(sm=interrupted, principal_id=principal.id, kind=entry, doors=doors)
    )
    with capture_logs() as logs:
        (outcome,) = await asyncio.gather(operation, return_exceptions=True)
    succeeds = phase == "close" or phase.startswith("known-")
    if succeeds:
        if entry == "account":
            assert isinstance(outcome, AccountPurgeResult), outcome
            assert outcome.receiver_cleanup_queued is True and outcome.db.accounts == 1
        else:
            assert isinstance(outcome, PrincipalPurgeResult), outcome
            assert (outcome.db.cli_principals, outcome.db.platform_principals) == (
                (1, 0) if entry == "cli" else (0, 1)
            )
    elif failure_phase == "pre-commit":
        assert outcome is primary[0] and sqlstate(outcome) == "22012"
    elif entry == "account":
        assert type(outcome) is AccountPurgeUncertain
        assert str(outcome) == (
            "I couldn't confirm whether your account was deleted. "
            "Please check with the person who runs this service before trying again."
        )
        assert outcome.__cause__ is primary[0]
    else:
        assert type(outcome) is StoreError
        assert str(outcome) == (
            "I couldn't confirm whether the identity was removed. "
            "Check its current state before retrying."
        )
        uncertainty = outcome.__cause__
        assert type(uncertainty) is AccountPurgeUncertain and uncertainty.__cause__ is primary[0]
    if phase.startswith(("known-", "invalidated-")):
        assert sqlstate(primary[0]) == phase.split("-", 1)[1]
    if phase.startswith("known-"):
        assert commits == 2, "a known rejected commit retries once"
        pause.assert_awaited_once_with(1)
    else:
        assert commits == (0 if failure_phase == "pre-commit" else 1)
        pause.assert_not_awaited()
    for stage, expected in (("rollback", rollback), ("close", close)):
        assert [
            (line["phase"], line["error_type"])
            for line in logs
            if line["event"] == f"purge.{stage}_failed"
        ] == ([(stage, "OSError")] if expected else [])
    async with sm() as session:
        committed = failure_phase == "lost-response" or succeeds
        assert (await session.get(entry_model, removed_id) is None) is committed
        assert (await session.get(Account, account.id) is None) is (
            committed and entry == "account"
        )
        assert (await session.get(ErasedAccount, account.id) is not None) is (
            committed and entry == "account"
        )
        assert tuple(await session.scalars(select(ErasureWork.request_id))) == (
            (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),) if committed else ()
        )
        assert len(await erasure_work.pending_ids(session)) == int(committed and entry == "account")


_PERSONAL_MEMORY_WARNING = (
    "We could not confirm deletion of all your personal memories "
    "from Anthropic. Ask the person who runs research-bot to check."
)


@pytest.mark.parametrize(
    ("failure", "session_report", "memory_warning"),
    [
        ("clean", SessionDeletionReport(deleted=2), None),
        ("sessions", SessionDeletionReport(upstream_error=True, vaults_left=True), None),
        ("memory-exception", SessionDeletionReport(deleted=2), _PERSONAL_MEMORY_WARNING),
        ("memory-false", SessionDeletionReport(deleted=2), _PERSONAL_MEMORY_WARNING),
        (
            "both",
            SessionDeletionReport(upstream_error=True, vaults_left=True),
            _PERSONAL_MEMORY_WARNING,
        ),
    ],
)
async def test_purge_post_commit_failure_keeps_receiver_receipt(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    session_report: SessionDeletionReport,
    memory_warning: str | None,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
    sessions = AsyncMock(return_value=SessionDeletionReport(deleted=2))
    memory = AsyncMock(return_value=failure != "memory-false")
    if failure in ("sessions", "both"):
        sessions.side_effect = OSError("unavailable")
    if failure in ("memory-exception", "both"):
        memory.side_effect = OSError("unavailable")
    monkeypatch.setattr(purge_module, "anthropic_configured", lambda _: True)
    monkeypatch.setattr(purge_module, "retry_account_session_delete", sessions)
    monkeypatch.setattr(purge_module, "delete_personal_memory_stores_for_account", memory)
    result = await purge_account(
        sm=sm,
        account_id=account.id,
        doors=(make_erasure_receiver(),),
        confirmation=None,
        anthropic=object(),
    )
    assert result.db.accounts == 1
    assert result.sessions == session_report
    warnings = result.cleanup_warnings("research-bot")
    assert [line for line in warnings if "memories" in line] == (
        [memory_warning] if memory_warning else []
    )
    assert ("We could not delete all your saved sign-ins from Anthropic." in warnings) is (
        failure in ("sessions", "both")
    )
    assert set(type(result).model_fields) == {
        "db",
        "sessions",
        "mux_retained",
        "receiver_cleanup_queued",
    }
    assert set(result.model_dump()) == set(AccountPurgeResult.model_fields)
    assert result.receiver_cleanup_queued is True
    async with sm() as session:
        assert await session.get(Account, account.id) is None
        assert await erasure_work.pending_ids(session) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )


@pytest.mark.parametrize("commit", [True, False])
async def test_uncommitted_capture_is_never_delivered(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    commit: bool,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=tenant)
    at_commit = asyncio.Event()
    release = asyncio.Event()

    class HeldSession(AsyncSession):
        async def commit(self):
            assert await self.get(Account, account.id) is None
            assert len(await erasure_work.for_account(self, account_id=account.id)) == 1
            at_commit.set()
            await release.wait()
            if not commit:
                raise RuntimeError("abort deletion")
            await super().commit()

    held = async_sessionmaker(db_committing_engine, class_=HeldSession, expire_on_commit=False)
    settings = Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://example@database.invalid/example"},
        mcp_identity={"servers": [make_erasure_receiver()]},
    )
    dispatch = AsyncMock(return_value=True)
    purge = asyncio.create_task(
        purge_account(
            sm=held, account_id=account.id, doors=settings.mcp_identity.doors, confirmation=None
        )
    )
    try:
        async with asyncio.timeout(5):
            await at_commit.wait()
            async with sm() as session:
                assert await session.get(Account, account.id) is not None
                assert await erasure_work.for_account(session, account_id=account.id) == ()
            assert (
                await sweep_erasure(
                    sm,
                    settings=settings,
                    signer=None,
                    stopping=lambda: False,
                    may_dispatch=dispatch,
                    clock=lambda: datetime(2026, 1, 1, tzinfo=UTC),
                )
                is True
            )
            dispatch.assert_not_awaited()
    finally:
        release.set()
        (result,) = await asyncio.gather(purge, return_exceptions=True)
    if commit:
        assert isinstance(result, AccountPurgeResult) and result.receiver_cleanup_queued is True
    else:
        assert isinstance(result, RuntimeError) and str(result) == "abort deletion"
    async with sm() as session:
        assert (await session.get(Account, account.id) is None) is commit
        assert await erasure_work.pending_ids(session) == (
            (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),) if commit else ()
        )


@pytest.mark.parametrize("kind", ["cli", "platform"])
@pytest.mark.parametrize("winner", ["principal", "account"])
@pytest.mark.parametrize("commit", [True, False])
async def test_principal_removal_and_account_purge_serialize(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal["cli", "platform"],
    winner: str,
    commit: bool,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        home = await make_tenant(session, workspace_id="home")
        foreign = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        neighbor = await make_account(session, tenant=foreign)
        principal = (
            await make_platform_principal(
                session, tenant=foreign, account=account, platform="discord", external_id="user-1"
            )
            if kind == "platform"
            else await make_cli_principal(session, tenant=foreign, account=account)
        )

    winner_locked = asyncio.Event()
    loser_can_share: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
    release = asyncio.Event()
    fence = purge_module.privacy_deletes_store.lock_account

    async def hold_first(session, *, account_id):
        if not winner_locked.is_set():
            await fence(session, account_id=account_id)
            winner_locked.set()
            await release.wait()
            if not commit:
                raise RuntimeError("abort first writer")
        else:
            if not loser_can_share.done():
                query = text("SELECT pg_try_advisory_xact_lock_shared(hashtextextended(:id, 0))")
                rows = await session.execute(query, {"id": str(account_id)})
                loser_can_share.set_result(rows.scalar_one())
            await fence(session, account_id=account_id)

    monkeypatch.setattr(purge_module.privacy_deletes_store, "lock_account", hold_first)
    doors = (make_erasure_receiver(),)

    async def remove(which):
        if which == "principal":
            return await purge_principal(sm=sm, principal_id=principal.id, kind=kind, doors=doors)
        return await purge_account(sm=sm, account_id=account.id, doors=doors, confirmation=None)

    first = asyncio.create_task(remove(winner))
    second = None
    try:
        async with asyncio.timeout(5):
            await winner_locked.wait()
            second = asyncio.create_task(remove("principal" if winner == "account" else "account"))
            assert await loser_can_share is False
            assert not second.done()
            async with sm() as session:
                assert await erasure_work.pending_ids(session) == ()
    finally:
        release.set()
        results = await asyncio.gather(
            *(task for task in (first, second) if task is not None), return_exceptions=True
        )
    assert len(results) == 2 and not isinstance(results[1], BaseException)
    if commit:
        assert not isinstance(results[0], BaseException)
    else:
        assert isinstance(results[0], RuntimeError)
    account_removed = commit or winner == "principal"
    async with sm() as session:
        assert (await session.get(Account, account.id) is None) is account_removed
        assert await session.get(Account, neighbor.id) is not None
        assert await erasure_work.pending_ids(session) == (
            (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),) if account_removed else ()
        )
        assert tuple(await session.scalars(select(ErasureWork.request_id))) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        )


@pytest.mark.parametrize("kind", ["cli", "platform"])
async def test_principal_parent_changes_before_its_lock(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal["cli", "platform"],
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        foreign = await make_tenant(session, workspace_id="1")
        home = await make_tenant(session, workspace_id="other")
        former = await make_account(session, tenant=foreign)
        current = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        principal = (
            await make_platform_principal(
                session, tenant=foreign, account=former, platform="discord", external_id="user-1"
            )
            if kind == "platform"
            else await make_cli_principal(session, tenant=foreign, account=former)
        )
    model = PlatformPrincipal if kind == "platform" else CliPrincipal
    lookup = identity_store.get_principal_by_id
    parents_seen = []

    async def move_after_first_lookup(session, **kwargs):
        row = await lookup(session, **kwargs)
        assert row is not None
        parents_seen.append(row.account_id)
        if len(parents_seen) == 1:
            async with sm.begin() as writer:
                await writer.execute(
                    update(model).where(model.id == principal.id).values(account_id=current.id)
                )
        return row

    monkeypatch.setattr(identity_store, "get_principal_by_id", move_after_first_lookup)
    report = await purge_principal(
        sm=sm, principal_id=principal.id, kind=kind, doors=(make_erasure_receiver(),)
    )
    assert report.db.platform_principals + report.db.cli_principals == 1
    assert parents_seen == [former.id, current.id]
    async with sm() as session:
        assert await session.get(Account, former.id) is not None
        assert await session.get(Account, current.id) is not None
        assert await session.get(model, principal.id) is None
        assert await erasure_work.for_account(session, account_id=former.id) == ()
        assert [
            row.request_id for row in await erasure_work.for_account(session, account_id=current.id)
        ] == [uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")]


async def test_principal_capture_failure_rolls_back_removal(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        home = await make_tenant(session, workspace_id="home")
        foreign = await make_tenant(session, workspace_id="1")
        account = await make_account(session, id=uuid.UUID(int=1), tenant=home)
        principal = await make_platform_principal(
            session, tenant=foreign, account=account, platform="discord", external_id="user-1"
        )
        approval = proof_values(foreign.id, account.id, principal.id)
        await session.execute(insert(WriteProof.__table__).values(approval))
        previous = await erasure_work.ensure_work(
            session,
            account_id=account.id,
            workspace="discord:1",
            server="records-previous",
            issuer="daimon",
            origin="https://records.example:443",
        )
    ensure = erasure_work.ensure_work

    async def insertion_fails(session, **kwargs):
        if kwargs["server"] == "records-two":
            await session.execute(text("SELECT 1 / 0"))
        return await ensure(session, **kwargs)

    monkeypatch.setattr(erasure_work, "ensure_work", insertion_fails)
    with pytest.raises(StoreError, match=r"^Could not preserve connected-server deletion work\.$"):
        await purge_principal(
            sm=sm,
            principal_id=principal.id,
            kind="platform",
            doors=(make_erasure_receiver(), make_erasure_receiver(name="records-two")),
        )
    async with sm() as session:
        assert await session.get(Account, account.id) is not None
        assert await session.get(PlatformPrincipal, principal.id) is not None
        assert await session.get(WriteProof, approval["id"]) is not None
        assert await erasure_work.for_account(session, account_id=account.id) == (previous,)


@pytest.mark.parametrize("erase", ["principal", "original-account", "current-account"])
async def test_write_proof_erasure_follows_original_account_and_relinked_principal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    erase: str,
) -> None:
    tenant = await make_tenant(db_session)
    original = await make_account(db_session, tenant=tenant)
    current = await make_account(db_session, tenant=tenant)
    requester = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="requester", account=original
    )
    neighbor = await make_platform_principal(
        db_session, tenant=tenant, platform="discord", external_id="neighbor"
    )
    elsewhere = await make_platform_principal(
        db_session, platform="discord", external_id="requester"
    )
    table = WriteProof.__table__

    before = proof_values(tenant.id, original.id, requester.id)
    await db_session.execute(insert(table).values(before))
    await db_session.execute(
        update(PlatformPrincipal)
        .where(PlatformPrincipal.id == requester.id)
        .values(account_id=current.id)
    )
    after = proof_values(tenant.id, current.id, requester.id)
    same_tenant = proof_values(
        tenant.id, neighbor.account_id, neighbor.id, platform_user_id=neighbor.external_id
    )
    prior_identity = proof_values(
        tenant.id, neighbor.account_id, uuid.uuid4(), platform_user_id=requester.external_id
    )
    other_tenant = proof_values(elsewhere.tenant_id, elsewhere.account_id, elsewhere.id)
    await db_session.execute(insert(table), [after, same_tenant, prior_identity, other_tenant])
    await db_session.commit()

    if erase == "principal":
        result = await purge_principal(
            doors=(), sm=db_session_factory, principal_id=requester.id, kind="platform"
        )
    else:
        account_id = original.id if erase == "original-account" else current.id
        preview = await collect_purge_preview(sm=db_session_factory, account_id=account_id)
        expected = 1 if erase == "original-account" else 2
        assert preview.write_proofs.count == expected
        label = "1 signed approval record" if expected == 1 else "2 signed approval records"
        assert label in held_lines(preview)
        result = await purge_account(
            doors=(), confirmation=None, sm=db_session_factory, account_id=account_id
        )

    survivors = {same_tenant["id"], prior_identity["id"], other_tenant["id"]}
    if erase == "original-account":
        survivors.add(after["id"])
        assert result.db.write_proofs == 1
    else:
        assert result.db.write_proofs == 2
    assert set(await db_session.scalars(select(WriteProof.id))) == survivors, (
        "a prior principal's record survives reuse of the same external ID in the same tenant"
    )


async def test_principal_erasure_locks_identity_before_deleting_approval_history(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="requester"
    )
    proof = proof_values(principal.tenant_id, principal.account_id, principal.id)
    await db_session.execute(insert(WriteProof.__table__).values(proof))
    await db_session.commit()

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    deleting_proof = asyncio.Event()

    def deleting(_conn, _cursor, statement, _parameters, _context, _executemany) -> None:
        if statement.startswith("DELETE FROM write_proofs"):
            deleting_proof.set()

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", deleting)
    try:
        async with asyncio.TaskGroup() as tasks, sm.begin() as blocker:
            # Pause the real purge at the proof DELETE while its earlier locks are held.
            await blocker.execute(select(WriteProof.id).with_for_update())
            purge = tasks.create_task(
                purge_principal(doors=(), sm=sm, principal_id=principal.id, kind="platform")
            )
            async with asyncio.timeout(4):
                await deleting_proof.wait()
            query = (
                select(PlatformPrincipal.id)
                .where(PlatformPrincipal.id == principal.id)
                .with_for_update(read=True, nowait=True)
            )
            with pytest.raises(DBAPIError) as error:
                async with blocker.begin_nested():
                    await blocker.execute(query)
            assert error.value.orig.sqlstate == "55P03"
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", deleting)
    assert purge.result().db.write_proofs == 1


async def test_account_erasure_takes_fence_before_locking_account_row(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="requester"
    )
    await db_session.commit()
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    reaching_fence = asyncio.Event()

    def locking(_conn, _cursor, statement, parameters, _context, _executemany) -> None:
        if statement.startswith("SELECT pg_advisory_xact_lock(") and parameters == (
            f"mux-erasure:{principal.account_id}",
        ):
            reaching_fence.set()

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", locking)
    try:
        async with asyncio.TaskGroup() as tasks, sm.begin() as writer:
            await mux_erasure_store.fence_writers(
                writer, str(principal.account_id), principal_ids=[str(principal.id)]
            )
            assert await identity_store.lock_platform_principal(writer, principal_id=principal.id)
            purge = tasks.create_task(
                purge_account(doors=(), confirmation=None, sm=sm, account_id=principal.account_id)
            )
            async with asyncio.timeout(4):
                await reaching_fence.wait()
            # An insert needs this account FK lock while it still holds the erasure fence.
            await writer.execute(
                select(Account.id)
                .where(Account.id == principal.account_id)
                .with_for_update(read=True, key_share=True, nowait=True)
            )
            await writer.execute(
                insert(WriteProof.__table__).values(
                    proof_values(principal.tenant_id, principal.account_id, principal.id)
                )
            )
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", locking)
    assert purge.result().db.write_proofs == 1


async def test_purge_principal_removes_all_principal_scoped_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-123",
        tenant=tenant,
        account=account,
    )
    cli = await make_cli_principal(db_session, os_user="cli-1", tenant=tenant, account=account)
    await link_principals(db_session, cli=cli, platform=pp)

    # Two routines created by the platform principal, plus one by an unrelated user.
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-123",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m1",
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-123",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m2",
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-other",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m3",
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.routines == 2, "should delete both routines for platform principal"
    assert report.db.principal_links == 1, "should delete the cli<->platform link"
    assert report.db.platform_principals == 1, "should delete the platform principal row"
    assert report.db.cli_principals == 0, (
        "cli principal must remain when purging only the platform side"
    )
    assert report.db.accounts == 0, "account-level deletes are out of scope for purge_principal"

    # DB-level assertions: targeted rows gone, unrelated rows survive.
    pp_row = (
        await db_session.execute(select(PlatformPrincipal).where(PlatformPrincipal.id == pp.id))
    ).scalar_one_or_none()
    assert pp_row is None, "platform principal row must be gone"

    link_rows = (
        (
            await db_session.execute(
                select(PrincipalLink).where(PrincipalLink.platform_principal_id == pp.id)
            )
        )
        .scalars()
        .all()
    )
    assert link_rows == [], "principal_link must be gone"

    remaining_routines = (
        (await db_session.execute(select(Routine).where(Routine.created_by_user_id == "user-123")))
        .scalars()
        .all()
    )
    assert remaining_routines == [], "no routines remain for the purged user"

    other_routines = (
        (
            await db_session.execute(
                select(Routine).where(Routine.created_by_user_id == "user-other")
            )
        )
        .scalars()
        .all()
    )
    assert len(other_routines) == 1, "unrelated user's routine must survive"

    cli_row = (
        await db_session.execute(select(CliPrincipal).where(CliPrincipal.id == cli.id))
    ).scalar_one_or_none()
    assert cli_row is not None, "cli principal must survive when only the platform side was purged"

    account_row = (
        await db_session.execute(select(Account).where(Account.id == account.id))
    ).scalar_one_or_none()
    assert account_row is not None, "account must survive purge_principal"


async def test_purge_principal_idempotent_on_rerun(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-x",
        tenant=tenant,
        account=account,
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-x",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m1",
    )
    await db_session.commit()

    first = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )
    assert first.db.platform_principals == 1, "first call deletes the principal row"

    second = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )
    assert second.db == PurgeReport(), "rerun on missing principal returns all-zero report"


async def test_purge_principal_leaves_other_users_routines(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    pp_a = await make_platform_principal(
        db_session, platform="discord", external_id="user-a", tenant=tenant
    )
    pp_b = await make_platform_principal(
        db_session, platform="discord", external_id="user-b", tenant=tenant
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-a",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="ma",
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-b",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="mb",
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp_a.id, kind="platform"
    )
    assert report.db.routines == 1, "only user-a's routine deleted"

    surviving = (
        (await db_session.execute(select(Routine).where(Routine.created_by_user_id == "user-b")))
        .scalars()
        .all()
    )
    assert len(surviving) == 1, "user-b's routine must survive"

    pp_b_row = (
        await db_session.execute(select(PlatformPrincipal).where(PlatformPrincipal.id == pp_b.id))
    ).scalar_one_or_none()
    assert pp_b_row is not None, "user-b's principal must survive"


async def test_purge_account_respects_fk_order(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(db_session, os_user="cli-1", tenant=tenant, account=account)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-fk",
        tenant=tenant,
        account=account,
    )
    db_session.add(UserConfig(account_id=account.id, agent_name="a", environment_name="e"))
    await db_session.flush()
    await db_session.commit()

    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert report.db.cli_principals == 1, "one cli principal deleted"
    assert report.db.platform_principals == 1, "one platform principal deleted"
    assert report.db.user_configs == 1, "user_config deleted"
    assert report.db.accounts == 1, "account deleted"

    # Every row gone — reading by id returns None for each.
    assert (
        await db_session.execute(select(Account).where(Account.id == account.id))
    ).scalar_one_or_none() is None, "account row gone"
    assert (
        await db_session.execute(select(CliPrincipal).where(CliPrincipal.id == cli.id))
    ).scalar_one_or_none() is None, "cli principal gone"
    assert (
        await db_session.execute(select(PlatformPrincipal).where(PlatformPrincipal.id == pp.id))
    ).scalar_one_or_none() is None, "platform principal gone"
    assert (
        await db_session.execute(select(UserConfig).where(UserConfig.account_id == account.id))
    ).scalar_one_or_none() is None, "user_config gone"


async def test_purge_account_keeps_a_conversations_model_choice_and_consent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Thread model rows are tenant configuration: no person to erase, gone with the tenant."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    db_session.add_all(
        [
            ThreadModelSetting(
                tenant_id=tenant.id,
                platform="discord",
                thread_id="t1",
                model="gpt-5",
                provider="openai",
            ),
            ThreadModelConsent(
                tenant_id=tenant.id,
                platform="discord",
                thread_id="t1",
                agent_id=uuid.uuid4(),
                revision={},
                digest="0" * 64,
            ),
        ]
    )
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account.id)

    for table in (ThreadModelSetting, ThreadModelConsent):
        kept = await db_session.scalar(
            select(func.count()).select_from(table).where(table.tenant_id == tenant.id)
        )
        assert kept == 1, f"{table.__tablename__} is tenant configuration and survives an erasure"

    await db_session.execute(Tenant.__table__.delete().where(Tenant.id == tenant.id))
    await db_session.commit()
    for table in (ThreadModelSetting, ThreadModelConsent):
        left = await db_session.scalar(select(func.count()).select_from(table))
        assert left == 0, f"{table.__tablename__} goes with its tenant"


async def test_purge_account_with_linked_principals(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    home = await make_tenant(db_session, workspace_id="home")
    cli_tenant = await make_tenant(db_session, platform="slack", workspace_id="cli")
    tenant = await make_tenant(db_session, workspace_id="platform")
    account = await make_account(db_session, tenant=home)
    neighbor = await make_account(db_session, tenant=home)
    cli = await make_cli_principal(db_session, os_user="cli-2", tenant=cli_tenant, account=account)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-l",
        tenant=tenant,
        account=account,
    )
    await make_platform_principal(
        db_session, platform="discord", external_id="user-2", tenant=tenant, account=account
    )
    await link_principals(db_session, cli=cli, platform=pp)
    await external_ids_store.link(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        tie=external_ids_store.ExternalId("email", "account@example.com", "admin"),
    )
    await db_session.commit()

    report = await purge_account(
        doors=(
            make_erasure_receiver("discord:home", name="home"),
            make_erasure_receiver("slack:cli", name="cli"),
            make_erasure_receiver("discord:platform", name="platform"),
            make_erasure_receiver("discord:unrelated", name="unrelated"),
            make_erasure_receiver("discord:home", name="opted-out").model_copy(
                update={"door": make_erasure_receiver().door.model_copy(update={"erasure": False})}
            ),
        ),
        confirmation=None,
        sm=db_session_factory,
        account_id=account.id,
    )

    # The entry's own delete, counted before the account row goes; that row's delete would
    # cascade the tie anyway, so no count after the purge can tell the two apart.
    assert report.db.account_external_ids == 1, "the tie to an account elsewhere is erased"
    assert report.db.principal_links >= 1, "link row deleted as part of account purge"
    assert report.db.cli_principals == 1, "cli principal deleted"
    assert report.db.platform_principals == 2, "platform principal deleted"
    assert report.db.accounts == 1, "account deleted"

    remaining_links = (
        (
            await db_session.execute(
                select(PrincipalLink).where(PrincipalLink.cli_principal_id == cli.id)
            )
        )
        .scalars()
        .all()
    )
    assert remaining_links == [], "no links remain"

    assert report.receiver_cleanup_queued is True
    assert {
        (row.account_id, row.workspace, row.server, row.origin, row.op)
        for row in await erasure_work.for_account(db_session, account_id=account.id)
    } == {
        (account.id, "discord:home", "home", "https://records.example:443", "preview"),
        (account.id, "slack:cli", "cli", "https://records.example:443", "preview"),
        (account.id, "discord:platform", "platform", "https://records.example:443", "preview"),
    }
    assert await erasure_work.for_account(db_session, account_id=neighbor.id) == ()


async def test_purge_account_rolls_back_on_partial_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="1")
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(db_session, os_user="cli-rb", tenant=tenant, account=account)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-rb",
        tenant=tenant,
        account=account,
    )
    await routines_store.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="user-rb",
        agent_id="a1",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="m",
    )
    previous = await erasure_work.ensure_work(
        db_session,
        account_id=account.id,
        workspace="discord:1",
        server="records-previous",
        issuer="daimon",
        origin="https://records.example:443",
    )
    await db_session.commit()

    async def boom(*_args: Any, **_kwargs: Any) -> int:
        raise RuntimeError("boom")

    # Patch the symbol the orchestrator sees (purge_module rebinds names).
    monkeypatch.setattr(purge_module.accounts_store, "delete_account", boom)

    with pytest.raises(RuntimeError, match="boom"):
        await purge_account(
            doors=(make_erasure_receiver(),),
            confirmation=None,
            sm=db_session_factory,
            account_id=account.id,
        )

    # All original rows must still exist — full transaction rollback.
    await db_session.rollback()  # clear any aborted state on the shared connection

    assert (
        await db_session.execute(select(Account).where(Account.id == account.id))
    ).scalar_one_or_none() is not None, "account survives rollback"
    assert (
        await db_session.execute(select(CliPrincipal).where(CliPrincipal.id == cli.id))
    ).scalar_one_or_none() is not None, "cli principal survives rollback"
    assert (
        await db_session.execute(select(PlatformPrincipal).where(PlatformPrincipal.id == pp.id))
    ).scalar_one_or_none() is not None, "platform principal survives rollback"
    surviving_routines = (
        (await db_session.execute(select(Routine).where(Routine.created_by_user_id == "user-rb")))
        .scalars()
        .all()
    )
    assert len(surviving_routines) == 1, "routine survives rollback"

    assert await erasure_work.for_account(db_session, account_id=account.id) == (previous,)


async def test_purge_does_not_touch_tenant_scoped_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Account purge must not delete tenant-scoped config rows (TenantConfig, ChannelConfig).

    These rows are keyed by tenant_id and outlive the individual account — they
    belong to the tenant (guild), not to any single user account.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-tenant", tenant=tenant, account=account)

    db_session.add(
        TenantConfig(
            tenant_id=tenant.id,
            agent_name="wa",
            environment_name="we",
        )
    )
    db_session.add(
        ChannelConfig(
            tenant_id=tenant.id,
            channel_id="c-1",
            agent_name="ca",
            environment_name="ce",
        )
    )
    await db_session.flush()
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account.id)

    tc_row = (
        await db_session.execute(select(TenantConfig).where(TenantConfig.tenant_id == tenant.id))
    ).scalar_one_or_none()
    assert tc_row is not None, "tenant_config must survive account purge"

    cc_row = (
        await db_session.execute(
            select(ChannelConfig).where(
                ChannelConfig.tenant_id == tenant.id, ChannelConfig.channel_id == "c-1"
            )
        )
    ).scalar_one_or_none()
    assert cc_row is not None, "channel_config must survive account purge"


# ---------------------------------------------------------------------------
# AccountPurgeResult / upstream session deletion tests (Task 2)
# ---------------------------------------------------------------------------


def _make_fake_anthropic_with_sessions(
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    sessions_count: int,
) -> Any:
    """Build a fake AsyncAnthropic that serves `sessions_count` sessions tagged
    for `account_id`, all belonging to a single agent tagged for `tenant_id`."""
    from datetime import UTC, datetime
    from typing import Any as _Any

    now = datetime.now(UTC)

    agent = ma_agent(
        id="agent_test1",
        name="test-agent",
        metadata={"daimon_tenant": str(tenant_id)},
        created_at=now,
    )
    agent_dict: dict[str, _Any] = agent.model_dump(mode="json")

    session_dicts: list[dict[str, _Any]] = []
    for i in range(sessions_count):
        sid = f"sesn_target{i}"
        s = ma_session(
            id=sid,
            agent=agent,
            environment_id="env_test1",
            metadata={"daimon_account": str(account_id)},
            created_at=now,
        )
        session_dicts.append(s.model_dump(mode="json"))

    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([agent_dict])

    def handle_sessions_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response(session_dicts)

    def handle_session_delete(request: httpx.Request, match: Any) -> httpx.Response:
        session_id = match.group(1)
        return httpx.Response(200, json={"id": session_id, "type": "session_deleted"})

    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/sessions", handle_sessions_list)
    router.add("DELETE", r"/v1/sessions/([^/]+)", handle_session_delete)
    return build_fake_anthropic(router.dispatch)


async def test_purge_account_with_anthropic_returns_account_purge_result_with_sessions_deleted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """purge_account with an injected AsyncAnthropic returns AccountPurgeResult
    whose .sessions.deleted reflects the number of tagged MA sessions deleted."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-up", tenant=tenant, account=account)
    await db_session.commit()

    client = _make_fake_anthropic_with_sessions(tenant.id, account.id, sessions_count=2)

    result = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )

    assert isinstance(result, AccountPurgeResult), "must return AccountPurgeResult"
    assert result.db.accounts == 1, "DB purge must still delete the account row"
    assert result.db.cli_principals == 1, "DB purge must still delete the cli principal"
    assert result.sessions.deleted == 2, "2 tagged MA sessions must be deleted upstream"
    assert result.sessions.failed == 0, "no upstream failures expected"
    assert not result.sessions.vaults_left


async def test_purge_account_without_anthropic_returns_account_purge_result_sessions_zero(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """purge_account without anthropic (default None) does DB-only purge and returns
    AccountPurgeResult with sessions.deleted==0, sessions.failed==0."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-noup", tenant=tenant, account=account)
    await db_session.commit()

    result = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert isinstance(result, AccountPurgeResult), (
        "must return AccountPurgeResult even without anthropic"
    )
    assert result.db.accounts == 1, "DB purge must delete the account row"
    assert result.db.cli_principals == 1, "DB purge must delete the cli principal"
    assert result.sessions.deleted == 0, "no upstream attempt when anthropic=None"
    assert result.sessions.failed == 0, "no upstream attempt when anthropic=None"


async def test_purge_account_upstream_failure_after_commit_reports_upstream_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An APIError during upstream session enumeration must NOT propagate.

    The DB transaction has already committed; raising would make the adapter
    misreport a completed, irreversible erasure as failed. purge_account
    returns normally with sessions.upstream_error=True instead.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(db_session, os_user="cli-uperr", tenant=tenant, account=account)
    await db_session.commit()

    def raise_connect_error(request: httpx.Request, match: Any) -> httpx.Response:
        raise httpx.ConnectError("upstream unreachable", request=request)

    router = MARouter()
    router.add("GET", r"/v1/agents", raise_connect_error)
    client = build_fake_anthropic(router.dispatch)

    result = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )

    assert result.db.accounts == 1, "DB purge must commit despite the upstream failure"
    assert result.sessions.upstream_error is True, (
        "post-commit upstream APIError must be folded into sessions.upstream_error"
    )
    assert result.sessions.deleted == 0, "no sessions were deleted before the failure"

    # DB-level assertion: the purge really committed.
    assert (
        await db_session.execute(select(Account).where(Account.id == account.id))
    ).scalar_one_or_none() is None, "account row must be gone — upstream failure never rolls back"
    assert (
        await db_session.execute(select(CliPrincipal).where(CliPrincipal.id == cli.id))
    ).scalar_one_or_none() is None, "cli principal must be gone"


async def test_privacy_delete_can_retry_upstream_after_transient_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A transient MA outage must not make an account's transcript impossible to erase."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(
        db_session, os_user="cli-retry-upstream", tenant=tenant, account=account
    )
    await db_session.commit()

    upstream_available = False
    deleted_ids: list[str] = []
    router = MARouter()
    agent = ma_agent(
        id="agent_privacy_retry", name="test-agent", metadata={"daimon_tenant": str(tenant.id)}
    )
    old_session = ma_session(
        id="sesn_privacy_retry",
        agent=agent,
        environment_id="env_test1",
        metadata={"daimon_account": str(account.id)},
    )

    def agents(request: httpx.Request, match: Any) -> httpx.Response:
        if not upstream_available:
            raise httpx.ConnectError("temporary outage", request=request)
        return list_response([agent.model_dump(mode="json")])

    def sessions(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([old_session.model_dump(mode="json")])

    def delete_session(request: httpx.Request, match: Any) -> httpx.Response:
        deleted_ids.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "session_deleted"})

    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    router.add("GET", r"/v1/agents", agents)
    router.add("GET", r"/v1/sessions", sessions)
    router.add("DELETE", r"/v1/sessions/([^/]+)", delete_session)
    client = build_fake_anthropic(router.dispatch)

    first = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )
    assert first.sessions.upstream_error is True
    upstream_available = True
    second = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )

    assert second.sessions.deleted == 1
    assert not second.sessions.vaults_left
    assert len(deleted_ids) == 1


async def test_privacy_delete_crash_before_upstream_is_recovered_by_sweep(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-crash", tenant=tenant, account=account)
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account.id)
    db_session.expire_all()
    work = await db_session.get(PrivacySessionDelete, account.id)
    assert work is not None and work.tenant_ids == [str(tenant.id)]

    deleted_ids: list[str] = []
    router = MARouter()
    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    agent = ma_agent(id="agent_crash", metadata={"daimon_tenant": str(tenant.id)})
    old_session = ma_session(
        id="sesn_crash",
        agent=agent,
        environment_id="env_test1",
        metadata={"daimon_account": str(account.id)},
    )
    router.add(
        "GET", r"/v1/agents", lambda request, match: list_response([agent.model_dump(mode="json")])
    )
    router.add(
        "GET",
        r"/v1/sessions",
        lambda request, match: list_response([old_session.model_dump(mode="json")]),
    )

    def delete_session(request: httpx.Request, match: Any) -> httpx.Response:
        deleted_ids.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "session_deleted"})

    router.add("DELETE", r"/v1/sessions/([^/]+)", delete_session)
    client = build_fake_anthropic(router.dispatch)
    await sweep_privacy_session_deletes(client, db_session_factory)
    assert deleted_ids == ["sesn_crash"]
    db_session.expire_all()
    assert await db_session.get(PrivacySessionDelete, account.id) is None
    await sweep_privacy_session_deletes(client, db_session_factory)
    assert deleted_ids == ["sesn_crash"]


async def test_privacy_sweep_continues_after_repeated_item_exception(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failing_id, healthy_id = uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    db_session.add_all(
        [
            PrivacySessionDelete(
                account_id=failing_id,
                tenant_ids=[],
                pending_session_ids={},
                created_at=now - timedelta(minutes=1),
            ),
            PrivacySessionDelete(
                account_id=healthy_id,
                tenant_ids=[],
                pending_session_ids={},
                created_at=now,
            ),
        ]
    )
    await db_session.commit()
    attempted: list[uuid.UUID] = []

    async def retry(
        _client: Any,
        sm: async_sessionmaker[AsyncSession],
        *,
        account_id: uuid.UUID,
        legacy_anthropic: Any = None,
    ):
        attempted.append(account_id)
        if account_id == failing_id:
            raise RuntimeError("permanent upstream error")
        async with sm() as session, session.begin():
            await purge_module.privacy_deletes_store.finish_work(session, account_id=account_id)

    monkeypatch.setattr(purge_module, "retry_account_session_delete", retry)
    client = build_fake_anthropic(MARouter().dispatch)
    for _ in range(2):
        await sweep_privacy_session_deletes(client, db_session_factory)

    db_session.expire_all()
    assert attempted == [failing_id, healthy_id, failing_id]
    assert await db_session.get(PrivacySessionDelete, failing_id) is not None
    assert await db_session.get(PrivacySessionDelete, healthy_id) is None


@pytest.mark.parametrize("crash_at", ["remove_pending", "finish_work"])
async def test_privacy_delete_recovers_after_upstream_success_crash(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    crash_at: str,
) -> None:
    # Independent connections preserve committed pending IDs when the injected
    # failure rolls back the acknowledgement transaction.
    db_session_factory = async_sessionmaker(bind=db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(
        db_session, os_user="cli-post-delete-crash", tenant=tenant, account=account
    )
    await db_session.commit()
    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=account.id)

    router = MARouter()
    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    agent = ma_agent(id="agent_post_delete_crash", metadata={"daimon_tenant": str(tenant.id)})
    old_session = ma_session(
        id="sesn_post_delete_crash",
        agent=agent,
        environment_id="env_test1",
        metadata={"daimon_account": str(account.id)},
    )
    deleted = False
    delete_statuses: list[int] = []
    router.add(
        "GET", r"/v1/agents", lambda request, match: list_response([agent.model_dump(mode="json")])
    )
    router.add(
        "GET",
        r"/v1/sessions",
        lambda request, match: list_response(
            [] if deleted else [old_session.model_dump(mode="json")]
        ),
    )

    def delete_session(request: httpx.Request, match: Any) -> httpx.Response:
        nonlocal deleted
        status = 404 if deleted else 200
        delete_statuses.append(status)
        deleted = True
        if status == 404:
            return httpx.Response(
                404, json={"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
            )
        return httpx.Response(200, json={"id": match.group(1), "type": "session_deleted"})

    router.add("DELETE", r"/v1/sessions/([^/]+)", delete_session)
    client = build_fake_anthropic(router.dispatch)
    store = purge_module.privacy_deletes_store
    original = getattr(store, crash_at)
    crashed = False

    async def crash_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal crashed
        if not crashed:
            crashed = True
            raise RuntimeError("process died")
        return await original(*args, **kwargs)

    monkeypatch.setattr(store, crash_at, crash_once)
    await sweep_privacy_session_deletes(client, db_session_factory)
    db_session.expire_all()
    work = await db_session.get(PrivacySessionDelete, account.id)
    assert work is not None
    if crash_at == "remove_pending":
        assert work.pending_session_ids[str(tenant.id)] == ["sesn_post_delete_crash"]
    else:
        assert not any(work.pending_session_ids.values())

    await sweep_privacy_session_deletes(client, db_session_factory)
    db_session.expire_all()
    assert await db_session.get(PrivacySessionDelete, account.id) is None
    assert delete_statuses == ([200, 404] if crash_at == "remove_pending" else [200])


async def test_privacy_delete_failed_session_stays_queued(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-failed", tenant=tenant, account=account)
    await db_session.commit()

    fail = True
    router = MARouter()
    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    agent = ma_agent(id="agent_failed", metadata={"daimon_tenant": str(tenant.id)})
    old_session = ma_session(
        id="sesn_failed",
        agent=agent,
        environment_id="env_test1",
        metadata={"daimon_account": str(account.id)},
    )
    router.add(
        "GET", r"/v1/agents", lambda request, match: list_response([agent.model_dump(mode="json")])
    )
    router.add(
        "GET",
        r"/v1/sessions",
        lambda request, match: list_response([old_session.model_dump(mode="json")] if fail else []),
    )

    def delete_session(request: httpx.Request, match: Any) -> httpx.Response:
        if fail:
            return httpx.Response(
                503, json={"type": "error", "error": {"type": "api_error", "message": "retry"}}
            )
        return httpx.Response(
            404, json={"type": "error", "error": {"type": "not_found_error", "message": "gone"}}
        )

    router.add("DELETE", r"/v1/sessions/([^/]+)", delete_session)
    client = build_fake_anthropic(router.dispatch)
    first = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )
    assert first.sessions.failed == 1
    db_session.expire_all()
    work = await db_session.get(PrivacySessionDelete, account.id)
    assert work is not None and work.pending_session_ids[str(tenant.id)] == ["sesn_failed"]
    fail = False
    await sweep_privacy_session_deletes(client, db_session_factory)
    db_session.expire_all()
    assert await db_session.get(PrivacySessionDelete, account.id) is None


async def test_purge_account_deletes_sessions_across_all_principal_tenants(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Linked principals spanning tenants: upstream deletion loops every tenant.

    An account with a CLI principal in tenant A and a platform principal in
    tenant B (principal_links permits this) must have its tagged MA sessions
    deleted under BOTH tenants' agents — not just the first principal's tenant.
    """
    from datetime import UTC, datetime
    from typing import Any as _Any

    tenant_a = await make_tenant(db_session, workspace_id="mt-guild-a")
    tenant_b = await make_tenant(db_session, workspace_id="mt-guild-b")
    home = await make_tenant(db_session, workspace_id="1")
    account = await make_account(db_session, id=uuid.UUID(int=1), tenant=home)
    await make_cli_principal(db_session, os_user="mt-cli", tenant=tenant_a, account=account)
    await make_platform_principal(
        db_session,
        platform="discord",
        external_id="mt-user",
        tenant=tenant_b,
        account=account,
    )
    await db_session.commit()

    # Fake MA: one agent per tenant; tagged sessions under each agent.
    now = datetime.now(UTC)
    agent_dicts: list[dict[str, _Any]] = []
    session_dicts_by_agent: dict[str, list[dict[str, _Any]]] = {}
    for agent_id, tenant_uuid, session_count in (
        ("agent_tenantA", tenant_a.id, 1),
        ("agent_tenantB", tenant_b.id, 2),
        ("agent_home", home.id, 1),
    ):
        agent = ma_agent(
            id=agent_id,
            name=f"test-{agent_id}",
            metadata={"daimon_tenant": str(tenant_uuid)},
            created_at=now,
        )
        agent_dicts.append(agent.model_dump(mode="json"))
        sessions: list[dict[str, _Any]] = []
        for i in range(session_count):
            s = ma_session(
                id=f"sesn_{agent_id}_{i}",
                agent=agent,
                environment_id="env_test1",
                metadata={"daimon_account": str(account.id)},
                created_at=now,
            )
            sessions.append(s.model_dump(mode="json"))
        session_dicts_by_agent[agent_id] = sessions

    deleted_session_ids: list[str] = []
    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response(agent_dicts)

    def handle_sessions_list(request: httpx.Request, match: Any) -> httpx.Response:
        requested_agent_id = request.url.params.get("agent_id")
        return list_response(session_dicts_by_agent.get(requested_agent_id, []))

    def handle_session_delete(request: httpx.Request, match: Any) -> httpx.Response:
        session_id = match.group(1)
        deleted_session_ids.append(session_id)
        return httpx.Response(200, json={"id": session_id, "type": "session_deleted"})

    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/sessions", handle_sessions_list)
    router.add("DELETE", r"/v1/sessions/([^/]+)", handle_session_delete)
    client = build_fake_anthropic(router.dispatch)

    report = await purge_account(
        doors=(make_erasure_receiver(),),
        confirmation=None,
        sm=db_session_factory,
        account_id=account.id,
        anthropic=client,
    )

    assert report.sessions.deleted == 3, (
        "sessions under BOTH tenants' agents must be deleted (1 in tenant A + 2 in tenant B)"
    )
    assert report.sessions.upstream_error is False, "no upstream failure expected"
    assert not report.sessions.vaults_left
    assert set(deleted_session_ids) == {
        "sesn_agent_tenantA_0",
        "sesn_agent_tenantB_0",
        "sesn_agent_tenantB_1",
    }, "each tenant's tagged sessions must receive a DELETE — not just the first tenant's"

    # ---------------------------------------------------------------------------
    # User skill behavioral tests
    # ---------------------------------------------------------------------------

    assert report.receiver_cleanup_queued is True
    assert await erasure_work.pending_ids(db_session) == (
        uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
    )


async def test_purge_principal_ghost_row_deleted_across_tenant_ids(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Ghost rows under a stale tenant_id are still purged (Pitfall 3)."""
    tenant_a = await make_tenant(db_session, workspace_id="ghost-guild-a")
    tenant_b = await make_tenant(db_session, workspace_id="ghost-guild-b")
    account = await make_account(db_session, tenant=tenant_a)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-ghost",
        tenant=tenant_a,
        account=account,
    )
    # Seed user_skills row under a DIFFERENT tenant_id (the ghost-row scenario).
    await user_skills_store.upsert_user_skill(
        db_session,
        tenant_id=tenant_b.id,  # stale tenant_id — the key difference
        principal_id=pp.id,
        agent_name="dev",
        name="ghost-skill",
        source_repo_url="https://github.com/o/r",
        source_repo_branch="main",
        source_path="",
        content_hash="ghost-hash",
        anthropic_id=None,
        anthropic_latest_version=None,
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.user_skills == 1, (
        "ghost row under stale tenant_id must be deleted — tenant-agnostic predicate"
    )


# ---------------------------------------------------------------------------
# SYNC-06 principal-scoped leg (slack_user_tokens) + D-07 (slack_turn_contexts)
# ---------------------------------------------------------------------------


async def test_purge_principal_slack_deletes_slack_user_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Purging a Slack platform principal deletes its slack_user_tokens row.

    Keyed by the runtime-resolved (team_id=Tenant.external_id, slack_user_id).
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_PURGE_01")
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_PURGE_TARGET",
        tenant=tenant,
        account=account,
    )
    await slack_user_tokens_store.upsert_slack_user_token(
        db_session,
        team_id="T_PURGE_01",
        slack_user_id="U_PURGE_TARGET",
        encrypted_token=b"tok",
        scopes="identity.basic",
    )
    # An unrelated Slack user in the same workspace must survive.
    await slack_user_tokens_store.upsert_slack_user_token(
        db_session,
        team_id="T_PURGE_01",
        slack_user_id="U_OTHER",
        encrypted_token=b"other-tok",
        scopes="identity.basic",
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.slack_user_tokens == 1, (
        "must delete the target principal's slack_user_tokens row"
    )

    target_row = await slack_user_tokens_store.get_slack_user_token(
        db_session, team_id="T_PURGE_01", slack_user_id="U_PURGE_TARGET"
    )
    assert target_row is None, "target's slack_user_tokens row must be gone"

    other_row = await slack_user_tokens_store.get_slack_user_token(
        db_session, team_id="T_PURGE_01", slack_user_id="U_OTHER"
    )
    assert other_row is not None, "unrelated user's slack_user_tokens row must survive"


async def test_purge_principal_cli_skips_slack_user_tokens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """CLI principals have no slack_user_id — the Slack leg must be a no-op."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(
        db_session, os_user="cli-noslack", tenant=tenant, account=account
    )
    await db_session.commit()

    report = await purge_principal(doors=(), sm=db_session_factory, principal_id=cli.id, kind="cli")

    assert report.db.slack_user_tokens == 0, "CLI principals must not touch slack_user_tokens"


async def test_purge_principal_erases_the_sandbox_setter(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A principal purge alone erases the person from the old sandbox opt-in columns."""
    calls: list[dict[str, Any]] = []

    async def record(_session: AsyncSession, **kwargs: Any) -> None:
        calls.append(kwargs)

    monkeypatch.setattr(routines_store, "erase_sandbox_setter", record)
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session, platform="discord", external_id="u-setter", tenant=tenant, account=account
    )
    cli = await make_cli_principal(db_session, os_user="cli-setter", tenant=tenant, account=account)
    await db_session.commit()

    await purge_principal(doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform")
    await purge_principal(doors=(), sm=db_session_factory, principal_id=cli.id, kind="cli")

    assert calls == [
        {"ids": [], "platform_users": [(tenant.id, "u-setter")]},
        {"ids": [str(cli.id)], "platform_users": []},
    ], "a platform user only within their tenant; a CLI principal by id"


async def test_purge_principal_discord_skips_slack_user_tokens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Non-Slack platform principals must not attempt a slack_user_tokens delete."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-discord",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.slack_user_tokens == 0, "discord principals must not touch slack_user_tokens"


@pytest.mark.parametrize("concurrent", [None, "cli", "platform"])
async def test_purge_account_deletes_slack_turn_contexts(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    concurrent: Literal["cli", "platform"] | None,
) -> None:
    """purge_account deletes slack_turn_contexts rows keyed by (tenant_id, account_id)."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_TURNCTX_01")
    account = await make_account(db_session, tenant=tenant)
    principal = (
        await make_platform_principal(
            db_session, platform="slack", external_id="U1", tenant=tenant, account=account
        )
        if concurrent == "platform"
        else await make_cli_principal(
            db_session, os_user="cli-turnctx", tenant=tenant, account=account
        )
    )

    # Another account's turn context in the same tenant must survive.
    other_account = await make_account(db_session, tenant=tenant)

    await slack_turn_contexts_store.create_slack_turn_context(
        db_session,
        tenant_id=tenant.id,
        account_id=account.id,
        channel_id="C1",
        thread_ts="1.1",
        started_at=datetime.now(tz=UTC),
    )
    await slack_turn_contexts_store.create_slack_turn_context(
        db_session,
        tenant_id=tenant.id,
        account_id=other_account.id,
        channel_id="C2",
        thread_ts="2.2",
        started_at=datetime.now(tz=UTC),
    )
    await db_session.commit()

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    reaching_fence = asyncio.Event()

    def locking(_conn, _cursor, statement, parameters, _context, _executemany) -> None:
        if statement.startswith("SELECT pg_advisory_xact_lock(") and parameters == (
            f"mux-erasure:{account.id}",
        ):
            reaching_fence.set()

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", locking)
    try:
        async with asyncio.TaskGroup() as tasks, db_session.begin():
            if concurrent is not None:
                await mux_erasure_store.fence_writers(db_session, str(account.id))
            purge = tasks.create_task(
                purge_account(sm=sm, account_id=account.id, doors=(), confirmation=None)
            )
            if concurrent is not None:
                async with asyncio.timeout(4):
                    await reaching_fence.wait()
                    competitor = tasks.create_task(
                        purge_principal(sm=sm, principal_id=principal.id, kind=concurrent, doors=())
                    )
        if concurrent is not None:
            assert competitor.result().db == PurgeReport()
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", locking)

    remaining = await slack_turn_contexts_store.count_turn_contexts_for_account(
        db_session, tenant_id=tenant.id, account_id=account.id
    )
    assert (purge.result().db.slack_turn_contexts, remaining) == (1, 0), (
        "the target account's turn context was deleted"
    )

    surviving = await slack_turn_contexts_store.get_slack_turn_channels(
        db_session,
        tenant_id=tenant.id,
        account_id=other_account.id,
        cutoff=datetime(2020, 1, 1, tzinfo=UTC),
    )
    assert surviving == frozenset({"C2"}), "other account's turn-context row must survive"


# ---------------------------------------------------------------------------
# SYNC-07: purge_principal upstream MA session cleanup (D-08)
# ---------------------------------------------------------------------------


def _make_fake_anthropic_with_sessions_for_principal(
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    sessions_count: int,
) -> Any:
    """Build a fake AsyncAnthropic serving `sessions_count` sessions tagged for
    `account_id`, all belonging to a single agent tagged for `tenant_id`."""
    from datetime import UTC, datetime
    from typing import Any as _Any

    now = datetime.now(UTC)

    agent = ma_agent(
        id="agent_principal_test",
        name="test-agent",
        metadata={"daimon_tenant": str(tenant_id)},
        created_at=now,
    )
    agent_dict: dict[str, _Any] = agent.model_dump(mode="json")

    session_dicts: list[dict[str, _Any]] = []
    for i in range(sessions_count):
        sid = f"sesn_principal_target{i}"
        s = ma_session(
            id=sid,
            agent=agent,
            environment_id="env_test1",
            metadata={"daimon_account": str(account_id)},
            created_at=now,
        )
        session_dicts.append(s.model_dump(mode="json"))

    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([agent_dict])

    def handle_sessions_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response(session_dicts)

    def handle_session_delete(request: httpx.Request, match: Any) -> httpx.Response:
        session_id = match.group(1)
        return httpx.Response(200, json={"id": session_id, "type": "session_deleted"})

    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/sessions", handle_sessions_list)
    router.add("DELETE", r"/v1/sessions/([^/]+)", handle_session_delete)
    return build_fake_anthropic(router.dispatch)


async def test_purge_principal_with_anthropic_deletes_upstream_sessions(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """purge_principal(anthropic=...) fires a session-delete request for the
    principal's tenant/account after the DB purge commits."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-ma-cleanup",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    client = _make_fake_anthropic_with_sessions_for_principal(
        tenant.id, account.id, sessions_count=2
    )

    result = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform", anthropic=client
    )

    assert isinstance(result, PrincipalPurgeResult), "must return PrincipalPurgeResult"
    assert result.db.platform_principals == 1, "DB purge must still delete the principal row"
    assert result.sessions.deleted == 2, "2 tagged MA sessions must be deleted upstream"
    assert result.sessions.failed == 0, "no upstream failures expected"
    assert result.sessions.upstream_error is False, "no upstream failure expected"


async def test_purge_principal_without_anthropic_skips_upstream_cleanup(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """purge_principal(anthropic=None) (default) is DB-only — no MA call attempted."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-no-cleanup",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    result = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert isinstance(result, PrincipalPurgeResult), (
        "must return PrincipalPurgeResult even without anthropic"
    )
    assert result.db.platform_principals == 1, "DB purge must still delete the principal row"
    assert result.sessions.deleted == 0, "no upstream attempt when anthropic=None"
    assert result.sessions.failed == 0, "no upstream attempt when anthropic=None"
    assert result.sessions.upstream_error is False


async def test_purge_principal_upstream_failure_after_commit_reports_upstream_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An APIError during upstream session enumeration must NOT propagate.

    The DB transaction has already committed; purge_principal returns
    normally with sessions.upstream_error=True instead of raising.
    """
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-ma-uperr",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    def raise_connect_error(request: httpx.Request, match: Any) -> httpx.Response:
        raise httpx.ConnectError("upstream unreachable", request=request)

    router = MARouter()
    router.add("GET", r"/v1/agents", raise_connect_error)
    client = build_fake_anthropic(router.dispatch)

    result = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform", anthropic=client
    )

    assert result.db.platform_principals == 1, "DB purge must commit despite the upstream failure"
    assert result.sessions.upstream_error is True, (
        "post-commit upstream APIError must be folded into sessions.upstream_error"
    )
    assert result.sessions.deleted == 0, "no sessions were deleted before the failure"


async def test_purge_principal_platform_deletes_credential_request_and_reports_count(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Platform principal purge removes its credential-request row and reports the count."""
    from datetime import UTC, datetime, timedelta

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-cred-req",
        tenant=tenant,
        account=account,
    )
    await credential_requests_store.create_credential_request(
        db_session,
        token=mint_request_token(),
        kind="env",
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
        account_id=account.id,
        target="OPENAI_API_KEY",
        mcp_server_url=None,
        requester_platform_user_id="user-cred-req",
        channel_id="C1",
        expires_at=datetime.now(tz=UTC) + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_test",
        target_name="tester",
        requested_work=None,
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.credential_requests == 1, "must delete the platform principal's request row"


async def test_purge_principal_deletes_their_host_call_cards_in_that_tenant_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A principal purge deletes the cards they asked for, not another tenant's or person's."""
    tenant = await make_tenant(db_session)
    other_tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session, platform="discord", external_id="card-user", tenant=tenant, account=account
    )
    for tenant_id, user in (
        (tenant.id, "card-user"),
        (other_tenant.id, "card-user"),
        (tenant.id, "x"),
    ):
        await host_call_cards_store.create_card(
            db_session,
            tenant_id=tenant_id,
            origin_id=uuid.uuid4(),
            requester_account_id=account.id,
            requester_platform_user_id=user,
            platform="discord",
            channel_id="c1",
            thread_id="t1",
            executing_agent_id=uuid.uuid4(),
            executing_ma_agent_id="agent_x",
            agent_name="Researcher",
            tool_name="send_message",
            args_digest="d1",
            reference={"args": {"text": "private"}, "admin": False},
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.host_call_cards == 1, f"only the person's own card goes: {report.db}"
    db_session.expire_all()
    left = await host_call_cards_store.list_cards(db_session, tenant_id=tenant.id)
    assert [c.requester_platform_user_id for c in left] == ["x"], "another person's card stays"
    kept = await host_call_cards_store.list_cards(db_session, tenant_id=other_tenant.id)
    assert len(kept) == 1, "the same user id in another tenant keeps its card"


async def test_purge_principal_cli_credential_requests_reports_zero_when_none_exist(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """CLI principal purge runs the same delete for its platform user id, reporting 0."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(
        db_session, os_user="cli-cred-req", tenant=tenant, account=account
    )
    await db_session.commit()

    report = await purge_principal(doors=(), sm=db_session_factory, principal_id=cli.id, kind="cli")

    assert report.db.credential_requests == 0, "CLI principals own no credential-request rows"


async def test_purge_principal_credential_requests_does_not_delete_same_user_in_other_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A same-platform-user-id credential-request row under a DIFFERENT tenant must survive."""
    from datetime import UTC, datetime, timedelta

    tenant_a = await make_tenant(db_session, workspace_id="cred-req-guild-a")
    tenant_b = await make_tenant(db_session, workspace_id="cred-req-guild-b")
    account_a = await make_account(db_session, tenant=tenant_a)
    pp_a = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="shared-user-id",
        tenant=tenant_a,
        account=account_a,
    )
    # A DIFFERENT tenant's row, same platform_user_id.
    await credential_requests_store.create_credential_request(
        db_session,
        token=mint_request_token(),
        kind="env",
        tenant_id=tenant_b.id,
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        target="OPENAI_API_KEY",
        mcp_server_url=None,
        requester_platform_user_id="shared-user-id",
        channel_id="C1",
        expires_at=datetime.now(tz=UTC) + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_test",
        target_name="tester",
        requested_work=None,
    )
    await credential_requests_store.create_credential_request(
        db_session,
        token=mint_request_token(),
        kind="env",
        tenant_id=tenant_a.id,
        agent_id=uuid.uuid4(),
        account_id=account_a.id,
        target="OPENAI_API_KEY",
        mcp_server_url=None,
        requester_platform_user_id="shared-user-id",
        channel_id="C1",
        expires_at=datetime.now(tz=UTC) + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_test",
        target_name="tester",
        requested_work=None,
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp_a.id, kind="platform"
    )

    assert report.db.credential_requests == 1, "only tenant A's row must be deleted"
    surviving = await credential_requests_store.count_credential_requests_for_platform_user(
        db_session, platform_user_id="shared-user-id", tenant_id=tenant_b.id
    )
    assert surviving == 1, "the other tenant's same-user-id row must survive"


async def test_purge_principal_platform_deletes_message_feedback_including_null_account_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A platform purge must not strand the votes (and free text) it can attribute.

    The null-account row is the whole point: the reaction path deliberately
    never mints a principal, so a vote cast before the person took a turn is
    reachable only through the (tenant, platform-user) key this purge owns.
    """
    tenant = await make_tenant(db_session, workspace_id="mf-purge-principal")
    account = await make_account(db_session, tenant=tenant)
    pp = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="user-voter",
        tenant=tenant,
        account=account,
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="mf-purge-1",
        channel_id="C1",
        platform_user_id="user-voter",
        account_id=account.id,
        ma_session_id=None,
        vote="up",
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="mf-purge-2",
        channel_id="C1",
        platform_user_id="user-voter",
        account_id=None,
        ma_session_id=None,
        vote="down",
    )
    # A bystander's vote in the same tenant must survive.
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="mf-purge-1",
        channel_id="C1",
        platform_user_id="user-bystander",
        account_id=None,
        ma_session_id=None,
        vote="down",
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp.id, kind="platform"
    )

    assert report.db.message_feedback == 2, (
        "both the account-keyed and the null-account vote must be deleted and reported"
    )
    remaining = (
        (
            await db_session.execute(
                select(MessageFeedback.platform_user_id).where(
                    MessageFeedback.tenant_id == tenant.id
                )
            )
        )
        .scalars()
        .all()
    )
    assert list(remaining) == ["user-bystander"], "only the purged voter's rows may be deleted"


async def test_purge_principal_message_feedback_does_not_delete_same_user_in_other_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Tenant-scoped like every other platform-user-keyed delete on this path."""
    tenant_a = await make_tenant(db_session, workspace_id="mf-purge-guild-a")
    tenant_b = await make_tenant(db_session, workspace_id="mf-purge-guild-b")
    account_a = await make_account(db_session, tenant=tenant_a)
    pp_a = await make_platform_principal(
        db_session,
        platform="discord",
        external_id="shared-voter-id",
        tenant=tenant_a,
        account=account_a,
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant_a.id,
        platform="discord",
        message_id="mf-cross-1",
        channel_id="C1",
        platform_user_id="shared-voter-id",
        account_id=account_a.id,
        ma_session_id=None,
        vote="down",
    )
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant_b.id,
        platform="discord",
        message_id="mf-cross-2",
        channel_id="C1",
        platform_user_id="shared-voter-id",
        account_id=None,
        ma_session_id=None,
        vote="down",
    )
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=pp_a.id, kind="platform"
    )

    assert report.db.message_feedback == 1, "only tenant A's vote row must be deleted"
    surviving = (
        await db_session.execute(
            select(func.count())
            .select_from(MessageFeedback)
            .where(MessageFeedback.tenant_id == tenant_b.id)
        )
    ).scalar_one()
    assert surviving == 1, "the other tenant's same-user-id vote must survive"


async def test_purge_principal_cli_message_feedback_reports_zero(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Votes only ever come from a platform user, so a CLI purge reports zero."""
    tenant = await make_tenant(db_session, workspace_id="mf-purge-cli")
    account = await make_account(db_session, tenant=tenant)
    cli = await make_cli_principal(db_session, os_user="mf-cli", tenant=tenant, account=account)
    await message_feedback_store.record_vote(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        message_id="mf-cli-1",
        channel_id="C1",
        platform_user_id="mf-cli",
        account_id=account.id,
        ma_session_id=None,
        vote="down",
    )
    await db_session.commit()

    report = await purge_principal(doors=(), sm=db_session_factory, principal_id=cli.id, kind="cli")

    assert report.db.message_feedback == 0, "a CLI principal owns no vote rows"
    surviving = (
        await db_session.execute(
            select(func.count())
            .select_from(MessageFeedback)
            .where(MessageFeedback.tenant_id == tenant.id)
        )
    ).scalar_one()
    assert surviving == 1, (
        "an os_user string must never be treated as a reaction identity and delete a "
        "platform user's votes"
    )


async def test_purge_account_clears_the_person_from_recorded_turn_posts(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A turn's posts keep their agent; only the asker's id leaves them."""
    import uuid as _uuid

    from daimon.core.privacy import collect_purge_preview
    from daimon.core.stores.agent_posts import get_post, record_post

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="u-asker", tenant=tenant, account=account
    )
    agent = _uuid.uuid4()
    for channel, message, source in (("222", "444", "auto_thread"), ("444", "1000", "turn")):
        await record_post(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            channel_id=channel,
            message_id=message,
            agent_id=agent,
            kind="thread" if source == "auto_thread" else "message",
            source=source,  # pyright: ignore[reportArgumentType]
            requester_platform_user_id="u-asker",
            turn_card_intent_id=_uuid.uuid4() if source == "turn" else None,
        )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.agent_post_requesters.count == 2, "the preview counts both records"
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert report.db.agent_post_requesters == 2, "purge clears both"
    async with db_session_factory() as session:
        post = await get_post(
            session, tenant_id=tenant.id, platform="discord", channel_id="444", message_id="1000"
        )
    assert post is not None and post.agent_id == agent, "the post stays its agent's"
    assert post.requester_platform_user_id is None, "but no longer names the person"


async def test_account_erasure_deletes_the_persons_own_memory_stores_and_retries(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Personal memory is the person's own data, unlike the agent's shared store:
    erasure deletes it upstream, and a failed delete stays queued for the sweep."""
    from daimon.core.stores.agent_memory_stores import (
        get_memory_store_id,
        get_personal_memory_store_id,
        insert_memory_store,
        insert_personal_memory_store,
    )

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await make_cli_principal(db_session, os_user="cli-personal", tenant=tenant, account=account)
    agent_id = uuid.uuid4()
    await insert_memory_store(
        db_session, tenant_id=tenant.id, agent_id=agent_id, memory_store_id="memstore_shared"
    )
    await insert_personal_memory_store(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=account.id,
        memory_store_id="memstore_personal",
    )
    await db_session.commit()

    upstream_available = False
    deleted_stores: list[str] = []

    def delete_store(request: httpx.Request, match: Any) -> httpx.Response:
        if not upstream_available:
            return httpx.Response(
                503, json={"type": "error", "error": {"type": "overloaded_error"}}
            )
        deleted_stores.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "memory_store_deleted"})

    router = MARouter()
    router.add("GET", r"/v1/vaults", lambda request, match: list_response([]))
    router.add("GET", r"/v1/agents", lambda request, match: list_response([]))
    router.add("DELETE", r"/v1/memory_stores/([^/]+)", delete_store)
    client = build_fake_anthropic(router.dispatch).with_options(max_retries=0)

    first = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id, anthropic=client
    )

    assert first.db.accounts == 1
    assert first.sessions == SessionDeletionReport()
    assert first.cleanup_warnings("research-bot") == [_PERSONAL_MEMORY_WARNING]
    async with db_session_factory() as session:
        assert (
            await get_personal_memory_store_id(
                session, tenant_id=tenant.id, agent_id=agent_id, account_id=account.id
            )
            == "memstore_personal"
        )

    upstream_available = True
    await sweep_privacy_session_deletes(client, db_session_factory)

    assert deleted_stores == ["memstore_personal"], "the shared store is never touched"
    async with db_session_factory() as session:
        assert (
            await get_personal_memory_store_id(
                session, tenant_id=tenant.id, agent_id=agent_id, account_id=account.id
            )
            is None
        )
        assert (
            await get_memory_store_id(session, tenant_id=tenant.id, agent_id=agent_id)
            == "memstore_shared"
        )


@pytest.mark.parametrize("before", ["agent_archived", "principal_purged", "no_client"])
async def test_personal_memory_erasure_survives_agent_archive_and_missing_principals(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    before: str,
) -> None:
    """Account erasure deletes a person's personal store even when its agent was
    archived first (the store still holds their memories), when no principal is
    left to queue session work, or when it ran without an Anthropic client: the
    privacy sweep finds the bindings the account left behind."""
    from daimon.core.memory_resource import (
        archive_memory_store_for_agent,
        ensure_personal_memory_store_and_mount,
    )
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        NotHandled,
        combine_handlers,
        make_fake_memory_store_handler,
    )

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    principal = await make_cli_principal(
        db_session, os_user="cli-personal-erasure", tenant=tenant, account=account
    )
    await db_session.commit()
    state = FakeMemoryStoreState()

    def no_agents(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            return list_response([])
        raise NotHandled

    client = build_fake_anthropic(
        combine_handlers(no_agents, make_fake_memory_store_handler(state))
    )
    agent_id = uuid.uuid4()
    mount = await ensure_personal_memory_store_and_mount(
        client,
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=account.id,
        agent_name="daimon",
    )
    store_id = mount["memory_store_id"]
    await client.beta.memory_stores.memories.create(
        store_id, path="/pref.md", content="private preference"
    )

    if before == "agent_archived":
        await archive_memory_store_for_agent(
            client, db_session_factory, tenant_id=tenant.id, agent_id=agent_id
        )
        assert state.stores[store_id]["archived_at"] is not None, "archived, not yet deleted"
    elif before == "principal_purged":
        await purge_principal(
            doors=(), sm=db_session_factory, principal_id=principal.id, kind="cli"
        )

    result = await purge_account(
        doors=(),
        confirmation=None,
        sm=db_session_factory,
        account_id=account.id,
        anthropic=None if before == "no_client" else client,
    )
    assert result.db.accounts == 1
    await sweep_privacy_session_deletes(client, db_session_factory)

    assert store_id not in state.stores, "the personal store and its memories are deleted"


async def test_purge_clears_where_the_accounts_agent_chat_sessions_came_from(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The account's id leaves each agent-chat session record, with the session's grant and
    channel, so the session is no longer found. Its driver record names no one and stays;
    another account's session is untouched."""
    from daimon.core.agent_chat_requester import UNREAD, record_driver
    from daimon.core.privacy import collect_purge_preview
    from daimon.core.stores import session_settle_state as settle
    from sqlalchemy import text

    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    for session_id, owner in (("sesn-mine", account.id), ("sesn-other", other.id)):
        await record_driver(
            db_session_factory,
            managed_session_id=session_id,
            signed_in_person=False,
            session_status="idle",
            earlier=UNREAD,
            provenance=settle.SessionProvenance(
                grant=f"grant-{session_id}", channel_id="chan-k", account_id=owner
            ),
        )
    async with db_session_factory() as db:
        sends = await settle.count_agent_chat_sends(db, managed_session_id="sesn-mine")
    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    assert preview.agent_chat_session_links.count == 1

    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert report.db.agent_chat_session_links == 1
    async with db_session_factory() as db:
        kept = (
            await db.execute(
                text(
                    "SELECT agent_chat_grant, agent_chat_channel, agent_chat_account_id "
                    "FROM usage_reconcile_progress WHERE managed_session_id = 'sesn-mine'"
                )
            )
        ).one()
        assert tuple(kept) == (None, None, None), "the grant, channel and account are cleared"
        assert (
            await settle.find_agent_chat_session(db, grant="grant-sesn-mine", account_id=account.id)
            is None
        )
        assert await settle.count_agent_chat_sends(db, managed_session_id="sesn-mine") == sends
        assert await settle.find_agent_chat_session(
            db, grant="grant-sesn-other", account_id=other.id
        ) == settle.AgentChatSession(managed_session_id="sesn-other", channel_id="chan-k")


@pytest.mark.parametrize("reverse_encounter", [True, False], ids=["descending", "ascending"])
async def test_destructive_iteration_is_ordered(
    db_clean, db_committing_engine, monkeypatch, reverse_encounter
):
    from cryptography.fernet import Fernet, MultiFernet
    from daimon.core._models import AccountGitHubLink, GitHubUserLink
    from daimon.core.stores import dm_access, github_links

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant_ids = (
        uuid.UUID("10000000-0000-0000-0000-000000000001"),
        uuid.UUID("20000000-0000-0000-0000-000000000001"),
    )
    link_tenant_id = uuid.UUID("30000000-0000-0000-0000-000000000001")
    link_account_ids = (uuid.UUID(int=301), uuid.UUID(int=302))
    platform_ids = (uuid.UUID(int=101), uuid.UUID(int=102))
    cli_ids = (uuid.UUID(int=201), uuid.UUID(int=202))
    users = (101, 102)
    agent_names = ("item-a", "item-b")
    now = datetime(2026, 1, 1, tzinfo=UTC)
    indices = (1, 0) if reverse_encounter else (0, 1)
    name_order = ("item-b", "item-a") if reverse_encounter else agent_names
    cipher = MultiFernet([Fernet(Fernet.generate_key())])
    async with sm.begin() as writer:
        linking_tenant = await make_tenant(writer, id=link_tenant_id, workspace_id="3")
        purged_account = await make_account(writer, tenant=linking_tenant)
        workspaces = {}
        for index in indices:
            tenant = await make_tenant(writer, id=tenant_ids[index], workspace_id=str(index + 1))
            workspaces[index] = tenant
            platform_principal = await make_platform_principal(
                writer,
                tenant=tenant,
                platform=tenant.platform,
                external_id="101",
                account=purged_account,
            )
            cli_principal = await make_cli_principal(writer, tenant=tenant, account=purged_account)
            await writer.execute(
                update(PlatformPrincipal)
                .where(PlatformPrincipal.id == platform_principal.id)
                .values(id=platform_ids[index])
            )
            await writer.execute(
                update(CliPrincipal)
                .where(CliPrincipal.id == cli_principal.id)
                .values(id=cli_ids[index])
            )
            for name in name_order:
                await audit_store.append_event(
                    writer,
                    tenant_id=tenant.id,
                    account_id=purged_account.id,
                    agent_id=None,
                    platform=tenant.platform,
                    platform_user_id="101",
                    tool_name="item",
                    operation=None,
                    outcome="allowed",
                    reason=name,
                    occurred_at=now,
                )
                await dm_access.set_grant(
                    writer,
                    tenant_id=tenant.id,
                    agent_name=name,
                    who="listed",
                    user_ids=["101", "102"],
                    group_ids=[],
                    set_by=None,
                    now=now,
                )
            await dm_access.add_rule(
                writer,
                tenant_id=tenant.id,
                subject="user",
                subject_id="101",
                agent_name="item-a",
                locked=False,
                set_by=None,
                now=now,
            )
            await slack_turn_contexts_store.create_slack_turn_context(
                writer,
                tenant_id=tenant.id,
                account_id=purged_account.id,
                channel_id="C1",
                thread_ts=f"1.{index}",
                started_at=now,
            )
        for index in indices:
            account = await make_account(writer, id=link_account_ids[index], tenant=linking_tenant)
            await make_platform_principal(
                writer,
                tenant=workspaces[index],
                platform="discord",
                external_id="102",
                account=account,
            )
            writer.add(
                GitHubUserLink(
                    github_user_id=users[index],
                    login=f"item-{index}",
                    encrypted_access_token=b"ciphertext",
                    access_expires_at=now + timedelta(days=1),
                    status="active",
                    token_generation=1,
                    link_generation=1,
                )
            )
            await writer.flush()
            writer.add(
                AccountGitHubLink(
                    account_id=account.id,
                    github_user_id=users[index],
                    platform="discord",
                    platform_user_id="102",
                    verified_via="discord_oauth",
                )
            )
        await make_platform_principal(
            writer,
            tenant=linking_tenant,
            platform="discord",
            external_id="102",
            account=await writer.get(Account, link_account_ids[indices[0]]),
        )

    audit_writes, dm_locks, grant_writes, principal_writes, slack_writes = [], [], [], [], []
    mux_principals, github_sql, link_locks, unlink_writes = [], [], [], []
    real_audit = audit_store.erase_account
    real_dm_lock = dm_access.list_rules_for_update
    real_grant = dm_access.set_grant
    real_grants = dm_access.list_grants
    real_delete = identity_store.delete_for_principal
    real_context = slack_turn_contexts_store.delete_turn_contexts_for_account
    real_mark = mux_erasure_store.mark_erased
    real_unlink = github_links.unlink_account
    real_subject = purge_module.subject_of

    async def audit(session, **kwargs):
        audit_writes.append(kwargs["tenant_id"])
        return await real_audit(session, **kwargs)

    async def dm_lock(session, **kwargs):
        dm_locks.append(kwargs["tenant_id"])
        return await real_dm_lock(session, **kwargs)

    async def grant(session, **kwargs):
        grant_writes.append((kwargs["tenant_id"], kwargs["agent_name"]))
        return await real_grant(session, **kwargs)

    async def grants(session, **kwargs):
        returned = await real_grants(session, **kwargs)
        return {name: returned[name] for name in name_order}

    async def remove_principal(session, **kwargs):
        principal_writes.append((kwargs["kind"], kwargs["principal_id"]))
        return await real_delete(session, **kwargs)

    async def contexts(session, **kwargs):
        slack_writes.append(kwargs["tenant_id"])
        return await real_context(session, **kwargs)

    async def mark(session, **kwargs):
        mux_principals.append(tuple(kwargs["principal_ids"]))
        return await real_mark(session, **kwargs)

    async def unlink(session, **kwargs):
        unlink_writes.append(kwargs["account_id"])
        return await real_unlink(session, **kwargs)

    async def subject(session, account_id):
        from dataclasses import replace

        found = await real_subject(session, account_id)
        return replace(
            found,
            cli=tuple(
                sorted(found.cli, key=lambda principal: principal.id, reverse=reverse_encounter)
            ),
            platform=tuple(
                sorted(
                    found.platform, key=lambda principal: principal.id, reverse=reverse_encounter
                )
            ),
        )

    def sql(conn, cursor, statement, params, context, executemany):
        if "FROM github_user_links" in statement and "FOR UPDATE NOWAIT" in statement:
            github_sql.append((statement, params))
        if "FROM account_github_links" in statement and "FOR UPDATE" in statement:
            link_locks.append((statement, params))

    monkeypatch.setattr(audit_store, "erase_account", audit)
    monkeypatch.setattr(dm_access, "list_rules_for_update", dm_lock)
    monkeypatch.setattr(dm_access, "set_grant", grant)
    monkeypatch.setattr(dm_access, "list_grants", grants)
    monkeypatch.setattr(identity_store, "delete_for_principal", remove_principal)
    monkeypatch.setattr(slack_turn_contexts_store, "delete_turn_contexts_for_account", contexts)
    monkeypatch.setattr(mux_erasure_store, "mark_erased", mark)
    monkeypatch.setattr(github_links, "unlink_account", unlink)
    monkeypatch.setattr(purge_module, "subject_of", subject)
    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", sql)
    try:
        offered = [link_account_ids[index] for index in indices]
        async with sm.begin() as writer:
            locked = await github_links.lock_departing_github_links(
                writer, account_ids=(*offered, offered[0]), tenant_id=link_tenant_id
            )
        assert locked == users, "the credential prelock returns each user in ascending order"
        [(statement, params)] = github_sql
        assert (
            "ORDER BY github_user_links.github_user_id" in statement and tuple(params[0]) == users
        )
        [(statement, _)] = link_locks
        assert "ORDER BY account_github_links.account_id" in statement and "NOWAIT" in statement
        link_locks.clear()
        async with sm.begin() as writer:
            await github_links.save_verified_link(
                writer,
                intent_account_id=offered[0],
                platform="discord",
                platform_user_id="102",
                github_user_id=103,
                login="item-3",
                access_token="test-access",
                refresh_token="test-refresh",
                expires_in=600,
                refresh_expires_in=1200,
                fernet=cipher,
            )
            visited = list(dict.fromkeys(params[0] for _, params in link_locks))
            assert tuple(visited) == link_account_ids, (
                "verified linking visits accounts in UUID order"
            )
            assert unlink_writes == list(link_account_ids), (
                "replacement unlinks each previous account once"
            )
            unlink_writes.clear()
            assert (
                await github_links.unlink_verified_identity(
                    writer,
                    tenant_id=link_tenant_id,
                    platform="discord",
                    platform_user_id="102",
                    account_id=offered[0],
                )
                == 2
            )
            assert unlink_writes == list(link_account_ids), (
                "verified unlink follows ascending unique accounts"
            )
    finally:
        event.remove(engine, "before_cursor_execute", sql)

    keys = [(tenant_ids[index], "101") for index in indices]
    async with sm.begin() as writer:
        assert await dm_access.delete_user_rules(writer, keys=[*keys, keys[0]], now=now) == 2
        assert await dm_access.scrub_user_from_grants(writer, keys=[*keys, keys[0]], now=now) == 4
    assert dm_locks == list(tenant_ids), (
        "duplicate DM targets take one write lock per tenant in UUID order"
    )
    assert grant_writes == [
        (tenant_id, agent) for tenant_id in tenant_ids for agent in agent_names
    ], "grant rewrites are ordered by tenant ID then agent name"
    dm_locks.clear()
    result = await purge_account(sm=sm, account_id=purged_account.id, doors=(), confirmation=None)
    assert result.db.accounts == 1
    assert audit_writes == list(tenant_ids), (
        "account audit erasure visits distinct tenant IDs in order"
    )
    assert dm_locks[:2] == list(tenant_ids), "purge acquires DM tenant fences in order"
    assert principal_writes == [
        ("cli", cli_ids[0]),
        ("cli", cli_ids[1]),
        ("platform", platform_ids[0]),
        ("platform", platform_ids[1]),
    ], "purge orders the principal IDs within each kind"
    assert mux_principals == [(*platform_ids, *cli_ids)], (
        "mux markers receive ordered distinct principal IDs"
    )
    assert slack_writes == list(tenant_ids), (
        "Slack context erasure visits each tenant in UUID order"
    )


@pytest.mark.parametrize(
    "selection",
    [
        "routes",
        "routes_present",
        "tenants",
        "tenant_rows",
        "accounts",
        "account_rows",
        "browser",
        "browser_tenant",
        "browser_tenant_empty",
        "github",
    ],
)
async def test_capture_collections_use_bounded_binds(
    db_session: AsyncSession,
    selection: str,
) -> None:
    from daimon.core.stores import github_links, web_sessions
    from daimon.testing.factories import make_web_person

    # Both sessions share an outer transaction. The writer cannot commit the bulk fixtures.
    connection = await db_session.connection()
    sm = async_sessionmaker(
        connection,
        expire_on_commit=False,
        join_transaction_mode="rollback_only",
    )
    identifiers = [uuid.UUID(int=index << 96) for index in range(1, 33001)]
    people_ids: set[uuid.UUID] = set()
    session_ids: set[uuid.UUID] = set()
    async with sm.begin() as writer:
        tenant = await make_tenant(writer, id=identifiers[0], workspace_id="1")
        account = await make_account(writer, id=identifiers[0], tenant=tenant)
        if selection in ("routes_present", "tenant_rows"):
            await writer.execute(
                text(
                    "INSERT INTO tenants (id, platform, external_id) "
                    "SELECT id, :platform, (position + 1)::text "
                    "FROM unnest(CAST(:ids AS uuid[])) WITH ORDINALITY AS entries(id, position)"
                ),
                {"ids": identifiers[1:], "platform": tenant.platform},
            )
        if selection in ("browser", "browser_tenant", "browser_tenant_empty"):
            neighbor = await make_tenant(writer, id=identifiers[-1], workspace_id="2")
            locations = (
                [neighbor]
                if selection == "browser"
                else [neighbor, tenant]
                if selection == "browser_tenant"
                else [tenant]
            )
            for location in locations:
                owner = (
                    account if location == neighbor else await make_account(writer, tenant=neighbor)
                )
                person = await make_web_person(writer, tenant=location, account=owner)
                current = await web_sessions.create_session(
                    writer,
                    token_sha256=location.id.bytes * 2,
                    provider="discord",
                    issuer="",
                    subject=str(location.id),
                    people=[person],
                    ttl=timedelta(days=1),
                    now=datetime(2026, 1, 1, tzinfo=UTC),
                )
                people_ids.add(person.id)
                session_ids.add(current.id)
        if selection in ("account_rows", "github"):
            await writer.execute(
                text(
                    "INSERT INTO accounts (id, tenant_id) "
                    "SELECT id, :tenant FROM unnest(CAST(:ids AS uuid[])) AS id"
                ),
                {"tenant": tenant.id, "ids": identifiers[1:]},
            )
        if selection == "github":
            await writer.execute(
                text(
                    "INSERT INTO github_user_links (github_user_id, login, status, encrypted_access_token, access_expires_at) "
                    "SELECT i, 'item-' || i, 'active', :ciphertext, :expires "
                    "FROM generate_series(1, 33000) AS i"
                ),
                {"ciphertext": b"ciphertext", "expires": datetime(2099, 1, 1, tzinfo=UTC)},
            )
            await writer.execute(
                text(
                    "INSERT INTO account_github_links (account_id, github_user_id, platform, platform_user_id, verified_via) "
                    "SELECT id, i, :platform, 'user-' || i, 'discord_oauth' "
                    "FROM unnest(CAST(:ids AS uuid[])) WITH ORDINALITY AS entries(id, i)"
                ),
                {"ids": identifiers, "platform": tenant.platform},
            )
    statements: list[str] = []

    def bounded(
        _conn: object,
        _cursor: object,
        statement: str,
        params: tuple[object, ...],
        *_: object,
    ) -> None:
        statements.append(statement)
        bound = 4 if selection in ("browser_tenant", "browser_tenant_empty") else 2
        assert len(params) <= bound, "the collection must use a bounded number of driver binds"

    event.listen(connection.sync_connection, "before_cursor_execute", bounded)
    try:
        async with sm() as session:
            if selection == "routes":
                with pytest.raises(
                    StoreError, match="^Invalid tenant identity for connected-server deletion\\.$"
                ):
                    await erasure_capture.routes_for_tenants(
                        session,
                        tenant_ids=identifiers,
                        doors=(),
                    )
            elif selection == "routes_present":
                routes = await erasure_capture.routes_for_tenants(
                    session, tenant_ids=identifiers, doors=(make_erasure_receiver(),)
                )
                assert routes.keys() == set(identifiers)
                assert routes[tenant.id] == (
                    ("discord:1", "records", "daimon", "https://records.example:443"),
                )
                assert sum(len(items) for items in routes.values()) == 1
            elif selection in ("tenants", "tenant_rows"):
                result = await erasure_capture.lock_capture_tenants(
                    session,
                    tenant_ids=identifiers,
                )
                assert result == (set(identifiers) if selection == "tenant_rows" else {tenant.id})
            elif selection in ("accounts", "account_rows"):
                result = await erasure_capture.lock_capture_accounts(
                    session,
                    account_ids=identifiers,
                )
                assert result == (
                    dict.fromkeys(identifiers, tenant.id)
                    if selection == "account_rows"
                    else {account.id: tenant.id}
                )
            elif selection == "browser":
                assert await erasure_capture.lock_erasure_web_rows(
                    session,
                    account_ids=identifiers,
                ) == (session_ids, people_ids)
            elif selection in ("browser_tenant", "browser_tenant_empty"):
                assert await erasure_capture.lock_tenant_erasure_web_rows(
                    session,
                    tenant_id=tenant.id,
                    account_ids=identifiers if selection == "browser_tenant" else (),
                ) == (session_ids, people_ids)
            else:
                assert selection == "github"
                assert await github_links.lock_departing_github_links(
                    session, account_ids=identifiers, tenant_id=tenant.id
                ) == tuple(range(1, 33001))
    finally:
        event.remove(connection.sync_connection, "before_cursor_execute", bounded)
    assert connection.in_transaction(), "the bulk fixtures must stay in the outer transaction"
    await db_session.rollback()
    assert await db_session.get(Tenant, identifiers[0]) is None, "no bulk fixture was committed"
    assert any("ANY" in sql and "UUID[]" in sql for sql in statements), "use a typed UUID array"
    if selection in ("tenants", "tenant_rows", "accounts", "account_rows"):
        clause = "FOR KEY SHARE" if selection in ("tenants", "tenant_rows") else "FOR UPDATE NOWAIT"
        assert any("ORDER BY" in sql and clause in sql for sql in statements)
    if selection in ("browser", "browser_tenant", "browser_tenant_empty", "github"):
        expected = (
            [
                "github_personal_link_intents.token_hash",
                "github_user_links.github_user_id",
                "account_github_links.account_id",
            ]
            if selection == "github"
            else ["web_sessions.id", "web_people.id"]
        )
        locks = [sql for sql in statements if "FOR UPDATE NOWAIT" in sql]
        assert len(locks) == len(expected) and all(
            f"ORDER BY {field}" in sql for field, sql in zip(expected, locks, strict=True)
        ), "the oversized projection submits ordered nonblocking row locks"


async def test_receiver_preservation_order_is_stable(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    smaller, larger = uuid.UUID(int=1), uuid.UUID(int=2)
    async with sm.begin() as writer:
        home = await make_tenant(writer, workspace_id="1")
        linked = await make_tenant(writer, workspace_id="2")
        for id in (larger, smaller):
            await make_account(writer, id=id, tenant=home)
    ensure = erasure_work.ensure_work
    calls = []

    async def note(session, **kwargs):
        calls.append(
            tuple(
                kwargs[name] for name in ("account_id", "workspace", "server", "issuer", "origin")
            )
        )
        return await ensure(session, **kwargs)

    monkeypatch.setattr(erasure_work, "ensure_work", note)
    doors = (make_erasure_receiver("discord:2", name="records-two"), make_erasure_receiver())
    async with sm.begin() as session:
        await erasure_capture.preserve_receivers(
            session,
            tenants_by_account={larger: [linked.id, home.id], smaller: [linked.id, home.id]},
            doors=doors,
        )
    assert calls == [
        (smaller, "discord:1", "records", "daimon", "https://records.example:443"),
        (smaller, "discord:2", "records-two", "daimon", "https://records.example:443"),
        (larger, "discord:1", "records", "daimon", "https://records.example:443"),
        (larger, "discord:2", "records-two", "daimon", "https://records.example:443"),
    ]


@pytest.mark.parametrize(
    ("owner", "kind"),
    [
        *(
            pytest.param(owner, kind, id=f"{kind}-{owner}")
            for owner in ("account", "principal", "tenant")
            for kind in (
                "retryable",
                "40P01",
                "permanent_database",
                "store",
                "value",
                "membership",
                "movement",
                "cancelled",
                "programming",
                "mixed",
            )
        ),
        ("account", "missing_parent"),
        ("account", "invalid_workspace"),
        ("principal", "invalid_workspace"),
        ("account", "browser_reach"),
    ],
)
async def test_shared_recording_boundary_preserves_failure_categories(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    owner: str,
    kind: str,
) -> None:
    from daimon.core._models import WebPerson, WebSession
    from daimon.core.erasure import ErasureMembershipChanged, recording_boundary
    from daimon.core.stores import web_sessions
    from daimon.core.stores.tenant_erasure import RetirementNeedsPass
    from daimon.testing.factories import make_web_person
    from structlog.testing import capture_logs

    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    if kind == "missing_parent":
        async with sm.begin() as writer:
            tenant = await make_tenant(writer, workspace_id="1")
        with pytest.raises(StalePurgeConfirmation):
            await purge_account(
                sm=sm,
                account_id=uuid.UUID(int=1),
                doors=(make_erasure_receiver(),),
                confirmation=ChatConfirmation(tenant.id, "discord", "101"),
            )
        async with sm() as observer:
            assert await erasure_work.pending_ids(observer) == ()
            assert await observer.get(ErasedAccount, uuid.UUID(int=1)) is None
        return
    if kind == "invalid_workspace":
        async with sm.begin() as writer:
            invalid = await make_tenant(writer, workspace_id="item 1")
            home = await make_tenant(writer, workspace_id="2")
            account = await make_account(writer, tenant=home if owner == "principal" else invalid)
            principal = await make_platform_principal(
                writer,
                tenant=invalid,
                account=account,
                platform=invalid.platform,
                external_id="101",
            )
        doors = (make_erasure_receiver(),)
        operation = (
            purge_account(sm=sm, account_id=account.id, doors=doors, confirmation=None)
            if owner == "account"
            else purge_principal(sm=sm, principal_id=principal.id, kind="platform", doors=doors)
        )
        with capture_logs() as logs:
            (result,) = await asyncio.gather(operation, return_exceptions=True)
        assert type(result) is (ErasureRecordingFailed if owner == "account" else StoreError)
        assert isinstance(result.__cause__, StoreError)
        assert str(result.__cause__) == "Invalid tenant identity for connected-server deletion."
        assert [line["phase"] for line in logs if line["event"] == "purge.recording_failed"] == [
            "recording"
        ]
        async with sm() as observer:
            assert await observer.get(Account, account.id) is not None
            assert await observer.get(PlatformPrincipal, principal.id) is not None
            assert await erasure_work.for_account(observer, account_id=account.id) == ()
        return
    if kind == "browser_reach":
        async with sm.begin() as writer:
            home = await make_tenant(writer, workspace_id="1")
            outside = await make_tenant(writer, workspace_id="2")
            account = await make_account(writer, id=uuid.UUID(int=1), tenant=home)
            person = await make_web_person(writer, tenant=outside, account=account)
        observed, release = asyncio.Event(), asyncio.Event()
        selected_session = None
        deleting_pid = None
        changes = []
        recorded = []
        real_lock = erasure_capture.lock_erasure_web_rows
        real_scalars = AsyncSession.scalars
        real_ensure = erasure_work.ensure_work

        async def hold_initial_projection(session, statement, *args, **kwargs):
            nonlocal deleting_pid
            result = await real_scalars(session, statement, *args, **kwargs)
            if session is selected_session and not observed.is_set():
                sql = str(statement)
                if sql.startswith("SELECT web_sessions.id") and "FOR UPDATE" not in sql:
                    deleting_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                    observed.set()
                    await release.wait()
            return result

        async def lock(session, **kwargs):
            nonlocal selected_session
            selected_session = session
            try:
                return await real_lock(session, **kwargs)
            except ErasureMembershipChanged:
                changes.append(session)
                raise

        async def record(session, **kwargs):
            recorded.append(session)
            return await real_ensure(session, **kwargs)

        monkeypatch.setattr(AsyncSession, "scalars", hold_initial_projection)
        monkeypatch.setattr(erasure_capture, "lock_erasure_web_rows", lock)
        monkeypatch.setattr(erasure_work, "ensure_work", record)
        pause = AsyncMock()
        monkeypatch.setattr(purge_module, "pause_before_purge_retry", pause)
        async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            deleting = tasks.create_task(
                purge_account(
                    sm=sm,
                    account_id=account.id,
                    doors=(make_erasure_receiver(),),
                    confirmation=None,
                )
            )
            await observed.wait()
            async with sm.begin() as writer:
                assert await writer.scalar(text("SELECT pg_backend_pid()")) != deleting_pid
                late = await web_sessions.create_session(
                    writer,
                    token_sha256=b"1" * 32,
                    provider="discord",
                    issuer="",
                    subject="101",
                    people=[person],
                    ttl=timedelta(days=1),
                    now=datetime(2026, 1, 1, tzinfo=UTC),
                )
            release.set()
        assert len(changes) == len(recorded) == 1 and changes[0] is not recorded[0], (
            "a newly reachable session restarts A before creating receiver work"
        )
        assert deleting.result().receiver_cleanup_queued is True
        pause.assert_not_awaited()
        async with sm() as observer:
            assert await observer.get(WebSession, late.id) is None
            assert await observer.get(WebPerson, person.id) is None
            assert await erasure_work.pending_ids(observer) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )
        return

    provided = (
        ErasureRecordingFailed("could not save requests")
        if owner == "account"
        else StoreError("could not save requests")
    )
    if kind in ("retryable", "40P01", "permanent_database"):
        statement = {
            "retryable": "DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='55P03'; END $$",
            "40P01": "DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='40P01'; END $$",
            "permanent_database": "SELECT 1 / 0",
        }[kind]
        with pytest.raises(DBAPIError) as rejected:
            async with sm.begin() as session:
                await session.execute(text(statement))
        failure = rejected.value
    else:
        failure = {
            "store": StoreError("malformed work"),
            "value": ValueError("invalid origin"),
            "membership": ErasureMembershipChanged(),
            "movement": RetirementNeedsPass(),
            "cancelled": asyncio.CancelledError(),
            "programming": RuntimeError("application error"),
            "mixed": ExceptionGroup(
                "mixed", [OSError("database unavailable"), RuntimeError("application error")]
            ),
        }[kind]
    event_name = (
        "tenant_retirement.recording_failed" if owner == "tenant" else "purge.recording_failed"
    )
    with capture_logs() as logs, pytest.raises(BaseException) as outcome:
        async with recording_boundary(provided, event=event_name):
            raise failure
    if kind in ("store", "value", "permanent_database"):
        assert outcome.value is provided and outcome.value.__cause__ is failure
        assert logs == [
            {
                "event": event_name,
                "error_type": type(failure).__name__,
                "phase": "recording",
                "log_level": "warning",
            }
        ]
    else:
        assert outcome.value is failure
        assert logs == []
