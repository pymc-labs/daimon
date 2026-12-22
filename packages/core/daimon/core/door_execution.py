"""Identify and hold the database facts of a receiver's running execution."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Mapping
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    contextmanager,
)
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from functools import partial, wraps
from types import TracebackType
from typing import TYPE_CHECKING, Concatenate, Literal, Never, Protocol, cast
from uuid import UUID

import structlog
from daimon.core.call_place import CallPlace, of_turn
from daimon.core.db_transient import database_failure_fields, is_database_io_failure, sqlstate
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    DoorAuthority,
    DoorTokenFacts,
    PersonalKeyFacts,
    confirm_personal_key_status,
)
from daimon.core.mcp_identity import parse_door_binding
from daimon.core.mux_backend import resource_scope
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.signed_evidence import (
    evidence_window_live,
    finite_number,
    valid_evidence_timestamp,
)
from daimon.core.stores import UnflushedReadState, mux_state, write_proofs
from daimon.core.stores.access_policy import lock_policy_writes_shared_once
from daimon.core.stores.accounts import get_account_with_tenant
from daimon.core.stores.domain import (
    McpTokenRow,
    PersonalKeyOwnerFailure,
    PlatformPrincipalRow,
    ReadStamp,
    Role,
    ThreadSessionRow,
    TurnOriginRow,
)
from daimon.core.stores.external_ids import personal_email
from daimon.core.stores.identity import (
    PersonalIdentity,
    lock_personal_identity,
    lock_personal_key_person,
    lock_platform_principal,
    valid_personal_key_owner,
)
from daimon.core.stores.mcp_tokens import lock_personal_cli_key
from daimon.core.stores.mux_erasure import fence_writers
from daimon.core.stores.thread_sessions import lock_execution_tenant, read_execution_mapping
from daimon.core.stores.turn_origins import lock_origin_grant, read_execution_origin, read_stamp_in
from daimon.core.turn_hold import TurnHold
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot, acquisition_key, lease_instant
from pydantic import ValidationError
from sqlalchemy import Connection, event, text
from sqlalchemy.exc import MultipleResultsFound, NoResultFound
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    AsyncSessionTransaction,
    AsyncTransaction,
    async_sessionmaker,
)
from sqlalchemy.pool import PoolProxiedConnection, StaticPool
from sqlalchemy.util import await_only, greenlet_spawn

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.personal_access import (
        ConfirmedPersonalScope,
        PersonalEvidenceRefusal,
        PersonalEvidenceRequest,
    )

type Sessions = async_sessionmaker[AsyncSession]
type Phase = Literal["dispatch", "release"]
type RefusalReason = Literal[
    "invocation", "changed", "cancelled", "expired", "invalid", "unavailable"
]


LEASE_MARGIN = timedelta(seconds=30)


@dataclass(frozen=True)
class ExecutionPin:
    tenant_id: UUID
    account_id: UUID
    agent_id: UUID
    agent_name: str
    mapping_id: UUID
    ma_session_id: str
    ma_agent_id: str
    grant: str
    origin_id: UUID
    message_id: str
    parent_id: str
    thread_id: str
    slot: Slot
    binding_id: str
    generation: int
    holder: str
    fence: int
    turn_id: str
    acquired_at: datetime


@dataclass(frozen=True)
class ReadPin:
    execution: ExecutionPin
    stamp: ReadStamp


@dataclass(frozen=True)
class ExecutionFacts:
    pin: ExecutionPin
    origin: TurnOriginRow
    mapping: ThreadSessionRow
    lease: Lease
    checked_at: datetime
    sampled_at: float


class ExecutionRefused(Exception):
    reason: RefusalReason

    def __init__(self, reason: RefusalReason) -> None:
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class LockedExecution:
    outer: AsyncSession
    facts: ExecutionFacts
    snapshot: Callable[[], AbstractAsyncContextManager[AsyncSession]]
    recheck: Callable[[], Awaitable[ExecutionFacts]]
    limit_commit: Callable[[float], None]


@dataclass(frozen=True, slots=True)
class PersonalSnapshot:
    """Materialized facts for the bound account, read inside one snapshot."""

    role: Callable[[], Awaitable[Role]]
    email: Callable[[], Awaitable[str | None]]


@dataclass(frozen=True, slots=True)
class LockedPersonalRead:
    """Use in the owning task. Release results only after successful outer exit.

    Keep sessions, statements, cursors and session-taking callbacks private.
    Chat retains its full sessions and cooperative SQL and commit guards.
    """

    lock_identity: Callable[[PersonalIdentity], Awaitable[None]]
    snapshot: Callable[[], AbstractAsyncContextManager[PersonalSnapshot]]
    evidence: Callable[
        [PersonalEvidenceRequest], Awaitable[ConfirmedPersonalScope | PersonalEvidenceRefusal]
    ]
    lock_key: Callable[[Settings, str, PersonalKeyFacts], Awaitable[float]]
    lock_cli: Callable[[McpTokenRow, datetime, str], Awaitable[float]]
    lock_hub: Callable[[datetime], Awaitable[float]]


class PersonalIdentityChanged(ExecutionRefused):
    def __init__(self, failure: PersonalKeyOwnerFailure) -> None:
        if failure not in ("link", "membership", "suspended", "missing_tenant"):
            raise ValueError("Unexpected personal key owner failure")
        super().__init__("changed")
        self.failure: PersonalKeyOwnerFailure = failure


def _credential_now() -> float:
    return asyncio.get_running_loop().time()


@contextmanager
def _execution_errors() -> Iterator[None]:
    try:
        yield
    except (UnflushedReadState, ValidationError, MultipleResultsFound, ScopeViolation):
        raise ExecutionRefused("invalid") from None
    except FenceUnavailable:
        raise ExecutionRefused("unavailable") from None
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        _log.warning("door_execution.database_unavailable", **database_failure_fields(error))
        raise ExecutionRefused("unavailable") from None


async def _read_acquisition(
    session: AsyncSession,
    slot: Slot,
    *,
    session_id: str,
    pin: ExecutionPin | None,
    lock: bool,
    owner: Lease | None = None,
) -> tuple[ProviderBinding, Lease]:
    binding = await mux_state.read_execution_binding(session, slot, lock=lock)
    if binding == "missing":
        raise ExecutionRefused("changed")
    if binding == "invalid":
        raise ExecutionRefused("invalid")
    if (
        binding.provider != MANAGED_AGENTS.provider
        or binding.profile != MANAGED_AGENTS.profile_id
        or binding.native_refs.get("session") != session_id
        or (
            pin is not None and (binding.id, binding.generation) != (pin.binding_id, pin.generation)
        )
    ):
        raise ExecutionRefused("changed")

    current = await mux_state.current_lease(session, slot, lock=lock, expected=pin)
    if current == "missing":
        raise ExecutionRefused("changed")
    if isinstance(current, str):
        raise ExecutionRefused(current)
    active, _ = current
    if owner is not None and _acquisition(owner) != _acquisition(active):
        raise ExecutionRefused("changed")
    return binding, active


async def _compare_execution(
    session: AsyncSession,
    identity: DoorAuthority | ExecutionPin,
    *,
    lock: Phase | None = None,
    owner: Lease | None = None,
) -> ExecutionFacts:
    tenant_id, account_id, agent_id = identity.tenant_id, identity.account_id, identity.agent_id
    pin = identity if isinstance(identity, ExecutionPin) else None
    acquisition = None
    if isinstance(identity, ExecutionPin):
        grant, mapping_id, agent_name = identity.grant, identity.mapping_id, identity.agent_name
        with _execution_errors():
            acquisition = await _read_acquisition(
                session,
                identity.slot,
                session_id=identity.ma_session_id,
                pin=identity,
                lock=lock is not None,
                owner=owner,
            )
        if lock is not None:
            await lock_origin_grant(session, grant=grant)
    else:
        relay = identity.relay
        try:
            if parse_door_binding(relay.claim()) != relay:
                raise ValueError
        except (TypeError, ValueError):
            raise ExecutionRefused("invalid") from None
        grant, mapping_id, agent_name = relay.grant, relay.session_key, relay.agent_name
        if grant is None or mapping_id is None or not agent_name.strip():
            raise ExecutionRefused("invalid")

    with _execution_errors(), session.no_autoflush:
        origin = await read_execution_origin(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            grant=grant,
            lock="none" if lock is None else "share" if lock == "dispatch" else "update",
        )
        if origin == "missing":
            raise ExecutionRefused("invocation" if pin is None else "changed")
        if isinstance(origin, str):
            raise ExecutionRefused(origin)
        if pin is not None and (
            origin.id,
            origin.platform_message_id,
            origin.parent_channel_id,
            origin.thread_id,
            origin.tenant_id,
            origin.account_id,
            origin.chat_session_id,
        ) != (
            pin.origin_id,
            pin.message_id,
            pin.parent_id,
            pin.thread_id,
            tenant_id,
            account_id,
            grant,
        ):
            raise ExecutionRefused("changed")
        message_id, parent_id, thread_id = (
            origin.platform_message_id,
            origin.parent_channel_id,
            origin.thread_id,
        )
        if not message_id or origin.direct_mention_message_id is None:
            raise ExecutionRefused("invocation")
        if (
            origin.direct_mention_message_id != message_id
            or not message_id.strip()
            or not parent_id.strip()
            or not thread_id.strip()
            or parent_id == thread_id
        ):
            raise ExecutionRefused("invalid")
        holder, fence = origin.lease_holder, origin.lease_fence
        if holder is None and fence is None:
            raise ExecutionRefused("invocation")
        if holder is None or not holder.strip() or fence is None or fence <= 0:
            raise ExecutionRefused("invalid")
        if pin is not None and (holder, fence) != (pin.holder, pin.fence):
            raise ExecutionRefused("changed")
        if pin is not None:
            if not origin.responder_name.strip() or not origin.responder_ma_agent_id.strip():
                raise ExecutionRefused("invalid")
            if (origin.responder_name, origin.responder_ma_agent_id) != (
                pin.agent_name,
                pin.ma_agent_id,
            ):
                raise ExecutionRefused("changed")

        mapping = await read_execution_mapping(
            session,
            tenant_id=tenant_id,
            account_id=account_id,
            thread_id=thread_id,
            lock=lock is not None,
        )
        if mapping == "invalid":
            raise ExecutionRefused("invalid")
        if isinstance(mapping, str) or (
            mapping.id,
            mapping.tenant_id,
            mapping.account_id,
            mapping.platform,
            mapping.thread_id,
        ) != (mapping_id, tenant_id, account_id, "discord", thread_id):
            raise ExecutionRefused("changed")
        snapshot = mapping.effective_config
        ma_agent_id = mapping.ma_agent_id
        if (
            snapshot is None
            or not mapping.ma_session_id.strip()
            or ma_agent_id is None
            or not ma_agent_id.strip()
            or not origin.responder_name.strip()
            or ma_agent_id != snapshot.ma_agent_id
            or ma_agent_id != origin.responder_ma_agent_id
        ):
            raise ExecutionRefused("invalid")
        if (
            not (snapshot.chat_session_id == origin.chat_session_id == grant)
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id) != agent_id
            or origin.responder_name != agent_name
        ):
            raise ExecutionRefused("changed")

        slot = Slot(
            thread=ThreadRef(
                channel=ChannelRef(
                    tenant_id=str(tenant_id),
                    platform="discord",
                    channel_id=mapping.channel_id or "",
                ),
                thread_id=thread_id,
            ),
            account_id=str(account_id),
        )
        if pin is not None and slot != pin.slot:
            raise ExecutionRefused("changed")
        binding, active = acquisition or await _read_acquisition(
            session, slot, session_id=mapping.ma_session_id, pin=None, lock=False
        )
        if (active.holder, active.fence) != (holder, fence):
            raise ExecutionRefused("changed")
        current_pin = ExecutionPin(
            tenant_id=tenant_id,
            account_id=account_id,
            agent_id=agent_id,
            agent_name=agent_name,
            mapping_id=mapping_id,
            ma_session_id=mapping.ma_session_id,
            ma_agent_id=ma_agent_id,
            grant=grant,
            origin_id=origin.id,
            message_id=message_id,
            parent_id=parent_id,
            thread_id=thread_id,
            slot=slot,
            binding_id=binding.id,
            generation=binding.generation,
            holder=holder,
            fence=fence,
            turn_id=active.turn_id,
            acquired_at=lease_instant(active.acquired_at),
        )
        if pin is not None and current_pin != pin:
            raise ExecutionRefused("changed")

        await _require_not_cancelled(session, pin=current_pin)
        sampled_at = asyncio.get_running_loop().time()
        checked_at = await mux_state.database_clock(session)
        if not (origin.expires_at > checked_at and active.expires_at - checked_at > LEASE_MARGIN):
            raise ExecutionRefused("expired")
        return ExecutionFacts(current_pin, origin, mapping, active, checked_at, sampled_at)


async def identify_execution(session: AsyncSession, *, facts: DoorTokenFacts) -> ExecutionFacts:
    return await _compare_execution(session, facts.authority)


async def _required_stamp(session: AsyncSession, *, facts: ExecutionFacts) -> ReadStamp:
    pin = facts.pin
    with _execution_errors():
        stamp = await read_stamp_in(
            session,
            origin_id=pin.origin_id,
            grant=pin.grant,
            lease=facts.lease,
        )
    if stamp is None:
        raise ExecutionRefused("changed")
    return stamp


async def identify_read(
    session: AsyncSession, *, facts: DoorTokenFacts
) -> tuple[ReadPin, ExecutionFacts]:
    execution = await identify_execution(session, facts=facts)
    pin = execution.pin
    stamp = await _required_stamp(session, facts=execution)
    if (
        stamp.origin_id,
        stamp.message_id,
        stamp.grant,
        stamp.holder,
        stamp.fence,
    ) != (
        pin.origin_id,
        pin.message_id,
        pin.grant,
        pin.holder,
        pin.fence,
    ):
        raise ExecutionRefused("changed")
    return ReadPin(pin, stamp), execution


async def _confirm_stamp(
    session: AsyncSession, *, facts: ExecutionFacts, expected: ReadStamp
) -> None:
    if await _required_stamp(session, facts=facts) != expected:
        raise ExecutionRefused("changed")


async def _require_not_cancelled(session: AsyncSession, *, pin: ExecutionPin) -> None:
    with _execution_errors():
        scope = resource_scope(
            tenant_id=str(pin.tenant_id),
            account_id=str(pin.account_id),
            authorization_id="admitted-turn",
        )
        key = f"{pin.turn_id}:cancel:0"
        record = await mux_state.read_execution_cancel(session, scope, key)
        if record == "missing":
            return
        if record == "invalid" or record.operation.key != key or record.slot != pin.slot:
            raise ExecutionRefused("invalid")
        raise ExecutionRefused("cancelled")


@dataclass(frozen=True)
class _OwnedTransaction:
    db: AsyncSession
    conn: AsyncConnection
    session_tx: AsyncSessionTransaction
    connection_tx: AsyncTransaction

    def check(self) -> None:
        if (
            self.conn.closed
            or self.conn.invalidated
            or self.db.bind is not self.conn
            or self.db.sync_session.bind is not self.conn.sync_connection
            or self.db.get_transaction() is not self.session_tx
            or self.conn.get_transaction() is not self.connection_tx
            or not self.session_tx.is_active
            or not self.connection_tx.is_active
            or self.db.in_nested_transaction()
            or self.conn.in_nested_transaction()
        ):
            raise ExecutionRefused("invalid")

    def check_ended(self) -> None:
        if (
            self.session_tx.is_active
            or self.connection_tx.is_active
            or self.db.in_transaction()
            or self.conn.in_transaction()
            or self.conn.closed
            or self.conn.invalidated
            or self.db.bind is not self.conn
            or self.db.sync_session.bind is not self.conn.sync_connection
        ):
            raise ExecutionRefused("invalid")


_CURRENT_XID = "SELECT pg_catalog.pg_current_xact_id_if_assigned()::text"


@dataclass(frozen=True)
class _GuardedTransaction(_OwnedTransaction):
    """The original handles and the top-level PostgreSQL ID for this attempt."""

    xid: str

    @contextmanager
    def _probe_errors(self) -> Iterator[None]:
        with _execution_errors():
            try:
                yield
            except Exception as error:
                if sqlstate(error) == "25P02":
                    _log.warning(
                        "door_execution.transaction_aborted",
                        **database_failure_fields(error),
                    )
                    raise ExecutionRefused("invalid") from None
                raise

    def _require_xid(self, actual: object) -> None:
        if actual != self.xid:
            raise ExecutionRefused("invalid")

    def checked_root(self) -> Connection:
        sync = self.conn.sync_connection
        if (
            sync is None
            or self.conn.closed
            or self.conn.invalidated
            or self.conn.get_transaction() is not self.connection_tx
            or not self.connection_tx.is_active
            or self.conn.in_nested_transaction()
        ):
            raise ExecutionRefused("invalid")
        return sync

    async def verify_driver(self) -> None:
        # A SQLAlchemy statement here would recursively invoke the statement
        # guard. Read on the reserved asyncpg connection without starting a
        # replacement transaction or assigning an ID to one.
        sync = self.checked_root()
        with self._probe_errors():
            driver = cast(_Driver | None, sync.connection.driver_connection)
            if driver is None or driver.is_closed():
                raise ExecutionRefused("unavailable")
            actual = await driver.fetchval(_CURRENT_XID)
        if self.checked_root() is not sync:
            raise ExecutionRefused("invalid")
        self._require_xid(actual)

    async def verify(self) -> None:
        self.check()
        await self.verify_driver()
        self.check()

    async def verify_end(self) -> None:
        self.check()
        with self._probe_errors():
            result = await self.db.execute(text(_CURRENT_XID))
        self.check()
        self._require_xid(result.scalar_one())


async def _begin(
    db: AsyncSession,
    conn: AsyncConnection,
    access: Literal["READ WRITE", "READ ONLY"],
) -> _GuardedTransaction:
    read_only = access == "READ ONLY"
    isolation = "REPEATABLE READ" if read_only else "READ COMMITTED"
    await conn.execution_options(isolation_level=isolation, postgresql_readonly=read_only)
    tx = await db.begin()
    if db.get_transaction() is not tx or not tx.is_active or db.in_nested_transaction():
        raise ExecutionRefused("invalid")

    # The driver starts the transaction with its required characteristics.
    # Its first statement establishes the snapshot and identifies that same
    # transaction. Keep the isolation visible in database statement traces.
    result = await db.execute(
        text(
            f"/* {isolation} */ SELECT pg_catalog.pg_current_xact_id()::text, "
            "pg_catalog.current_setting('transaction_isolation'), "
            "pg_catalog.current_setting('transaction_read_only')"
        )
    )
    root = conn.get_transaction()
    if root is None:
        raise ExecutionRefused("unavailable")
    owned = _OwnedTransaction(db, conn, tx, root)
    owned.check()
    xid, actual_isolation, actual_access = result.one()
    if not isinstance(xid, str) or not xid:
        raise ExecutionRefused("unavailable")
    if actual_isolation != isolation.lower() or actual_access != ("on" if read_only else "off"):
        raise ExecutionRefused("invalid")
    guarded = _GuardedTransaction(db, conn, tx, root, xid)
    await guarded.verify()
    return guarded


def _remaining(deadline: float) -> float:
    now = asyncio.get_running_loop().time()
    if not finite_number(now) or now < 0 or not finite_number(deadline):
        return 0
    left = deadline - now
    return left if finite_number(left) and left > 0 else 0


class _Driver(Protocol):
    def is_closed(self) -> bool: ...
    def is_in_transaction(self) -> bool: ...
    def terminate(self) -> None: ...
    async def fetchval(self, query: str) -> object: ...


class _ReservedConnection(Connection):
    # Both AsyncConnection.close and run_sync can reach this method.
    disposer: asyncio.Task[object] | None = None

    def close(self) -> None:
        if not self.closed and (
            self.disposer is None or asyncio.current_task() is not self.disposer
        ):
            raise ExecutionRefused("invalid")
        super().close()


@dataclass
class _Side:
    conn: AsyncConnection
    sync: _ReservedConnection
    proxy: PoolProxiedConnection
    db: AsyncSession | None = None
    ending: asyncio.Task[None] | None = None

    async def close_session(self) -> None:
        if self.db is not None:
            await self.db.close()

    def end(self) -> asyncio.Task[None]:
        if self.ending is None:
            self.ending = asyncio.create_task(self.close_session())
        return self.ending

    def returned(self) -> bool:
        return self.sync.closed and not self.proxy.is_valid

    def clean(self) -> bool:
        # A failed commit can leave an inactive root. A failed rollback can
        # remove the root and leave only driver state. Fail closed on drift.
        if (
            self.sync.closed
            or self.sync.get_transaction() is not None
            or self.sync.get_nested_transaction() is not None
        ):
            return False
        raw = cast(_Driver | None, self.proxy.driver_connection)
        adapter = self.proxy.dbapi_connection
        return (
            raw is not None
            and not raw.is_closed()
            and not raw.is_in_transaction()
            and getattr(raw, "_top_xact", True) is None
            and getattr(adapter, "_started", True) is False
            and getattr(adapter, "_transaction", True) is None
        )

    async def discard(self) -> None:
        if self.sync.closed:
            return
        raw = cast(_Driver | None, self.proxy.driver_connection)
        if raw is not None and not raw.is_closed():
            raw.terminate()
        try:
            await self.conn.invalidate()
        except asyncio.CancelledError:
            # The driver is dead. Finish interrupted pool bookkeeping
            # outside a greenlet, without another graceful close.
            if not self.sync.closed:
                self.sync.invalidate()
            raise
        await self.conn.close()

    async def dispose(self, deadline: float, errors: list[BaseException]) -> bool:
        self.sync.disposer = asyncio.current_task()
        try:
            try:
                await self.end()
                if _remaining(deadline) and self.clean():
                    await self.conn.close()
                    return self.returned()
            except (Exception, asyncio.CancelledError) as error:
                errors.append(error)
            if not self.returned():
                await self.discard()
            return False
        finally:
            self.sync.disposer = None


@dataclass
class _Attempt:
    deadline: float
    permit: AsyncExitStack = field(default_factory=AsyncExitStack)
    sides: list[_Side] = field(default_factory=list[_Side])
    released: bool = False
    failures: list[dict[str, object]] = field(default_factory=list[dict[str, object]])

    async def checkout(self, engine: AsyncEngine) -> _Side:
        # A replacement checkout would not own the original locks.
        sync = await greenlet_spawn(
            _ReservedConnection, engine.sync_engine, _allow_revalidate=False
        )
        side = _Side(AsyncConnection(engine, sync), sync, sync.connection)
        self.sides.append(side)
        adapter = side.proxy.dbapi_connection
        if adapter is None or not side.clean() or engine.dialect.detect_autocommit_setting(adapter):
            raise ExecutionRefused("unavailable")
        return side

    async def wait_for_end(self, side: _Side) -> None:
        task = side.end()
        left = _remaining(self.deadline)
        if left <= 0 or not (await asyncio.wait({task}, timeout=left))[0]:
            raise ExecutionRefused("unavailable")
        if task.cancelled():
            raise ExecutionRefused("unavailable")
        error = task.exception()
        if error is not None:
            if not is_database_io_failure(error):
                raise error
            # dispose observes this same task and reports the failure once.
            raise ExecutionRefused("unavailable") from None
        if not _remaining(self.deadline) or not side.clean():
            raise ExecutionRefused("unavailable")

    async def dispose(self) -> bool:
        errors: list[BaseException] = []
        results = await asyncio.gather(
            *(side.dispose(self.deadline, errors) for side in self.sides),
            return_exceptions=True,
        )
        errors.extend(e for e in results if isinstance(e, BaseException))
        if all(side.returned() for side in self.sides):
            try:
                await self.permit.aclose()
            except (Exception, asyncio.CancelledError) as error:
                errors.append(error)
            else:
                self.released = True
        self.failures = [database_failure_fields(e) for e in errors]
        for error in errors:
            if not isinstance(error, asyncio.CancelledError) and not is_database_io_failure(error):
                raise error
        return self.released and not errors and all(result is True for result in results)


_disposals: dict[asyncio.Future[bool], _Attempt] = {}
_log = structlog.get_logger(__name__)


def _settled(task: asyncio.Future[bool]) -> None:
    attempt = _disposals[task]
    error = None if task.cancelled() else task.exception()
    ok = not task.cancelled() and error is None and task.result()
    if attempt.released:
        del _disposals[task]
    if not ok:
        failures = attempt.failures
        if error is not None and not failures:
            failures = [database_failure_fields(error)]
        fields: dict[str, object] = {"released": attempt.released}
        if failures:
            fields["failures"] = failures
        _log.error("door_execution.cleanup_failed", **fields)


def _start_disposal(attempt: _Attempt) -> asyncio.Task[bool]:
    task = asyncio.create_task(attempt.dispose())
    _disposals[task] = attempt
    task.add_done_callback(_settled)
    return task


async def _finish(attempt: _Attempt, original: BaseException | None = None) -> None:
    task = _start_disposal(attempt)
    cancelled: asyncio.CancelledError | None = None
    while not task.done():
        left = _remaining(attempt.deadline)
        if left <= 0:
            break
        try:
            if not (await asyncio.wait({task}, timeout=left))[0]:
                break
        except asyncio.CancelledError as error:
            cancelled = error
    if cancelled is not None:
        raise cancelled
    if original is not None and not isinstance(original, FenceUnavailable):
        return
    if task.done() and not task.cancelled():
        failure = task.exception()
        if failure is not None and not is_database_io_failure(failure):
            raise failure
    if (
        not _remaining(attempt.deadline)
        or not task.done()
        or task.cancelled()
        or task.exception() is not None
        or not task.result()
    ):
        raise ExecutionRefused("unavailable")


@dataclass
class _Use:
    transaction: _ProtectedTransaction | None = None
    phase: Literal["new", "entering", "open", "exiting", "spent"] = "new"

    def refuse(self) -> Never:
        if self.phase == "entering":
            self.phase = "spent"
        if self.transaction is not None:
            self.transaction.refuse_use()
        raise ExecutionRefused("invalid")

    def bind(self, transaction: _ProtectedTransaction) -> None:
        self.transaction = transaction
        if self.phase != "entering":
            self.refuse()

    async def confirm_entry(self) -> _ProtectedTransaction:
        tx = self.transaction
        phase = self.phase
        if tx is None or phase != "entering":
            self.refuse()
        state = tx.state
        if state not in ("unused", "entered", "closed"):
            tx.refuse_use()
        await tx.verify_operation(state)
        if self.phase != "entering" or self.transaction is not tx:
            self.refuse()
        return tx


class _OwnedContext[T](AbstractAsyncContextManager[T]):
    def __init__(self, body: AbstractAsyncContextManager[T], use: _Use) -> None:
        self._body = body
        self._use = use

    async def __aenter__(self) -> T:
        use = self._use
        if use.phase != "new":
            use.refuse()
        use.phase = "entering"
        try:
            value = await self._body.__aenter__()
            try:
                tx = await use.confirm_entry()
                assert tx.owner is not None
                tx.owner.add_done_callback(self._abandoned)
                tx.attempt.permit.callback(tx.owner.remove_done_callback, self._abandoned)
            except BaseException as error:
                await self._body.__aexit__(type(error), error, error.__traceback__)
                raise
        except BaseException:
            use.phase = "spent"
            raise
        use.phase = "open"
        return value

    def _abandoned(self, _owner: asyncio.Future[object]) -> None:
        tx = self._use.transaction
        assert tx is not None
        if tx.state != "retired":
            tx.state = "retired"
            _start_disposal(tx.attempt)

    def require_owner(self) -> None:
        use = self._use
        if use.phase != "open" or use.transaction is None:
            use.refuse()
        use.transaction.require_owner()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool | None:
        self.require_owner()
        self._use.phase = "exiting"
        try:
            return await self._body.__aexit__(exc_type, exc, tb)
        finally:
            self._use.phase = "spent"


def _owned_context[**P, T](
    body: Callable[Concatenate[_Use, P], AbstractAsyncContextManager[T]],
) -> Callable[P, _OwnedContext[T]]:
    @wraps(body)
    def create(*args: P.args, **kwargs: P.kwargs) -> _OwnedContext[T]:
        use = _Use()
        return _OwnedContext(body(use, *args, **kwargs), use)

    return create


@dataclass
class _ProtectedTransaction:
    attempt: _Attempt
    original: _GuardedTransaction
    inner: AsyncSession
    snapshot_side: _Side
    owner: asyncio.Task[object] | None = field(default_factory=asyncio.current_task)
    state: Literal["unused", "entered", "closed", "failed", "retired"] = "unused"
    active_snapshot: _GuardedTransaction | None = None
    operation_phase: Literal["unused", "entered", "closed"] | None = None
    commit_check: Callable[[], None] | None = None
    cancellation: _OwnedTransaction | None = None

    def refuse_use(self) -> Never:
        if self.state != "retired":
            self.state = "failed"
        raise ExecutionRefused("invalid")

    def require_owner(self) -> None:
        if self.owner is None or asyncio.current_task() is not self.owner:
            self.refuse_use()

    def require_live_owner(self) -> None:
        self.require_owner()
        if self.state in ("failed", "retired"):
            self.refuse_use()

    def require_phase(self, phase: Literal["unused", "entered", "closed"]) -> None:
        self.require_owner()
        if self.state != phase:
            self.refuse_use()

    def check_operation(self, phase: Literal["unused", "entered", "closed"]) -> None:
        self.require_phase(phase)
        self.original.check()
        if phase == "entered":
            if self.active_snapshot is None:
                self.refuse_use()
            self.active_snapshot.check()

    async def verify_operation(
        self,
        phase: Literal["unused", "entered", "closed"],
        *,
        before_probe: Callable[[], None] | None = None,
    ) -> None:
        try:
            self.check_operation(phase)
            if before_probe is not None:
                before_probe()
            await self.original.verify_driver()
            self.check_operation(phase)
            if phase == "entered":
                snapshot = self.active_snapshot
                if snapshot is None:
                    self.refuse_use()
                await snapshot.verify_driver()
                self.check_operation(phase)
        except BaseException:
            if self.state != "retired":
                self.state = "failed"
            raise

    async def verify_live(self) -> None:
        self.require_live_owner()
        phase = self.state
        if phase not in ("unused", "entered", "closed"):
            self.refuse_use()
        await self.verify_operation(phase)

    def guard_connections(self) -> None:
        snapshot = self.snapshot_side.sync

        def guard(name: str, target: object, *_args: object) -> None:
            try:
                self.require_live_owner()
                if target is snapshot or target is self.inner.sync_session:
                    self.require_phase("entered")
                    if self.snapshot_side.ending is not None:
                        self.refuse_use()
                    if self.active_snapshot is None:
                        # B is obtaining its first PostgreSQL transaction ID.
                        await_only(self.original.verify())
                        self.require_phase("entered")
                    else:
                        await_only(self.verify_operation("entered"))
                elif self.operation_phase is not None:
                    await_only(self.verify_operation(self.operation_phase))
                elif name == "commit" and self.commit_check is not None:
                    # SQLAlchemy has prepared the session. Its root must still
                    # own the original PostgreSQL transaction after the flush.
                    self.require_snapshot()
                    if target is not self.original.checked_root():
                        self.refuse_use()
                    await_only(self.original.verify_driver())
                    self.require_snapshot()
                    self.commit_check()
                elif name == "before_cursor_execute" and self.cancellation is not None:
                    self.require_snapshot()
                    if target is not self.original.conn.sync_connection:
                        self.refuse_use()
                    self.cancellation.check()
                else:
                    await_only(self.verify_live())
            except BaseException:
                if self.state != "retired":
                    self.state = "failed"
                raise

        # Refuse before a session can flush, and cover direct root commits.
        for side in self.attempt.sides:
            assert side.db is not None
            for target, name in (
                (side.sync, "before_cursor_execute"),
                (side.sync, "commit"),
                (side.db.sync_session, "before_commit"),
            ):
                listener = partial(guard, name)
                event.listen(target, name, listener)
                self.attempt.permit.callback(event.remove, target, name, listener)

    def require_snapshot(self) -> None:
        self.require_phase("closed")

    async def finish(self, check_time: Callable[[], None]) -> None:
        self.check_operation("closed")
        check_time()
        await self.original.verify_end()
        await self.verify_operation("closed")
        check_time()

        # The connection commit event runs after any ORM flush. Keep the
        # deadline check installed only for the owner's physical commit.
        self.commit_check = check_time
        try:
            await self.commit()
        finally:
            self.commit_check = None

    async def commit(self) -> None:
        try:
            self.check_operation("closed")
            await self.original.db.commit()
            self.require_snapshot()
            self.original.check_ended()
        except BaseException:
            if self.state != "retired":
                self.state = "failed"
            raise

    def snapshot(self) -> _OwnedContext[AsyncSession]:
        return _OwnedContext(self._snapshot_body(), _Use(self))

    @asynccontextmanager
    async def _snapshot_body(self) -> AsyncGenerator[AsyncSession, None]:
        # A refused entry never owns the reserved snapshot's cleanup.
        self.require_phase("unused")
        try:
            await self.verify_operation("unused")
            self.state = "entered"
            with _execution_errors():
                tx = await _begin(self.inner, self.snapshot_side.conn, "READ ONLY")
            self.require_phase("entered")
            self.active_snapshot = tx
            await self.verify_operation("entered")
            yield self.inner
            # The outer context can retire a snapshot while it is yielded.
            if self.state == "retired":  # pyright: ignore[reportUnnecessaryComparison]
                return
            self.check_operation("entered")
            await tx.verify_end()
            await self.verify_operation("entered")
            await self.attempt.wait_for_end(self.snapshot_side)
            self.require_phase("entered")
            await self.original.verify()
            self.require_phase("entered")
            tx.check_ended()
            self.active_snapshot = None
            self.state = "closed"
        except BaseException:
            if self.state != "retired":  # pyright: ignore[reportUnnecessaryComparison]
                self.state = "failed"
                self.snapshot_side.end()
            raise


class _Rediscover(Exception):
    """Retry after the original transaction and both reservations have ended."""


@asynccontextmanager
async def _reserved_body[T](
    use: _Use,
    sessions: Sessions,
    *,
    deadline: float,
    prepare: Callable[[_ProtectedTransaction], Awaitable[T]],
) -> AsyncGenerator[tuple[_ProtectedTransaction, T], None]:
    if not finite_number(deadline):
        raise ExecutionRefused("invalid")
    if not _remaining(deadline):
        raise ExecutionRefused("unavailable")
    timeout = asyncio.timeout_at(deadline)

    async def reserve() -> tuple[_ProtectedTransaction, T] | None:
        attempt = _Attempt(deadline)
        try:
            with _execution_errors():
                engine = sessions.kw.get("bind")
                if (
                    not isinstance(engine, AsyncEngine)
                    or engine.dialect.name != "postgresql"
                    or engine.dialect.driver != "asyncpg"
                    or isinstance(engine.pool, StaticPool)
                    or sessions.class_ is not AsyncSession
                    or sessions.kw.get("binds") is not None
                    or set(sessions.kw) - {"bind", "binds", "expire_on_commit", "autoflush", "info"}
                ):
                    raise ExecutionRefused("unavailable")
                information = cast("dict[str, object] | None", sessions.kw.get("info"))
                await attempt.permit.enter_async_context(pool_headroom(sessions))
                a = await attempt.checkout(engine)
                b = await attempt.checkout(engine)
                if (
                    a.proxy.dbapi_connection is None
                    or b.proxy.dbapi_connection is None
                    or a.proxy.dbapi_connection is b.proxy.dbapi_connection
                ):
                    raise ExecutionRefused("unavailable")

                def session_for(side: _Side) -> AsyncSession:
                    side.db = AsyncSession(
                        side.conn,
                        expire_on_commit=False,
                        autoflush=False,
                        close_resets_only=False,
                        info=dict(information or {}),
                    )
                    return side.db

                outer, inner = session_for(a), session_for(b)
                original = await _begin(outer, a.conn, "READ WRITE")
            transaction = _ProtectedTransaction(attempt, original, inner, b)
            try:
                context = await prepare(transaction)
            except _Rediscover:
                transaction.state = "retired"
            except BaseException:
                transaction.state = "retired"
                raise
            else:
                return transaction, context
        except BaseException as error:
            if not isinstance(error, FenceUnavailable) and not timeout.expired():
                timeout.reschedule(None)
            await _finish(attempt, error)
            if isinstance(error, FenceUnavailable):
                raise FenceUnavailable(min(error.deadline, deadline), error.reason) from None
            raise
        await _finish(attempt)
        return None

    async def acquire() -> tuple[_ProtectedTransaction, T]:
        while True:
            result = await reserve()
            if result is not None:
                return result

    try:
        async with timeout:
            if not _remaining(deadline):
                raise ExecutionRefused("unavailable")
            with _execution_errors():
                transaction, context = await retry_fences(
                    acquire,
                    busy_error=lambda: ExecutionRefused("unavailable"),
                    label="door_execution",
                )
            try:
                use.bind(transaction)
                yield transaction, context
                transaction.require_snapshot()
            except BaseException as error:
                # A terminated owner's callback already started disposal.
                if transaction.owner is not None and transaction.owner.done():
                    raise
                transaction.state = "retired"
                if not timeout.expired():
                    timeout.reschedule(None)
                await _finish(transaction.attempt, error)
                raise
            else:
                transaction.state = "retired"
                if not timeout.expired():
                    timeout.reschedule(None)
                await _finish(transaction.attempt)
            if not _remaining(deadline):
                raise ExecutionRefused("unavailable")
    except TimeoutError:
        if timeout.expired():
            raise ExecutionRefused("unavailable") from None
        raise


@asynccontextmanager
async def _transaction_body[T](
    use: _Use,
    sessions: Sessions,
    *,
    tenant_id: UUID,
    account_id: UUID,
    principal_id: UUID,
    deadline: float,
    acquire_context: Callable[[AsyncSession, PlatformPrincipalRow], Awaitable[T]],
) -> AsyncGenerator[tuple[_ProtectedTransaction, T], None]:
    async def prepare(transaction: _ProtectedTransaction) -> T:
        original = transaction.original
        outer = original.db
        transaction.guard_connections()
        with _execution_errors():
            try:
                await fence_writers(outer, str(account_id), principal_ids=(str(principal_id),))
            except ScopeViolation:
                raise ExecutionRefused("changed") from None

        await transaction.verify_operation("unused")
        await lock_policy_writes_shared_once(outer, tenant_id=tenant_id)
        await transaction.verify_operation("unused")
        with _execution_errors():
            try:
                await lock_execution_tenant(outer, tenant_id=tenant_id)
            except NoResultFound:
                raise ExecutionRefused("changed") from None
            await transaction.verify_operation("unused")
            principal = await lock_platform_principal(outer, principal_id=principal_id)
            await transaction.verify_operation("unused")
            if principal is None or (
                principal.id,
                principal.tenant_id,
                principal.platform,
                principal.account_id,
                principal.foreign_home_id,
            ) != (principal_id, tenant_id, "discord", account_id, None):
                raise ExecutionRefused("changed")

        context = await acquire_context(outer, principal)
        await transaction.verify_operation("unused")
        return context

    async with _reserved_body(use, sessions, deadline=deadline, prepare=prepare) as pair:
        yield pair


_protected_transaction = _owned_context(_transaction_body)


@_owned_context
@asynccontextmanager
async def locked_personal_read(
    use: _Use,
    sessions: Sessions,
    *,
    tenant_id: UUID,
    account_id: UUID,
    principal_id: UUID,
    platform_user_id: str,
    deadline: float,
) -> AsyncGenerator[LockedPersonalRead, None]:
    from daimon.core.personal_access import (
        PersonalEvidenceRequest,
        begin_personal_confirmation,
        calculate_personal_evidence,
        observe_personal_confirmation,
        prepare_personal_evidence,
    )

    async def require_user(_outer: AsyncSession, principal: PlatformPrincipalRow) -> None:
        if principal.external_id != platform_user_id:
            raise ExecutionRefused("changed")

    confirmed_deadline: float | None = None
    credential_deadline: float | None = None
    credential_expiry: datetime | None = None
    check_live_settings: Callable[[], PersonalEvidenceRefusal | None] | None = None

    def check_exit() -> None:
        if credential_deadline is not None:
            now = _credential_now()
            if not finite_number(now) or now < 0:
                raise ExecutionRefused("unavailable")
            if now >= credential_deadline:
                raise ExecutionRefused("expired")
        if check_live_settings is not None and (failure := check_live_settings()) is not None:
            raise ExecutionRefused("invalid" if failure == "invalid" else "unavailable")
        if confirmed_deadline is None:
            if not _remaining(deadline):
                raise ExecutionRefused("unavailable")
        elif not finite_number(confirmed_deadline) or not evidence_window_live(
            min(deadline, confirmed_deadline)
        ):
            raise ExecutionRefused("unavailable")

    async with _transaction_body(
        use,
        sessions,
        tenant_id=tenant_id,
        account_id=account_id,
        principal_id=principal_id,
        deadline=deadline,
        acquire_context=require_user,
    ) as (transaction, _):
        locked_identity: PersonalIdentity | None = None

        @asynccontextmanager
        async def operation(
            phase: Literal["unused", "entered", "closed"],
            *,
            before_probe: Callable[[], None] | None = None,
        ) -> AsyncGenerator[None, None]:
            try:
                await transaction.verify_operation(phase, before_probe=before_probe)
                transaction.operation_phase = phase
                try:
                    with _execution_errors():
                        yield
                    await transaction.verify_operation(phase)
                finally:
                    transaction.operation_phase = None
            except BaseException:
                if transaction.state != "retired":
                    transaction.state = "failed"
                raise

        def start_credential() -> None:
            if locked_identity is not None or credential_deadline is not None:
                transaction.refuse_use()

        def bind_credential(sampled_at: float, checked_at: datetime, expiry: datetime) -> float:
            nonlocal credential_deadline, credential_expiry
            now = _credential_now()
            if (
                not finite_number(sampled_at)
                or sampled_at < 0
                or not finite_number(now)
                or now < sampled_at
                or not valid_evidence_timestamp(checked_at)
                or not valid_evidence_timestamp(expiry)
            ):
                raise ExecutionRefused("unavailable")
            if checked_at >= expiry:
                raise ExecutionRefused("expired")
            end = sampled_at + (expiry - checked_at).total_seconds()
            if not finite_number(end):
                raise ExecutionRefused("unavailable")
            if credential_deadline is not None:
                end = min(end, credential_deadline)
            if now >= end:
                raise ExecutionRefused("expired")
            credential_deadline = end
            credential_expiry = expiry
            return end

        async def lock_key(settings: Settings, token: str, expected: PersonalKeyFacts) -> float:
            async with operation("unused", before_probe=start_credential):
                owner = expected.owner
                if (
                    owner.tenant_id != tenant_id
                    or owner.account_id != account_id
                    or owner.principal_id != principal_id
                    or owner.platform_user_id != platform_user_id
                    or not valid_personal_key_owner(owner)
                ):
                    transaction.refuse_use()
                db = transaction.original.db
                if failure := await lock_personal_key_person(db, expected=owner):
                    raise PersonalIdentityChanged(failure)
                confirmed = await confirm_personal_key_status(
                    db,
                    settings=settings,
                    token=token,
                    expected=expected,
                )
                if isinstance(confirmed, str):
                    raise PersonalIdentityChanged(confirmed)
                if confirmed is None or confirmed.facts != expected:
                    raise ExecutionRefused("expired")
                return bind_credential(
                    confirmed.sampled_at,
                    confirmed.checked_at,
                    expected.expires_at,
                )

        async def lock_cli(
            expected: McpTokenRow,
            signed_expiry: datetime,
            user: str,
        ) -> float:
            async with operation("unused", before_probe=start_credential):
                if (
                    expected.tenant_id != tenant_id
                    or expected.account_id != account_id
                    or user != platform_user_id
                ):
                    transaction.refuse_use()
                sampled_at = _credential_now()
                locked = await lock_personal_cli_key(transaction.original.db, jti=expected.jti)
                if locked is None:
                    raise ExecutionRefused("expired")
                row, checked_at = locked
                if row != expected or row.expires_at is None:
                    raise ExecutionRefused("expired")
                if not valid_evidence_timestamp(row.expires_at):
                    raise ExecutionRefused("unavailable")
                if not valid_evidence_timestamp(signed_expiry):
                    raise ExecutionRefused("unavailable")
                expiry = min(row.expires_at, signed_expiry)
                return bind_credential(sampled_at, checked_at, expiry)

        async def lock_hub(expiry: datetime) -> float:
            async with operation("unused", before_probe=start_credential):
                sampled_at = _credential_now()
                checked_at = await mux_state.database_clock(transaction.original.db)
                return bind_credential(sampled_at, checked_at, expiry)

        async def lock_identity(expected: PersonalIdentity) -> None:
            nonlocal locked_identity
            async with operation("unused"):
                locked_identity = None
                if (
                    type(cast(object, expected)) is not PersonalIdentity
                    or expected.tenant_id != tenant_id
                    or expected.account_id != account_id
                    or expected.principal_id != principal_id
                    or expected.platform_user_id != platform_user_id
                ):
                    transaction.refuse_use()
                current = await lock_personal_identity(transaction.original.db, expected=expected)
                if isinstance(current, str):
                    raise PersonalIdentityChanged(current)
                if current != expected:
                    raise PersonalIdentityChanged("link")
            locked_identity = current

        async def evidence(
            request: PersonalEvidenceRequest,
        ) -> ConfirmedPersonalScope | PersonalEvidenceRefusal:
            nonlocal confirmed_deadline, check_live_settings
            async with operation("unused"):
                if (
                    locked_identity is None
                    or type(cast(object, request)) is not PersonalEvidenceRequest
                    or type(getattr(request, "identity", None)) is not PersonalIdentity
                    or request.identity != locked_identity
                ):
                    transaction.refuse_use()
                prepared = prepare_personal_evidence(request)
                compare = (
                    None
                    if isinstance(prepared, str)
                    else prepared.settings_check(request.settings, request.deployment_default)
                )

            async with transaction.snapshot() as db:
                if isinstance(prepared, str):
                    return prepared
                async with operation("entered"):
                    candidate = await calculate_personal_evidence(db, prepared=prepared)
            if isinstance(candidate, str):
                return candidate

            assert compare is not None

            async with operation("closed"):
                db = transaction.original.db
                sampled_at = begin_personal_confirmation(db, candidate=candidate)
                if isinstance(sampled_at, str):
                    return sampled_at
                if failure := compare():
                    return failure
                confirmed = await observe_personal_confirmation(
                    db,
                    candidate=candidate,
                    sampled_at=sampled_at,
                )
                if isinstance(confirmed, str):
                    return confirmed
                if credential_expiry is not None:
                    remaining = bind_credential(
                        sampled_at,
                        confirmed.checked_at,
                        credential_expiry,
                    )
                    confirmed = replace(confirmed, credential_deadline=remaining)
                if failure := compare():
                    return failure
                if not evidence_window_live(confirmed.deadline):
                    return "unavailable"
            confirmed_deadline = confirmed.deadline
            check_live_settings = compare
            return confirmed

        @asynccontextmanager
        async def snapshot_body() -> AsyncGenerator[PersonalSnapshot, None]:
            async with transaction._snapshot_body() as db:  # pyright: ignore[reportPrivateUsage]

                async def role() -> Role:
                    async with operation("entered"):
                        account = await get_account_with_tenant(db, account_id=account_id)
                        if (
                            account is None
                            or account.tenant_id != tenant_id
                            or account.platform != "discord"
                            or account.platform_user_id != platform_user_id
                            or account.foreign_home_id is not None
                        ):
                            raise ExecutionRefused("changed")
                        return account.role

                async def email() -> str | None:
                    async with operation("entered"):
                        return await personal_email(
                            db,
                            tenant_id=tenant_id,
                            account_id=account_id,
                            platform_user_id=platform_user_id,
                        )

                yield PersonalSnapshot(role, email)

        def snapshot() -> _OwnedContext[PersonalSnapshot]:
            return _OwnedContext(snapshot_body(), _Use(transaction))

        yield LockedPersonalRead(
            lock_identity=lock_identity,
            snapshot=snapshot,
            evidence=evidence,
            lock_key=lock_key,
            lock_cli=lock_cli,
            lock_hub=lock_hub,
        )
        with _execution_errors():
            await transaction.finish(check_exit)
            transaction.require_snapshot()
            transaction.original.check_ended()
            check_exit()
    check_exit()


@asynccontextmanager
async def _execution_body(
    use: _Use,
    sessions: Sessions,
    *,
    pin: ExecutionPin,
    principal_id: UUID,
    phase: Phase,
    deadline: float,
) -> AsyncGenerator[LockedExecution, None]:
    if phase not in ("dispatch", "release"):
        raise ExecutionRefused("invalid")
    _acquisition(pin)

    async def acquire_execution(
        outer: AsyncSession, _principal: PlatformPrincipalRow
    ) -> ExecutionFacts:
        return await _compare_execution(outer, pin, lock=phase)

    loop = asyncio.get_running_loop()
    async with _transaction_body(
        use,
        sessions,
        tenant_id=pin.tenant_id,
        account_id=pin.account_id,
        principal_id=principal_id,
        deadline=deadline,
        acquire_context=acquire_execution,
    ) as (transaction, facts):
        original = transaction.original
        outer = original.db

        async def recheck() -> ExecutionFacts:
            await transaction.verify_live()
            with _execution_errors():
                fresh = await _compare_execution(outer, pin)
            await transaction.verify_live()
            return fresh

        commit_deadline = deadline

        def limit_commit(bound: float) -> None:
            nonlocal commit_deadline
            transaction.require_snapshot()
            if not finite_number(bound):
                transaction.refuse_use()
            commit_deadline = min(commit_deadline, bound)

        locked = LockedExecution(outer, facts, transaction.snapshot, recheck, limit_commit)
        yield locked
        transaction.require_snapshot()
        with _execution_errors():
            final = await locked.recheck()
            execution_deadline = _execution_deadline(final)

            def check_time() -> None:
                if not _remaining(deadline):
                    raise ExecutionRefused("unavailable")
                if not _remaining(min(execution_deadline, commit_deadline)):
                    raise ExecutionRefused("expired")

            await transaction.finish(check_time)
            if phase == "release":
                # Only this transaction may read cancellation after A commits.
                session_tx = await outer.begin()
                connection = await outer.connection()
                root = connection.get_transaction()
                if connection is not original.conn or root is None:
                    transaction.refuse_use()
                cancellation = _OwnedTransaction(outer, connection, session_tx, root)
                cancellation.check()
                transaction.cancellation = cancellation
                try:
                    await outer.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
                    await _require_not_cancelled(outer, pin=pin)
                    cancellation.check()
                finally:
                    transaction.cancellation = None
    if loop.time() >= execution_deadline:
        raise ExecutionRefused("expired")


locked_execution = _owned_context(_execution_body)


def _acquisition(value: ExecutionPin | Lease) -> tuple[Slot, str, int, str, datetime]:
    try:
        return acquisition_key(value)
    except ValueError:
        raise ExecutionRefused("invalid") from None


def _execution_deadline(facts: ExecutionFacts) -> float:
    return facts.sampled_at + min(
        (facts.origin.expires_at - facts.checked_at).total_seconds(),
        (facts.lease.expires_at - facts.checked_at).total_seconds() - LEASE_MARGIN.total_seconds(),
    )


async def _stamped_execution_in(db: AsyncSession, pin: ReadPin) -> ExecutionFacts:
    facts = await _compare_execution(db, pin.execution)
    await _confirm_stamp(db, facts=facts, expected=pin.stamp)
    return facts


type ProofComparison[T] = Callable[
    [AsyncSession, ExecutionFacts, T, write_proofs.Subject, Mapping[UUID, write_proofs.Subject]],
    Awaitable[tuple[write_proofs.LockedAuthority, float]],
]


async def run_proof_transaction[T](
    sessions: Sessions,
    *,
    pin: ReadPin,
    owner: Lease,
    run: UUID,
    deadline: float,
    build: Callable[[write_proofs.CompareAuthority], write_proofs.AuthorityEvent],
    observe: Callable[[AsyncSession, ExecutionFacts], Awaitable[T]],
    confirm: ProofComparison[T],
) -> write_proofs.Result:
    """Compare live proof authority in the store's transaction.

    Build once from pinned inputs. Callbacks perform local database work only.
    Confirm the original credential, candidate and subjects on A, returning
    authority and its absolute monotonic cutoff. A result conveys no permit.
    """
    p = pin.execution
    _acquisition(p)
    _acquisition(owner)
    active: _ProtectedTransaction | None = None
    recovery: datetime | None = None
    limit = deadline

    def check_time() -> None:
        task = asyncio.current_task()
        if task is None or task.cancelling():
            raise asyncio.CancelledError
        if not _remaining(deadline):
            raise ExecutionRefused("unavailable")
        if not _remaining(limit):
            raise ExecutionRefused("expired")

    async def check(db: AsyncSession, *, approval_expiry: datetime | None = None) -> datetime:
        nonlocal limit
        tx = active
        bound = recovery
        if tx is None or tx.original.db is not db or bound is None:
            raise ExecutionRefused("changed")
        await tx.verify_operation("closed")
        facts = await _stamped_execution_in(db, pin)
        sampled = asyncio.get_running_loop().time()
        now = await mux_state.database_clock(db)
        if now >= facts.origin.expires_at or facts.lease.expires_at - now <= LEASE_MARGIN:
            raise ExecutionRefused("expired")
        if approval_expiry is not None:
            bound = min(bound, approval_expiry)
        limit = min(limit, _execution_deadline(facts), sampled + (bound - now).total_seconds())
        await tx.verify_operation("closed")
        check_time()
        return now

    async def compare(
        db: AsyncSession,
        tenant: UUID,
        reference: write_proofs.Subject,
        records: Mapping[UUID, write_proofs.Subject],
    ) -> write_proofs.LockedAuthority:
        nonlocal limit, recovery
        tx = active
        if tx is None or tx.original.db is not db:
            raise ExecutionRefused("invalid")
        await tx.verify_operation("unused")
        source = reference.evidence.source
        if (
            tenant != p.tenant_id
            or reference.account_id != p.account_id
            or reference.agent_id != p.agent_id
            or reference.platform_user_id != pin.stamp.author_id
            or source.principal_id != str(pin.stamp.principal_id)
            or source.provider_session_id != p.ma_session_id
            or source.message_id != p.message_id
            or source.parent_channel_id != p.parent_id
            or source.thread_id != p.thread_id
            or reference.evidence.execution.origin_id != str(p.origin_id)
            or reference.evidence.execution.mapping_id != str(p.mapping_id)
        ):
            raise ExecutionRefused("changed")
        recovery = reference.evidence.execution.recovery_deadline
        first = await _compare_execution(db, p, lock="dispatch", owner=owner)
        with _execution_errors():
            await _confirm_stamp(db, facts=first, expected=pin.stamp)
            async with tx.snapshot() as snapshot:
                candidate = await observe(snapshot, first)
            await tx.verify_operation("closed")
            fresh = await _stamped_execution_in(db, pin)
            authority, cutoff = await confirm(db, fresh, candidate, reference, records)
            await tx.verify_operation("closed")
            if not finite_number(cutoff):
                raise ExecutionRefused("invalid")
            limit = min(limit, cutoff, _execution_deadline(fresh))
            check_time()
            return authority

    item = build(compare)
    if item.compare is not compare:
        raise ExecutionRefused("invalid")

    async def prepare(tx: _ProtectedTransaction) -> write_proofs.Result:
        nonlocal active, limit, recovery
        active, limit, recovery = tx, deadline, None
        tx.guard_connections()
        db = tx.original.db
        after_locks = False

        async def clock(session: AsyncSession) -> datetime:
            nonlocal after_locks
            after_locks = True
            return await check(session)

        def premature_commit(*_args: object) -> Never:
            tx.refuse_use()

        root = tx.original.checked_root()
        event.listen(root, "commit", premature_commit)
        event.listen(db.sync_session, "before_commit", premature_commit)
        try:
            result = await write_proofs.apply(
                db, tenant=p.tenant_id, run=run, event=item, clock=clock
            )
        except write_proofs.MissingTenant:
            raise ExecutionRefused("changed") from None
        except write_proofs.Rediscover:
            tx.require_live_owner()
            await tx.original.verify()
            tx.require_live_owner()
            if after_locks:
                raise ExecutionRefused("unavailable") from None
            raise _Rediscover from None
        except FenceUnavailable:
            if after_locks or tx.state != "unused":
                raise ExecutionRefused("unavailable") from None
            raise
        finally:
            event.remove(db.sync_session, "before_commit", premature_commit)
            event.remove(root, "commit", premature_commit)
        if tx.state == "unused":
            raise ExecutionRefused("changed")
        await tx.verify_operation("closed")
        return result

    reserve = _owned_context(_reserved_body)
    async with reserve(sessions, deadline=deadline, prepare=prepare) as (tx, result):
        with _execution_errors():
            approval_expiry = None
            row = result.row
            if row is not None and (
                row.status in ("pending", "approved")
                or result.outcome is write_proofs.Outcome.CLAIMED
            ):
                approval_expiry = row.expires_at
            await check(tx.original.db, approval_expiry=approval_expiry)
            await tx.finish(check_time)
    check_time()
    return result


@_owned_context
@asynccontextmanager
async def locked_read[T](
    use: _Use,
    sessions: Sessions,
    *,
    pin: ReadPin,
    phase: Phase,
    deadline: float,
    verified_hold: TurnHold | None,
    read_snapshot: Callable[[AsyncSession, ExecutionFacts, CallPlace], Awaitable[T]],
) -> AsyncGenerator[tuple[LockedExecution, T], None]:
    execution = _execution_body(
        use,
        sessions,
        pin=pin.execution,
        principal_id=pin.stamp.principal_id,
        phase=phase,
        deadline=deadline,
    )
    async with execution as locked:
        await _confirm_stamp(locked.outer, facts=locked.facts, expected=pin.stamp)

        caller = of_turn(
            locked.facts.origin,
            person=locked.facts.pin.account_id,
            asker_user_id=pin.stamp.author_id,
            held=verified_hold.channel_id if verified_hold is not None else None,
        )

        async with locked.snapshot() as snapshot:
            result = await read_snapshot(snapshot, locked.facts, caller)

        fresh = await locked.recheck()
        await _confirm_stamp(locked.outer, facts=fresh, expected=pin.stamp)

        yield locked, result
