"""Identify and hold the database facts of a receiver's running execution."""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    asynccontextmanager,
    contextmanager,
)
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Literal, cast
from uuid import UUID

from daimon.core.db import read_only_snapshot
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts
from daimon.core.mcp_identity import parse_door_binding
from daimon.core.mux_backend import resource_scope
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.core.session_preparation_gate import pool_headroom
from daimon.core.stores import UnflushedReadState, mux_state
from daimon.core.stores.access_policy import lock_policy_writes_shared
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.stores.identity import lock_platform_principal
from daimon.core.stores.mux_erasure import fence_writers
from daimon.core.stores.thread_sessions import lock_execution_tenant, read_execution_mapping
from daimon.core.stores.turn_origins import lock_origin_grant, read_execution_origin
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ScopeViolation
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.state.lease import Lease, Slot
from mux.state.store import binding_slot
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import MultipleResultsFound, NoResultFound, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

type Sessions = async_sessionmaker[AsyncSession]
type Phase = Literal["dispatch", "release"]
type RefusalReason = Literal[
    "invocation", "changed", "cancelled", "expired", "invalid", "unavailable"
]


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


@contextmanager
def _execution_errors() -> Iterator[None]:
    try:
        yield
    except (UnflushedReadState, ValidationError, MultipleResultsFound, ScopeViolation):
        raise ExecutionRefused("invalid") from None
    except (FenceUnavailable, SQLAlchemyError, TimeoutError):
        raise ExecutionRefused("unavailable") from None


async def _read_acquisition(
    session: AsyncSession, slot: Slot, *, session_id: str, pin: ExecutionPin | None, lock: bool
) -> tuple[ProviderBinding, Lease]:
    binding = await mux_state.read_execution_binding(session, slot, lock=lock)
    if binding == "missing":
        raise ExecutionRefused("changed")
    if binding == "invalid":
        raise ExecutionRefused("invalid")
    if (
        binding_slot(binding) != slot
        or binding.provider != MANAGED_AGENTS.provider
        or binding.profile != MANAGED_AGENTS.profile_id
        or binding.native_refs.get("session") != session_id
        or (
            pin is not None and (binding.id, binding.generation) != (pin.binding_id, pin.generation)
        )
    ):
        raise ExecutionRefused("changed")

    current = await mux_state.current_lease(session, slot, lock=lock)
    if current == "missing":
        raise ExecutionRefused("changed")
    if isinstance(current, str):
        raise ExecutionRefused(current)
    active, _ = current
    if pin is not None and (active.slot, active.holder, active.fence, active.turn_id) != (
        pin.slot,
        pin.holder,
        pin.fence,
        pin.turn_id,
    ):
        raise ExecutionRefused("changed")
    return binding, active


async def _compare_execution(
    session: AsyncSession, identity: DoorAuthority | ExecutionPin, *, lock: Phase | None = None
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
            or not parent_id
            or not thread_id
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
            or not mapping.ma_session_id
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
        )
        if pin is not None and current_pin != pin:
            raise ExecutionRefused("changed")

        await require_not_cancelled(session, pin=current_pin)
        sampled_at = asyncio.get_running_loop().time()
        checked_at = await mux_state.database_clock(session)
        if not (
            origin.expires_at > checked_at
            and active.expires_at > checked_at + timedelta(seconds=30)
        ):
            raise ExecutionRefused("expired")
        return ExecutionFacts(current_pin, origin, mapping, active, checked_at, sampled_at)


async def identify_execution(session: AsyncSession, *, facts: DoorTokenFacts) -> ExecutionFacts:
    return await _compare_execution(session, facts.authority)


async def require_not_cancelled(session: AsyncSession, *, pin: ExecutionPin) -> None:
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


async def recheck_execution(
    session: AsyncSession, *, pin: ExecutionPin, phase: Phase
) -> ExecutionFacts:
    """Reread protected execution facts on the transaction that holds the locks."""
    if (
        phase not in ("dispatch", "release")
        or not isinstance(session.bind, AsyncConnection)
        or not session.in_transaction()
    ):
        raise ExecutionRefused("invalid")
    return await _compare_execution(session, pin)


async def _finish_cleanup(
    cleanup: asyncio.Task[None], *, original: BaseException | None = None
) -> None:
    # SQLAlchemy shields individual closes. Await the entire unwind so the permit
    # cannot outlive or be returned ahead of its connections after cancellation.
    cancelled: asyncio.CancelledError | None = None
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError as error:
            cancelled = error
        except Exception:
            break
    try:
        cleanup.result()
    except Exception:
        if original is None or isinstance(original, FenceUnavailable):
            raise ExecutionRefused("unavailable") from None
    finally:
        if cancelled is not None:
            raise cancelled


@dataclass
class _SnapshotControl:
    state: Literal["unused", "open", "closed", "failed"] = "unused"


def _snapshot_handle(
    owner: AsyncExitStack, conn: AsyncConnection, sessions: Sessions, control: _SnapshotControl
) -> Callable[[], AbstractAsyncContextManager[AsyncSession]]:
    resources = AsyncExitStack()
    opening: asyncio.Task[AsyncSession] | None = None
    closing: asyncio.Task[None] | None = None

    def close_snapshot() -> asyncio.Task[None]:
        nonlocal closing
        if closing is None:
            closing = asyncio.create_task(resources.aclose())
        return closing

    async def close() -> None:
        control.state = "failed"
        if opening is not None and not opening.done():
            opening.cancel()
            await asyncio.gather(opening, return_exceptions=True)
        await _finish_cleanup(close_snapshot())

    owner.push_async_callback(close)

    @asynccontextmanager
    async def snapshot() -> AsyncIterator[AsyncSession]:
        nonlocal opening
        if control.state != "unused":
            control.state = "failed"
            raise ExecutionRefused("invalid")
        control.state = "open"
        try:
            with _execution_errors():
                opening = asyncio.create_task(
                    resources.enter_async_context(read_only_snapshot(sessions))
                )
                db = await opening
            yield db
        except BaseException as error:
            control.state = "failed"
            await _finish_cleanup(close_snapshot(), original=error)
            raise
        else:
            try:
                await _finish_cleanup(close_snapshot())
                if conn.in_transaction():
                    raise ExecutionRefused("invalid")
            except BaseException:
                control.state = "failed"
                raise
            if control.state == "open":
                control.state = "closed"

    return snapshot


@asynccontextmanager
async def locked_execution(
    sessions: Sessions, *, pin: ExecutionPin, principal_id: UUID, phase: Phase, deadline: float
) -> AsyncIterator[LockedExecution]:
    if phase not in ("dispatch", "release") or not math.isfinite(deadline):
        raise ExecutionRefused("invalid")

    async def acquire() -> tuple[AsyncExitStack, LockedExecution, _SnapshotControl]:
        stack = AsyncExitStack()
        try:
            with _execution_errors():
                engine = sessions.kw.get("bind")
                if (
                    not isinstance(engine, AsyncEngine)
                    or sessions.class_ is not AsyncSession
                    or sessions.kw.get("binds") is not None
                    or set(sessions.kw) - {"bind", "binds", "expire_on_commit", "autoflush", "info"}
                ):
                    raise ExecutionRefused("unavailable")
                information = cast("dict[str, object] | None", sessions.kw.get("info"))
                try:
                    await stack.enter_async_context(pool_headroom(sessions))
                    conn_a = await stack.enter_async_context(engine.connect())
                    conn_b = await stack.enter_async_context(engine.connect())
                    physical_a = (await conn_a.get_raw_connection()).driver_connection
                    physical_b = (await conn_b.get_raw_connection()).driver_connection
                    if (
                        physical_a is physical_b
                        or conn_a.in_transaction()
                        or conn_b.in_transaction()
                    ):
                        raise ExecutionRefused("unavailable")
                    outer = await stack.enter_async_context(
                        async_sessionmaker(
                            conn_a,
                            expire_on_commit=False,
                            autoflush=False,
                            info=dict(information or {}),
                        )()
                    )
                    inner = async_sessionmaker(
                        conn_b,
                        expire_on_commit=False,
                        autoflush=False,
                        info=dict(information or {}),
                    )
                except ExecutionRefused:
                    raise
                except Exception:
                    raise ExecutionRefused("unavailable") from None
                await outer.begin()
                await outer.execute(
                    text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE")
                )
                try:
                    await fence_writers(
                        outer, str(pin.account_id), principal_ids=(str(principal_id),)
                    )
                except ScopeViolation:
                    raise ExecutionRefused("changed") from None

            await lock_policy_writes_shared(outer, tenant_id=pin.tenant_id)
            with _execution_errors():
                try:
                    await lock_execution_tenant(outer, tenant_id=pin.tenant_id)
                except NoResultFound:
                    raise ExecutionRefused("changed") from None
                principal = await lock_platform_principal(outer, principal_id=principal_id)
                if principal is None or (
                    principal.id,
                    principal.tenant_id,
                    principal.platform,
                    principal.account_id,
                    principal.foreign_home_id,
                ) != (principal_id, pin.tenant_id, "discord", pin.account_id, None):
                    raise ExecutionRefused("changed")

            facts = await _compare_execution(outer, pin, lock=phase)
            control = _SnapshotControl()
            snapshot = _snapshot_handle(stack, conn_b, inner, control)
            return stack, LockedExecution(outer, facts, snapshot), control
        except BaseException as error:
            await _finish_cleanup(asyncio.create_task(stack.aclose()), original=error)
            if isinstance(error, FenceUnavailable):
                raise FenceUnavailable(min(error.deadline, deadline), error.reason) from None
            raise

    loop = asyncio.get_running_loop()
    timeout = asyncio.timeout_at(deadline)
    try:
        async with timeout:
            if loop.time() >= deadline:
                raise ExecutionRefused("unavailable")
            with _execution_errors():
                stack, locked, control = await retry_fences(
                    acquire,
                    busy_error=lambda: ExecutionRefused("unavailable"),
                    label="door_execution",
                )
            try:
                transaction = locked.outer.get_transaction()
                yield locked
                if control.state != "closed" or locked.outer.get_transaction() is not transaction:
                    raise ExecutionRefused("invalid")
                with _execution_errors():
                    final = await recheck_execution(locked.outer, pin=pin, phase=phase)
                    execution_deadline = final.sampled_at + min(
                        (final.origin.expires_at - final.checked_at).total_seconds(),
                        (final.lease.expires_at - final.checked_at).total_seconds() - 30.0,
                    )
                    if loop.time() >= deadline:
                        raise ExecutionRefused("unavailable")
                    if loop.time() >= execution_deadline:
                        raise ExecutionRefused("expired")
                    try:
                        await locked.outer.commit()
                    except ExecutionRefused:
                        raise
                    except Exception:
                        raise ExecutionRefused("unavailable") from None
                    if phase == "release":
                        await locked.outer.begin()
                        await locked.outer.execute(
                            text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        )
                        await require_not_cancelled(locked.outer, pin=pin)
                        await locked.outer.rollback()
            except BaseException as error:
                await _finish_cleanup(asyncio.create_task(stack.aclose()), original=error)
                raise
            else:
                await _finish_cleanup(asyncio.create_task(stack.aclose()))
            if loop.time() >= deadline:
                raise ExecutionRefused("unavailable")
            if loop.time() >= execution_deadline:
                raise ExecutionRefused("expired")
    except TimeoutError:
        if timeout.expired():
            raise ExecutionRefused("unavailable") from None
        raise
