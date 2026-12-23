"""Slot leases: one active root turn per binding slot, fenced.

A slot is a thread plus the caller account that owns it: a per-caller
thread (today's behaviour) has one slot per account, a thread opted into
sharing has one slot with no account. Every acquisition gets a fence one
higher than any before it on that slot. A write that needs a lease is
refused unless it carries the active, unexpired lease *of the record it
writes*, so neither a worker that lost its lease nor a lease from another
thread can commit. A lease taken over from an expired holder is marked
`took_over`: the predecessor may have sent something, so the successor
reconciles before it resends.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Protocol, cast

from pydantic import Field

from mux.contracts._base import Contract
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.errors import MuxError, ScopeViolation


class Slot(Contract):
    """Where one provider binding lives. `account_id` is the owning caller
    account of a private binding, or None for a shared thread."""

    thread: ThreadRef
    account_id: str | None = None

    @property
    def tenant_id(self) -> str:
        return self.thread.channel.tenant_id

    def describe(self) -> str:
        owner = self.account_id or "shared"
        return f"{self.thread.channel.channel_id}/{self.thread.thread_id}/{owner}"


class LeaseBusy(MuxError):
    """Another holder has an unexpired lease on the slot."""

    def __init__(self, slot: str, holder: str) -> None:
        super().__init__(f"{slot} is leased by {holder}")
        self.slot = slot
        self.holder = holder


class StaleFence(MuxError):
    """A write carried a lease that is no longer the slot's active one."""

    def __init__(self, slot: str, fence: int) -> None:
        super().__init__(f"fence {fence} on {slot} is stale")
        self.slot = slot
        self.fence = fence


class Lease(Contract):
    slot: Slot
    holder: str
    turn_id: str
    fence: int = Field(ge=1)
    acquired_at: datetime
    expires_at: datetime
    took_over: bool = False


class LeaseState(Contract):
    """A slot's lease record: the highest fence issued and the active lease."""

    slot: Slot
    last_fence: int = Field(default=0, ge=0)
    active: Lease | None = None


class Acquisition(Protocol):
    @property
    def slot(self) -> Slot: ...

    @property
    def holder(self) -> str: ...

    @property
    def fence(self) -> int: ...

    @property
    def turn_id(self) -> str: ...

    @property
    def acquired_at(self) -> datetime: ...


def lease_instant(value: object) -> datetime:
    if isinstance(value, datetime):
        try:
            if value.utcoffset() is not None:
                return value.astimezone(UTC)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("invalid lease instant") from None
    raise ValueError("invalid lease instant") from None


def _key_text(value: object) -> bool:
    return type(value) is str and bool(value.strip())


def _valid_slot(value: object) -> bool:
    if not isinstance(value, Slot):
        return False
    thread = cast(object, value.thread)
    if not isinstance(thread, ThreadRef):
        return False
    channel = cast(object, thread.channel)
    return (
        isinstance(channel, ChannelRef)
        and type(channel.tenant_id) is str
        and type(channel.platform) is str
        and type(channel.channel_id) is str
        and type(thread.thread_id) is str
        and (value.account_id is None or type(value.account_id) is str)
    )


def _validate_acquisition(slot: object, holder: object, fence: object, turn_id: object) -> None:
    if (
        not _valid_slot(slot)
        or not _key_text(holder)
        or not _key_text(turn_id)
        or type(fence) is not int
        or fence <= 0
    ):
        raise ValueError("invalid lease acquisition")


def acquisition_key(value: Acquisition) -> tuple[Slot, str, int, str, datetime]:
    try:
        slot, holder, fence, turn_id = value.slot, value.holder, value.fence, value.turn_id
        _validate_acquisition(slot, holder, fence, turn_id)
        return slot, holder, fence, turn_id, lease_instant(value.acquired_at)
    except AttributeError:
        raise ValueError("invalid lease acquisition") from None


def _stale(lease: Lease) -> StaleFence:
    try:
        if _valid_slot(lease.slot) and type(lease.fence) is int:
            return StaleFence(lease.slot.describe(), lease.fence)
    except AttributeError:
        pass
    return StaleFence("slot", 0)


def acquire(
    state: LeaseState | None,
    slot: Slot,
    *,
    holder: str,
    turn_id: str,
    now: datetime,
    ttl: timedelta,
) -> tuple[LeaseState, Lease]:
    """Take the slot's lease. The same holder and turn get their lease back.

    Sharing a lease does not let two callers both send: claiming an
    operation for sending is a separate compare-and-swap.
    """
    state = state or LeaseState(slot=slot)
    active = state.active
    checked_at = lease_instant(now)
    _validate_acquisition(slot, holder, state.last_fence + 1, turn_id)
    if active is not None:
        try:
            acquisition_key(active)
            expiry = lease_instant(active.expires_at)
        except ValueError:
            raise _stale(active) from None
        live = expiry > checked_at
        if (
            state.slot != slot
            or active.slot != slot
            or type(state.last_fence) is not int
            or active.fence > state.last_fence
            or (live and active.fence != state.last_fence)
        ):
            raise _stale(active)
        if live:
            if active.holder == holder and active.turn_id == turn_id:
                return state, active
            raise LeaseBusy(slot.describe(), active.holder)
    lease = Lease(
        slot=slot,
        holder=holder,
        turn_id=turn_id,
        fence=state.last_fence + 1,
        acquired_at=now,
        expires_at=now + ttl,
        took_over=active is not None,
    )
    return LeaseState(slot=slot, last_fence=lease.fence, active=lease), lease


def _is_active(state: LeaseState, lease: Lease) -> bool:
    active = cast(object, state.active)
    if not isinstance(active, Lease):
        return False
    try:
        return (
            state.slot == active.slot
            and type(state.last_fence) is int
            and state.last_fence == active.fence
            and acquisition_key(active) == acquisition_key(lease)
        )
    except (AttributeError, ValueError):
        return False


def check(state: LeaseState | None, lease: Lease, now: datetime) -> None:
    """Raise `StaleFence` unless `lease` is its slot's active, unexpired lease."""
    active = state.active if state else None
    if state is None or active is None or not _is_active(state, lease):
        raise _stale(lease)
    try:
        live = lease_instant(active.expires_at) > lease_instant(now)
    except ValueError:
        raise _stale(lease) from None
    if not live:
        raise _stale(lease)


def check_target(
    state: LeaseState | None, target: Slot | None, fence: Lease | None, now: datetime
) -> None:
    """Check the fence a write on a record bound to `target` carries.

    A record bound to a slot needs that slot's active lease; a record bound
    to none takes no fence. A missing or foreign lease is a `ScopeViolation`,
    a superseded one a `StaleFence`.
    """
    if target is None:
        if fence is not None:
            raise ScopeViolation(fence.slot.describe(), "this record is not bound to a slot")
        return
    if fence is None:
        raise ScopeViolation(target.describe(), "a write here needs the slot's lease")
    if fence.slot != target:
        raise ScopeViolation(target.describe(), f"lease belongs to {fence.slot.describe()}")
    check(state, fence, now)


def renew(
    state: LeaseState | None, lease: Lease, *, now: datetime, ttl: timedelta
) -> tuple[LeaseState, Lease]:
    check(state, lease, now)
    assert state is not None and state.active is not None
    renewed = state.active.model_copy(update={"expires_at": now + ttl})
    return state.model_copy(update={"active": renewed}), renewed


def release(state: LeaseState | None, lease: Lease) -> LeaseState:
    """End the lease. Releasing an already released lease is a no-op; a
    stale one raises, because a newer holder owns the slot."""
    if state is None:
        raise _stale(lease)
    if state.active is None:
        try:
            slot, _, fence, _, _ = acquisition_key(lease)
        except ValueError:
            raise _stale(lease) from None
        if type(state.last_fence) is int and state.last_fence == fence and state.slot == slot:
            return state
    if not _is_active(state, lease):
        raise _stale(lease)
    return state.model_copy(update={"active": None})


__all__ = [
    "Acquisition",
    "Lease",
    "LeaseBusy",
    "LeaseState",
    "Slot",
    "StaleFence",
    "acquire",
    "acquisition_key",
    "check",
    "check_target",
    "lease_instant",
    "release",
    "renew",
]
