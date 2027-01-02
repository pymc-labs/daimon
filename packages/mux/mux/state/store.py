"""The `StateStore` protocol, and the binding rules every store enforces.

Each method is one atomic transaction: it either commits everything it
decides or nothing. The decisions come from the pure functions in
`operations`, `lease`, `journal` and `usage_ledger`; a store only reads,
calls them and writes. Records and payloads a store returns are its own
copies: changing one never changes what was committed.

Fencing. Writes that a superseded worker could get wrong take the slot's
lease and are refused without the active one: `claim_send` and
`advance_operation` on an operation begun with a slot, and every
`append_events`. A session's journal belongs to the slot of the binding
whose `native_refs["session"]` names it, registered by `put_binding`; an
append never establishes ownership, and a session no binding names takes
no appends. The others are safe without a lease: `begin_operation`
only records intent and is idempotent; `put_binding` is its own
compare-and-swap on generation; `record_usage` is ordered by revision, so a
stale writer can only report true usage or be ignored; `mark_outbox_applied`
flips once.

Trust. A store sits below the host's authorization boundary: reads and
leases take a slot, not a `Scope`, so it is never exposed as a port.
Ports check scope before they reach it.

Time. `now` is passed in so the rules stay pure. A database store checks
lease expiry against its own transaction clock, not the argument: a caller
with a slow or stale clock must not keep an expired lease alive.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Protocol

from pydantic import JsonValue

from mux.contracts.config import ConfigRevision
from mux.contracts.events import Event
from mux.contracts.ids import ChannelRef, ResourceRef, Scope
from mux.contracts.receipts import OperationStatus
from mux.contracts.resources import ProjectionSnapshot, ProviderBinding
from mux.contracts.usage import UsageObservation
from mux.errors import BindingConflict, MuxError
from mux.state.journal import JournalAppend, JournalEntry
from mux.state.lease import Lease, Slot
from mux.state.operations import Begun, OperationRecord
from mux.state.usage_ledger import OutboxRow

SESSION_REF = "session"
"""The `ProviderBinding.native_refs` key naming the session a journal is for."""


class ConfigRevisionConflict(MuxError):
    """A channel's config revision number was reused for different content."""

    def __init__(self, channel_id: str, local: int) -> None:
        super().__init__(f"config revision {local} of channel {channel_id} already differs")
        self.channel_id = channel_id
        self.local = local


def binding_slot(binding: ProviderBinding) -> Slot:
    """A binding's slot: private to `legacy_account_id` when set, else shared."""
    return Slot(thread=binding.thread, account_id=binding.legacy_account_id)


RELEASED_REF = "released"
"""The `native_refs` key of a released binding: the slot no longer pins a provider."""

ERA_REF = "era"
"""The `native_refs` key a host stamps on a slot it adopted: the era suffix of its keys."""

CONTAINED_REF = "contained"
"""The `native_refs` key of a session made for one contained run, written with the session's
own ref and kept when the slot is released: no other turn goes on from that session."""


def is_released(binding: ProviderBinding | None) -> bool:
    """A released slot reads as unbound; its next first bind keeps its identity."""
    return binding is not None and binding.native_refs.get(RELEASED_REF) == "1"


PREVIOUS_PREFIX = "previous."
"""Prefix of the `native_refs` a released binding keeps from the session it
released, so the slot's next provider can read that conversation."""


def previous_refs(binding: ProviderBinding) -> dict[str, str]:
    """What a released binding kept of its released session, unprefixed."""
    n = len(PREVIOUS_PREFIX)
    return {k[n:]: v for k, v in binding.native_refs.items() if k.startswith(PREVIOUS_PREFIX)}


def released_successor(
    current: ProviderBinding, *, released_at: datetime | None = None
) -> ProviderBinding:
    """The next generation of `current` with no provider session: the thread's
    next turn selects its provider afresh and starts a fresh native session.

    It keeps the released session's refs under `PREVIOUS_PREFIX`; nothing reads
    them as a live session. Written through `put_binding`'s compare-and-swap.
    """
    kept: dict[str, str] = (
        {
            "provider": current.provider,
            "profile": current.profile,
            "config_revision": str(current.config_revision),
            **{
                k: v
                for k, v in current.native_refs.items()
                if k
                in (
                    "session",
                    "account_scope",
                    "space_binding",
                    "answers",
                    "credential_hold",
                    CONTAINED_REF,
                )
            },
        }
        if SESSION_REF in current.native_refs
        else previous_refs(current)
    )
    if released_at is not None:
        kept["released_at"] = released_at.isoformat()
    return current.model_copy(
        update={
            "generation": current.generation + 1,
            "native_refs": {
                RELEASED_REF: "1",
                **{PREVIOUS_PREFIX + k: v for k, v in kept.items()},
            },
        }
    )


def adopt_released(
    current: ProviderBinding | None, binding: ProviderBinding, *, expected_generation: int
) -> tuple[ProviderBinding, int]:
    """A first bind (generation 1 over "unbound") of a released slot becomes its successor.

    A slot's binding id is permanent (every journal and usage row keys on it),
    so the successor keeps the released identity at the next generation. A host
    that adopts a slot uses `adopted_identity` for its ids and provider keys, so
    one provider era's cached creations are never replayed in another. Anything
    else is returned unchanged for `check_binding_successor` to judge.
    """
    if (
        is_released(current)
        and current is not None
        and expected_generation == 0
        and binding.generation == 1
        and not is_released(binding)
    ):
        return (
            binding.model_copy(update={"id": current.id, "generation": current.generation + 1}),
            current.generation,
        )
    return binding, expected_generation


def adopted_identity(released: ProviderBinding | None, derived_id: str) -> tuple[str, str]:
    """The binding id a host binds a slot under, and the suffix for its provider
    idempotency keys: the released slot's own id and generation, else the host's."""
    if is_released(released):
        assert released is not None
        return released.id, f":g{released.generation}"
    return derived_id, ""


def check_binding_successor(
    current: ProviderBinding | None, binding: ProviderBinding, *, expected_generation: int
) -> None:
    """Compare-and-swap rules for writing `binding` over `current` in its slot.

    The slot's generation must still be `expected_generation` (0 for an
    unbound slot), the new binding must be the next generation, and a
    rebind keeps the binding's `id`. A first bind of a released slot has
    already been made its successor by `adopt_released`, so it is judged as
    one; there is no other exception.
    """
    actual = current.generation if current else 0
    if actual != expected_generation:
        raise BindingConflict(expected_generation, actual)
    if binding.generation != expected_generation + 1:
        raise ValueError(
            f"binding generation must be {expected_generation + 1}, got {binding.generation}"
        )
    if current is not None and current.id != binding.id:
        raise ValueError(f"a rebind keeps binding id {current.id}, got {binding.id}")


class StateStore(Protocol):
    # Channel config revisions: immutable, unique on (channel, local).
    async def put_config_revision(self, revision: ConfigRevision) -> ConfigRevision:
        """Store a revision. The same content again is a no-op; different
        content under a used number raises `ConfigRevisionConflict`."""
        ...

    async def get_config_revision(
        self, channel: ChannelRef, local: int
    ) -> ConfigRevision | None: ...

    async def latest_config_revision(self, channel: ChannelRef) -> ConfigRevision | None: ...

    # Bindings: unique on (slot, generation); compare-and-swap on generation.
    # A binding id names one slot only.
    async def get_binding(
        self, slot: Slot, *, include_released: bool = False
    ) -> ProviderBinding | None:
        """The slot's current (highest-generation) binding; None for a released
        slot unless `include_released`."""
        ...

    async def put_binding(
        self, binding: ProviderBinding, *, expected_generation: int
    ) -> ProviderBinding:
        """Write the next generation in `binding_slot(binding)` per
        `check_binding_successor`; the loser of a race gets `BindingConflict`.

        Registers the binding's session as owned by its slot. A rebind keeps
        the old sessions' ownership; a session already owned by another slot
        is refused.
        """
        ...

    # Operations: found by (tenant, account, key), owned by one principal.
    async def begin_operation(
        self,
        scope: Scope,
        *,
        key: str,
        request_digest: str,
        operation_id: str,
        now: datetime,
        slot: Slot | None = None,
    ) -> Begun:
        """Persist intent. `slot` binds the operation to a slot's lease."""
        ...

    async def get_operation(self, scope: Scope, key: str) -> OperationRecord | None: ...

    async def claim_send(
        self, scope: Scope, key: str, *, now: datetime, fence: Lease | None
    ) -> OperationRecord:
        """`pending → sent` as a compare-and-swap: `SendClaimed` for every
        caller but one. Only the winner issues the request."""
        ...

    async def advance_operation(
        self,
        scope: Scope,
        key: str,
        status: OperationStatus,
        *,
        now: datetime,
        fence: Lease | None,
        resource: ResourceRef | None = None,
        result: Mapping[str, JsonValue] | None = None,
        expected_status: OperationStatus | None = None,
        expected_updated_at: datetime | None = None,
    ) -> OperationRecord:
        """Record an observed status along `operations.TRANSITIONS`; with an
        expected status/time, only if the operation is still as read."""
        ...

    # Slot leases.
    async def acquire_lease(
        self, slot: Slot, *, holder: str, turn_id: str, now: datetime, ttl: timedelta
    ) -> Lease: ...

    async def renew_lease(self, lease: Lease, *, now: datetime, ttl: timedelta) -> Lease: ...
    async def release_lease(self, lease: Lease) -> None: ...

    # Journal: unique on (session, sequence) and (session, source_key, revision,
    # preview). A session belongs to the slot of the binding that names it.
    async def append_events(
        self,
        session: ResourceRef,
        entries: Sequence[JournalEntry],
        *,
        fence: Lease,
        cursor: str,
        now: datetime,
    ) -> JournalAppend:
        """Append the new entries, fold them into the projection and move the
        cursor, all in one commit."""
        ...

    async def read_events(
        self, session_id: str, *, after: int = -1, limit: int = 1000
    ) -> Sequence[Event]: ...

    async def projection(self, session_id: str) -> ProjectionSnapshot | None: ...

    # Usage revisions and the accounting outbox.
    async def record_usage(
        self, binding_id: str, observation: UsageObservation
    ) -> OutboxRow | None:
        """Apply a revision and enqueue its outbox row; None if stale.

        `binding_id` must be the stable `ProviderBinding.id` of the binding
        that names `observation.session`, else `ScopeViolation`: one
        observation can only ever be charged under one binding.
        """
        ...

    async def pending_outbox(self, *, limit: int = 100) -> Sequence[OutboxRow]: ...

    async def mark_outbox_applied(self, row: OutboxRow) -> bool:
        """True the first time; False if the row was already applied."""
        ...


async def bind_new_slot(store: StateStore, binding: ProviderBinding) -> ProviderBinding:
    """Bind an unbound slot, or return the binding that won a race to it."""
    try:
        return await store.put_binding(binding, expected_generation=0)
    except BindingConflict:
        winner = await store.get_binding(binding_slot(binding))
        if winner is None:
            raise
        return winner


__all__ = [
    "ConfigRevisionConflict",
    "ERA_REF",
    "CONTAINED_REF",
    "PREVIOUS_PREFIX",
    "RELEASED_REF",
    "SESSION_REF",
    "StateStore",
    "adopt_released",
    "adopted_identity",
    "bind_new_slot",
    "binding_slot",
    "check_binding_successor",
    "is_released",
    "previous_refs",
    "released_successor",
]
