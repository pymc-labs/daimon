"""Retention of stored Gemini conversations: keep, stub or delete idle session rows.

The scheduler runs `prune_idle_records` hourly. A row idle past the window with
no open turn, unsettled usage or open hold is deleted when no live binding names
it, or stubbed (history dropped, `pruned` set) when one does, so that thread
reads as lost and starts a new conversation.
"""

import asyncio
import os
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from time import monotonic
from typing import Literal, Protocol, cast
from uuid import UUID

import structlog
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.constants import PENDING_DELETE_RETENTION_DAYS_DEFAULT
from daimon.core.ops_events import (
    OpsEvent,
    leave_ops_counts,
    record_ops_counts,
    report_ops_event,
)
from daimon.core.stores import gemini_pending_deletes as pending_store
from daimon.core.stores import gemini_retention as store
from daimon.core.stores.gemini_retention import ListedRow, Owner, RowId, SessionFacts, StoredRow
from daimon.core.turn.gemini_state import dump_row, held_interactions, load_row
from mux.contracts.resources import Agent
from mux.drivers.clients import key_digest
from mux.drivers.gemini import CATALOG_MODE, DeleteTransport
from mux.drivers.gemini.storage import ACCOUNT, AccountRow, SessionRecord, SessionRow
from mux.errors import ProviderError
from mux.state.store import SESSION_REF, is_released
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class ScanTransport(DeleteTransport, Protocol):
    async def cancel(self, interaction_id: str) -> object: ...
    async def see_environment(self, environment_id: str) -> None: ...


Decision = Literal["keep", "stub", "delete"]
BATCH = 200
DELETE_BATCH = 500
DELETE_DEADLINE_S = 30.0
DELETE_PASS_BUDGET_S = 600.0
DeleteTransportFactory = Callable[[str], ScanTransport]
log = structlog.get_logger(__name__)

Kept = dict[tuple[UUID, UUID, str, str, str], tuple[int, SessionFacts, frozenset[str]]]
#: Session rows the last sweep kept, with the version, facts and holds it decided on.
#: A row none of them changed for keeps its decision without being decoded again.
_KEPT: Kept = {}


def _delete_key(owner: Owner) -> str | None:
    """The current key for exactly this owner's project; ambiguous rows never call out."""
    from daimon.core.provider_keys import DEFAULT_KEY_ENV
    from daimon.core.turn.gemini_deployment import GeminiPlan
    from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT
    from daimon.core.turn.runtime_manifest import (
        ManifestUnreadable,
        ProviderRuntimeConfigurationError,
        manifest_rows,
    )
    from mux.profiles import INLINE_REUSE

    tenant, account, project = owner
    try:
        all_rows = manifest_rows()
        account_rows = [
            row
            for row in all_rows
            if row.get("tenant_id") == str(tenant)
            and row.get("profile") == INLINE_REUSE.profile_id
            and row.get("account_id") in ("*", str(account))
        ]
        plans = [
            GeminiPlan.model_validate(row) for row in account_rows if row.get("project") == project
        ]
    except (ManifestUnreadable, ProviderRuntimeConfigurationError, ValidationError):
        return None
    if plans:
        names = {row.api_key_env for row in plans}
        if len(names) != 1:
            return None
        (name,) = names
    elif not account_rows and project == DEFAULT_PROJECT:
        name = DEFAULT_KEY_ENV[INLINE_REUSE.provider]
    else:
        return None
    secret = os.environ.get(name)
    return secret if secret and secret.strip() else None


def _delete_transport(key: str) -> ScanTransport:
    from mux.drivers.gemini import configured_transport

    return cast(ScanTransport, configured_transport(api_key=key))


def _retry_after(attempts: int) -> timedelta:
    return timedelta(hours=min(2 ** min(attempts, 5), 24))


#: Every call the scan started, until it ends; one whose time ran out unwinds alone here.
_LEFT: set[asyncio.Task[object]] = set()


class CallStopped(Exception):
    """A provider call that something other than this scan cancelled: it gave no answer."""


def _collect(task: asyncio.Task[object]) -> None:
    _LEFT.discard(task)
    if not task.cancelled():
        task.exception()


async def _within(
    call: Callable[[str], Awaitable[object]],
    provider_id: str,
    ends: float,
    now: Callable[[], float],
) -> None:
    """Make ONE provider call and wait for it until `ends` on the clock `now`.

    It only bounds the call and says how it ended; the scan decides what follows, so
    nothing is ever started from a call that was left behind.

    - answered: returns, or raises what the call raised;
    - out of time: TimeoutError. The call is cancelled and left to unwind alone, where
      `asyncio.wait_for` would wait for it and a stalled client would hold the scan.
      With no time left the call is not made: that is read here and again when the
      call starts, since a busy loop can start it late;
    - cancelled by something else (a cancelled request, not this scan): CallStopped;
    - the scan itself cancelled: CancelledError, and the call is cancelled too. A scan
      already asked to stop when the call's own task starts does not make the call.
    """
    left = ends - now()
    if left <= 0:
        raise TimeoutError
    scan = asyncio.current_task()

    async def started() -> object:
        if scan is not None and scan.cancelling():
            raise asyncio.CancelledError
        if now() >= ends:
            raise TimeoutError
        return await call(provider_id)

    task = asyncio.create_task(started(), name="provider.pending_delete_call")
    # Collected whatever happens next: a call can fail in the same moment the scan is stopped.
    _LEFT.add(task)
    task.add_done_callback(_collect)
    try:
        done, _ = await asyncio.wait({task}, timeout=left)
    finally:
        if not task.done():
            task.cancel()
    if not done:
        raise TimeoutError
    if task.cancelled():
        raise CallStopped
    task.result()


async def _remove(
    transport: ScanTransport,
    row: pending_store.PendingDelete,
    *,
    deadline_s: float,
    now: Callable[[], float] | None = None,
) -> None:
    """Remove one row's object at the provider, every call within the row's one deadline."""
    now = now or asyncio.get_running_loop().time
    started = now()
    ends = started + deadline_s
    if row.kind == "environment":
        # A delete answers 200 for an environment this key cannot reach, so the read
        # decides: its `not_found` is handled as a stored run's is.
        await _within(transport.see_environment, row.provider_id, ends, now)
        await _within(transport.delete_environment, row.provider_id, ends, now)
        return
    if row.session_id is not None:
        # Best effort: it stops a run that is still generating. The delete decides the row,
        # so a cancel that does not answer gets a third of the row's time and no more.
        try:
            await _within(transport.cancel, row.provider_id, started + deadline_s / 3, now)
        except ProviderError:
            pass  # the usual answer for a run that already ended
        except Exception as error:
            # Boundary: whatever the cancel raises, the delete still gets its time.
            log.warning(
                "provider.cancel_unsettled",
                tenant_id=str(row.owner[0]),
                account_id=str(row.owner[1]),
                project=row.owner[2],
                provider_id=row.provider_id,
                error_class=type(error).__name__,
            )
    await _within(transport.delete_interaction, row.provider_id, ends, now)


async def retry_pending_deletes(
    sessions: async_sessionmaker[AsyncSession],
    *,
    now: datetime,
    transport_factory: DeleteTransportFactory = _delete_transport,
    delete_deadline_s: float = DELETE_DEADLINE_S,
    pass_budget_s: float = DELETE_PASS_BUDGET_S,
    pending_retention_days: int = PENDING_DELETE_RETENTION_DAYS_DEFAULT,
    clock: Callable[[], float] = monotonic,
) -> dict[str, int]:
    """Try one bounded due page. Called first, under the retention single-runner lock."""
    counts: Counter[str] = Counter()
    keys: dict[Owner, str | None] = {}
    changed: Counter[tuple[UUID, str, str]] = Counter()
    changed_causes: dict[tuple[UUID, str, str], list[dict[str, object]]] = {}
    stop_at = clock() + pass_budget_s
    stopped = False
    try:
        for row in await pending_store.due(sessions, now=now, limit=DELETE_BATCH):
            if clock() >= stop_at:
                counts["pending_budget_exhausted"] += 1
                break
            if now > row.created_at + timedelta(days=pending_retention_days):
                if await pending_store.leave_to_retention(sessions, row, at=now):
                    counts["pending_left_to_retention"] += 1
                continue
            until = now + _retry_after(row.attempts)
            if row.kind == "environment" and row.session_id is None:
                # The provider_environment_id column arrives with claims. Without it,
                # older session rows cannot prove that no other conversation uses this id.
                await pending_store.defer(sessions, row, until=until)
                counts["pending_waiting"] += 1
                continue
            if row.owner not in keys:
                try:
                    keys[row.owner] = _delete_key(row.owner)
                except Exception as error:
                    log.warning(
                        "provider.delete_key_unavailable",
                        tenant_id=str(row.owner[0]),
                        account_id=str(row.owner[1]),
                        project=row.owner[2],
                        kind=row.kind,
                        provider_id=row.provider_id,
                        causes=backend_refusal_causes(error),
                    )
                    keys[row.owner] = None
            key = keys[row.owner]
            if key is None:
                await pending_store.defer(sessions, row, until=until)
                counts["pending_waiting"] += 1
                continue
            try:
                transport = transport_factory(key)
            except Exception as error:
                log.warning(
                    "provider.delete_transport_unavailable",
                    tenant_id=str(row.owner[0]),
                    account_id=str(row.owner[1]),
                    project=row.owner[2],
                    kind=row.kind,
                    provider_id=row.provider_id,
                    causes=backend_refusal_causes(error),
                )
                await pending_store.defer(sessions, row, until=until)
                counts["pending_waiting"] += 1
                continue
            try:
                await _remove(transport, row, deadline_s=delete_deadline_s)
            except ProviderError as error:
                if error.category == "not_found":
                    # Assume a stored id is unique across provider projects; this is unverified.
                    if key_digest(key) != row.key_digest:
                        await pending_store.defer(sessions, row, until=until)
                        counts["pending_waiting"] += 1
                        issue = (row.owner[0], row.owner[2], row.kind)
                        changed[issue] += 1
                        changed_causes.setdefault(issue, backend_refusal_causes(error))
                        continue
                else:
                    if error.category in ("auth", "permission"):
                        status = "401" if error.category == "auth" else "403"
                        log.warning(
                            "provider.delete_refused_row",
                            tenant_id=str(row.owner[0]),
                            account_id=str(row.owner[1]),
                            project=row.owner[2],
                            kind=row.kind,
                            provider_id=row.provider_id,
                            status=status,
                            causes=backend_refusal_causes(error),
                        )
                        report_ops_event(
                            sessions,
                            OpsEvent(
                                "provider.delete_refused",
                                row.owner[0],
                                reason=status,
                                subject_key=f"{row.owner[2]}:{row.kind}",
                            ),
                            logged=False,
                        )
                    await pending_store.defer(sessions, row, until=until)
                    counts["pending_waiting"] += 1
                    continue
            except Exception as error:
                log.warning(
                    "provider.delete_failed",
                    tenant_id=str(row.owner[0]),
                    account_id=str(row.owner[1]),
                    project=row.owner[2],
                    kind=row.kind,
                    provider_id=row.provider_id,
                    causes=backend_refusal_causes(error),
                )
                await pending_store.defer(sessions, row, until=until)
                counts["pending_waiting"] += 1
                continue
            if await pending_store.complete(sessions, row):
                counts["pending_deleted"] += 1
    except asyncio.CancelledError:
        stopped = True
        raise
    finally:
        for (tenant, project, kind), count in changed.items():
            log.warning(
                "provider.delete_key_changed",
                tenant_id=str(tenant),
                project=project,
                kind=kind,
                count=count,
                status="404",
                causes=changed_causes[(tenant, project, kind)],
            )
        counted = [
            (
                OpsEvent(
                    "provider.delete_key_changed",
                    tenant,
                    reason="404",
                    subject_key=f"{project}:{kind}",
                ),
                count,
            )
            for (tenant, project, kind), count in changed.items()
        ]
        if stopped:
            # A scan that is being stopped starts no write; the log lines above hold the counts.
            leave_ops_counts(counted, error_class="CancelledError")
        else:
            # Written now, not queued: the queue drops a group past its limit.
            await record_ops_counts(sessions, counted)
    return dict(counts)


@dataclass(frozen=True)
class Facts:
    touched_at: datetime
    named: bool
    """A live binding (current generation, not released) names the session."""
    settled: Mapping[str, int]
    """Observation id -> highest revision applied with nothing pending."""
    held: frozenset[str]
    """Interaction ids an open hold names."""


def retention(record: SessionRecord, facts: Facts, now: datetime, window: timedelta) -> Decision:
    session = record.session
    if (
        now - facts.touched_at < window
        or session.state in ("running", "requires_action")
        or session.active_root_turn is not None
        or record.unknown_delivery
        or record.uploading
        or any(
            not o.final or facts.settled.get(o.id, 0) < o.revision
            for o in record.observations.values()
        )
        or not facts.held.isdisjoint(record.interactions)
    ):
        return "keep"
    if not facts.named:
        return "delete"
    return "keep" if record.pruned else "stub"


def stubbed(record: SessionRecord) -> SessionRecord:
    """The record with its conversation dropped; `_record` reads it as lost."""
    return replace(
        record,
        request={},
        current=None,
        interactions={},
        events={},
        observations={},
        interaction_models={},
        native_updated={},
        observation_history={},
        mount_echo_digests={},
        sends={},
        files={},
        pruned=True,
    )


def _forget(account: AccountRow, ids: set[str]) -> AccountRow:
    """The account's operation records without those naming `ids`."""
    return AccountRow(
        creations={k: v for k, v in account.creations.items() if v[2] not in ids},
        deletions={
            k: v
            for k, v in account.deletions.items()
            if ids.isdisjoint(
                ref.id for ref in (*v[2].deleted, *v[2].retained, *v[2].pending, *v[2].failed)
            )
        },
    )


def _catalog(row: StoredRow) -> bool:
    if row.kind != "agent":
        return False
    native = cast(Agent, load_row("agent", row.body)).native
    return isinstance(native, dict) and native.get("resource_mode") == CATALOG_MODE


async def _unshared(
    sessions: async_sessionmaker[AsyncSession],
    owner: Owner,
    keys: list[RowId],
    *,
    besides: str | None,
    cutoff: datetime,
) -> list[StoredRow]:
    """Agent and environment rows idle since `cutoff` that no other session or catalog uses."""
    found = await store.rows(sessions, owner, keys)
    used = await store.referenced(sessions, owner, [f"{k}:{i}" for k, i in found], besides=besides)
    return [
        row
        for row in found.values()
        if f"{row.kind}:{row.id}" not in used and row.touched_at < cutoff and not _catalog(row)
    ]


async def _drop(
    sessions: async_sessionmaker[AsyncSession],
    owner: Owner,
    doomed: list[StoredRow],
    *,
    writes: dict[RowId, str],
    expect: dict[RowId, int],
) -> bool:
    ids = {row.id for row in doomed}
    expect |= {(row.kind, row.id): row.version for row in doomed}
    account = (await store.rows(sessions, owner, [ACCOUNT])).get(ACCOUNT) if ids else None
    if account is not None:
        before = cast(AccountRow, load_row("account", account.body))
        if (after := _forget(before, ids)) != before:
            writes[ACCOUNT] = dump_row("account", after)
            expect[ACCOUNT] = account.version
    return await store.prune(
        sessions, owner, expect=expect, writes=writes, deletes=[(r.kind, r.id) for r in doomed]
    )


async def _session(
    sessions: async_sessionmaker[AsyncSession],
    listed: ListedRow,
    held: frozenset[str],
    *,
    now: datetime,
    window: timedelta,
    kept: Kept,
) -> str:
    # The binding_id column is written with the body, from its binding; checked below.
    facts = await store.session_facts(sessions, listed.owner, listed.binding_id or "")
    decided = (listed.version, facts, held)
    if _KEPT.get(listed.key) == decided:
        kept[listed.key] = decided
        return "kept"
    row = (await store.rows(sessions, listed.owner, [("session", listed.id)])).get(
        ("session", listed.id)
    )
    if row is None or row.version != listed.version:
        return "busy"
    record = cast(SessionRow, load_row("session", row.body)).record
    if record.session.binding.id != listed.binding_id:
        facts = await store.session_facts(sessions, row.owner, record.session.binding.id)
    binding = facts.binding
    named = (
        binding is not None
        and not is_released(binding)
        and binding.native_refs.get(SESSION_REF) == record.session.ref.id
    )
    decision = retention(record, Facts(row.touched_at, named, facts.settled, held), now, window)
    if decision == "keep":
        kept[listed.key] = decided
        return "kept"
    doomed = await store.session_artifacts(sessions, row.owner, row.id)
    writes: dict[RowId, str] = {}
    if decision == "stub":
        writes[("session", row.id)] = dump_row("session", SessionRow(record=stubbed(record)))
    else:
        refs = [cast(RowId, tuple(r.split(":", 1))) for r in row.refs]
        doomed += [
            row,
            *await _unshared(
                sessions,
                row.owner,
                [r for r in refs if r[0] in ("agent", "environment")],
                besides=row.id,
                cutoff=now - window,
            ),
        ]
    done = await _drop(
        sessions, row.owner, doomed, writes=writes, expect={("session", row.id): row.version}
    )
    return ("stubbed" if decision == "stub" else "deleted") if done else "busy"


async def prune_idle_records(
    sessions: async_sessionmaker[AsyncSession],
    *,
    now: datetime,
    window: timedelta,
    transport_factory: DeleteTransportFactory = _delete_transport,
    delete_deadline_s: float = DELETE_DEADLINE_S,
    pass_budget_s: float = DELETE_PASS_BUDGET_S,
    pending_retention_days: int = PENDING_DELETE_RETENTION_DAYS_DEFAULT,
    clock: Callable[[], float] = monotonic,
) -> dict[str, int]:
    """One sweep over every account; counts by outcome. Another runner: nothing."""
    cutoff = now - window
    counts: Counter[str] = Counter()
    async with store.single_runner(sessions) as mine:
        if not mine:
            return {}
        counts.update(
            await retry_pending_deletes(
                sessions,
                now=now,
                transport_factory=transport_factory,
                delete_deadline_s=delete_deadline_s,
                pass_budget_s=pass_budget_s,
                pending_retention_days=pending_retention_days,
                clock=clock,
            )
        )
        holds: dict[Owner, frozenset[str]] = {}
        kept: Kept = {}
        after = None
        while page := await store.stale_rows(
            sessions, kinds=("session",), cutoff=cutoff, after=after, limit=BATCH
        ):
            for row in page:
                if row.owner not in holds:
                    holds[row.owner] = held_interactions(await store.holds(sessions, row.owner))
                outcome = await _session(
                    sessions, row, holds[row.owner], now=now, window=window, kept=kept
                )
                counts[outcome] += 1
            after = page[-1].key
        _KEPT.clear()
        _KEPT.update(kept)
        after = None
        while page := await store.stale_rows(
            sessions, kinds=("agent", "environment"), cutoff=cutoff, after=after, limit=BATCH
        ):
            for row in page:
                orphan = await _unshared(
                    sessions, row.owner, [(row.kind, row.id)], besides=None, cutoff=cutoff
                )
                if orphan and await _drop(sessions, row.owner, orphan, writes={}, expect={}):
                    counts["orphans"] += 1
            after = page[-1].key
    return dict(counts)
