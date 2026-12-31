"""Retire a tenant, then delete what it left with the provider and the hosts.

`retire` deletes the tenant's data in batches and queues the provider
sessions, memory stores, vaults and skills its rows named, the agents and
environments stamped with its id, plus its report and notebook host content.
`clean_upstream` works one tenant's queue off and keeps whatever failed; the
scheduler retries every queue through `sweep`.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from functools import partial
from typing import Literal, Protocol

import anthropic as anthropic_errors
import httpx
import structlog
from anthropic import AsyncAnthropic
from daimon.core import erasure
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure, sqlstate
from daimon.core.defaults.ma_index import list_agents_by_tenant, list_environments_by_tenant
from daimon.core.errors import SettlePending, StoreError
from daimon.core.github_reviews.workers import clear_provider_resources
from daimon.core.legacy_workspace import with_legacy_fallback
from daimon.core.ma import core_admin_port, delete_skill_and_versions
from daimon.core.mcp_vault import ACCOUNT_VAULT_PREFIX, RELAY_VAULT_PREFIX, SHARED_VAULT_PREFIX
from daimon.core.mux_backend import managed_agents, platform_scope, resource_ref, resource_scope
from daimon.core.mux_compat import (
    archive_agent,
    archive_environment,
    delete_environment,
    delete_memory_store,
    delete_vault,
    legacy_call,
    list_vaults,
)
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores import erasure_work
from daimon.core.stores import tenant_retirement as store
from daimon.core.stores.tenant_erasure import (
    OperatorReview,
    Retirement,
    RetirementNeedsPass,
    TenantMissingError,
    TenantTarget,
    matches_retirement,
)
from daimon.core.stores.tenants import delete_retired_tenant
from mux.contracts.ids import Scope
from mux.drivers.gemini import Transport, configured_transport
from mux.errors import ProviderError
from mux.profiles import INLINE_REUSE
from pydantic import HttpUrl, SecretStr
from sqlalchemy import Table
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

# Each upstream call runs under the tenant lock a reinstall waits on, so it is kept short.
_UPSTREAM_TIMEOUT_SECONDS = 10.0
# Removing finished items rewrites the whole queue, so it is done this many at a time.
_REMOVE_BATCH = 50
_NAMED_VAULT_PREFIXES = (ACCOUNT_VAULT_PREFIX, RELAY_VAULT_PREFIX, SHARED_VAULT_PREFIX)

Deleter = Callable[[str], Awaitable[None]]


PURGE_BATCH = 500


type CleanupPhase = Literal["begin", "batch", "identity_batch", "finish", "delete"]


class TenantCommitUncertainError(StoreError):
    """A destructive commit may have completed."""


def _dependency_refusal(error: DBAPIError) -> bool:
    state = sqlstate(error)
    if state == "23503":
        return True
    if state != "23001":
        return False

    # The append-only workflow ledger also raises restrict_violation.
    restrictions = {
        "cli_principals_account_id_fkey",
        "platform_principals_account_id_fkey",
        "support_menu_places_menu_id_fkey",
    }
    return any(
        getattr(source, "constraint_name", None) in restrictions
        for source in (error.orig, getattr(error.orig, "__cause__", None))
    )


async def _run_step[T](
    sm: async_sessionmaker[AsyncSession],
    *,
    phase: CleanupPhase,
    operation: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    for attempt in range(1, erasure.PURGE_ATTEMPTS + 1):
        try:
            async with erasure.purge_attempt(
                sm,
                lock_timeout=erasure.PURGE_LOCK_TIMEOUT,
                uncertain=TenantCommitUncertainError(
                    "I couldn't confirm whether this cleanup step finished. "
                    "Check the tenant and outstanding requests before retrying."
                ),
                commit_event="tenant_retirement.commit_uncertain",
                rollback_event="tenant_retirement.rollback_failed",
                close_event="tenant_retirement.close_failed",
            ) as session:
                return await operation(session)
        except (erasure.ErasureMembershipChanged, DBAPIError) as error:
            if isinstance(error, DBAPIError) and not erasure.retryable_purge_error(error):
                log.warning(
                    "tenant_retirement.step_failed", phase=phase, error_type=type(error).__name__
                )
                if _dependency_refusal(error):
                    raise StoreError(
                        "Other records still depend on this tenant's data. "
                        "The current step was rolled back."
                    ) from error
                raise StoreError(
                    "Could not finish cleanup. The current step was rolled back."
                ) from error
            if attempt == erasure.PURGE_ATTEMPTS:
                log.warning(
                    "tenant_retirement.step_failed", phase=phase, error_type=type(error).__name__
                )
                if isinstance(error, DBAPIError):
                    raise StoreError(
                        "The tenant is busy. The current step was rolled back. "
                        "Run the command again."
                    ) from error
                raise StoreError(
                    "Account links kept changing. The current step was rolled back. "
                    "Run the command again."
                ) from error
            log.warning(
                "tenant_retirement.step_retry", phase=phase, error_type=type(error).__name__
            )
            if isinstance(error, DBAPIError):
                await erasure.pause_before_purge_retry(attempt)
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            log.warning(
                "tenant_retirement.step_failed", phase=phase, error_type=type(error).__name__
            )
            raise StoreError(
                "Could not finish cleanup. The current step was rolled back."
            ) from error
    raise AssertionError("unreachable")


class TraversalStore(Protocol):
    """The two operations performed during each retirement traversal."""

    async def purge_batch(
        self,
        session: AsyncSession,
        *,
        start: store.RetirementStart,
        table: Table,
        limit: int,
        doors: tuple[DoorServer, ...],
    ) -> int | None: ...

    async def finish_retirement(
        self, session: AsyncSession, *, start: store.RetirementStart
    ) -> bool: ...


async def retire(
    sm: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    archived_before: datetime | None = None,
    force: bool = False,
    traversal: TraversalStore = store,
) -> bool:
    return (
        await retire_with_result(
            sm,
            tenant_id=tenant_id,
            doors=doors,
            archived_before=archived_before,
            force=force,
            traversal=traversal,
        )
        is not None
    )


async def retire_with_result(
    sm: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    archived_before: datetime | None = None,
    force: bool = False,
    expected: TenantTarget | OperatorReview | None = None,
    traversal: TraversalStore = store,
) -> Retirement | None:
    try:
        start = await _run_step(
            sm,
            phase="begin",
            operation=partial(
                store.begin_retirement,
                tenant_id=tenant_id,
                doors=doors,
                archived_before=archived_before,
                force=force,
                expected=expected,
            ),
        )
    except SettlePending:
        if archived_before is None:
            raise
        log.info("tenant_retirement.deferred", tenant_id=str(tenant_id), reason="settle_pending")
        return None
    if isinstance(start, Retirement) or start is None:
        return start
    try:
        retirement = await _finish_traversal(sm, start=start, doors=doors, traversal=traversal)
    except TenantMissingError:
        if isinstance(expected, OperatorReview):
            raise
        return None
    if retirement is None and isinstance(expected, OperatorReview):
        raise StoreError("This tenant changed during cleanup. This command stopped.")
    return retirement


async def _finish_traversal(
    sm: async_sessionmaker[AsyncSession],
    *,
    start: store.RetirementStart,
    doors: tuple[DoorServer, ...],
    traversal: TraversalStore = store,
) -> Retirement | None:
    async def batch(session: AsyncSession, *, table: Table) -> int | Retirement | None:
        removed = await traversal.purge_batch(
            session, start=start, table=table, limit=PURGE_BATCH, doors=doors
        )
        if removed is not None:
            return removed
        return await store.completed_retirement(session, start=start)

    async def finish(session: AsyncSession) -> Retirement | None:
        finished = await traversal.finish_retirement(session, start=start)
        retirement = await store.completed_retirement(session, start=start)
        if finished and retirement is None:
            raise StoreError("Could not finish cleanup. The current step was rolled back.")
        return retirement

    for _ in range(erasure.PURGE_ATTEMPTS):
        phase: CleanupPhase = "finish"
        try:
            for table in store.purge_tables():
                phase = "identity_batch" if store.is_identity_table(table) else "batch"
                while True:
                    outcome = await _run_step(
                        sm, phase=phase, operation=partial(batch, table=table)
                    )
                    if not isinstance(outcome, int):
                        return outcome
                    if outcome < PURGE_BATCH:
                        break
            phase = "finish"
            return await _run_step(sm, phase=phase, operation=finish)
        except RetirementNeedsPass as error:
            log.warning(
                "tenant_retirement.pass_restart", phase=phase, error_type=type(error).__name__
            )
    raise StoreError("Accounts kept arriving during cleanup. Check the tenant before trying again.")


async def delete_after_retirement(
    sm: async_sessionmaker[AsyncSession],
    *,
    retirement: Retirement,
    doors: tuple[DoorServer, ...],
    review: OperatorReview,
) -> None:
    await _run_step(
        sm,
        phase="delete",
        operation=partial(
            delete_retired_tenant,
            retirement=retirement,
            doors=doors,
            review=review,
        ),
    )


async def outstanding_erasure(
    sm: async_sessionmaker[AsyncSession],
    *,
    workspace: str | None,
) -> bool | None:
    if workspace is None:
        return False
    try:
        async with read_only_snapshot(sm) as session:
            return await erasure_work.has_pending_for_workspace(session, workspace=workspace)
    except Exception:
        return None


def _session_deleter(
    client: AsyncAnthropic, scope: Scope, legacy_anthropic: AsyncAnthropic | None
) -> Deleter:
    async def delete_in(reader: AsyncAnthropic, session_id: str) -> None:
        backend = managed_agents(
            reader, scope=scope, resources=frozenset({("session", session_id)})
        )
        port = core_admin_port(backend)
        await legacy_call(
            port.delete_session(scope, resource_ref(backend, "session", session_id, scope=scope))
        )

    async def delete(session_id: str) -> None:
        # A session created before the deployment moved Anthropic workspaces is
        # only in the previous one: it is gone only when both answer 404.
        await with_legacy_fallback(
            client, legacy_anthropic, lambda reader: delete_in(reader, session_id)
        )

    return delete


def _host_deleter(settings: Settings, http: httpx.AsyncClient, tenant_id: uuid.UUID) -> Deleter:
    targets: dict[str, tuple[HttpUrl | None, SecretStr | None]] = {
        "reports": (settings.report_host.host_url, settings.report_host.admin_secret),
        "notebooks": (settings.notebook.host_url, settings.notebook.admin_secret),
    }

    async def delete(host: str) -> None:
        url, secret = targets[host]
        if url is None or secret is None:
            return  # No host configured, so nothing was published there.
        response = await http.delete(
            f"{str(url).rstrip('/')}/admin/tenants/{tenant_id}/{host}",
            headers={"Authorization": f"Bearer {secret.get_secret_value()}"},
            timeout=_UPSTREAM_TIMEOUT_SECONDS,
        )
        if response.status_code != 404:
            response.raise_for_status()

    return delete


def names_owner(display_name: str, owner: str) -> bool:
    """Whether an MCP vault (`<prefix><account or shared owner>[:<agent>...]`) is `owner`'s.
    Agents can serve many tenants, so a vault is never matched by its agent."""
    return display_name.startswith(_NAMED_VAULT_PREFIXES) and display_name.split(":")[1] == owner


def deleters(
    client: AsyncAnthropic,
    settings: Settings,
    http: httpx.AsyncClient,
    tenant_id: uuid.UUID,
    *,
    legacy_anthropic: AsyncAnthropic | None = None,
    review_transport: Transport | None = None,
    review_poll_s: float = 1,
) -> dict[str, Deleter]:
    """One delete per queued kind; each treats an already missing resource as done.

    `legacy_anthropic`, the previous Anthropic workspace's client, deletes a
    session the current key cannot find."""
    client = client.with_options(timeout=_UPSTREAM_TIMEOUT_SECONDS)
    legacy = (
        legacy_anthropic.with_options(timeout=_UPSTREAM_TIMEOUT_SECONDS)
        if legacy_anthropic is not None
        else None
    )
    scope = resource_scope(tenant_id=str(tenant_id), authorization_id="tenant-retirement")
    vault_scope = platform_scope("tenant_retirement.named_vaults")
    listed: list[tuple[str, str]] | None = None

    async def memory_store(store_id: str) -> None:
        await delete_memory_store(client, store_id, scope=scope)

    async def vault(vault_id: str) -> None:
        await delete_vault(client, vault_id, scope=scope)

    async def named_vaults(owner: str) -> None:
        # Listed once per pass: every owner's vaults come from the same listing.
        nonlocal listed
        if listed is None:
            listed = [
                (v.id, v.display_name)
                async for v in list_vaults(client, scope=vault_scope, include_archived=True)
            ]
        for vault_id, name in listed:
            if names_owner(name, owner):
                await delete_vault(client, vault_id, scope=vault_scope)

    async def skill(skill_id: str) -> None:
        await delete_skill_and_versions(client, skill_id, scope=scope)

    async def agents(_tagged: str) -> None:
        # The provider can only archive an agent. Only agents stamped with this tenant
        # are listed, so deployment-wide ones are never touched.
        for agent in await list_agents_by_tenant(client, tenant_id=tenant_id):
            await archive_agent(client, agent.id, scope=scope, deleting_tenant=True)

    async def environments(_tagged: str) -> None:
        for environment in await list_environments_by_tenant(client, tenant_id=tenant_id):
            try:
                await delete_environment(client, environment.id, scope=scope)
            except anthropic_errors.ConflictError:  # still used by a session: archive it
                await archive_environment(client, environment.id, scope=scope)

    async def github_review_resource(item: str) -> None:
        resource = json.loads(item)
        environment, run_id = resource["environment"], resource["run"]
        transport = review_transport
        if transport is None:
            key = os.environ.get(DEFAULT_KEY_ENV[INLINE_REUSE.provider], "").strip()
            if not key:
                raise ProviderError("upstream", retryable=True, native_code="missing_key")
            transport = configured_transport(api_key=key)
        if not await clear_provider_resources(transport, environment, run_id, poll_s=review_poll_s):
            raise ProviderError("upstream", retryable=True, native_code="cleanup_unconfirmed")

    return {
        "sessions": _session_deleter(client, scope, legacy),
        "agents": agents,
        "environments": environments,
        "github_review_resources": github_review_resource,
        "memory_stores": memory_store,
        "vaults": vault,
        "named_vaults": named_vaults,
        "skills": skill,
        "hosts": _host_deleter(settings, http, tenant_id),
    }


# Client errors a retry cannot fix. Auth and permission errors are left out: a bad key
# would otherwise drop the whole queue.
_RETRYABLE_CLIENT_ERRORS = {401, 403, 408, 409, 429}
# Failures about the whole provider (a bad key, a rate limit, no connection): the kind
# waits for the next pass, and no item is charged a try.
_PROVIDER_WIDE = {401, 429}


def _status(error: Exception) -> int | None:
    if isinstance(error, ProviderError):
        return {"auth": 401, "rate_limited": 429, "invalid_request": 400}.get(error.category)
    if isinstance(error, anthropic_errors.APIStatusError):
        return error.status_code
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code
    return None


def _permanent(error: Exception) -> bool:
    """Whether an upstream failure is about the item itself, so retrying is pointless."""
    status = _status(error)
    return status is not None and 400 <= status < 500 and status not in _RETRYABLE_CLIENT_ERRORS


def _provider_wide(error: Exception) -> bool:
    if isinstance(error, (anthropic_errors.APIConnectionError, httpx.TransportError)):
        return True
    if isinstance(error, ProviderError) and error.category == "transient_network":
        return True
    return _status(error) in _PROVIDER_WIDE


Cleaned = Literal["done", "retry", "stop_kind", "stopped"]


async def _clean_item(
    sm: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    kind: str,
    item: str,
    delete: Deleter,
    *,
    batch: store.ProviderBatch,
) -> Cleaned:
    """Delete one queued item under the tenant lock: done (or dropped as permanent or
    after `ITEM_TRIES`), retry later, stop the kind on a provider-wide failure, or
    stopped because the tenant came back or the item is gone."""
    async with sm() as session, session.begin():
        if not await store.lock_item(
            session, tenant_id=tenant_id, kind=kind, item=item, batch=batch
        ):
            return "stopped"
        try:
            await delete(item)
        except anthropic_errors.NotFoundError:
            pass
        except (anthropic_errors.APIError, ProviderError, httpx.HTTPError) as error:
            fields = {
                "tenant_id": str(tenant_id),
                "kind": kind,
                "error": type(error).__name__,
                "causes": backend_refusal_causes(error),
            }
            if _provider_wide(error):
                log.warning("tenant_retirement.upstream_failed", **fields)
                return "stop_kind"
            if not _permanent(error):
                key = f"{kind}:{item}"
                tries = await store.note_failure(session, tenant_id=tenant_id, key=key)
                if tries < store.ITEM_TRIES:
                    log.warning("tenant_retirement.upstream_failed", **fields)
                    return "retry"
            # Logged once: the item leaves the queue, so it is never retried.
            log.warning("tenant_retirement.upstream_dropped", **fields)
    return "done"


async def _remove(
    sm: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    kind: str,
    done: set[str],
    *,
    batch: store.ProviderBatch,
) -> None:
    if done:
        async with sm() as session, session.begin():
            await store.remove_done(session, tenant_id=tenant_id, kind=kind, done=done, batch=batch)
        done.clear()


async def clean_upstream(
    sm: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    deleters: Mapping[str, Deleter],
    expected: Retirement | None = None,
    batch: store.ProviderBatch | None = None,
) -> bool:
    """Clean the observed queue, checking its identity again for every item.

    The scheduler selects its own batch. A manual command supplies the batch
    it observed for its completed retirement, including an absent queue.
    """
    if expected is None:
        async with sm() as session, session.begin():
            batch = await store.read_provider_batch(session, tenant_id=tenant_id)
    elif batch is not None and (
        batch.tenant_id != tenant_id
        or batch.target is None
        or not matches_retirement(batch.target, expected)
    ):
        return False
    if batch is None:
        return await _finished(sm, tenant_id)
    failed = progressed = False
    for kind in store.PENDING_KINDS:
        done: set[str] = set()
        kind_failed = finished = False
        for item in batch.pending.get(kind, ()):
            try:
                outcome = await _clean_item(sm, tenant_id, kind, item, deleters[kind], batch=batch)
            except Exception:
                # Isolate a broken item kind. A failed queue flush must escape this pass.
                kind_failed = True
                log.exception("tenant_retirement.kind_failed", tenant_id=str(tenant_id), kind=kind)
                break
            if outcome == "stopped":
                await _remove(sm, tenant_id, kind, done, batch=batch)
                return await _finished(sm, tenant_id)
            if outcome != "done":
                kind_failed = True
                if outcome == "stop_kind":
                    break
                continue
            done.add(item)
            finished = True
            if len(done) >= _REMOVE_BATCH:
                await _remove(sm, tenant_id, kind, done, batch=batch)
        await _remove(sm, tenant_id, kind, done, batch=batch)
        failed |= kind_failed
        progressed |= kind_failed and finished
    if failed:
        async with sm() as session, session.begin():
            now = datetime.now(UTC)
            await store.defer(
                session, tenant_id=tenant_id, now=now, progressed=progressed, batch=batch
            )
    return await _finished(sm, tenant_id)


async def _finished(sm: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> bool:
    async with sm() as session:
        return await store.get_work(session, tenant_id=tenant_id) is None


async def sweep(
    client: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> None:
    """Retry every retired tenant's upstream cleanup, isolating failures by tenant."""
    async with sm() as session:
        work = await store.list_work(session, now=datetime.now(UTC))
    async with httpx.AsyncClient() as http:
        for tenant_id, _pending in work:
            try:
                await clean_upstream(
                    sm,
                    tenant_id=tenant_id,
                    deleters=deleters(
                        client, settings, http, tenant_id, legacy_anthropic=legacy_anthropic
                    ),
                )
            except Exception:
                log.exception("tenant_retirement.sweep_failed", tenant_id=str(tenant_id))
