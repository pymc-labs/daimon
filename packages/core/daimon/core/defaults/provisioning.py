"""DB-only idempotent tenant provisioning saga.

Creates Tenant + Account in one transaction, keyed on the deterministic
`derive_tenant_uuid(platform, workspace_id)`. Idempotent via ON CONFLICT DO NOTHING
+ re-SELECT per resource.

This module does NOT call apply_defaults / MA reconcile — that I/O is the
on_guild_join wiring. This keeps idempotency unit-testable in isolation.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import structlog
from anthropic import AsyncAnthropic
from daimon.core._models import TENANT_ID_PREFIX_INDEX, Account, Tenant
from daimon.core.config import McpIdentitySettings, Settings
from daimon.core.defaults._reconcile import _reconcile_core  # pyright: ignore[reportPrivateUsage]
from daimon.core.defaults.report import ApplyReport
from daimon.core.errors import StoreError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import tenant_ledger
from daimon.core.stores.domain import Platform
from daimon.core.stores.slack_bot_tokens import delete_slack_bot_token, get_slack_bot_token
from daimon.core.stores.slack_connect_prompts import delete_connect_prompts_for_team
from daimon.core.stores.slack_event_dedup import delete_event_dedup_for_team
from daimon.core.stores.tenants import drop_retirement_queue
from daimon.core.stores.workspace_members import clear_members
from daimon.core.workspace_admission import AllowedWorkspaces, WorkspaceNotAllowed
from pydantic import BaseModel
from sqlalchemy import case, func, null, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

# Frozen namespace UUID for the guild-owned account identity derivation.
# Generated once via `uuid.uuid4()` on 2026-05-29.
# DO NOT CHANGE — a re-key invalidates every accounts row keyed by uuid5
# under the old namespace (that's a migration, not a code change).
_DAIMON_ACCOUNT_NS = uuid.UUID("7e2d4f1a-8b3c-4e6d-9a0f-1c2e5d7b8f3a")


def derive_guild_account_uuid(tenant_id: uuid.UUID) -> uuid.UUID:
    """Deterministic guild-owned account id for a tenant; same input always yields the same UUID.

    UUID5 derived from (tenant_id) under the frozen _DAIMON_ACCOUNT_NS namespace.
    One account per tenant — the guild bootstrap account that owns seeded agents and
    panel-created agents. Idempotent across DB resets and processes.

    Do NOT change _DAIMON_ACCOUNT_NS — a re-key invalidates every accounts row
    keyed by uuid5 under the old namespace (that's a migration, not a code change).
    """
    return uuid.uuid5(_DAIMON_ACCOUNT_NS, f"account:{tenant_id}")


# Keep the private name as a thin alias so existing callers (provisioning.py, CLI
# agents.py, tests) do not churn. New code should use derive_guild_account_uuid.
_derive_account_uuid = derive_guild_account_uuid


class ProvisionResult(BaseModel):
    """Pydantic projection returned by provision_tenant.

    Never contains ORM instances — all fields are primitives.
    """

    tenant_id: uuid.UUID
    account_id: uuid.UUID
    platform: str
    external_id: str


async def provision_tenant(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    platform: Platform,
    workspace_id: str,
    signup_credit: Decimal = Decimal("0"),
    allowed: AllowedWorkspaces | None = None,
    identity: McpIdentitySettings | None = None,
) -> ProvisionResult:
    """Create Tenant + Account in one idempotent transaction (DB only).

    `allowed`: the deployment's workspace lists (`AllowedWorkspaces.of(settings)`). A
    workspace that is not on its platform's list is refused with `WorkspaceNotAllowed`
    when it is new, archived or retired; a live one passes. Every platform adapter
    passes it (a contract test finds each call); None is for the CLI, tests and tools.

    Keyed on the deterministic derive_tenant_uuid(platform, workspace_id). Idempotent:
    ON CONFLICT DO NOTHING + re-SELECT per resource. Does NOT call apply_defaults / MA
    reconcile — that I/O is the on_guild_join wiring.

    `signup_credit`: if > 0, seeds one 'trial' ledger row atomically in the same
    transaction. Idempotent on (trial:{tenant_id}) — re-provisioning never double-credits.
    signup_credit=0 (the default) inserts no ledger row.

    `identity`: the operator's servers. Those that are connections here get their rows in the
    same transaction.

    NOTE: kwarg name `workspace_id` is intentional — migration 0014 calls
    derive_tenant_uuid(workspace_id=...) and this signature must match (Critical Warning 4).
    """
    tenant_id = derive_tenant_uuid(platform=platform, workspace_id=workspace_id)
    account_id = _derive_account_uuid(tenant_id)

    async with session_factory() as s, s.begin():
        if allowed is not None and not allowed.allows(platform, workspace_id):
            # Under the row lock, so an archive in flight cannot slip past the check.
            state = (
                await s.execute(
                    select(Tenant.archived_at, Tenant.retired_at)
                    .where(Tenant.id == tenant_id)
                    .with_for_update()
                )
            ).first()
            if state is None or state.archived_at is not None or state.retired_at is not None:
                raise WorkspaceNotAllowed(platform=platform, workspace_id=workspace_id)
        # Step 1: Tenant upsert — explicit id (the derived uuid5) + platform/external_id.
        # The id is derived, so it can't be re-rolled: one whose first 8 hex
        # chars another tenant has (skill titles name a tenant by those) is refused.
        try:
            await s.execute(
                pg_insert(Tenant)
                .values(id=tenant_id, platform=platform, external_id=workspace_id)
                # An archived tenant being installed again restarts its archive clock
                # under the row lock, so the archived-tenant sweep cannot delete it
                # before the install clears the archive.
                .on_conflict_do_update(
                    index_elements=[Tenant.id],
                    set_={
                        "archived_at": case(
                            (
                                Tenant.archived_at.is_not(None),
                                func.greatest(
                                    func.clock_timestamp(),
                                    Tenant.archived_at + text("interval '1 microsecond'"),
                                ),
                            ),
                            else_=null(),
                        ),
                        # A retired tenant comes back with its balance; the trial stays spent.
                        "retired_at": null(),
                    },
                )
            )
        except IntegrityError as exc:
            # asyncpg's error, under the DB-API wrapper, names the violated index.
            violated = getattr(getattr(exc.orig, "__cause__", None), "constraint_name", None)
            if violated != TENANT_ID_PREFIX_INDEX:
                raise
            raise StoreError(
                f"cannot register {platform} workspace {workspace_id}: its tenant id {tenant_id} "
                "begins with the same 8 characters as an existing tenant's, and skill titles "
                "name a tenant by those characters"
            ) from exc
        # Under the row lock the upsert took, so no queued delete can start after this.
        await drop_retirement_queue(s, tenant_id=tenant_id)
        await s.flush()

        # Step 2: Account upsert — derived id makes ON CONFLICT DO NOTHING work
        # (Account has no unique constraint beyond its PK).
        await s.execute(
            pg_insert(Account)
            .values(id=account_id, tenant_id=tenant_id)
            .on_conflict_do_nothing(index_elements=[Account.id])
        )
        await s.flush()

        # Re-SELECT tenant_id to confirm the row exists (handles both new and existing).
        confirmed_tenant_id = (
            await s.execute(select(Tenant.id).where(Tenant.id == tenant_id))
        ).scalar_one()

        # Step 3: seed trial credit. Idempotent — key on the tenant so re-runs no-op.
        if signup_credit > 0:
            await tenant_ledger.insert_entry(
                s,
                tenant_id=tenant_id,
                delta_usd=signup_credit,
                reason="trial",
                idempotency_key=f"trial:{tenant_id}",
            )

        if identity is not None:
            # Inline import: the connections reach the turn pipeline, which imports this module.
            from daimon.core.connections import declared

            await declared.add_new(
                s, identity, tenant_id=tenant_id, workspace=f"{platform}:{workspace_id}"
            )

    return ProvisionResult(
        tenant_id=confirmed_tenant_id,
        account_id=account_id,
        platform=platform,
        external_id=workspace_id,
    )


async def reconcile_tenant_defaults(
    client: AsyncAnthropic,
    session_factory: async_sessionmaker[AsyncSession],
    defaults_root: Path,
    *,
    tenant_id: uuid.UUID,
    settings: Settings | None,
    public_url: str | None = None,
) -> ApplyReport:
    """Tenant-scoped MA reconcile orchestrator.

    Takes an EXPLICIT `tenant_id` instead of running the CLI bootstrap tenant lookup.
    Background-callable (on_guild_join task invokes it). Delegates to `_reconcile_core`
    (shared with `apply_defaults`), whose per-resource error isolation records a single
    resource failure as FAILED without raising. Not dry-run-capable: hardcodes
    `dry_run=False`.

    The provision_status flip (pending -> ready/failed) is the Discord adapter's
    responsibility — this function does NOT flip it.
    """
    return await _reconcile_core(
        client,
        session_factory,
        defaults_root,
        tenant_id=tenant_id,
        account_id=_derive_account_uuid(tenant_id),
        dry_run=False,
        run_preflight=True,
        settings=settings,
        public_url=public_url,
    )


async def verify_tenant_defaults(
    client: AsyncAnthropic,
    session_factory: async_sessionmaker[AsyncSession],
    defaults_root: Path,
    *,
    tenant_id: uuid.UUID,
    settings: Settings | None,
    public_url: str | None = None,
) -> ApplyReport:
    """Read-only check: does this tenant's live MA state already match the shipped spec?

    Sibling to `reconcile_tenant_defaults` rather than a flag on it — that function's
    contract (non-dry-run, adapter owns the status flip) is unchanged, and a caller
    that wants a real reconcile keeps calling it exactly as before.

    Calls the same `_reconcile_core` spine with `dry_run=True` and the preflight
    disabled (dry-run must be 100% read-only, so probing MA's model allowlist would
    be pointless — no write is coming either way). Every reconcile branch already
    honors `dry_run`: an unchanged resource still short-circuits to SKIPPED on the
    fingerprint match before the dry-run check ever applies, and a resource that
    would otherwise be created or updated returns that action instead of writing.
    So an all-SKIPPED report is not a heuristic proxy for "in sync" — it IS the
    answer a real reconcile would give, because it is the same comparison a real
    reconcile makes, just with the write suppressed.

    A FAILED outcome means the comparison itself could not be made (a provider read
    failed) — a different condition from divergence, and callers must not conflate
    the two by treating a failure as either "in sync" or "diverged". Use
    `daimon.core.defaults.report.classify_verification` to tell them apart.
    """
    return await _reconcile_core(
        client,
        session_factory,
        defaults_root,
        tenant_id=tenant_id,
        account_id=_derive_account_uuid(tenant_id),
        dry_run=True,
        run_preflight=False,
        settings=settings,
        public_url=public_url,
    )


async def archive_tenant(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    now: datetime,
) -> None:
    """Soft-archive a tenant by setting Tenant.archived_at = now.

    Idempotent and no-op-safe: if the tenant row does not exist, the UPDATE
    matches 0 rows and returns without raising.

    Takes `now` as an explicit parameter — no datetime.now() inside logic
    (architecture guideline: pure-logic functions take clocks as parameters).
    """
    async with session_factory() as s, s.begin():
        await s.execute(
            update(Tenant)
            .where(Tenant.id == tenant_id)
            .values(
                archived_at=func.greatest(
                    now, Tenant.archived_at + text("interval '1 microsecond'")
                ),
                retired_at=None,
            )
        )


async def teardown_slack_install(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    team_id: str,
    now: datetime,
    event_time: datetime | None = None,
    allowed: AllowedWorkspaces | None = None,
) -> None:
    """Soft-archive the Slack tenant and delete its workspace-scoped Slack rows.

    One transaction: lock the tenant row, then archive it and delete the
    slack_bot_tokens, slack_connect_prompts and slack_event_dedup rows (0
    rowcount when absent, never raises). Token-existence is the liveness
    signal: after teardown, any event handler that reads the token row will
    see None and drop the event. The workspace's member list goes too.

    `allowed`: for a workspace the list does not name, one that is already archived or
    retired is cleaned up (token, prompts, members) but its archive and retirement are left
    exactly as they were: a removal event must not restart the 30-day clock.

    `event_time` is when Slack says the uninstall (or bot-token revocation)
    happened. A bot token stored after that moment belongs to a reinstall, so
    the event is stale — a delayed or retried delivery — and nothing is torn
    down. The tenant lock serializes this with the reinstall's archive clear,
    which the install callback runs after storing its token: whichever order
    the two land in, a reinstalled workspace ends live with its token. Without
    `event_time` the teardown is unconditional.
    """
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    async with session_factory() as s, s.begin():
        state = (
            await s.execute(
                select(Tenant.archived_at, Tenant.retired_at)
                .where(Tenant.id == tenant_id)
                .with_for_update()
            )
        ).first()
        if event_time is not None:
            stored = await get_slack_bot_token(s, team_id=team_id)
            if stored is not None and stored.updated_at > event_time:
                _log.info("slack.teardown_skipped_stale_event", team_id=team_id)
                return
        keeps_clock = (
            allowed is not None
            and state is not None
            and allowed.refuses(
                "slack",
                team_id,
                archived=state.archived_at is not None,
                retired=state.retired_at is not None,
            )
        )
        if not keeps_clock:
            await s.execute(
                update(Tenant)
                .where(Tenant.id == tenant_id)
                .values(
                    archived_at=func.greatest(
                        now, Tenant.archived_at + text("interval '1 microsecond'")
                    ),
                    retired_at=None,
                )
            )
        await delete_slack_bot_token(s, team_id=team_id, stored_at_or_before=event_time)
        await delete_connect_prompts_for_team(s, team_id=team_id)
        await delete_event_dedup_for_team(s, team_id=team_id)
        await clear_members(s, tenant_id=tenant_id)
