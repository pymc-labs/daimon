"""GDPR purge orchestrator.

Single core entry point that deletes every row referencing a principal (or all
principals under an account) across stores, in FK-safe order, inside a single
transaction. Idempotent on re-run; rolls back fully on any helper raise.

Registry note: the tables and their FK-safe order live in `daimon.core.erasure.ERASABLE`,
which the privacy preview counts from too. Each principal runs the principal pass; the
account pass runs after every principal and before the account row goes.

For rows that carry both identity keys, such as signed approvals and message
feedback, the principal pass deletes its own rows first. The account pass
counts and deletes the remaining account-keyed rows. The preview counts their union.

wizard_session rides the platform-user-scoped delete path rather than an
accounts.id cascade: the row's identity key is the requester's platform user
id (a Discord/Slack tap must resolve back to a form regardless of whether an
account row exists yet), and the nullable accounts FK on the table exists only
to make the schema-reflecting drift guard see the table, not to delete through.

credential_requests carries a Discord snowflake in requester_platform_user_id
with no cleanup sweep by design (the table is one row per credential request,
TTL-bounded relevance) — erasure therefore rides this purge path exactly like
the OAuth handshake table, rather than a scheduled job. Precedent sweepers
(`mcp_credential_sweep.py`, `pending_file_sweeper.py`) exist if volume ever
justifies one instead.

Long-job records are erased through the accounts.id ON DELETE CASCADE; their
cancellation audit rows cascade from the job. Worker sessions carry the same
account/tenant stamps as other owned sessions and use the existing upstream
session-deletion work item. No separate retained job-content exception applies.

Compute session registrations, their conversation metadata and background command rows
(including stored output tails) cascade on account deletion.
The compute reconciler deletes the remaining labelled services as unregistered orphans;
upstream machine/file deletion requires the scheduler and the provider to be available.

Deliberate carve-outs:
- Sessions at other model providers: an OpenAI session an account's private slot named is
  deleted through the driver after the commit (`daimon.core.provider_purge`), failures
  logged. Gemini stored interactions have no delete there and stay for Google's retention.
- Provider-neutral (mux) state: a person's private slots, with their binding generations,
  journal, leases, operations and release requests, are erased with the account, and the
  account is fenced so no retained scope or lease writes again (`stores.mux_erasure`).
  Shared slots and the operations a person ran against them stay, as do the usage
  observations and accounting outbox rows of the erased slots: the tenant still settles
  from them. Purge reports them as retained rather than removing them.
- Shared setup conversations retain their binding and other participants' work;
  account deletion removes creator attribution through ON DELETE SET NULL.
  Short-lived turn origins are removed through the account's ON DELETE CASCADE,
  including any still-active authority; neither needs an explicit delete helper.
- Hosted chart artifacts in operator-owned object storage are not deleted by
  account purge; operators must enforce retention with a bucket lifecycle rule.
- `usage_events` and `tenant_user_caps` rows are retained for billing integrity.
  A `channel_budgets` row belongs to the tenant; erasure only nulls the
  `set_by_account_id` of the admin who set it, through ON DELETE SET NULL.
  Their `delete_all_for_user` helpers exist and are deliberately uncalled here.
  `spend_allowances` rows belong to the tenant's configuration like the caps: they name a
  person only by platform user id, and erasure nulls `created_by_account_id` of the admin
  who set one, through ON DELETE SET NULL.
  `company_data_calls` rows stay for the workspace's usage counts; they hold ids and
  fixed words, and account deletion clears whose call it was, through ON DELETE SET NULL.
  `promo_redemptions` rows stay with the tenant too; account deletion only
  clears who redeemed the code, through ON DELETE SET NULL.
- Uploaded MA skill files (user_skills rows) are our DB ledger: the DB row is
  deleted as part of purge, but the uploaded file content inside Anthropic's
  Managed Agents is retained — guild-shared agents may still reference the
  underlying skill and the MA workspace is not under our delete authority.
  A skill added by hand is keyed by its agent, not the person who added it;
  erasure only nulls its `added_by_account_id`, through ON DELETE SET NULL.
- A skill mirrored from a skills server stays with the tenant; erasure nulls its
  `added_by_account_id` (ON DELETE SET NULL) and the mirror stops updating.
- A conversation's chosen model (`thread_model_settings`) and each agent's consent to it
  (`thread_model_consents`) belong to the tenant. They name no person, only the thread and
  agent, so account erasure leaves them and they go when the install does (ON DELETE CASCADE).
- `workspace_members` rows are kept: they mirror who the chat platform lists as a
  member (platform user id and admin flag, no content), and the next reload would
  restore a deleted row. They go when the install ends.
- `discord_member_facts` rows, and member overwrites in `discord_overwrite_facts`, are
  kept for the same reason: they mirror what Discord shows (user id, role ids, time-out,
  an overwrite's bits), and the next sync would restore them. Deleting a current member's
  row would also hide them from the room's viewers and open rooms they close. A member row
  goes when the person leaves the server (`discord_raw_facts.drop_members`) or the install
  ends. A member overwrite stays until its channel goes, a whole-set replace no longer lists
  it, or the install ends.
- The user's GitHub-side OAuth grant is not revoked. No GitHub API client enters
  the purge path — we delete only our encrypted credential and oauth-state rows
  from our own DB.
- An agent's shared memory store is agent-scoped and shared across all
  workspace users, so account purge does NOT touch it — archiving it because a
  single member invoked erasure would destroy the guild's shared agent memory.
  It may retain information about the purged user. The person's own personal
  memory stores (one per agent they talked to, archived ones included) ARE
  deleted upstream after the DB transaction commits; their bindings carry no
  FK to `accounts`, so they survive the account row as the record of what is
  left, and `sweep_privacy_session_deletes` finishes any delete that failed or
  never ran.
- A shared thread's vault belongs to the thread, not to a person, so it stays with the
  thread. The person's own vaults, which hold their sign-ins and copies of the agents'
  shared keys, are deleted with their sessions, in the same work item.
- message_feedback rows cast in a tenant where the person has NO principal are
  out of reach of an erasure run from another tenant. This is the one table
  that records rows for someone with no principal anywhere: the reaction path
  deliberately never mints one for a bystander, so a vote (and any free text
  they then submit) lands with account_id = NULL, attributable only by
  (tenant_id, platform_user_id). An erasure invoked in guild A derives its
  platform-user keys from the account's own principals, which do not include
  (tenant_B, user), so guild B's row survives. Unlike the tenant-scoped
  oauth-state ghost rows above, these are durable and hold free text.
  Remediation is guild-local and self-service: running the privacy purge
  inside guild B mints a tenant-B principal, which brings (tenant_B, user)
  into the key set and erases those rows. Deliberately not closed by a
  platform-scoped, tenant-agnostic predicate: it would be correct only for
  platforms whose external ids are globally unique (Discord snowflakes, not
  Slack workspace-scoped user ids), so it would make erasure's blast radius
  depend on the platform — a worse contract than one documented, reachable
  remediation path.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable
from dataclasses import dataclass, fields, replace
from datetime import timedelta
from functools import partial
from typing import Literal

import structlog
from anthropic import APIError, AsyncAnthropic, NotFoundError
from daimon.core import platform_names
from daimon.core.anthropic_guard import anthropic_configured
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.config import DoorServer
from daimon.core.erasure import (
    ERASABLE,
    ErasureMembershipChanged,
    Principal,
    pause_before_purge_retry,
    purge_attempt,
    recording_boundary,
    retryable_purge_error,
    subject_of,
)
from daimon.core.erasure import PURGE_ATTEMPTS as PURGE_ATTEMPTS
from daimon.core.erasure import PURGE_LOCK_TIMEOUT as PURGE_LOCK_TIMEOUT
from daimon.core.errors import StoreError, UserFacingError
from daimon.core.ma import SessionDeletionReport, delete_sessions_for_account
from daimon.core.mcp_vault import ACCOUNT_VAULT_PREFIX, RELAY_VAULT_PREFIX
from daimon.core.memory_resource import (
    delete_personal_memory_stores_for_account,
    sweep_erased_personal_memory,
)
from daimon.core.mux_backend import platform_scope
from daimon.core.mux_compat import delete_vault, list_vaults
from daimon.core.provider_purge import ProviderSessionDeleter, delete_provider_sessions
from daimon.core.stores import accounts as accounts_store
from daimon.core.stores import artifact_pages, erasure_capture, erasure_work
from daimon.core.stores import dm_access as dm_access_store
from daimon.core.stores import github_issued_tokens as github_issued_tokens_store
from daimon.core.stores import github_links as github_links_store
from daimon.core.stores import github_router_sessions as github_router_sessions_store
from daimon.core.stores import identity as identity_store
from daimon.core.stores import mux_erasure as mux_erasure_store
from daimon.core.stores import privacy_session_deletes as privacy_deletes_store
from daimon.core.stores import routines as routines_store
from daimon.core.stores import security_audit as security_audit_store
from daimon.core.stores import watches as watches_store
from daimon.core.stores.domain import (
    ChatPlatform,
    CliPrincipalRow,
    PlatformPrincipalRow,
    WebPersonRow,
    WebSessionRow,
)
from daimon.core.stores.web_sessions import lock_current_person
from daimon.core.tenant_retirement import names_owner
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()


class PurgeReport(BaseModel):
    """Per-table rowcount summary returned by purge entry points."""

    model_config = ConfigDict(frozen=True)

    watches: int = 0
    routines: int = 0
    principal_links: int = 0
    cli_principals: int = 0
    platform_principals: int = 0
    user_configs: int = 0
    accounts: int = 0
    user_skills: int = 0
    github_connect_requests: int = 0
    github_connect_click_intents: int = 0
    github_user_links: int = 0
    mcp_tokens: int = 0
    connector_tokens: int = 0
    gemini_records: int = 0
    selfhosted_operations: int = 0
    slack_user_tokens: int = 0
    slack_turn_contexts: int = 0
    direct_message_conversations: int = 0
    dm_carry_overs: int = 0
    held_timers: int = 0
    tag_opt_outs: int = 0
    door_offers: int = 0
    company_data_changes: int = 0
    file_grants: int = 0
    dm_picks: int = 0
    dm_rules: int = 0
    dm_grant_users: int = 0
    credential_requests: int = 0
    task_continuations: int = 0
    turn_outcomes: int = 0
    thread_sessions: int = 0
    switch_cards: int = 0
    long_job_cancel_audit: int = 0
    secret_shares: int = 0
    wizard_sessions: int = 0
    message_feedback: int = 0
    support_escalations: int = 0
    # Plan rows keep their charge with the person erased (decision 7).
    support_requests_anonymized: int = 0
    support_person_limits: int = 0
    # Requests the person settled as staff: who settled is cleared, the charge kept.
    support_settlers_cleared: int = 0
    daimon_admins: int = 0
    agent_post_requesters: int = 0
    agent_chat_session_links: int = 0
    platform_user_names: int = 0
    away_statuses: int = 0
    teams_messages: int = 0
    microsoft_user_tokens: int = 0
    lead_intakes: int = 0
    artifacts: int = 0
    # Erased from other people's pages: sharing lists and who wrote their data.
    artifact_mentions: int = 0
    web_people: int = 0
    monitored_events: int = 0
    workflows: int = 0
    ops_events: int = 0
    # Files in the person's own self-hosted memory, archived stores included.
    selfhosted_memories: int = 0
    web_admin_grants: int = 0
    # The account's private provider slots and what hangs off them (stores.mux_erasure).
    mux_slots: int = 0
    mux_binding_generations: int = 0
    mux_journal_sessions: int = 0
    mux_journal_events: int = 0
    mux_leases: int = 0
    mux_release_requests: int = 0
    mux_operations: int = 0
    host_call_cards: int = 0
    write_proofs: int = 0
    account_external_ids: int = 0
    pending_identity_links: int = 0
    access_policy_notes: int = 0
    github_user_access: int = 0
    routine_tool_approvals: int = 0
    prompt_rewrite_backups: int = 0

    def merge(self, other: PurgeReport) -> PurgeReport:
        return PurgeReport.model_validate(
            {name: getattr(self, name) + getattr(other, name) for name in PurgeReport.model_fields}
        )


class AccountPurgeResult(BaseModel):
    """Return type of purge_account: DB report paired with upstream session deletion report."""

    model_config = ConfigDict(frozen=True)

    db: PurgeReport
    sessions: SessionDeletionReport = Field(default_factory=SessionDeletionReport)
    # What the account's erasure left in the mux tables: shared conversations and
    # settlement evidence (see `daimon.core.stores.mux_erasure`).
    mux_retained: mux_erasure_store.MuxRetained = Field(
        default_factory=mux_erasure_store.MuxRetained
    )
    receiver_cleanup_queued: bool = False

    def cleanup_warnings(self, display_name: str) -> list[str]:
        """What the clean-up after the deletion has not finished, one line each."""
        lines: list[str] = []
        failed = 0 if self.sessions.upstream_error else self.sessions.failed
        if self.sessions.upstream_error:
            lines += [
                "We could not confirm deletion of all chat transcripts from Anthropic.",
                f"Ask the person who runs {display_name} to check and help remove them.",
            ]
        elif failed:
            noun = "chat transcript" if failed == 1 else "chat transcripts"
            lines.append(f"We could not delete {failed} {noun} from Anthropic.")
        if self.sessions.vaults_left:
            lines.append("We could not delete all your saved sign-ins from Anthropic.")
        if failed or self.sessions.vaults_left:
            lines.append(f"You do not need to retry while {display_name} keeps trying.")
        return lines


class AccountPurgeWithPendingMemory(AccountPurgeResult):
    """Local deletion committed, but personal-memory cleanup was not confirmed."""

    def cleanup_warnings(self, display_name: str) -> list[str]:
        return [
            *super().cleanup_warnings(display_name),
            "We could not confirm deletion of all your personal memories "
            f"from Anthropic. Ask the person who runs {display_name} to check.",
        ]


@dataclass(frozen=True)
class ChatConfirmation:
    tenant_id: uuid.UUID
    platform: ChatPlatform
    platform_user_id: str


@dataclass(frozen=True)
class WebConfirmation:
    web_session: WebSessionRow
    person: WebPersonRow
    session_ttl: timedelta


type PurgeConfirmation = ChatConfirmation | WebConfirmation


class StalePurgeConfirmation(UserFacingError): ...


class ErasureRecordingFailed(UserFacingError): ...


class AccountPurgeUncertain(UserFacingError): ...


async def _purge_principal_in_session(
    session: AsyncSession, *, principal: Principal
) -> PurgeReport:
    """Delete every row referencing `principal` on the given open session, in `ERASABLE` order.

    Does NOT open a transaction — caller owns the begin() block. Failures
    propagate so the caller's transaction rolls back.
    """
    # Who set a routine's sandbox opt-in in the old columns: keep the change, drop the person.
    is_platform = isinstance(principal, PlatformPrincipalRow)
    await routines_store.erase_sandbox_setter(
        session,
        ids=[] if is_platform else [str(principal.id)],
        platform_users=[(principal.tenant_id, principal.external_id)] if is_platform else [],
    )
    return PurgeReport.model_validate(
        {e.key: await e.principal(session, principal) for e in ERASABLE if e.principal}
    )


class PrincipalPurgeResult(BaseModel):
    """Return type of purge_principal: DB report paired with upstream session deletion report."""

    model_config = ConfigDict(frozen=True)

    db: PurgeReport
    sessions: SessionDeletionReport = Field(default_factory=SessionDeletionReport)


_STALE_CONFIRMATION = (
    "I couldn't verify that this is still your account. "
    "Nothing was deleted by this request. Open Privacy again."
)
_RECORDING_FAILED = (
    "I couldn't save the deletion requests, so nothing was deleted. Please try again."
)
_COMMIT_UNCERTAIN = (
    "I couldn't confirm whether your account was deleted. "
    "Please check with the person who runs this service before trying again."
)
_PRINCIPAL_RECORDING_FAILED = "Could not preserve connected-server deletion work."


async def _purge_principal_transaction(
    session: AsyncSession,
    *,
    principal_id: uuid.UUID,
    kind: Literal["cli", "platform"],
    doors: tuple[DoorServer, ...],
) -> tuple[Principal, PurgeReport] | None:
    discovered = await identity_store.get_principal_by_id(
        session, principal_id=principal_id, kind=kind
    )
    if discovered is None:
        return None

    await privacy_deletes_store.lock_account(session, account_id=discovered.account_id)
    with_tenant = frozenset((discovered.tenant_id,))
    async with recording_boundary(
        StoreError(_PRINCIPAL_RECORDING_FAILED), event="purge.recording_failed"
    ):
        locked_tenants = await erasure_capture.lock_capture_tenants(session, tenant_ids=with_tenant)
    principal = (
        await identity_store.lock_platform_principal(
            session, principal_id=principal_id, deleting=True
        )
        if kind == "platform"
        else await identity_store.lock_cli_principal_for_delete(session, principal_id=principal_id)
    )
    if principal is None:
        return None
    if (principal.account_id, principal.tenant_id) != (discovered.account_id, discovered.tenant_id):
        raise ErasureMembershipChanged

    async with recording_boundary(
        StoreError(_PRINCIPAL_RECORDING_FAILED), event="purge.recording_failed"
    ):
        parents = await erasure_capture.lock_capture_accounts(
            session, account_ids=(principal.account_id,)
        )
        home = parents.get(principal.account_id)
        if home is None or principal.tenant_id not in locked_tenants:
            raise StoreError(_PRINCIPAL_RECORDING_FAILED)
        if principal.tenant_id != home:
            await erasure_capture.preserve_receivers(
                session,
                tenants_by_account={principal.account_id: (principal.tenant_id,)},
                doors=doors,
            )

    db_report = await _purge_principal_in_session(session, principal=principal)
    if db_report.cli_principals + db_report.platform_principals != 1:
        raise StoreError("The verified identity could not be removed.")
    return principal, db_report


async def purge_principal(
    *,
    sm: async_sessionmaker[AsyncSession],
    principal_id: uuid.UUID,
    kind: Literal["cli", "platform"],
    doors: tuple[DoorServer, ...],
    anthropic: AsyncAnthropic | None = None,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> PrincipalPurgeResult:
    """Delete every row for `(principal_id, kind)`. Idempotent on re-run.

    When `anthropic` is provided, attempts upstream hard-deletion of every MA
    session tagged for the principal's account_id, under its tenant_id, AFTER
    the DB transaction commits (the DB purge is never rolled back by an
    upstream failure).
    """
    for attempt in range(1, PURGE_ATTEMPTS + 1):
        try:
            async with purge_attempt(
                sm,
                lock_timeout=PURGE_LOCK_TIMEOUT,
                uncertain=AccountPurgeUncertain(_COMMIT_UNCERTAIN),
                commit_event="purge.commit_uncertain",
                rollback_event="purge.rollback_failed",
                close_event="purge.close_failed",
            ) as session:
                removed = await _purge_principal_transaction(
                    session, principal_id=principal_id, kind=kind, doors=doors
                )
        except AccountPurgeUncertain as error:
            raise StoreError(
                "I couldn't confirm whether the identity was removed. "
                "Check its current state before retrying."
            ) from error
        except (DBAPIError, ErasureMembershipChanged) as error:
            if isinstance(error, DBAPIError) and not retryable_purge_error(error):
                raise
            log.warning(
                "purge.principal_retry", phase="transaction", error_type=type(error).__name__
            )
            if attempt == PURGE_ATTEMPTS:
                raise StoreError(
                    "The identity changed during removal. "
                    "Nothing was removed by this request. Try again."
                ) from error
            if isinstance(error, DBAPIError):
                await pause_before_purge_retry(attempt)
        else:
            break
    else:
        raise AssertionError("unreachable")

    if removed is None:
        return PrincipalPurgeResult(db=PurgeReport())
    principal, db_report = removed
    tenant_id = principal.tenant_id
    account_id = principal.account_id
    platform_names.forget_users(_queued_name_keys([principal]))

    # DB transaction committed. Upstream deletion is best-effort — a single
    # call, since one principal belongs to exactly one tenant/account.
    # Deliberate boundary catch mirroring purge_account: the DB purge has
    # already committed, so an upstream APIError must NOT propagate. With no
    # Anthropic key there are no Managed Agents sessions to delete.
    if anthropic is not None and anthropic_configured(anthropic):
        try:
            sessions_report = await delete_sessions_for_account(
                anthropic,
                tenant_id=tenant_id,
                account_id=account_id,
                legacy_anthropic=legacy_anthropic,
            )
        except APIError as err:
            log.warning(
                "purge.upstream_sessions_failed",
                principal_id=str(principal_id),
                tenant_id=str(tenant_id),
                account_id=str(account_id),
                error=str(err),
                causes=backend_refusal_causes(err),
            )
            return PrincipalPurgeResult(
                db=db_report, sessions=SessionDeletionReport(upstream_error=True)
            )
        return PrincipalPurgeResult(db=db_report, sessions=sessions_report)

    return PrincipalPurgeResult(db=db_report)


def _queued_name_keys(principals: Iterable[Principal]) -> list[platform_names.UserKey]:
    """The (tenant, platform, user) keys whose queued display names a purge drops."""
    return [
        (principal.tenant_id, principal.platform, principal.external_id)
        for principal in principals
        if isinstance(principal, PlatformPrincipalRow)
    ]


async def _purge_account_transaction(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    discovered: dict[uuid.UUID, Principal],
    doors: tuple[DoorServer, ...],
    confirmation: PurgeConfirmation | None,
) -> tuple[
    PurgeReport,
    mux_erasure_store.MuxRetained,
    list[platform_names.UserKey],
    tuple[mux_erasure_store.ProviderSession, ...],
    bool,
]:
    """Acquire the erasure locks and perform every local write in this attempt."""
    await privacy_deletes_store.lock_account(session, account_id=account_id)
    async with recording_boundary(
        ErasureRecordingFailed(_RECORDING_FAILED), event="purge.recording_failed"
    ):
        home = await erasure_capture.capture_account_home(session, account_id=account_id)
        subject = await subject_of(session, account_id)
    discovered.update((principal.id, principal) for principal in subject.principals)
    await mux_erasure_store.lock_for_erasure(
        session, account_id=account_id, principal_ids=list(discovered)
    )

    tenant_ids = set(subject.tenant_ids)
    if home is not None:
        tenant_ids.add(home)
    async with recording_boundary(
        ErasureRecordingFailed(_RECORDING_FAILED), event="purge.recording_failed"
    ):
        locked_tenants = await erasure_capture.lock_capture_tenants(session, tenant_ids=tenant_ids)
    locked_platform = await identity_store.lock_platform_principals_for_delete(
        session,
        principal_ids=[p.id for p in discovered.values() if isinstance(p, PlatformPrincipalRow)],
    )
    locked_cli = await identity_store.lock_cli_principals_for_delete(
        session,
        principal_ids=[p.id for p in discovered.values() if isinstance(p, CliPrincipalRow)],
    )
    locked = (*locked_platform, *locked_cli)

    # Page deletion and event delivery both take page locks before watch locks.
    locked_pages = await artifact_pages.lock_account_pages(session, account_id=account_id)
    # Audit erasure takes account U. A newly joined principal needs its earlier mux fence.
    watches_count = await watches_store.delete_for_account(session, account_id=account_id)
    await security_audit_store.erase_account_for_privacy(session, account_id=account_id)
    async with recording_boundary(
        ErasureRecordingFailed(_RECORDING_FAILED), event="purge.recording_failed"
    ):
        current_home = await erasure_capture.capture_account_home(session, account_id=account_id)
        subject = await subject_of(session, account_id)
    refreshed = {(type(p), p.id, p.account_id, p.tenant_id) for p in locked}
    needs_earlier_locks = any(
        (type(p), p.id, p.account_id, p.tenant_id) not in refreshed for p in subject.principals
    )
    if needs_earlier_locks or (current_home is not None and current_home != home):
        discovered.update((p.id, p) for p in subject.principals)
        raise ErasureMembershipChanged

    receiver_cleanup_queued = False
    if current_home is None:
        if confirmation is not None:
            raise StalePurgeConfirmation(_STALE_CONFIRMATION)
    else:
        current_tenants = subject.tenant_ids | {current_home}
        if current_tenants - locked_tenants:
            raise ErasureRecordingFailed(_RECORDING_FAILED)

        async with recording_boundary(
            ErasureRecordingFailed(_RECORDING_FAILED), event="purge.recording_failed"
        ):
            locked_session_ids, locked_person_ids = await erasure_capture.lock_erasure_web_rows(
                session, account_ids=(account_id,)
            )
            if isinstance(confirmation, ChatConfirmation) and not any(
                principal.tenant_id == confirmation.tenant_id
                and principal.platform == confirmation.platform
                and principal.external_id == confirmation.platform_user_id
                and principal.account_id == account_id
                for principal in subject.platform
            ):
                raise StalePurgeConfirmation(_STALE_CONFIRMATION)
            if isinstance(confirmation, WebConfirmation):
                person = confirmation.person
                web_session = confirmation.web_session
                if (
                    person.account_id != account_id
                    or web_session.current_person_id != person.id
                    or web_session.tenant_id != person.tenant_id
                    or web_session.id not in locked_session_ids
                    or person.id not in locked_person_ids
                ):
                    raise StalePurgeConfirmation(_STALE_CONFIRMATION)
                if (
                    await lock_current_person(
                        session,
                        web_session=web_session,
                        person=person,
                        ttl=confirmation.session_ttl,
                    )
                    is not None
                ):
                    raise StalePurgeConfirmation(_STALE_CONFIRMATION)

            await erasure_capture.preserve_receivers(
                session, tenants_by_account={account_id: current_tenants}, doors=doors
            )
            receiver_cleanup_queued = bool(
                await erasure_work.for_account(session, account_id=account_id)
            )

    # Account-owned records can outlast the last principal in a tenant.
    subject = replace(subject, tenant_ids={p.tenant_id for p in discovered.values()})
    if current_home is not None or subject.tenant_ids:  # its vaults can outlast them too
        await privacy_deletes_store.ensure_work(
            session, account_id=account_id, tenant_ids=subject.tenant_ids
        )

    report = PurgeReport()
    github_user_ids = await github_links_store.lock_departing_github_links(
        session,
        account_ids=(account_id,),
    )
    await routines_store.erase_sandbox_setter(session, ids=[str(account_id)])
    for tenant_id in sorted({principal.tenant_id for principal in subject.platform}):
        await dm_access_store.list_rules_for_update(session, tenant_id=tenant_id)
    for principal in (
        *sorted(subject.cli, key=lambda row: row.id),
        *sorted(subject.platform, key=lambda row: row.id),
    ):
        sub = await _purge_principal_in_session(session, principal=principal)
        report = report.merge(sub)

    # The account's private provider slots, journal, leases, operations and release
    # requests. Shared conversations and settlement evidence stay (the retained
    # counts say so). Before the account row goes: operations are also matched by
    # fenced principals, including those a principal-only purge already deleted.
    moved = {principal.id for principal in locked if principal.account_id != account_id}
    principal_ids = sorted(discovered.keys() - moved)
    mux_retained = (
        await mux_erasure_store.inventory(
            session, account_id=account_id, principal_ids=principal_ids
        )
    ).retained
    # Named before `erase` drops the bindings that hold their ids.
    provider_sessions = await mux_erasure_store.provider_sessions(session, account_id=account_id)
    mux_erased = await mux_erasure_store.erase(
        session, account_id=account_id, principal_ids=principal_ids
    )
    # What the principal passes left: account-keyed rows in every discovered tenant,
    # plus rows keyed by the platform users this pass erased.
    if await artifact_pages.account_pages_changed(
        session, account_id=account_id, locked_ids=locked_pages
    ):
        raise ErasureMembershipChanged
    deleted_pages, scrubbed_mentions = await artifact_pages.erase_account_pages(
        session, account_id=account_id, locked_ids=locked_pages
    )
    counts = {e.key: await e.account(session, subject) for e in ERASABLE if e.account}
    counts.update(artifacts=deleted_pages, artifact_mentions=scrubbed_mentions)
    # An admin's account id stays in the DM settings they set; the settings are the workspace's.
    await dm_access_store.clear_setter(session, setter=str(account_id))
    await github_issued_tokens_store.erase_requester_identity(session, account_id=account_id)
    # Revoke the person's GitHub router bearers before SET NULL detaches them.
    await github_router_sessions_store.close_for_account(session, account_id=account_id)
    account_count = await accounts_store.delete_account(session, account_id=account_id)
    if current_home is not None and account_count != 1:
        raise StoreError("The verified account could not be deleted.")
    github_user_links_count = 0
    if account_count:
        for github_user_id in github_user_ids:
            github_user_links_count += await github_links_store.delete_unlinked_user(
                session, github_user_id=github_user_id
            )
    if account_count or principal_ids or mux_erased.total or mux_retained.total:
        await mux_erasure_store.mark_erased(
            session, account_id=account_id, principal_ids=principal_ids
        )
    mux_counts = {f"mux_{f.name}": getattr(mux_erased, f.name) for f in fields(mux_erased)}
    db_report = report.merge(
        PurgeReport.model_validate(
            {
                **counts,
                **mux_counts,
                "watches": watches_count,
                "accounts": account_count,
                "github_user_links": github_user_links_count,
            }
        )
    )
    return (
        db_report,
        mux_retained,
        _queued_name_keys(subject.principals),
        provider_sessions,
        receiver_cleanup_queued,
    )


class AccountPurgeFailed(UserFacingError):
    """The purge could not finish and rolled back: nothing was deleted."""


async def _purge_account_with_retries(
    sm: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    confirmation: PurgeConfirmation | None,
) -> tuple[
    PurgeReport,
    mux_erasure_store.MuxRetained,
    list[platform_names.UserKey],
    tuple[mux_erasure_store.ProviderSession, ...],
    bool,
]:
    discovered: dict[uuid.UUID, Principal] = {}
    for attempt in range(1, PURGE_ATTEMPTS + 1):
        try:
            async with purge_attempt(
                sm,
                lock_timeout=PURGE_LOCK_TIMEOUT,
                uncertain=AccountPurgeUncertain(_COMMIT_UNCERTAIN),
                commit_event="purge.commit_uncertain",
                rollback_event="purge.rollback_failed",
                close_event="purge.close_failed",
            ) as session:
                return await _purge_account_transaction(
                    session,
                    account_id=account_id,
                    discovered=discovered,
                    doors=doors,
                    confirmation=confirmation,
                )
        except (DBAPIError, ErasureMembershipChanged) as error:
            if isinstance(error, DBAPIError) and not retryable_purge_error(error):
                raise
            log.warning("purge.account_retry", phase="transaction", error_type=type(error).__name__)
            if attempt == PURGE_ATTEMPTS:
                raise AccountPurgeFailed(
                    "Deleting your account didn't finish, so nothing was deleted. "
                    "Try again in a minute."
                ) from error
            if isinstance(error, DBAPIError):
                await pause_before_purge_retry(attempt)
    raise AssertionError("unreachable")


async def purge_account(
    *,
    sm: async_sessionmaker[AsyncSession],
    account_id: uuid.UUID,
    doors: tuple[DoorServer, ...],
    confirmation: PurgeConfirmation | None,
    anthropic: AsyncAnthropic | None = None,
    delete_provider: ProviderSessionDeleter | None = None,
    legacy_anthropic: AsyncAnthropic | None = None,
    openai_project: str | None = None,
) -> AccountPurgeResult:
    """Delete every principal under `account_id`, then user_config + account.

    Account-level deletes (user_config, accounts) run AFTER all principal-row
    deletes so the FK RESTRICT on `accounts.id <- principals.account_id` is
    satisfied. Tenant-scoped tables (tenants, channel_config, tenant_config)
    are NOT touched.

    The local transaction retains the account and all principal tenant IDs in
    a durable MA deletion work item. When `anthropic` is provided, attempts
    upstream hard-deletion of the sessions and the account's vaults after commit;
    the scheduler retries unfinished work.
    `legacy_anthropic` also reaches sessions left in the deployment's previous
    Anthropic workspace (`delete_sessions_for_account`).
    Sessions are enumerated across EVERY linked-principal tenant —
    `principal_links` permits an account to span tenants.
    Other providers' sessions go through `delete_provider`, by default
    `delete_provider_sessions` naming the deployment's `openai_project`.
    """
    (
        db_report,
        mux_retained,
        queued_names,
        provider_sessions,
        receiver_cleanup_queued,
    ) = await _purge_account_with_retries(
        sm, account_id=account_id, doors=doors, confirmation=confirmation
    )
    platform_names.forget_users(queued_names)
    # Other providers' copies of the conversations, once the erasure has committed.
    # A boundary catch like the Anthropic one below: the account is already erased.
    deleter = delete_provider or partial(delete_provider_sessions, openai_project=openai_project)
    try:
        await deleter(provider_sessions)
    except Exception:  # the erasure committed; a provider outage must not fail it
        log.warning("purge.provider_sessions_failed", account_id=str(account_id), exc_info=True)

    # DB transaction committed. Upstream deletion is best-effort,
    # looped over every tenant the account's principals belonged to.
    # Deliberate boundary catch: the DB purge has already committed, so an
    # upstream APIError must NOT propagate — the caller would misreport a
    # completed, irreversible erasure as failed. Fold the failure into the
    # sessions report instead (upstream_error=True) and log for the operator;
    # a failure in one tenant does not skip the remaining tenants. With no
    # Anthropic key the work item stays queued for an install that adds one.
    sessions = SessionDeletionReport()
    result_type: type[AccountPurgeResult] = AccountPurgeResult
    if anthropic is not None and anthropic_configured(anthropic):
        try:
            sessions = await retry_account_session_delete(
                anthropic, sm, account_id=account_id, legacy_anthropic=legacy_anthropic
            )
        except Exception as error:
            log.warning(
                "purge.provider_cleanup_failed", phase="sessions", error_type=type(error).__name__
            )
            sessions = replace(sessions, upstream_error=True)
        try:
            if not await delete_personal_memory_stores_for_account(
                anthropic, sm, account_id=account_id
            ):
                result_type = AccountPurgeWithPendingMemory
        except Exception as error:
            log.warning(
                "purge.provider_cleanup_failed", phase="memory", error_type=type(error).__name__
            )
            result_type = AccountPurgeWithPendingMemory

    return result_type(
        db=db_report,
        sessions=sessions,
        mux_retained=mux_retained,
        receiver_cleanup_queued=receiver_cleanup_queued,
    )


def _is_account_vault(display_name: str, account_id: uuid.UUID) -> bool:
    """Whether a vault that `names_owner` the account has a name only an account's vault gets:
    `daimon-mcp:<account>`, or `daimon-mcp:` or `daimon-relay:` with `<account>:<agent>`."""
    if display_name == f"{ACCOUNT_VAULT_PREFIX}{account_id}":
        return True
    if not display_name.startswith((ACCOUNT_VAULT_PREFIX, RELAY_VAULT_PREFIX)):
        return False
    try:
        uuid.UUID("".join(display_name.split(":")[2:3]))
    except ValueError:
        return False
    return True


async def _delete_account_vaults(
    anthropic: AsyncAnthropic, *, account_id: uuid.UUID, legacy_anthropic: AsyncAnthropic | None
) -> bool:
    """Delete every vault of the account, here and in the previous Anthropic workspace.

    False when one may be left. A name that has the account but not the shape of an
    account's vault is left and logged. An archived vault is not listed, so it stays.
    """
    scope = platform_scope("purge.delete_account_vaults")
    clear = True
    for client in (anthropic, legacy_anthropic):
        if client is None or not anthropic_configured(client):
            continue
        try:
            named = [
                (vault.id, vault.display_name)
                async for vault in list_vaults(client, scope=scope)
                if names_owner(vault.display_name, str(account_id))
            ]
        except APIError as err:
            _log_vault_failure(err, account_id, None)
            clear = False
            continue
        for vault_id, name in named:
            if not _is_account_vault(name, account_id):
                log.warning("purge.vault_left", account_id=str(account_id), vault_id=vault_id)
                continue
            try:
                await delete_vault(client, vault_id, scope=scope)
            except NotFoundError:
                continue
            except APIError as err:
                _log_vault_failure(err, account_id, vault_id)
                clear = False
    return clear


def _log_vault_failure(err: APIError, account_id: uuid.UUID, vault_id: str | None) -> None:
    log.warning(
        "purge.vaults_failed",
        account_id=str(account_id),
        vault_id=vault_id,
        error_type=type(err).__name__,
        causes=backend_refusal_causes(err),
    )


async def retry_account_session_delete(
    anthropic: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> SessionDeletionReport:
    """Retry one durable work item: the account's sessions, then its vaults.

    It is kept until every session and vault is gone.
    """
    async with sm() as lock_session, lock_session.begin():
        await privacy_deletes_store.lock_account(lock_session, account_id=account_id)
        return await _retry_account_session_delete_locked(
            anthropic, sm, account_id=account_id, legacy_anthropic=legacy_anthropic
        )


async def _retry_account_session_delete_locked(
    anthropic: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    account_id: uuid.UUID,
    legacy_anthropic: AsyncAnthropic | None,
) -> SessionDeletionReport:
    async with sm() as session:
        work = await privacy_deletes_store.get_work(session, account_id=account_id)
    if work is None:
        return SessionDeletionReport()

    deleted = 0
    failed = 0
    upstream_error = False
    for tenant_id in work.tenant_ids:

        async def remember(session_ids: set[str], tenant_id: uuid.UUID = tenant_id) -> None:
            async with sm() as session, session.begin():
                await privacy_deletes_store.add_pending(
                    session, account_id=account_id, tenant_id=tenant_id, session_ids=session_ids
                )

        async def forget(session_id: str, tenant_id: uuid.UUID = tenant_id) -> None:
            async with sm() as session, session.begin():
                await privacy_deletes_store.remove_pending(
                    session, account_id=account_id, tenant_id=tenant_id, session_id=session_id
                )

        try:
            sub = await delete_sessions_for_account(
                anthropic,
                tenant_id=tenant_id,
                account_id=account_id,
                pending_session_ids=set(work.pending_session_ids.get(str(tenant_id), [])),
                on_discovered=remember,
                on_deleted=forget,
                legacy_anthropic=legacy_anthropic,
            )
        except APIError as err:
            log.warning(
                "purge.upstream_sessions_failed",
                account_id=str(account_id),
                tenant_id=str(tenant_id),
                error=str(err),
                causes=backend_refusal_causes(err),
            )
            upstream_error = True
            continue
        deleted += sub.deleted
        failed += sub.failed

    # The keys go even while a session is stuck: nothing may run as this account again.
    vaults_left = not await _delete_account_vaults(
        anthropic, account_id=account_id, legacy_anthropic=legacy_anthropic
    )
    async with sm() as session, session.begin():
        await privacy_deletes_store.set_vaults_owed(
            session, account_id=account_id, owed=vaults_left
        )
    if not upstream_error and failed == 0 and not vaults_left:
        async with sm() as session, session.begin():
            current = await privacy_deletes_store.get_work(session, account_id=account_id)
            if current is not None and not any(current.pending_session_ids.values()):
                await privacy_deletes_store.finish_work(session, account_id=account_id)
    return SessionDeletionReport(
        deleted=deleted, failed=failed, upstream_error=upstream_error, vaults_left=vaults_left
    )


async def sweep_privacy_session_deletes(
    anthropic: AsyncAnthropic,
    sm: async_sessionmaker[AsyncSession],
    *,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> None:
    """Retry queued account erasures, isolating failures by account.

    Also finishes the personal memory stores of every account already erased
    (`sweep_erased_personal_memory`), whether or not a session work item is
    left for it. With no Anthropic key the queued work waits for one.
    """
    configured = anthropic_configured(anthropic)
    if configured:
        try:
            await sweep_erased_personal_memory(anthropic, sm)
        except Exception:
            log.exception("purge.personal_memory_sweep_failed")
    async with sm() as session:
        work = await privacy_deletes_store.list_work(session)
    for item in work if configured else ():
        try:
            await retry_account_session_delete(
                anthropic, sm, account_id=item.account_id, legacy_anthropic=legacy_anthropic
            )
        except Exception:
            log.exception("purge.queued_upstream_sessions_failed", account_id=str(item.account_id))
